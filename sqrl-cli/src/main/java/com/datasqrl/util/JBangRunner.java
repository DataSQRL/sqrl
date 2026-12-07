/*
 * Copyright © 2021 DataSQRL (contact@datasqrl.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.datasqrl.util;

import static com.datasqrl.packager.preprocess.JBangJars.JBANG_FILE_SHA256;
import static com.datasqrl.packager.preprocess.JBangJars.JBANG_JAR_FORMAT;
import static com.datasqrl.packager.preprocess.JBangJars.JBANG_JAR_FORMAT_VERSION;

import com.datasqrl.packager.preprocess.JBangPreprocessor.JBangFileInfo;
import com.google.common.annotations.VisibleForTesting;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.spi.ToolProvider;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.exec.CommandLine;
import org.apache.commons.exec.DefaultExecutor;
import org.apache.commons.exec.ExecuteException;
import org.apache.commons.exec.PumpStreamHandler;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
@Slf4j
public class JBangRunner {

  private static final String META_INF_PREFIX = "META-INF/";
  private static final String META_INF_SERVICES_PREFIX = META_INF_PREFIX + "services/";
  private static final String META_INF_MAVEN_PREFIX = META_INF_PREFIX + "maven/";
  private static final String JAR_INDEX = META_INF_PREFIX + "INDEX.LIST";
  private static final String MODULE_INFO = "module-info.class";

  // A dependency in the jdeps -verbose:class output: <class> -> <used class> <JAR file name>
  private static final Pattern JDEPS_DEPENDENCY =
      Pattern.compile("\\s+(?<class>\\S+)\\s+->\\s+(?<usedClass>\\S+)\\s+(?<jar>\\S+)");

  // JBang does not come or go while the JVM runs, so check once, also for repeated compilations
  private static volatile Boolean available = null;

  public static JBangRunner create() {
    return new JBangRunner();
  }

  public static JBangRunner disabled() {
    return new DisabledRunner();
  }

  /**
   * Builds the JBang UDF scripts into a JAR, which bundles their dependencies except the provided
   * ones, see {@link JBangDependencies}.
   *
   * @return the libraries that the UDFs use, but only get through the provided dependencies
   */
  public List<UndeclaredDependency> buildJar(Deque<JBangFileInfo> jBangFiles, Path targetFile)
      throws IOException {

    if (!isJBangAvailable()) {
      return List.of();
    }

    var workDir = Files.createTempDirectory("jbang-udfs");
    try {
      var udfJar = workDir.resolve("udfs.jar");
      exportLocalJar(jBangFiles, udfJar);

      var bundledJars = resolveBundledJars(jBangFiles, workDir);
      assembleJar(targetFile, udfJar, bundledJars, List.copyOf(jBangFiles));

      try {
        return findUndeclaredDependencies(udfJar, bundledJars);
      } catch (IOException e) {
        log.warn("Failed to check the dependencies of the JBang UDFs", e);
        return List.of();
      }
    } finally {
      FileUtil.deleteDirectory(workDir);
    }
  }

  public boolean isJBangAvailable() {
    if (available == null) {
      synchronized (JBangRunner.class) {
        if (available == null) {
          try {
            var proc = new ProcessBuilder("jbang", "--version").start();

            if (log.isDebugEnabled()) {
              var err = new String(proc.getErrorStream().readAllBytes());
              log.debug("JBang version: {}", err);
            }

            available = proc.waitFor() == 0;

          } catch (Exception e) {
            log.debug("JBang version check failed", e);
            available = false;
          }

          if (!available) {
            log.warn("JBang not found in PATH, JBang script preprocessing disabled");
          }
        }
      }
    }

    return available;
  }

  /**
   * Compiles the scripts into a JAR that only contains their classes. Its manifest refers to all
   * resolved dependencies, including the provided ones.
   */
  private static void exportLocalJar(Deque<JBangFileInfo> jBangFiles, Path udfJar)
      throws IOException {
    var cmdLine =
        new CommandLine("jbang")
            .addArgument("export")
            .addArgument("local")
            .addArgument("--force")
            .addArgument("--fresh")
            .addArgument("--output")
            .addArgument(udfJar.toString());

    jBangFiles.stream()
        .skip(1)
        .forEach(
            source -> {
              cmdLine.addArgument("--sources");
              cmdLine.addArgument(source.file().toString());
            });

    cmdLine.addArgument(jBangFiles.getFirst().file().toString());

    execute(cmdLine, "export");
  }

  /**
   * Resolves the dependencies to bundle, which leaves out the provided ones and everything that
   * only they pull in.
   */
  private static List<Path> resolveBundledJars(Collection<JBangFileInfo> jBangFiles, Path workDir)
      throws IOException {
    var scripts = jBangFiles.stream().map(JBangFileInfo::file).toList();
    var dependenciesScript = JBangDependencies.writeBundledDependenciesScript(scripts, workDir);
    if (dependenciesScript.isEmpty()) {
      return List.of();
    }

    var cmdLine =
        new CommandLine("jbang")
            .addArgument("info")
            .addArgument("classpath")
            .addArgument("--deps-only")
            .addArgument(dependenciesScript.get().toString());

    return Arrays.stream(
            execute(cmdLine, "dependency resolution").strip().split(File.pathSeparator))
        .filter(jar -> !jar.isBlank())
        .map(Path::of)
        // A bundled dependency can still depend on a provided one
        .filter(jar -> !JBangDependencies.isProvided(jar))
        .toList();
  }

  /** Runs the JBang command and returns its standard output. */
  private static String execute(CommandLine cmdLine, String step) throws IOException {
    // Capture JBang output (incl. javac errors), so it can be surfaced on failure
    var stdout = new ByteArrayOutputStream();
    var stderr = new ByteArrayOutputStream();
    var executor = DefaultExecutor.builder().get();
    executor.setExitValue(0);
    executor.setStreamHandler(new PumpStreamHandler(stdout, stderr));
    try {
      executor.execute(cmdLine);
    } catch (ExecuteException e) {
      var output =
          stdout.toString(StandardCharsets.UTF_8) + stderr.toString(StandardCharsets.UTF_8);
      throw new ExecuteException(
          "JBang %s failed with exit code %d:%n%s"
              .formatted(step, e.getExitValue(), output.strip()),
          e.getExitValue(),
          e);
    }
    log.debug("JBang {} output:\n{}", step, stderr.toString(StandardCharsets.UTF_8));

    return stdout.toString(StandardCharsets.UTF_8);
  }

  /**
   * Writes the JBang JAR from the compiled UDF classes and the JARs of their bundled dependencies:
   *
   * <ol>
   *   <li>adds the JBang JAR format, the JBang file hashes and the UDF Service Loader descriptors,
   *   <li>merges the Service Loader descriptors of all JARs,
   *   <li>keeps the first of duplicate entries, so the UDF classes take precedence, and
   *   <li>leaves out signature files, module descriptors and JAR indexes, which only apply to their
   *       own JAR, as well as directories, which otherwise trigger SecurityException or
   *       ZipException when Flink loads the UDF JAR.
   * </ol>
   */
  @VisibleForTesting
  public static void assembleJar(
      Path targetFile, Path udfJar, List<Path> bundledJars, List<JBangFileInfo> jBangFiles)
      throws IOException {

    var jars = Stream.concat(Stream.of(udfJar), bundledJars.stream()).toList();
    var services = new LinkedHashMap<String, Set<String>>();
    var addedEntries = new HashSet<String>();

    Files.createDirectories(targetFile.toAbsolutePath().getParent());
    var tempJar = targetFile.resolveSibling(targetFile.getFileName().toString() + ".tmp");
    try (var outJar =
        new JarOutputStream(Files.newOutputStream(tempJar), manifest(jars, jBangFiles))) {
      for (var jar : jars) {
        try (var inJar = new JarFile(jar.toFile())) {
          for (var entry : Collections.list(inJar.entries())) {
            var name = entry.getName();
            if (entry.isDirectory()
                || isSkipped(name)
                // JBang adds the POM of the scripts, which also lists the provided dependencies
                || (jar.equals(udfJar) && name.startsWith(META_INF_MAVEN_PREFIX))) {
              continue;
            }

            if (name.startsWith(META_INF_SERVICES_PREFIX)) {
              try (var is = inJar.getInputStream(entry)) {
                services
                    .computeIfAbsent(name, ignored -> new LinkedHashSet<>())
                    .addAll(serviceClasses(is));
              }
            } else if (addedEntries.add(name)) {
              outJar.putNextEntry(new JarEntry(name));
              try (var is = inJar.getInputStream(entry)) {
                is.transferTo(outJar);
              }
              outJar.closeEntry();
            }
          }
        }
      }

      for (var jBangFile : jBangFiles) {
        services
            .computeIfAbsent(
                META_INF_SERVICES_PREFIX + jBangFile.parentUdfClassName(),
                ignored -> new LinkedHashSet<>())
            .add(jBangFile.udfClassName());
      }

      for (var service : services.entrySet()) {
        outJar.putNextEntry(new JarEntry(service.getKey()));
        for (var serviceClass : service.getValue()) {
          outJar.write((serviceClass + "\n").getBytes(StandardCharsets.UTF_8));
        }
        outJar.closeEntry();
      }
    }

    Files.move(tempJar, targetFile, StandardCopyOption.REPLACE_EXISTING);
    log.debug("Assembled JBang JAR {} from {} JARs", targetFile, jars.size());
  }

  private static Manifest manifest(List<Path> jars, List<JBangFileInfo> jBangFiles)
      throws IOException {

    var manifest = new Manifest();
    var mainAttributes = manifest.getMainAttributes();
    mainAttributes.put(Attributes.Name.MANIFEST_VERSION, "1.0");
    mainAttributes.putValue(JBANG_JAR_FORMAT, JBANG_JAR_FORMAT_VERSION);
    for (var jar : jars) {
      if (isMultiRelease(jar)) {
        mainAttributes.put(Attributes.Name.MULTI_RELEASE, "true");
        break;
      }
    }

    for (var jBangFile : jBangFiles) {
      manifest
          .getEntries()
          .computeIfAbsent(jBangFile.udfClassName(), ignored -> new Attributes())
          .putValue(JBANG_FILE_SHA256, jBangFile.sha256Digest());
    }

    return manifest;
  }

  private static boolean isMultiRelease(Path jar) throws IOException {
    try (var jarFile = new JarFile(jar.toFile())) {
      var manifest = jarFile.getManifest();
      return manifest != null
          && "true"
              .equalsIgnoreCase(
                  manifest.getMainAttributes().getValue(Attributes.Name.MULTI_RELEASE));
    }
  }

  private static boolean isSkipped(String entryName) {
    return JarFile.MANIFEST_NAME.equals(entryName)
        || JAR_INDEX.equals(entryName)
        || isSignatureFile(entryName)
        || entryName.equals(MODULE_INFO)
        || entryName.endsWith("/" + MODULE_INFO);
  }

  private static boolean isSignatureFile(String entryName) {
    if (!entryName.startsWith(META_INF_PREFIX)) {
      return false;
    }
    var name = entryName.substring(META_INF_PREFIX.length());
    if (name.contains("/")) {
      return false;
    }
    return name.endsWith(".SF") || name.endsWith(".DSA") || name.endsWith(".RSA");
  }

  /** Reads the class names of a Service Loader descriptor, without comments and blank lines. */
  private static List<String> serviceClasses(InputStream descriptor) throws IOException {
    return new String(descriptor.readAllBytes(), StandardCharsets.UTF_8)
        .lines()
        .map(line -> line.replaceFirst("#.*", "").strip())
        .filter(line -> !line.isEmpty())
        .toList();
  }

  /**
   * Finds the libraries that the UDF classes use, but that are neither bundled nor provided: they
   * only come with the provided dependencies, and the runtime might not ship them, e.g. the Flink
   * runtime only ships a relocated ICU4J.
   */
  @VisibleForTesting
  static List<UndeclaredDependency> findUndeclaredDependencies(Path udfJar, List<Path> bundledJars)
      throws IOException {

    var jdeps = ToolProvider.findFirst("jdeps");
    if (jdeps.isEmpty()) {
      log.debug("Skip checking the dependencies of the JBang UDFs, as jdeps is not available");
      return List.of();
    }

    var classPath = manifestClassPath(udfJar);
    var bundledArtifacts =
        bundledJars.stream().map(JBangDependencies::artifactDir).collect(Collectors.toSet());
    var notBundledJars =
        classPath.stream()
            .filter(jar -> !bundledArtifacts.contains(JBangDependencies.artifactDir(jar)))
            .filter(jar -> !JBangDependencies.isProvided(jar))
            .map(jar -> jar.getFileName().toString())
            .collect(Collectors.toSet());
    if (notBundledJars.isEmpty()) {
      return List.of();
    }

    var out = new StringWriter();
    var err = new StringWriter();
    var exitCode =
        jdeps
            .get()
            .run(
                new PrintWriter(out),
                new PrintWriter(err),
                "-verbose:class",
                "--multi-release",
                String.valueOf(Runtime.version().feature()),
                "--class-path",
                classPath.stream()
                    .map(Path::toString)
                    .collect(Collectors.joining(File.pathSeparator)),
                udfJar.toString());
    if (exitCode != 0) {
      log.warn("Failed to check the dependencies of the JBang UDFs:\n{}", err.toString().strip());
      return List.of();
    }

    // JAR file name -> the dependency on it
    var undeclaredDependencies = new TreeMap<String, UndeclaredDependency>();
    out.toString()
        .lines()
        .map(JDEPS_DEPENDENCY::matcher)
        .filter(Matcher::matches)
        .filter(dependency -> notBundledJars.contains(dependency.group("jar")))
        .forEach(
            dependency -> {
              var undeclared =
                  undeclaredDependencies.computeIfAbsent(
                      dependency.group("jar"),
                      jar -> new UndeclaredDependency(jar, new TreeSet<>(), new TreeSet<>()));
              undeclared.packages().add(packageName(dependency.group("usedClass")));
              // Nested classes are reported by their top-level class, i.e. the UDF
              undeclared.usedBy().add(dependency.group("class").split("\\$", 2)[0]);
            });

    return List.copyOf(undeclaredDependencies.values());
  }

  private static String packageName(String className) {
    var lastDot = className.lastIndexOf('.');
    return lastDot < 0 ? "<unnamed>" : className.substring(0, lastDot);
  }

  /** Returns the JARs that the {@code Class-Path} attribute of the JAR's manifest refers to. */
  private static List<Path> manifestClassPath(Path jar) throws IOException {
    try (var jarFile = new JarFile(jar.toFile())) {
      var manifest = jarFile.getManifest();
      var classPath =
          manifest == null
              ? null
              : manifest.getMainAttributes().getValue(Attributes.Name.CLASS_PATH);

      if (classPath == null || classPath.isBlank()) {
        return List.of();
      }

      return Arrays.stream(classPath.strip().split("\\s+")).map(Path::of).toList();
    }
  }

  /**
   * A library that UDF classes use without declaring it, as they only get it through the provided
   * dependencies.
   *
   * @param jar the file name of the library's JAR
   * @param packages the packages of the library that the UDF classes use
   * @param usedBy the UDF classes that use the library
   */
  public record UndeclaredDependency(
      String jar, SortedSet<String> packages, SortedSet<String> usedBy) {

    /** Describes the dependency, e.g. {@code icu4j-67.1.jar (com.ibm.icu.text, used by MyUdf)}. */
    @Override
    public String toString() {
      return "%s (%s, used by %s)"
          .formatted(jar, String.join(", ", packages), String.join(", ", usedBy));
    }
  }

  private static class DisabledRunner extends JBangRunner {

    @Override
    public List<UndeclaredDependency> buildJar(Deque<JBangFileInfo> srcFiles, Path targetFile) {
      return List.of();
    }

    @Override
    public boolean isJBangAvailable() {
      return false;
    }
  }
}
