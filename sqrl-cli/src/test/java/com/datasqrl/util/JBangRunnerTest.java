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
import static org.assertj.core.api.Assertions.assertThat;

import com.datasqrl.packager.preprocess.JBangPreprocessor.JBangFileInfo;
import com.datasqrl.util.JBangRunner.UndeclaredDependency;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;
import java.util.stream.Collectors;
import javax.tools.ToolProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class JBangRunnerTest {

  private static final String SCALAR_FUNCTION = "org.apache.flink.table.functions.ScalarFunction";
  private static final String TABLE_FUNCTION = "org.apache.flink.table.functions.TableFunction";

  @TempDir private Path tempDir;

  @Test
  void given_disabledRunner_when_isJBangAvailable_then_returnsFalse() {
    var runner = JBangRunner.disabled();

    assertThat(runner.isJBangAvailable()).isFalse();
  }

  @Test
  void given_disabledRunner_when_buildJar_then_doesNothing() throws IOException {
    var runner = JBangRunner.disabled();
    var target = tempDir.resolve("Dummy.jar");

    assertThat(runner.buildJar(new ArrayDeque<>(), target)).isEmpty();
    assertThat(target).doesNotExist();
  }

  @Test
  void givenUdfJarWithSignatureFiles_whenAssembleJar_thenDropsThemAndAddsFormatAndHashes()
      throws IOException {
    var manifest = new Manifest();
    manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    manifest.getMainAttributes().put(Attributes.Name.CLASS_PATH, "/repository/lib-1.0.jar");
    var udfJar =
        writeJar(
            "udfs.jar",
            manifest,
            Map.of(
                "META-INF/SIG-VENDOR.SF", "1",
                "META-INF/SIG-VENDOR.DSA", "2",
                "META-INF/SIG-VENDOR.RSA", "3",
                "MyUDF.class", "udf"));
    var jBangFiles =
        List.of(
            jBangFile("com.example.FirstUdf", "some.Service", "abc123"),
            jBangFile("com.example.SecondUdf", "some.Service", "def456"));

    var fatJar = assembleJar(udfJar, List.of(), jBangFiles);

    try (var jar = new JarFile(fatJar.toFile())) {
      assertThat(entryNames(jar))
          .containsExactlyInAnyOrder(
              "META-INF/MANIFEST.MF", "META-INF/services/some.Service", "MyUDF.class");

      var mainAttributes = jar.getManifest().getMainAttributes();
      assertThat(mainAttributes.getValue(JBANG_JAR_FORMAT)).isEqualTo(JBANG_JAR_FORMAT_VERSION);
      // The class path of the compiled UDFs refers to the local Maven repository
      assertThat(mainAttributes.getValue(Attributes.Name.CLASS_PATH)).isNull();
      assertThat(
              jar.getManifest().getAttributes("com.example.FirstUdf").getValue(JBANG_FILE_SHA256))
          .isEqualTo("abc123");
      assertThat(
              jar.getManifest().getAttributes("com.example.SecondUdf").getValue(JBANG_FILE_SHA256))
          .isEqualTo("def456");
    }
  }

  @Test
  void givenJarWithDirectoryEntry_whenAssembleJar_thenDropsDirectory() throws IOException {
    var udfJar = writeJar("udfs.jar", null, Map.of("com/", "", "MyUDF.class", "udf"));

    var fatJar = assembleJar(udfJar, List.of(), List.of());

    try (var jar = new JarFile(fatJar.toFile())) {
      assertThat(entryNames(jar)).contains("MyUDF.class").doesNotContain("com/");
    }
  }

  @Test
  void givenServiceDescriptorsInSeveralJars_whenAssembleJar_thenMergesThemWithUdfDescriptors()
      throws IOException {
    var udfJar = writeJar("udfs.jar", null, Map.of());
    var firstLib =
        writeJar(
            "first-lib.jar",
            null,
            // No line break at the end, which JBang's merge used to glue to the next descriptor
            Map.of("META-INF/services/" + SCALAR_FUNCTION, "com.example.ExistingUdf"));
    var secondLib =
        writeJar(
            "second-lib.jar",
            null,
            Map.of(
                "META-INF/services/" + SCALAR_FUNCTION,
                "# Some comment\ncom.example.OtherUdf\ncom.example.ExistingUdf\n"));
    var jBangFiles =
        List.of(
            jBangFile("com.example.FirstUdf", SCALAR_FUNCTION, "abc123"),
            jBangFile("com.example.SecondUdf", SCALAR_FUNCTION, "def456"),
            jBangFile("com.example.TableUdf", TABLE_FUNCTION, "ghi789"));

    var fatJar = assembleJar(udfJar, List.of(firstLib, secondLib), jBangFiles);

    try (var jar = new JarFile(fatJar.toFile())) {
      assertThat(content(jar, "META-INF/services/" + SCALAR_FUNCTION))
          .isEqualTo(
              "com.example.ExistingUdf\ncom.example.OtherUdf\n"
                  + "com.example.FirstUdf\ncom.example.SecondUdf\n");
      assertThat(content(jar, "META-INF/services/" + TABLE_FUNCTION))
          .isEqualTo("com.example.TableUdf\n");
    }
  }

  @Test
  void givenUdfAndDependencyJars_whenAssembleJar_thenUdfClassesWinAndJarMetadataIsDropped()
      throws IOException {
    var udfJar =
        writeJar(
            "udfs.jar",
            null,
            Map.of("MyUDF.class", "udf", "META-INF/maven/group/pom.xml", "<project/>"));
    var libManifest = new Manifest();
    libManifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    libManifest.getMainAttributes().put(Attributes.Name.MULTI_RELEASE, "true");
    var lib =
        writeJar(
            "lib.jar",
            libManifest,
            Map.of(
                "MyUDF.class", "lib",
                "com/example/Lib.class", "lib",
                "module-info.class", "module",
                "META-INF/versions/11/module-info.class", "module",
                "META-INF/INDEX.LIST", "index",
                "META-INF/maven/com.example/lib/pom.properties", "version=1.0"));

    var fatJar = assembleJar(udfJar, List.of(lib), List.of());

    try (var jar = new JarFile(fatJar.toFile())) {
      assertThat(entryNames(jar))
          .containsExactlyInAnyOrder(
              "META-INF/MANIFEST.MF",
              "MyUDF.class",
              "com/example/Lib.class",
              "META-INF/maven/com.example/lib/pom.properties");
      assertThat(content(jar, "MyUDF.class")).isEqualTo("udf");
      assertThat(jar.getManifest().getMainAttributes().getValue(Attributes.Name.MULTI_RELEASE))
          .isEqualTo("true");
    }
  }

  @Test
  void givenUdfUsingLibrariesOfItsClassPath_whenFindUndeclaredDependencies_thenReportsNotBundled()
      throws IOException {
    var repository = tempDir.resolve("repository");
    var provided =
        library(
            repository.resolve("org/apache/flink/flink-core/2.3.0/flink-core-2.3.0.jar"),
            "org.apache.flink.fake.Provided");
    var bundled =
        library(
            repository.resolve("com/example/bundled/1.0/bundled-1.0.jar"), "com.example.b.Bundled");
    var undeclared =
        library(
            repository.resolve("com/example/undeclared/1.0/undeclared-1.0.jar"),
            "com.example.u.Undeclared");
    var classPath = List.of(provided, bundled, undeclared);
    var udfJar =
        compileJar(
            tempDir.resolve("udfs.jar"),
            "UsesLibraries",
            """
            public class UsesLibraries {
              Object[] use() {
                return new Object[] {
                  new org.apache.flink.fake.Provided(),
                  new com.example.b.Bundled(),
                  // Only a nested class uses it, which is reported by its top-level class
                  new Runnable() {
                    public void run() {
                      new com.example.u.Undeclared();
                    }
                  }
                };
              }
            }
            """,
            classPath);
    // The bundled dependencies resolve on their own, so to another version than the class path
    var bundledJars = List.of(repository.resolve("com/example/bundled/2.0/bundled-2.0.jar"));

    var undeclaredDependencies = JBangRunner.findUndeclaredDependencies(udfJar, bundledJars);

    assertThat(undeclaredDependencies)
        .containsExactly(
            new UndeclaredDependency(
                "undeclared-1.0.jar",
                new TreeSet<>(Set.of("com.example.u")),
                new TreeSet<>(Set.of("UsesLibraries"))));
  }

  private Path assembleJar(Path udfJar, List<Path> bundledJars, List<JBangFileInfo> jBangFiles)
      throws IOException {
    var fatJar = tempDir.resolve("lib/fat.jar");
    JBangRunner.assembleJar(fatJar, udfJar, bundledJars, jBangFiles);
    return fatJar;
  }

  private JBangFileInfo jBangFile(String udfClassName, String parentClassName, String digest) {
    var simpleName = udfClassName.substring(udfClassName.lastIndexOf('.') + 1);
    return new JBangFileInfo(
        tempDir.resolve(simpleName + ".java"), udfClassName, parentClassName, digest);
  }

  /** Writes a JAR with the entries, where a name with a trailing slash is a directory. */
  private Path writeJar(String fileName, Manifest manifest, Map<String, String> entries)
      throws IOException {
    var jarPath = tempDir.resolve(fileName);
    try (var out =
        manifest == null
            ? new JarOutputStream(Files.newOutputStream(jarPath))
            : new JarOutputStream(Files.newOutputStream(jarPath), manifest)) {
      for (var entry : entries.entrySet()) {
        out.putNextEntry(new JarEntry(entry.getKey()));
        out.write(entry.getValue().getBytes(StandardCharsets.UTF_8));
        out.closeEntry();
      }
    }
    return jarPath;
  }

  /** Compiles an empty public class into a JAR. */
  private Path library(Path jarPath, String className) throws IOException {
    var packageName = className.substring(0, className.lastIndexOf('.'));
    var simpleName = className.substring(className.lastIndexOf('.') + 1);
    return compileJar(
        jarPath,
        className,
        "package %s; public class %s {}".formatted(packageName, simpleName),
        List.of());
  }

  /**
   * Compiles a class into a JAR, whose manifest refers to the class path like the one of a JAR
   * exported by JBang.
   */
  private Path compileJar(Path jarPath, String className, String source, List<Path> classPath)
      throws IOException {
    var workDir = Files.createTempDirectory(tempDir, "compile");
    var sourceFile = workDir.resolve(className.replace('.', '/') + ".java");
    Files.createDirectories(sourceFile.getParent());
    Files.writeString(sourceFile, source);
    var classesDir = Files.createDirectories(workDir.resolve("classes"));

    var compilerArgs =
        classPath.isEmpty()
            ? new String[] {"-d", classesDir.toString(), sourceFile.toString()}
            : new String[] {
              "-d",
              classesDir.toString(),
              "-cp",
              classPath.stream()
                  .map(Path::toString)
                  .collect(Collectors.joining(File.pathSeparator)),
              sourceFile.toString()
            };
    assertThat(ToolProvider.getSystemJavaCompiler().run(null, null, null, compilerArgs)).isZero();

    var manifest = new Manifest();
    manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    if (!classPath.isEmpty()) {
      manifest
          .getMainAttributes()
          .put(
              Attributes.Name.CLASS_PATH,
              classPath.stream().map(Path::toString).collect(Collectors.joining(" ")));
    }

    Files.createDirectories(jarPath.getParent());
    try (var out = new JarOutputStream(Files.newOutputStream(jarPath), manifest);
        var classFiles = Files.walk(classesDir)) {
      for (var classFile : classFiles.filter(Files::isRegularFile).toList()) {
        out.putNextEntry(new JarEntry(classesDir.relativize(classFile).toString()));
        Files.copy(classFile, out);
        out.closeEntry();
      }
    }
    return jarPath;
  }

  private static Set<String> entryNames(JarFile jar) {
    var entryNames = new HashSet<String>();
    jar.entries().asIterator().forEachRemaining(entry -> entryNames.add(entry.getName()));
    return entryNames;
  }

  private static String content(JarFile jar, String entryName) throws IOException {
    try (var is = jar.getInputStream(jar.getJarEntry(entryName))) {
      return new String(is.readAllBytes(), StandardCharsets.UTF_8);
    }
  }
}
