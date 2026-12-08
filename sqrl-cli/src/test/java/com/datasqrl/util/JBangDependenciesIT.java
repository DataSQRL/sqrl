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

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.jar.Attributes;
import java.util.jar.JarFile;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

class JBangDependenciesIT {

  private static final String LIB = "/opt/flink/lib/";
  private static final String PROVIDED_FILE = "src/main/resources/jbang-provided-artifacts.txt";
  private static final String NOT_PROVIDED_FILE =
      "src/test/resources/jbang-not-provided-artifacts.txt";
  private static final String RELOCATED = "relocated";

  // Flink strips pom.properties from its JARs, and Iceberg's runtime JARs have no Maven metadata
  private static final Map<String, String> GROUP_BY_JAR_PREFIX =
      Map.of("iceberg-", "org.apache.iceberg");

  private static final Pattern JAR_VERSION = Pattern.compile("-\\d[^-]*(-SNAPSHOT)?\\.jar$");
  private static final Pattern DEPENDENCY =
      Pattern.compile("\\s([\\w.\\-]+):([\\w.\\-]+):(?:jar|bundle):\\S+");
  private static final Pattern FLINK_RUNNER_VERSION =
      Pattern.compile("<flinkrunner.version>([^<]+)</flinkrunner.version>");

  private static final String REGENERATE =
      "Regenerate both lists from the repo root with"
          + " `mvn -pl sqrl-cli test-compile exec:java"
          + " -Dexec.mainClass=com.datasqrl.util.JBangDependenciesIT -Dexec.classpathScope=test"
          + " -Dexec.cleanupDaemonThreads=false`"
          + " or run JBangDependenciesIT.main from your IDE (working directory: repo root or"
          + " sqrl-cli), then review `git diff` on jbang-provided-artifacts.txt and"
          + " jbang-not-provided-artifacts.txt";

  @TempDir static Path tempDir;

  private static Map<String, String> notProvided;
  private static final Set<String> shippedArtifacts = new TreeSet<>();
  private static final Set<String> classDirs = new HashSet<>();
  private static final Set<String> unidentifiedJars = new TreeSet<>();

  public static void main(String[] args) throws Exception {
    scanRunnerImage(Files.createTempDirectory("jbang-runner-lib"));
    if (!unidentifiedJars.isEmpty()) {
      throw new IllegalStateException(
          "Cannot classify the JARs in " + LIB + " without Maven metadata: " + unidentifiedJars);
    }

    var providedFile = moduleFile(PROVIDED_FILE);
    var notProvidedFile = moduleFile(NOT_PROVIDED_FILE);
    var provided = new TreeSet<>(Files.readAllLines(providedFile));
    var notProvided = new TreeMap<>(readNotProvided(notProvidedFile));

    for (var artifact : difference(provided, shippedArtifacts)) {
      provided.remove(artifact);
      System.out.println("removed from provided: " + artifact);
    }
    for (var artifact : difference(notProvided.keySet(), shippedArtifacts)) {
      notProvided.remove(artifact);
      System.out.println("removed from not provided: " + artifact);
    }
    for (var artifact : shippedArtifacts) {
      if (provided.contains(artifact) || notProvided.containsKey(artifact)) {
        continue;
      }
      if (isRelocated(artifact)) {
        notProvided.put(artifact, RELOCATED);
        System.out.println("added to not provided as relocated, review: " + artifact);
      } else {
        provided.add(artifact);
        System.out.println("added to provided, review: " + artifact);
      }
    }

    Files.writeString(providedFile, lines(provided));
    Files.writeString(
        notProvidedFile,
        lines(
            notProvided.entrySet().stream()
                .map(entry -> entry.getKey() + " " + entry.getValue())
                .toList()));
    System.out.println("Updated " + providedFile + " and " + notProvidedFile);
  }

  @BeforeAll
  static void readRunnerImageLib() throws Exception {
    notProvided = readNotProvided(moduleFile(NOT_PROVIDED_FILE));
    scanRunnerImage(tempDir);
  }

  @Test
  void givenRunnerImage_whenReadingLibJars_thenEveryJarIsIdentified() {
    assertThat(shippedArtifacts).isNotEmpty();
    assertThat(unidentifiedJars)
        .as(
            "JARs in %s without Maven or manifest metadata, teach readArtifacts to identify them",
            LIB)
        .isEmpty();
  }

  @Test
  void givenRunnerImage_whenComparingProvidedArtifacts_thenTheImageShipsAllOfThem() {
    assertThat(difference(JBangDependencies.PROVIDED_ARTIFACTS, shippedArtifacts))
        .as("PROVIDED_ARTIFACTS that the runner image no longer ships. %s", REGENERATE)
        .isEmpty();
  }

  @Test
  void givenRunnerImage_whenComparingShippedArtifacts_thenAllAreClassified() {
    var notListed =
        shippedArtifacts.stream()
            .filter(artifact -> !JBangDependencies.PROVIDED_ARTIFACTS.contains(artifact))
            .filter(artifact -> !notProvided.containsKey(artifact))
            .collect(Collectors.toCollection(TreeSet::new));

    assertThat(notListed)
        .as("Runner image artifacts missing from both lists. %s", REGENERATE)
        .isEmpty();
  }

  @Test
  void givenRunnerImage_whenComparingNotProvidedArtifacts_thenTheImageShipsAllOfThem() {
    assertThat(difference(notProvided.keySet(), shippedArtifacts))
        .as(
            "jbang-not-provided-artifacts.txt entries the runner image no longer ships. %s",
            REGENERATE)
        .isEmpty();
  }

  private static void scanRunnerImage(Path dir) throws Exception {
    try (var runner =
        new GenericContainer<>(runnerImage())
            .withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint("sleep", "infinity"))) {
      runner.start();
      var jarNames = runner.execInContainer("ls", LIB).getStdout().strip().split("\\s+");
      for (var jarName : jarNames) {
        if (jarName.endsWith(".jar")) {
          var jar = dir.resolve(jarName);
          runner.copyFileFromContainer(LIB + jarName, jar.toString());
          readArtifacts(jar);
          Files.delete(jar);
        }
      }
    }
  }

  private static Path moduleFile(String file) {
    var fromRepoRoot = Path.of("sqrl-cli").resolve(file);
    return Files.exists(fromRepoRoot) ? fromRepoRoot : Path.of(file);
  }

  private static Map<String, String> readNotProvided(Path file) throws IOException {
    return Files.readAllLines(file).stream()
        .map(line -> line.split(" ", 2))
        .collect(Collectors.toMap(entry -> entry[0], entry -> entry[1]));
  }

  private static String lines(Iterable<String> lines) {
    return String.join("\n", lines) + "\n";
  }

  private static DockerImageName runnerImage() throws IOException {
    var repo = System.getProperty("flinkrunner.image.repo", "ghcr.io");
    var tag = System.getProperty("flinkrunner.version");
    if (tag == null) {
      var rootPom = moduleFile("pom.xml").toAbsolutePath().getParent().resolveSibling("pom.xml");
      var matcher = FLINK_RUNNER_VERSION.matcher(Files.readString(rootPom));
      if (!matcher.find()) {
        throw new IllegalStateException("No flinkrunner.version in " + rootPom);
      }
      tag = matcher.group(1);
    }
    if (!tag.toLowerCase().endsWith("snapshot")) {
      tag += "-flink-2.3";
    }
    return DockerImageName.parse(repo + "/datasqrl/flink-sql-runner:" + tag);
  }

  private static void readArtifacts(Path jar) throws IOException {
    var jarName = jar.getFileName().toString();
    try (var jarFile = new JarFile(jar.toFile())) {
      var found = new TreeSet<String>();
      for (var entry : jarFile.stream().toList()) {
        var name = entry.getName();
        if (name.endsWith(".class") && !name.startsWith("META-INF/")) {
          classDirs.add(name.substring(0, name.lastIndexOf('/') + 1));
        }
        if (name.startsWith("META-INF/maven/") && name.endsWith("/pom.properties")) {
          var properties = new Properties();
          try (var in = jarFile.getInputStream(entry)) {
            properties.load(in);
          }
          found.add(properties.getProperty("groupId") + ":" + properties.getProperty("artifactId"));
        }
      }

      var group = ownGroup(jarFile, jarName);
      if (group != null) {
        found.add(group + ":" + JAR_VERSION.matcher(jarName).replaceFirst(""));
        var dependencies = jarFile.getEntry("META-INF/DEPENDENCIES");
        if (dependencies != null && group.equals("org.apache.flink")) {
          found.addAll(bundledFlinkArtifacts(jarFile.getInputStream(dependencies)));
        }
      }

      if (found.isEmpty()) {
        unidentifiedJars.add(jarName);
      }
      shippedArtifacts.addAll(found);
    }
  }

  private static boolean isRelocated(String artifact) {
    var packageDir = artifact.substring(0, artifact.indexOf(':')).replace('.', '/') + "/";
    return classDirs.stream().noneMatch(dir -> dir.startsWith(packageDir))
        && classDirs.stream().anyMatch(dir -> dir.contains("/" + packageDir));
  }

  private static String ownGroup(JarFile jarFile, String jarName) throws IOException {
    var manifest = jarFile.getManifest();
    var vendorId =
        manifest == null
            ? null
            : manifest.getMainAttributes().getValue(Attributes.Name.IMPLEMENTATION_VENDOR_ID);
    if (vendorId != null) {
      return vendorId;
    }
    return GROUP_BY_JAR_PREFIX.entrySet().stream()
        .filter(prefix -> jarName.startsWith(prefix.getKey()))
        .map(Map.Entry::getValue)
        .findFirst()
        .orElse(null);
  }

  // Flink's shaded JARs list what they bundle in META-INF/DEPENDENCIES, e.g.
  //   - flink-core (...) org.apache.flink:flink-core:jar:2.3.1
  private static Set<String> bundledFlinkArtifacts(InputStream dependencies) throws IOException {
    try (dependencies) {
      var matcher =
          DEPENDENCY.matcher(new String(dependencies.readAllBytes(), StandardCharsets.UTF_8));
      var artifacts = new TreeSet<String>();
      while (matcher.find()) {
        artifacts.add(matcher.group(1) + ":" + matcher.group(2));
      }
      return artifacts;
    }
  }

  private static Set<String> difference(Set<String> artifacts, Set<String> shipped) {
    return artifacts.stream()
        .filter(artifact -> !shipped.contains(artifact))
        .collect(Collectors.toCollection(TreeSet::new));
  }
}
