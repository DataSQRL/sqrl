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

import static java.util.Map.entry;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.jar.Attributes;
import java.util.jar.JarFile;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

class JBangDependenciesIT {

  private static final String LIB = "/opt/flink/lib/";

  // Flink strips pom.properties from its JARs, and Iceberg's runtime JARs have no Maven metadata
  private static final Map<String, String> GROUP_BY_JAR_PREFIX =
      Map.of("iceberg-", "org.apache.iceberg");

  private static final Pattern JAR_VERSION = Pattern.compile("-\\d[^-]*(-SNAPSHOT)?\\.jar$");
  private static final Pattern DEPENDENCY =
      Pattern.compile("\\s(org\\.apache\\.(?:flink|iceberg)):([^:\\s]+):[^:\\s]+:[^:\\s]+");

  private static final Map<String, String> NOT_PROVIDED =
      Map.ofEntries(
          entry("org.apache.flink:flink-cdc-base", "connector"),
          entry("org.apache.flink:flink-cdc-common", "connector"),
          entry("org.apache.flink:flink-cdc-flink2-compat", "connector"),
          entry("org.apache.flink:flink-cdc-runtime", "connector"),
          entry("org.apache.flink:flink-connector-debezium", "connector"),
          entry("org.apache.flink:flink-connector-mysql-cdc", "connector"),
          entry("org.apache.flink:flink-connector-postgres-cdc", "connector"),
          entry("org.apache.flink:flink-connector-sqlserver-cdc", "connector"),
          entry("org.apache.flink:flink-container", "internal"),
          entry("org.apache.flink:flink-dist", "bundle"),
          entry("org.apache.flink:flink-dstl-dfs", "internal"),
          entry("org.apache.flink:flink-format-common", "internal"),
          entry("org.apache.flink:flink-kubernetes", "internal"),
          entry("org.apache.flink:flink-runtime-web", "internal"),
          entry("org.apache.flink:flink-s3-fs-base", "filesystem"),
          entry("org.apache.flink:flink-s3-fs-hadoop", "filesystem"),
          entry("org.apache.flink:flink-scala_2.12", "legacy"),
          entry("org.apache.flink:flink-shaded-asm-9", "shaded"),
          entry("org.apache.flink:flink-shaded-force-shading", "shaded"),
          entry("org.apache.flink:flink-shaded-guava", "shaded"),
          entry("org.apache.flink:flink-shaded-jackson", "shaded"),
          entry("org.apache.flink:flink-shaded-jsonpath", "shaded"),
          entry("org.apache.flink:flink-shaded-netty", "shaded"),
          entry("org.apache.flink:flink-shaded-zookeeper-3", "shaded"),
          entry("org.apache.flink:flink-sql-connector-mysql-cdc", "connector"),
          entry("org.apache.flink:flink-sql-connector-postgres-cdc", "connector"),
          entry("org.apache.flink:flink-sql-connector-sqlserver-cdc", "connector"),
          entry("org.apache.flink:flink-sql-gateway-api", "internal"),
          entry("org.apache.flink:flink-statebackend-changelog", "internal"),
          entry("org.apache.flink:flink-statebackend-common", "internal"),
          entry("org.apache.flink:flink-statebackend-forst", "internal"),
          entry("org.apache.flink:flink-statebackend-rocksdb", "internal"),
          entry("org.apache.flink:flink-table-api-java-uber", "bundle"),
          entry("org.apache.flink:flink-table-code-splitter", "internal"),
          entry("org.apache.flink:flink-table-planner-loader", "internal"),
          entry("org.apache.flink:flink-table-planner-loader-bundle", "isolated"),
          entry("org.apache.flink:flink-yarn", "internal"));

  @TempDir static Path tempDir;

  private static GenericContainer<?> runner;
  private static final Set<String> shippedArtifacts = new TreeSet<>();
  private static final Set<String> unidentifiedJars = new TreeSet<>();

  @BeforeAll
  @SuppressWarnings("resource")
  static void readRunnerImageLib() throws Exception {
    runner =
        new GenericContainer<>(runnerImage())
            .withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint("sleep", "infinity"));
    runner.start();

    var jarNames = runner.execInContainer("ls", LIB).getStdout().strip().split("\\s+");
    for (var jarName : jarNames) {
      if (jarName.endsWith(".jar")) {
        var jar = tempDir.resolve(jarName);
        runner.copyFileFromContainer(LIB + jarName, jar.toString());
        readArtifacts(jar);
      }
    }
  }

  @AfterAll
  static void stopRunner() {
    if (runner != null) {
      runner.stop();
    }
  }

  @Test
  void givenRunnerImage_whenReadingLibJars_thenEveryJarIsIdentified() {
    assertThat(shippedArtifacts).isNotEmpty();
    assertThat(unidentifiedJars).as("JARs in %s without Maven or manifest metadata", LIB).isEmpty();
  }

  @Test
  void givenRunnerImage_whenComparingProvidedArtifacts_thenTheImageShipsAllOfThem() {
    assertThat(difference(JBangDependencies.PROVIDED_ARTIFACTS, shippedArtifacts))
        .as("PROVIDED_ARTIFACTS that the runner image no longer ships")
        .isEmpty();
  }

  @Test
  void givenRunnerImage_whenComparingShippedArtifacts_thenFlinkAndIcebergOnesAreAllListed() {
    var notListed =
        shippedArtifacts.stream()
            .filter(
                artifact ->
                    artifact.startsWith("org.apache.flink:")
                        || artifact.startsWith("org.apache.iceberg:"))
            .filter(artifact -> !JBangDependencies.PROVIDED_ARTIFACTS.contains(artifact))
            .filter(artifact -> !NOT_PROVIDED.containsKey(artifact))
            .collect(Collectors.toCollection(TreeSet::new));

    assertThat(notListed)
        .as("artifacts the runner image ships, to add to PROVIDED_ARTIFACTS or NOT_PROVIDED")
        .isEmpty();
  }

  @Test
  void givenRunnerImage_whenComparingNotProvidedArtifacts_thenTheImageShipsAllOfThem() {
    assertThat(difference(NOT_PROVIDED.keySet(), shippedArtifacts))
        .as("NOT_PROVIDED artifacts that the runner image no longer ships")
        .isEmpty();
  }

  private static DockerImageName runnerImage() {
    var repo = System.getProperty("flinkrunner.image.repo", "ghcr.io");
    var tag =
        Objects.requireNonNull(
            System.getProperty("flinkrunner.version"),
            "flinkrunner.version must be set, as the failsafe plugin does");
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
