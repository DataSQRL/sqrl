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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;

/**
 * Splits the dependencies that JBang UDF scripts declare with {@code //DEPS} into the provided
 * ones, the Flink and Iceberg artifacts that the runtime ships, and the ones the JBang JAR bundles.
 *
 * <p>JBang has no provided scope (<a
 * href="https://github.com/jbangdev/jbang/issues/1749">jbangdev/jbang#1749</a>), so a script
 * declares Flink and Iceberg like any other dependency to compile against them. The JBang JAR only
 * bundles what the other dependencies resolve to, which leaves out the provided ones and everything
 * that only they pull in.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
final class JBangDependencies {

  /**
   * The Flink and Iceberg artifacts in the {@code /opt/flink/lib} of the Flink runtime image. The
   * shaded Flink artifacts are not listed, as their packages contain the version of the shaded
   * library, so a dependency can need another version of them than the runtime ships.
   */
  static final Set<String> PROVIDED_ARTIFACTS =
      Set.of(
          "org.apache.flink:flink-annotations",
          "org.apache.flink:flink-cep",
          "org.apache.flink:flink-clients",
          "org.apache.flink:flink-connector-base",
          "org.apache.flink:flink-connector-datagen",
          "org.apache.flink:flink-connector-files",
          "org.apache.flink:flink-core",
          "org.apache.flink:flink-core-api",
          "org.apache.flink:flink-csv",
          "org.apache.flink:flink-datastream",
          "org.apache.flink:flink-datastream-api",
          "org.apache.flink:flink-file-sink-common",
          "org.apache.flink:flink-hadoop-fs",
          "org.apache.flink:flink-json",
          "org.apache.flink:flink-metrics-core",
          "org.apache.flink:flink-queryable-state-client-java",
          "org.apache.flink:flink-rpc-akka-loader",
          "org.apache.flink:flink-rpc-core",
          "org.apache.flink:flink-runtime",
          "org.apache.flink:flink-streaming-java",
          "org.apache.flink:flink-table-api-bridge-base",
          "org.apache.flink:flink-table-api-java",
          "org.apache.flink:flink-table-api-java-bridge",
          "org.apache.flink:flink-table-common",
          "org.apache.flink:flink-table-runtime",
          "org.apache.iceberg:iceberg-aws-bundle",
          "org.apache.iceberg:iceberg-flink-runtime-2.3");

  /** The name of the script that {@link #writeBundledDependenciesScript} writes. */
  static final String BUNDLED_DEPENDENCIES_SCRIPT = "BundledDependencies.java";

  private static final String JBANG_SHEBANG = "///usr/bin/env jbang \"$0\" \"$@\" ; exit $?";
  private static final String DEPS = "DEPS";
  private static final String REPOS = "REPOS";

  // The directives as JBang reads them: from the start of a line, without a trailing "// comment"
  private static final Pattern DIRECTIVE =
      Pattern.compile("//(?<key>DEPS|REPOS)(?:\\s+(?<value>.*?))?(?:\\s//\\s.*)?");

  // The values of a directive, separated as JBang separates them
  private static final Pattern VALUE = Pattern.compile("[^\\s;,\"']+|\"([^\"]*)\"|'([^']*)'");

  /**
   * Writes a JBang script into the directory that declares the dependencies to bundle and the
   * repositories of the given scripts. Writes nothing when the scripts only declare provided
   * dependencies, if any.
   *
   * @return the written script
   */
  static Optional<Path> writeBundledDependenciesScript(Collection<Path> scripts, Path dir)
      throws IOException {
    var dependencies = new ArrayList<String>();
    var repositories = new ArrayList<String>();
    for (var script : scripts) {
      for (var line : Files.readAllLines(script)) {
        var directive = DIRECTIVE.matcher(line);
        if (!directive.matches() || directive.group("value") == null) {
          continue;
        }

        var values = values(directive.group("value"));
        if (REPOS.equals(directive.group("key"))) {
          repositories.addAll(values);
        } else {
          values.stream().filter(value -> !isProvided(value)).forEach(dependencies::add);
        }
      }
    }

    if (dependencies.isEmpty()) {
      return Optional.empty();
    }

    var lines = new ArrayList<String>();
    lines.add(JBANG_SHEBANG);
    dependencies.forEach(dependency -> lines.add("//" + DEPS + " " + quote(dependency)));
    repositories.forEach(repository -> lines.add("//" + REPOS + " " + quote(repository)));
    lines.add("class BundledDependencies {}");

    return Optional.of(Files.write(dir.resolve(BUNDLED_DEPENDENCIES_SCRIPT), lines));
  }

  /**
   * Whether the runtime provides the artifact of the JAR, which JBang resolved into a local Maven
   * repository, i.e. to {@code <repository>/<group path>/<artifact>/<version>/<file>}.
   */
  static boolean isProvided(Path jar) {
    var artifactDir = artifactDir(jar);
    if (artifactDir == null || artifactDir.getParent() == null) {
      return false;
    }

    var artifact = artifactDir.getFileName().toString();
    return jar.getFileName().toString().startsWith(artifact + "-")
        && PROVIDED_ARTIFACTS.stream()
            .map(providedArtifact -> providedArtifact.split(":"))
            .anyMatch(
                groupAndArtifact ->
                    groupAndArtifact[1].equals(artifact)
                        && artifactDir
                            .getParent()
                            .endsWith(Path.of(groupAndArtifact[0].replace('.', '/'))));
  }

  /**
   * Returns the directory of the artifact of a JAR in a local Maven repository, which is the same
   * for all versions of the artifact.
   */
  static Path artifactDir(Path jar) {
    var versionDir = jar.toAbsolutePath().getParent();
    return versionDir == null ? null : versionDir.getParent();
  }

  /** Whether a {@code group:artifact[:version[:classifier]][@type]} coordinate is provided. */
  private static boolean isProvided(String coordinate) {
    var parts = coordinate.split("@", 2)[0].split(":");
    return parts.length >= 2 && PROVIDED_ARTIFACTS.contains(parts[0] + ":" + parts[1]);
  }

  private static List<String> values(String directiveValue) {
    var values = new ArrayList<String>();
    var matcher = VALUE.matcher(directiveValue);
    while (matcher.find()) {
      if (matcher.group(1) != null) {
        values.add(matcher.group(1));
      } else if (matcher.group(2) != null) {
        values.add(matcher.group(2));
      } else {
        values.add(matcher.group());
      }
    }
    return values;
  }

  private static String quote(String value) {
    return value.matches(".*[\\s;,].*") ? "\"" + value + "\"" : value;
  }
}
