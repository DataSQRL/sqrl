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

import static com.datasqrl.util.JBangDependencies.BUNDLED_DEPENDENCIES_SCRIPT;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class JBangDependenciesTest {

  private static final Pattern GROUP_AND_ARTIFACT = Pattern.compile("[\\w.\\-]+:[\\w.\\-]+");

  @TempDir private Path tempDir;

  @Test
  void
      givenScriptsWithProvidedDependencies_whenWriteBundledDependenciesScript_thenDeclaresTheOthers()
          throws IOException {
    var first =
        script(
            "First.java",
            """
            ///usr/bin/env jbang "$0" "$@" ; exit $?
            //DEPS org.apache.flink:flink-table-common:2.3.0 org.apache.commons:commons-text:1.12.0
            //DEPS com.google.code.gson:gson:2.11.0,org.apache.flink:flink-core // Flink is provided
            //REPOS jitpack
            //DEPSX not.a:directive:1.0
              //DEPS not.a:directive:1.0
            // DEPS not.a:directive:1.0
            public class First extends ScalarFunction {}
            """);
    var second =
        script(
            "Second.java",
            """
            ///usr/bin/env jbang "$0" "$@" ; exit $?
            //DEPS org.apache.flink:flink-table-api-java:${flink.version}
            //DEPS org.apache.flink:flink-shaded-guava:33.4.0-jre-20.0
            //DEPS org.apache.flink:flink-connector-kafka:5.1.0-2.3
            //DEPS org.apache.iceberg:iceberg-flink-runtime-2.3:1.12.0
            //DEPS org.apache.iceberg:iceberg-aws-bundle:1.12.0
            //DEPS software.amazon.awssdk:s3:2.44.4 io.netty:netty-buffer:4.2.6.Final
            public class Second extends ScalarFunction {}
            """);

    var script = JBangDependencies.writeBundledDependenciesScript(List.of(first, second), tempDir);

    assertThat(script).contains(tempDir.resolve(BUNDLED_DEPENDENCIES_SCRIPT));
    assertThat(Files.readAllLines(script.orElseThrow()))
        .containsExactly(
            "///usr/bin/env jbang \"$0\" \"$@\" ; exit $?",
            "//DEPS com.google.code.gson:gson:2.11.0",
            // The runtime ships its own version of the shaded libraries
            "//DEPS org.apache.flink:flink-shaded-guava:33.4.0-jre-20.0",
            "//DEPS org.apache.flink:flink-connector-kafka:5.1.0-2.3",
            "//DEPS io.netty:netty-buffer:4.2.6.Final",
            "//REPOS jitpack",
            "class BundledDependencies {}");
  }

  @Test
  void
      givenScriptWithOnlyProvidedDependencies_whenWriteBundledDependenciesScript_thenWritesNothing()
          throws IOException {
    var udf =
        script(
            "Udf.java",
            """
            ///usr/bin/env jbang "$0" "$@" ; exit $?
            //DEPS org.apache.flink:flink-table-common:2.3.0
            //REPOS jitpack
            public class Udf extends ScalarFunction {}
            """);

    var script = JBangDependencies.writeBundledDependenciesScript(List.of(udf), tempDir);

    assertThat(script).isEmpty();
    assertThat(tempDir.resolve(BUNDLED_DEPENDENCIES_SCRIPT)).doesNotExist();
  }

  @ParameterizedTest
  @CsvSource(
      textBlock =
          """
          repository/org/apache/flink/flink-table-common/2.3.0/flink-table-common-2.3.0.jar, true
          repository/org/apache/iceberg/iceberg-flink-runtime-2.3/1.12.0/iceberg-flink-runtime-2.3-1.12.0.jar, true
          repository/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar, true
          repository/org/apache/iceberg/iceberg-core/1.12.0/iceberg-core-1.12.0.jar, false
          repository/org/apache/flink/flink-shaded-guava/33.4.0-jre-20.0/flink-shaded-guava-33.4.0-jre-20.0.jar, false
          repository/org/apache/commons/commons-lang3/3.18.0/commons-lang3-3.18.0.jar, true
          repository/software/amazon/awssdk/s3/2.44.4/s3-2.44.4.jar, true
          repository/software/amazon/awssdk/sdk-core/2.44.4/sdk-core-2.44.4.jar, true
          repository/io/netty/netty-buffer/4.2.6.Final/netty-buffer-4.2.6.Final.jar, false
          repository/com/google/code/gson/gson/2.11.0/gson-2.11.0.jar, false
          flink-table-common-2.3.0.jar, false
          """)
  void givenJarsInLocalMavenRepository_whenIsProvided_thenTrueOnlyForProvidedArtifacts(
      String jar, boolean provided) {
    assertThat(JBangDependencies.isProvided(tempDir.resolve(jar))).isEqualTo(provided);
  }

  @Test
  void givenProvidedArtifactsResource_whenLoaded_thenHoldsSortedGroupAndArtifactPairs()
      throws IOException {
    try (var in = JBangDependencies.class.getResourceAsStream("/jbang-provided-artifacts.txt")) {
      var lines = new String(in.readAllBytes(), StandardCharsets.UTF_8).lines().toList();

      assertThat(lines)
          .isSorted()
          .doesNotHaveDuplicates()
          .allMatch(GROUP_AND_ARTIFACT.asMatchPredicate());
      assertThat(JBangDependencies.PROVIDED_ARTIFACTS)
          .containsExactlyInAnyOrderElementsOf(lines)
          .contains("org.apache.iceberg:iceberg-flink-runtime-2.3", "software.amazon.awssdk:s3")
          .doesNotContain("org.apache.flink:flink-shaded-guava", "io.netty:netty-buffer");
    }
  }

  private Path script(String fileName, String content) throws IOException {
    return Files.writeString(tempDir.resolve(fileName), content);
  }
}
