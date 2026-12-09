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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class JBangDependenciesTest {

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
            public class Second extends ScalarFunction {}
            """);

    var script = JBangDependencies.writeBundledDependenciesScript(List.of(first, second), tempDir);

    assertThat(script).contains(tempDir.resolve(BUNDLED_DEPENDENCIES_SCRIPT));
    assertThat(Files.readAllLines(script.orElseThrow()))
        .containsExactly(
            "///usr/bin/env jbang \"$0\" \"$@\" ; exit $?",
            "//DEPS org.apache.commons:commons-text:1.12.0",
            "//DEPS com.google.code.gson:gson:2.11.0",
            // The runtime ships its own version of the shaded libraries
            "//DEPS org.apache.flink:flink-shaded-guava:33.4.0-jre-20.0",
            // The runtime ships no Flink connectors
            "//DEPS org.apache.flink:flink-connector-kafka:5.1.0-2.3",
            // Only the Iceberg Flink runtime is provided, the CLI has no AWS bundle
            "//DEPS org.apache.iceberg:iceberg-aws-bundle:1.12.0",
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

  @Test
  void givenJarsInLocalMavenRepository_whenIsProvided_thenOnlyListedArtifactsAre() {
    var repository = tempDir.resolve("repository");

    assertThat(
            JBangDependencies.isProvided(
                repository.resolve(
                    "org/apache/flink/flink-table-common/2.3.0/flink-table-common-2.3.0.jar")))
        .isTrue();
    assertThat(
            JBangDependencies.isProvided(
                repository.resolve(
                    "org/apache/iceberg/iceberg-flink-runtime-2.3/1.12.0/"
                        + "iceberg-flink-runtime-2.3-1.12.0.jar")))
        .isTrue();
    // The runtime JAR shades the Iceberg modules, which are not provided on their own
    assertThat(
            JBangDependencies.isProvided(
                repository.resolve(
                    "org/apache/iceberg/iceberg-core/1.12.0/iceberg-core-1.12.0.jar")))
        .isFalse();
    assertThat(
            JBangDependencies.isProvided(
                repository.resolve(
                    "org/apache/flink/flink-shaded-guava/33.4.0-jre-20.0/"
                        + "flink-shaded-guava-33.4.0-jre-20.0.jar")))
        .isFalse();
    assertThat(
            JBangDependencies.isProvided(
                repository.resolve(
                    "org/apache/commons/commons-lang3/3.18.0/commons-lang3-3.18.0.jar")))
        .isFalse();
    assertThat(JBangDependencies.isProvided(tempDir.resolve("flink-table-common-2.3.0.jar")))
        .isFalse();
  }

  private Path script(String fileName, String content) throws IOException {
    return Files.writeString(tempDir.resolve(fileName), content);
  }
}
