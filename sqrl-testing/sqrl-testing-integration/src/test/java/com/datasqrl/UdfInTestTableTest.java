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
package com.datasqrl;

import static com.datasqrl.SnapshotTestSupport.getResourcesDirectory;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Tests that {@code sqrl test} fails at compile time when a test table, which runs in the database,
 * calls a Java function.
 */
class UdfInTestTableTest {

  private static final Path PROJECT_DIR = getResourcesDirectory("udf-in-test-table");
  private static final String NO_STAGE =
      "Could not find execution stage for [table default_catalog.default_database.DecisionsTest]";

  @RegisterExtension final CliCompileTestExtension compileExtension = new CliCompileTestExtension();

  @Test
  void givenTestTableCallingJavaFunction_whenTest_thenFailsNamingTableAndFunction() {
    var status = compileExtension.execute(PROJECT_DIR, List.of("test", "package.json"));

    assertThat(status.isFailed()).as(status.getMessages()).isTrue();
    assertThat(status.getMessages())
        .contains(NO_STAGE)
        .contains("Stage [postgres] does not support capabilities: [TestFunction (function)]");
  }

  @Test
  void givenTestTableCallingJavaFunction_whenCompile_thenSkipsTestTable() {
    var status = compileExtension.execute(PROJECT_DIR, List.of("compile", "package.json"));

    assertThat(status.isSuccess()).as(status.getMessages()).isTrue();
  }

  @Test
  void givenJavaFunctionInTableReadByTestTable_whenTest_thenComputesFunctionInFlink()
      throws IOException {
    var status = compileExtension.execute(PROJECT_DIR, List.of("test", "package-flink.json"));

    assertThat(status.isSuccess()).as(status.getMessages()).isTrue();
    var explain = Files.readString(compileExtension.getBuildDir().resolve("pipeline_explain.txt"));
    assertThat(explain)
        .containsPattern("=== _CheckedDecisions\\n[^=]*Stage: +flink\\n")
        .containsPattern("=== DecisionsTest\\n[^=]*Stage: +postgres\\n");
  }

  @Test
  void givenTestTableCallingProcessTableFunction_whenTest_thenFailsNamingTableAndFunction() {
    var status =
        compileExtension.execute(
            PROJECT_DIR, List.of("test", "package-process-table-function.json"));

    assertThat(status.isFailed()).as(status.getMessages()).isTrue();
    assertThat(status.getMessages())
        .contains(NO_STAGE)
        .contains("Stage [postgres] does not support capabilities: [EchoFunction (function)]");
  }
}
