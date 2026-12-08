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
package com.datasqrl.planner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datasqrl.config.PackageJson.CompilerConfig;
import com.datasqrl.config.WorkspacePaths;
import com.datasqrl.engine.stream.flink.FlinkStreamEngine;
import com.datasqrl.error.ErrorCollector;
import com.datasqrl.error.ErrorMessage;
import com.datasqrl.loaders.schema.SchemaLoader;
import com.datasqrl.planner.hint.HintsAndDoc;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.stream.StreamSupport;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The Kafka connectors are not on the classpath of this module: the tables of the connectors that
 * generate source watermarks are compiled by {@code DAGPlannerTest} (sourceWatermark.sqrl).
 */
class SourceWatermarkValidatorTest {

  @TempDir Path workspace;

  @Test
  void givenConnectorWithoutSourceWatermarks_whenDeclaresSourceWatermark_thenReportsConnector() {
    var errors =
        createTable(
            RuntimeExecutionMode.STREAMING,
            eventsTable("SOURCE_WATERMARK()", "'connector' = 'datagen'"));

    assertThat(errors)
        .containsExactly(
            "Table 'Events' declares its watermark as SOURCE_WATERMARK(), but the 'datagen'"
                + " connector does not generate source watermarks");
  }

  @Test
  void givenSourceWatermarkAsPartOfExpression_whenCreateTable_thenReportsExpression() {
    var errors =
        createTable(
            RuntimeExecutionMode.STREAMING,
            eventsTable("SOURCE_WATERMARK() - INTERVAL '1' SECOND", "'connector' = 'datagen'"));

    assertThat(errors)
        .containsExactly(
            "Table 'Events' uses SOURCE_WATERMARK() as a part of its watermark expression, but"
                + " the function must be the whole expression");
  }

  @Test
  void givenFormulaWatermark_whenCreateTable_thenReportsNoError() {
    var errors =
        createTable(
            RuntimeExecutionMode.STREAMING,
            eventsTable("event_time - INTERVAL '1' SECOND", "'connector' = 'datagen'"));

    assertThat(errors).isEmpty();
  }

  @Test
  void givenBatchMode_whenDeclaresSourceWatermark_thenReportsNoError() {
    // Flink does not assign watermarks in batch mode, so it never evaluates the function
    var errors =
        createTable(
            RuntimeExecutionMode.BATCH,
            eventsTable("SOURCE_WATERMARK()", "'connector' = 'datagen', 'number-of-rows' = '10'"));

    assertThat(errors).isEmpty();
  }

  private static String eventsTable(String watermark, String options) {
    return """
        CREATE TABLE Events (
          id BIGINT NOT NULL,
          event_time TIMESTAMP_LTZ(3) NOT NULL,
          WATERMARK FOR event_time AS %s
        ) WITH (%s)"""
        .formatted(watermark, options);
  }

  /** Creates the table and returns the errors that it reports. */
  private List<String> createTable(RuntimeExecutionMode mode, String createTableSql) {
    var errors = ErrorCollector.root();
    try (var translator = createTranslator(mode)) {
      translator.createTable(
          createTableSql, Optional.empty(), mock(SchemaLoader.class), HintsAndDoc.EMPTY, errors);
    }

    return StreamSupport.stream(errors.spliterator(), false)
        .filter(ErrorMessage::isFatal)
        .map(ErrorMessage::getMessage)
        .toList();
  }

  private Sqrl2FlinkSQLTranslator createTranslator(RuntimeExecutionMode mode) {
    var paths = new WorkspacePaths(workspace, workspace, workspace, workspace);
    var flinkConfig = new Configuration();
    flinkConfig.set(ExecutionOptions.RUNTIME_MODE, mode);
    var flink = mock(FlinkStreamEngine.class);
    when(flink.getExecutionMode()).thenReturn(mode);
    when(flink.getBaseConfiguration()).thenReturn(flinkConfig);
    when(flink.getStreamingSpecificConfig()).thenReturn(new Configuration());
    var config = mock(CompilerConfig.class);
    when(config.predicatePushdownRules()).thenReturn(PredicatePushdownRules.DEFAULT);

    return new Sqrl2FlinkSQLTranslator(paths, flink, config, ErrorCollector.root());
  }
}
