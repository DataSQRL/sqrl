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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datasqrl.config.PackageJson.CompilerConfig;
import com.datasqrl.engine.stream.flink.FlinkCalciteParser;
import com.datasqrl.engine.stream.flink.sql.RelToFlinkSql;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import lombok.SneakyThrows;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.sql.parser.dml.SqlInsertConflictBehavior;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.bridge.java.internal.StreamTableEnvironmentImpl;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.api.config.ExecutionConfigOptions.UpsertMaterialize;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalSink;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Exercises conflict-clause resolution against the real Flink planner: a query whose upsert key is
 * not contained in the sink primary key must receive {@code ON CONFLICT DO DEDUPLICATE}, a sink
 * that takes no clause must not, and the clauses must be resolved by the single compilation pass.
 */
class FlinkInsertConflictPlannerTest {

  private static final ObjectIdentifier MISMATCH_SINK =
      ObjectIdentifier.of("default_catalog", "default_database", "snk_cnt_pk");
  private static final ObjectIdentifier MATCHING_SINK =
      ObjectIdentifier.of("default_catalog", "default_database", "snk_name_pk");
  // A print sink takes the changelog mode of its input, as the Iceberg sink does
  private static final ObjectIdentifier MISMATCH_PRINT_SINK =
      ObjectIdentifier.of("default_catalog", "default_database", "snk_print_cnt_pk");

  private StreamTableEnvironmentImpl tEnv;
  private FlinkPhysicalPlan.Builder planBuilder;
  private FlinkInsertConflictPlanner conflictPlanner;

  @BeforeEach
  void setUp() {
    var sEnv = StreamExecutionEnvironment.getExecutionEnvironment();
    tEnv =
        (StreamTableEnvironmentImpl)
            StreamTableEnvironment.create(
                sEnv, EnvironmentSettings.newInstance().inStreamingMode().build());
    planBuilder = new FlinkPhysicalPlan.Builder(new Configuration());
    conflictPlanner = new FlinkInsertConflictPlanner(tEnv, planBuilder);
    var compilerConfig = mock(CompilerConfig.class);
    when(compilerConfig.predicatePushdownRules()).thenReturn(PredicatePushdownRules.DEFAULT);
    tEnv.getConfig()
        .setPlannerConfig(
            new FlinkPlannerConfigBuilder(
                    compilerConfig, null, new Configuration(), conflictPlanner.getConflictProgram())
                .build());

    tEnv.executeSql(
        """
        CREATE TABLE src (
          name STRING NOT NULL,
          ts TIMESTAMP(3),
          WATERMARK FOR ts AS ts - INTERVAL '1' SECOND
        ) WITH ('connector' = 'datagen')""");
    tEnv.executeSql(
        "CREATE TABLE src_no_watermark (name STRING NOT NULL) WITH ('connector' = 'datagen')");
    createJdbcSink("snk_cnt_pk", "PRIMARY KEY (cnt) NOT ENFORCED");
    createJdbcSink("snk_name_pk", "PRIMARY KEY (name) NOT ENFORCED");
    tEnv.executeSql(
        """
        CREATE TABLE snk_print_cnt_pk (
          name STRING NOT NULL,
          cnt BIGINT NOT NULL,
          PRIMARY KEY (cnt) NOT ENFORCED
        ) WITH ('connector' = 'print')""");
  }

  @Test
  void givenUpdatingQueryWithUpsertKeyNotInSinkPrimaryKey_whenCompile_thenDeduplicates() {
    // Upsert key [name] is not contained in the sink primary key [cnt]
    addInsert(aggregateQuery("src"), MISMATCH_SINK);

    var compiledPlan = conflictPlanner.compilePlan();

    assertThat(insertSql(0)).contains("ON CONFLICT DO DEDUPLICATE");
    assertThat(compiledPlan.asJsonString()).contains("\"conflictStrategy\"");
    assertThat(sinkRequiresUpsertMaterialize(compiledPlan.asJsonString())).isTrue();
  }

  @Test
  void givenUpsertKeyMismatchWithRetracts_whenResolve_thenAddsDeduplicateClause() {
    var sink = mock(StreamPhysicalSink.class);
    var tableSink = mock(DynamicTableSink.class);
    when(sink.tableSink()).thenReturn(tableSink);
    when(sink.primaryKeysContainsUpsertKey()).thenReturn(false);
    when(tableSink.getChangelogMode(any(ChangelogMode.class)))
        .thenReturn(ChangelogMode.newBuilder().addContainedKind(RowKind.UPDATE_BEFORE).build());

    assertThat(FlinkInsertConflictProgram.resolveConflictBehavior(sink))
        .contains(SqlInsertConflictBehavior.DEDUPLICATE);
  }

  @Test
  void givenUpsertKeyMismatchWithAppendOnlySink_whenResolve_thenOmitsConflictClause() {
    var sink = mock(StreamPhysicalSink.class);
    var tableSink = mock(DynamicTableSink.class);
    when(sink.tableSink()).thenReturn(tableSink);
    when(sink.primaryKeysContainsUpsertKey()).thenReturn(false);
    when(tableSink.getChangelogMode(any(ChangelogMode.class)))
        .thenReturn(ChangelogMode.insertOnly());

    assertThat(FlinkInsertConflictProgram.resolveConflictBehavior(sink)).isEmpty();
  }

  @Test
  void givenInsertOnlyQueryWithUpsertKeyInPrimaryKey_whenCompile_thenOmitsConflictClause() {
    // Keep-first rowtime deduplication stays insert-only and derives upsert key [name].
    var dedupQuery =
        """
        SELECT name, CAST(1 AS BIGINT) AS cnt FROM (
          SELECT name, ROW_NUMBER() OVER (PARTITION BY name ORDER BY ts ASC) AS rn FROM src
        ) WHERE rn = 1""";
    addInsert(dedupQuery, MATCHING_SINK);

    assertThat(conflictPlanner.compilePlan()).isNotNull();
    assertThat(insertSql(0)).doesNotContain("ON CONFLICT");
  }

  @Test
  void givenUpdatingQueryWithUpsertKeyInSinkPrimaryKey_whenCompile_thenDeduplicates() {
    addInsert(aggregateQuery("src"), MATCHING_SINK);

    var compiledPlan = conflictPlanner.compilePlan();

    assertThat(insertSql(0)).contains("ON CONFLICT DO DEDUPLICATE");
    assertThat(sinkRequiresUpsertMaterialize(compiledPlan.asJsonString())).isFalse();
  }

  @Test
  void givenInsertOnlyQueryWithoutUpsertKey_whenCompile_thenDeduplicatesWithoutMaterializer() {
    addInsert(appendQuery("src"), MISMATCH_SINK);

    var compiledPlan = conflictPlanner.compilePlan();

    assertThat(insertSql(0)).contains("ON CONFLICT DO DEDUPLICATE");
    assertThat(sinkRequiresUpsertMaterialize(compiledPlan.asJsonString())).isFalse();
  }

  @ParameterizedTest
  @EnumSource(UpsertMaterialize.class)
  void givenSourceWithoutWatermark_whenCompile_thenDeduplicates(UpsertMaterialize mode) {
    // DO NOTHING and DO ERROR need a watermark on every source table, DO DEDUPLICATE does not
    tEnv.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_SINK_UPSERT_MATERIALIZE, mode);
    addInsert(appendQuery("src_no_watermark"), MISMATCH_SINK);
    addInsert(aggregateQuery("src_no_watermark"), MISMATCH_PRINT_SINK);

    assertThat(conflictPlanner.compilePlan()).isNotNull();
    assertThat(insertSql(0)).contains("ON CONFLICT DO DEDUPLICATE");
    assertThat(insertSql(1)).contains("ON CONFLICT DO DEDUPLICATE");
  }

  @Test
  void givenInsertOnlyQueryIntoSinkWithInputChangelogMode_whenCompile_thenOmitsConflictClause() {
    // The sink is append-only for an insert-only query, and Flink rejects a clause on such a sink
    addInsert(appendQuery("src"), MISMATCH_PRINT_SINK);

    assertThat(conflictPlanner.compilePlan()).isNotNull();
    assertThat(insertSql(0)).doesNotContain("ON CONFLICT");
  }

  @Test
  void givenUpsertSink_whenResolveWithoutCompiling_thenDeduplicates() {
    addInsert(appendQuery("src"), MISMATCH_SINK);

    conflictPlanner.resolve();

    assertThat(insertSql(0)).contains("ON CONFLICT DO DEDUPLICATE");
  }

  @Test
  void givenSinkWithoutUpsertSupport_whenResolveWithoutCompiling_thenOmitsConflictClause() {
    conflictPlanner.addInsert(
        FlinkCalciteParser.parseSql(appendQuery("src"), tEnv), MISMATCH_SINK, false);

    conflictPlanner.resolve();

    assertThat(conflictPlanner.hasPendingInserts()).isFalse();
    assertThat(insertSql(0)).doesNotContain("ON CONFLICT");
  }

  private void createJdbcSink(String name, String primaryKey) {
    tEnv.executeSql(
        """
        CREATE TABLE %s (
          name STRING NOT NULL,
          cnt BIGINT NOT NULL,
          %s
        ) WITH (
          'connector' = 'jdbc',
          'url' = 'jdbc:postgresql://localhost:5432/unused',
          'table-name' = '%s'
        )"""
            .formatted(name, primaryKey, name));
  }

  private static String aggregateQuery(String source) {
    return "SELECT name, COUNT(*) AS cnt FROM %s GROUP BY name".formatted(source);
  }

  private static String appendQuery(String source) {
    return "SELECT name, CAST(1 AS BIGINT) AS cnt FROM %s".formatted(source);
  }

  @SneakyThrows
  private static boolean sinkRequiresUpsertMaterialize(String compiledPlanJson) {
    var sinks = new ArrayList<JsonNode>();
    for (var node : new ObjectMapper().readTree(compiledPlanJson).path("nodes")) {
      if (node.path("type").asText().startsWith("stream-exec-sink")) {
        sinks.add(node);
      }
    }
    assertThat(sinks).hasSize(1);
    return sinks.get(0).path("requireUpsertMaterialize").asBoolean();
  }

  private void addInsert(String selectSql, ObjectIdentifier sinkTableId) {
    conflictPlanner.addInsert(FlinkCalciteParser.parseSql(selectSql, tEnv), sinkTableId, true);
  }

  private String insertSql(int insertIdx) {
    return RelToFlinkSql.convertToString(planBuilder.getStatementSets().get(0).get(insertIdx));
  }
}
