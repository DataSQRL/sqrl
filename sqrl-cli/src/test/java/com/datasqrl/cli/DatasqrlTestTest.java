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
package com.datasqrl.cli;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Answers.RETURNS_DEEP_STUBS;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datasqrl.cli.output.NoOutputFormatter;
import com.datasqrl.cli.output.TestOutputManager;
import com.datasqrl.compile.TestPlan;
import com.datasqrl.config.PackageJson;
import com.datasqrl.config.ProjectPaths;
import com.datasqrl.deployment.model.JdbcStatementModel;
import com.datasqrl.engine.database.relational.GenericJdbcStatement;
import com.datasqrl.util.SqrlObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DatasqrlTestTest {

  @TempDir private Path tempDir;

  @Test
  void requiresSnapshotValidation_whenSnapshotsWereCreatedAndAllOtherSnapshotsMatch_returnsTrue() {
    assertThat(
            DatasqrlTest.requiresSnapshotValidation(
                List.of(
                    new TestResult.SnapshotOk("existing"), new TestResult.SnapshotCreate("new"))))
        .isTrue();
  }

  @Test
  void requiresSnapshotValidation_whenNoSnapshotWasCreated_returnsFalse() {
    assertThat(
            DatasqrlTest.requiresSnapshotValidation(
                List.of(
                    new TestResult.SnapshotOk("existing"),
                    new TestResult.SnapshotMismatch("changed", "old", "new"))))
        .isFalse();
  }

  @Test
  void requiresSnapshotValidation_whenExistingSnapshotMismatches_returnsFalse() {
    assertThat(
            DatasqrlTest.requiresSnapshotValidation(
                List.of(
                    new TestResult.SnapshotCreate("new"),
                    new TestResult.SnapshotMismatch("changed", "old", "new"))))
        .isFalse();
  }

  @Test
  void run_whenPipelineFailsToStart_recordsFailureWithNonZeroExit() throws Exception {
    var planDir = tempDir.resolve("plan");
    Files.createDirectories(planDir);
    // The compiled plan references an environment variable that is not provided. The runner throws
    // a clear IllegalStateException, which must be reported as a test failure rather than
    // swallowed.
    Files.writeString(
        planDir.resolve("flink-sql.sql"),
        "CREATE TABLE t (id INT) WITH ('connector' = 'datagen', 'id' = '${NON_EXISTING_ENV_VAR}');\n");

    var sqrlConfig = mock(PackageJson.class, RETURNS_DEEP_STUBS);
    when(sqrlConfig.getCompilerConfig().compileFlinkPlan()).thenReturn(false);
    when(sqrlConfig.getTestConfig().getSnapshotDir(any())).thenReturn(tempDir.resolve("snapshots"));
    when(sqrlConfig.getTestConfig().getTestDir(any())).thenReturn(Optional.empty());
    when(sqrlConfig.getTestConfig().getDelaySec()).thenReturn(5);
    when(sqrlConfig.getTestConfig().getMutationDelaySec()).thenReturn(0);
    when(sqrlConfig.getTestConfig().getRequiredCheckpoints()).thenReturn(0);

    var underTest =
        new DatasqrlTest(
            new ProjectPaths(tempDir, tempDir),
            planDir,
            sqrlConfig,
            new Configuration(),
            Map.of(),
            new TestOutputManager(tempDir),
            new NoOutputFormatter());

    var exitCode = underTest.run();
    assertThat(exitCode).isNotZero();
  }

  @Test
  void givenServerModel_whenReadingPostgresQueries_thenReturnsEachPostgresSqlOnceWithItsField()
      throws Exception {
    var ordersQuery =
        """
        {
          "type": "args", "parentType": "Query", "fieldName": "Orders",
          "exec": {
            "arguments": [],
            "query": {
              "type": "SqlQuery", "sql": "SELECT * FROM \\"Orders\\" WHERE \\"id\\" = $1",
              "parameters": [
                {"type": "arg", "path": "id", "sqlType": "BIGINT"},
                {"type": "source", "key": "time", "sqlType": "TIMESTAMP"},
                {"type": "arg", "path": "tags", "sqlType": "ARRAY"},
                {"type": "computed", "functionId": "embed"}
              ],
              "pagination": "OFFSET_PAGE_INFO", "cacheDurationMs": 0,
              "database": "POSTGRES", "countSql": "SELECT COUNT(*) FROM \\"Orders\\""
            }
          }
        }
        """;
    var icebergQuery =
        """
        {
          "type": "args", "parentType": "Query", "fieldName": "History",
          "exec": {
            "arguments": [],
            "query": {
              "type": "SqlQuery", "sql": "SELECT * FROM \\"History\\"",
              "parameters": [], "pagination": "NONE", "cacheDurationMs": 0, "database": "DUCKDB"
            }
          }
        }
        """;
    var model =
        """
        {"queries": [%s, %s], "mutations": [], "subscriptions": [], "operations": [],
         "schema": {"type": "string", "schema": "type Query { a: Int }"}}
        """
            .formatted(ordersQuery, icebergQuery);
    Files.writeString(
        tempDir.resolve("vertx.json"),
        """
        {"models": {"v1": %s, "v2": %s}}
        """
            .formatted(model, model));

    var queries = DatasqrlTest.readPostgresQueries(tempDir, Map.of());

    var orders =
        new DatasqrlTest.PostgresQuery(
            "Query.Orders", List.of("int8", "timestamptz", "unknown", "unknown"));
    assertThat(queries)
        .containsExactly(
            Map.entry("SELECT * FROM \"Orders\" WHERE \"id\" = $1", orders),
            Map.entry("SELECT COUNT(*) FROM \"Orders\"", orders));
  }

  @Test
  void givenNoServerModel_whenReadingPostgresQueries_thenReturnsNone() {
    assertThat(DatasqrlTest.readPostgresQueries(tempDir, Map.of())).isEmpty();
  }

  @Test
  void givenParameterTypes_whenBuildingPrepareStatement_thenDeclaresThemInOrder() {
    var query = new DatasqrlTest.PostgresQuery("Query.Orders", List.of("int4", "unknown"));

    assertThat(DatasqrlTest.prepareStatement("SELECT $1, $2", query))
        .isEqualTo("PREPARE sqrl_test_query (int4, unknown) AS SELECT $1, $2");
  }

  @Test
  void givenNoParameters_whenBuildingPrepareStatement_thenDeclaresNoTypes() {
    var query = new DatasqrlTest.PostgresQuery("Query.Orders", List.of());

    assertThat(DatasqrlTest.prepareStatement("SELECT 1", query))
        .isEqualTo("PREPARE sqrl_test_query AS SELECT 1");
  }

  @Test
  void givenTestPlanWithJdbcViews_whenDeserialized_thenUsesGenericJdbcStatements()
      throws Exception {
    var json =
        """
        {
          "jdbcViews": [{
            "name": "orders_view",
            "type": "VIEW",
            "sql": "CREATE VIEW orders_view AS SELECT 1"
          }],
          "queries": [],
          "mutations": [],
          "subscriptions": []
        }
        """;

    var plan = SqrlObjectMapper.INSTANCE.readValue(json, TestPlan.class);

    assertThat(plan.getJdbcViews()).hasSize(1);
    assertThat(plan.getJdbcViews().get(0)).isInstanceOf(GenericJdbcStatement.class);
    assertThat(plan.getJdbcViews().get(0).getType()).isEqualTo(JdbcStatementModel.Type.VIEW);
  }
}
