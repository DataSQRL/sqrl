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
package com.datasqrl.engine.database.relational;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datasqrl.config.ConnectorFactoryFactoryImpl;
import com.datasqrl.engine.database.relational.JdbcEngineCreateTable.Role;
import com.datasqrl.engine.database.relational.JdbcStatementFactory.QueryResult;
import com.datasqrl.error.ErrorCollector;
import com.datasqrl.plan.table.TableStatistic;
import com.datasqrl.planner.analyzer.TableAnalysis;
import com.datasqrl.planner.dag.plan.MaterializationStagePlan.Query;
import com.datasqrl.planner.tables.FlinkTableBuilder;
import com.datasqrl.planner.tables.SqrlTableFunction;
import com.datasqrl.util.ConfigLoaderUtils;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import lombok.SneakyThrows;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.plan.Contexts;
import org.apache.calcite.plan.RelOptAbstractTable;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.RelBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** How the DuckDB engine reads an Iceberg table, depending on the catalog of the connector. */
class DuckDbStatementFactoryTest {

  private static final String TABLE_ID = "Orders_1";

  private static final Map<String, String> HADOOP_CONNECTOR =
      Map.of("warehouse", "/tmp/duckdb", "catalog-type", "hadoop");
  private static final Map<String, String> GLUE_CONNECTOR =
      Map.of(
          "warehouse", "s3://bucket/warehouse",
          "catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog",
          "catalog-name", "lake",
          "catalog-database", "sales");
  private static final Map<String, String> REST_CONNECTOR =
      Map.of(
          "warehouse", "s3://warehouse/wh",
          "catalog-type", "rest",
          "uri", "http://rest:8181",
          "catalog-database", "sales");
  private static final Map<String, String> HIVE_CONNECTOR =
      Map.of(
          "warehouse", "s3://bucket/warehouse",
          "catalog-type", "hive",
          "uri", "thrift://metastore:9083",
          "catalog-database", "sales");

  @TempDir private Path tempDir;

  @Test
  void givenHadoopCatalog_whenCreateQuery_thenScansTableDirectory() {
    var sql = createQuerySql(HADOOP_CONNECTOR, HADOOP_CONNECTOR, scan(relBuilder()));

    assertThat(sql)
        .isEqualTo(
            "SELECT *\nFROM \"iceberg_scan\"('/tmp/duckdb/default_database/orders',"
                + " ALLOW_MOVED_PATHS = TRUE)");
  }

  @Test
  void givenGlueCatalog_whenCreateQuery_thenReadsThroughAttachedCatalog() {
    var sql = createQuerySql(GLUE_CONNECTOR, GLUE_CONNECTOR, scan(relBuilder()));

    assertThat(sql).isEqualTo("SELECT *\nFROM \"lake\".\"sales\".\"orders\"");
  }

  @Test
  void givenRestCatalog_whenCreateQuery_thenReadsThroughAttachedCatalog() {
    var sql = createQuerySql(REST_CONNECTOR, REST_CONNECTOR, scan(relBuilder()));

    assertThat(sql).isEqualTo("SELECT *\nFROM \"default_catalog\".\"sales\".\"orders\"");
  }

  @Test
  void givenCatalogDuckDbCannotAttach_whenCreateQuery_thenScansTableDirectory() {
    var sql = createQuerySql(HIVE_CONNECTOR, HIVE_CONNECTOR, scan(relBuilder()));

    assertThat(sql)
        .isEqualTo(
            "SELECT *\nFROM \"iceberg_scan\"('s3://bucket/warehouse/sales/orders',"
                + " ALLOW_MOVED_PATHS = TRUE)");
  }

  @Test
  void givenGlueCatalogAndRepeatedScan_whenCreateQuery_thenMaterializedCteReadsTheCatalog() {
    var builder = relBuilder();
    var selfJoin =
        builder
            .push(scan(builder))
            .push(scan(builder))
            .join(
                JoinRelType.INNER,
                builder.equals(builder.field(2, 0, "id"), builder.field(2, 1, "id")))
            .build();

    var sql = createQuerySql(GLUE_CONNECTOR, GLUE_CONNECTOR, selfJoin);

    assertThat(sql)
        .startsWith(
            "WITH __sqrl_iceberg_scan_0 AS MATERIALIZED (SELECT *\n"
                + "FROM \"lake\".\"sales\".\"orders\") ")
        .doesNotContain("iceberg_scan\"(")
        .containsOnlyOnce("\"lake\".\"sales\".\"orders\"");
  }

  @Test
  void givenTableInAnotherCatalogThanTheConnector_whenCreateQuery_thenRejected() {
    assertThatThrownBy(() -> createQuerySql(HADOOP_CONNECTOR, GLUE_CONNECTOR, scan(relBuilder())))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Table 'orders' is in another Iceberg catalog");
  }

  @Test
  void givenMutationTableInAnotherCatalogThanTheConnector_whenCreateQuery_thenRejectedNamingBoth() {
    assertThatThrownBy(
            () ->
                createQuerySql(HADOOP_CONNECTOR, GLUE_CONNECTOR, Role.MUTATION, scan(relBuilder())))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(
            "Table 'orders' is in another Iceberg catalog than the 'iceberg' connector configures:"
                + " the 'iceberg-mutation' connector or the table's WITH options set another"
                + " catalog");
  }

  @Test
  void givenGlueConnectorAndTableOnHadoopCatalog_whenCreateQuery_thenScansTableDirectory() {
    var sql = createQuerySql(GLUE_CONNECTOR, HADOOP_CONNECTOR, scan(relBuilder()));

    assertThat(sql).contains("\"iceberg_scan\"('/tmp/duckdb/default_database/orders'");
  }

  @Test
  void givenExternalTableInAnotherDatabase_whenCreateQuery_thenScansItsOwnDirectory() {
    var externalTable =
        Map.of("warehouse", "s3://bucket/raw", "catalog-type", "hadoop", "catalog-database", "crm");

    var sql = createQuerySql(HADOOP_CONNECTOR, externalTable, Role.SOURCE, scan(relBuilder()));

    assertThat(sql)
        .isEqualTo(
            "SELECT \"id\"\nFROM \"iceberg_scan\"('s3://bucket/raw/crm/orders',"
                + " ALLOW_MOVED_PATHS = TRUE)");
  }

  @Test
  void givenExternalTableInTheAttachedCatalog_whenCreateQuery_thenReadsItInItsDatabase() {
    var externalTable = new HashMap<>(GLUE_CONNECTOR);
    externalTable.put("catalog-database", "crm");

    var sql = createQuerySql(GLUE_CONNECTOR, externalTable, Role.SOURCE, scan(relBuilder()));

    assertThat(sql).isEqualTo("SELECT \"id\"\nFROM \"lake\".\"crm\".\"orders\"");
  }

  /** The stored table can have other columns between or after the declared ones. */
  @Test
  void givenExternalTableUnderFilter_whenCreateQuery_thenSelectsItsColumnsByName() {
    var externalTable =
        Map.of("warehouse", "s3://bucket/raw", "catalog-type", "hadoop", "catalog-database", "crm");
    var builder = relBuilder();
    var filtered =
        builder
            .push(scan(builder))
            .filter(builder.equals(builder.field("id"), builder.literal(1)))
            .build();

    var sql = createQuerySql(HADOOP_CONNECTOR, externalTable, Role.SOURCE, filtered);

    assertThat(sql)
        .isEqualTo(
            "SELECT *\nFROM (SELECT \"id\"\n"
                + "  FROM \"iceberg_scan\"('s3://bucket/raw/crm/orders', ALLOW_MOVED_PATHS = TRUE))"
                + " AS \"t0\"\nWHERE \"id\" = 1");
  }

  @Test
  void givenExternalTableAndRepeatedScan_whenCreateQuery_thenCteSelectsItsColumnsByName() {
    var externalTable = new HashMap<>(GLUE_CONNECTOR);
    externalTable.put("catalog-database", "crm");
    var builder = relBuilder();
    var selfJoin =
        builder
            .push(scan(builder))
            .push(scan(builder))
            .join(
                JoinRelType.INNER,
                builder.equals(builder.field(2, 0, "id"), builder.field(2, 1, "id")))
            .build();

    var sql = createQuerySql(GLUE_CONNECTOR, externalTable, Role.SOURCE, selfJoin);

    assertThat(sql)
        .startsWith(
            "WITH __sqrl_iceberg_scan_0 AS MATERIALIZED (SELECT \"id\"\n"
                + "FROM \"lake\".\"crm\".\"orders\") ")
        .containsOnlyOnce("\"lake\".\"crm\".\"orders\"");
  }

  @Test
  void givenExternalTable_whenCreateQuery_thenViewReferencesItWithItsDatabase() {
    var externalTable =
        Map.of("warehouse", "/tmp/duckdb", "catalog-type", "hadoop", "catalog-database", "crm");

    var view = createQuery(HADOOP_CONNECTOR, externalTable, Role.SOURCE, scan(relBuilder())).view();

    assertThat(view.getReferencedTables()).containsExactly("crm.orders");
  }

  @Test
  void givenTableOfThePipeline_whenCreateQuery_thenViewReferencesItsStatement() {
    for (var role : List.of(Role.MATERIALIZATION, Role.MUTATION)) {
      var view = createQuery(HADOOP_CONNECTOR, HADOOP_CONNECTOR, role, scan(relBuilder())).view();

      assertThat(view.getReferencedTables()).containsExactly("orders");
    }
  }

  /** Compiles a query on a table with the given options in a project with the given connector. */
  private String createQuerySql(
      Map<String, String> icebergConnector, Map<String, String> tableOptions, RelNode relNode) {
    return createQuerySql(icebergConnector, tableOptions, Role.MATERIALIZATION, relNode);
  }

  private String createQuerySql(
      Map<String, String> icebergConnector,
      Map<String, String> tableOptions,
      Role role,
      RelNode relNode) {
    return createQuery(icebergConnector, tableOptions, role, relNode)
        .execQueryBuilder()
        .build()
        .getSql();
  }

  private QueryResult createQuery(
      Map<String, String> icebergConnector,
      Map<String, String> tableOptions,
      Role role,
      RelNode relNode) {
    var table =
        new JdbcEngineCreateTable(
            "orders",
            "Orders",
            role,
            new FlinkTableBuilder().setName("orders").setConnectorOptions(tableOptions),
            null,
            TableAnalysis.buildPlaceholder()
                .tableStatistic(TableStatistic.fromEstimate(1_000))
                .build());
    var function = mock(SqrlTableFunction.class, RETURNS_DEEP_STUBS);
    when(function.getSimpleName()).thenReturn("Orders");

    return createFactory(icebergConnector)
        .createQuery(
            new Query(function, relNode, ErrorCollector.root()), false, Map.of(TABLE_ID, table));
  }

  /** Loads a package with the duckdb engine and the iceberg connector as the compiler does. */
  @SneakyThrows
  private DuckDbStatementFactory createFactory(Map<String, String> icebergConnector) {
    var duckDbConfig = new LinkedHashMap<String, Object>();
    duckDbConfig.put("url", "jdbc:duckdb:");
    duckDbConfig.put("scan-cte-cardinality-divisor", 1);
    var packageFile = tempDir.resolve("package.json");
    Files.writeString(
        packageFile,
        new ObjectMapper()
            .writeValueAsString(
                Map.of(
                    "version",
                    "1",
                    "engines",
                    Map.of("duckdb", duckDbConfig),
                    "connectors",
                    Map.of("iceberg", icebergConnector))));

    var errors = ErrorCollector.root();
    var packageJson = ConfigLoaderUtils.loadUnresolvedConfig(errors, List.of(packageFile));

    return (DuckDbStatementFactory)
        new DuckDBEngine(packageJson, new ConnectorFactoryFactoryImpl(packageJson), errors)
            .getStatementFactory();
  }

  private static RelBuilder relBuilder() {
    var cluster =
        RelOptCluster.create(new VolcanoPlanner(), new RexBuilder(new JavaTypeFactoryImpl()));
    return RelBuilder.proto(Contexts.empty()).create(cluster, null);
  }

  private static RelNode scan(RelBuilder builder) {
    var cluster = builder.getCluster();
    var rowType = cluster.getTypeFactory().builder().add("id", SqlTypeName.BIGINT).build();
    var table = new RelOptAbstractTable(null, TABLE_ID, rowType) {};
    return LogicalTableScan.create(cluster, table, List.of());
  }
}
