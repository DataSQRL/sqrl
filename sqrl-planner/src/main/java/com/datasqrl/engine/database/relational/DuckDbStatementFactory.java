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

import static com.datasqrl.config.SqrlConstants.FLINK_DEFAULT_DATABASE;
import static com.datasqrl.config.SqrlConstants.ICEBERG_CATALOG_DATABASE_KEY;
import static com.datasqrl.config.SqrlConstants.ICEBERG_WAREHOUSE_KEY;
import static com.datasqrl.function.CalciteFunctionUtil.lightweightOp;
import static com.google.common.base.Preconditions.checkArgument;

import com.datasqrl.calcite.Dialect;
import com.datasqrl.calcite.NamedColumnsProject;
import com.datasqrl.calcite.dialect.DuckDbSqlDialect;
import com.datasqrl.calcite.type.TypeFactory;
import com.datasqrl.config.PackageJson.EngineConfig;
import com.datasqrl.engine.database.relational.DuckDbMaterializedScanCtePlanner.MaterializedScanCte;
import com.datasqrl.engine.database.relational.JdbcEngineCreateTable.Role;
import com.datasqrl.engine.database.relational.ddl.GenericCreateTableDdlFactory;
import com.datasqrl.plan.index.IndexDefinition;
import com.datasqrl.planner.dag.plan.MaterializationStagePlan.Query;
import com.datasqrl.planner.hint.DataTypeHint;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelShuttleImpl;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalTableFunctionScan;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.sql.SqlDataTypeSpec;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;

public class DuckDbStatementFactory extends AbstractJdbcStatementFactory {

  public static final String SCAN_CTE_CARDINALITY_DIVISOR = "scan-cte-cardinality-divisor";

  private final DuckDbMaterializedScanCtePlanner materializedScanCtePlanner;

  /** The Iceberg catalog that the server attaches, if any. */
  private final Optional<DuckDbIcebergCatalog> attachedCatalog;

  public DuckDbStatementFactory(
      EngineConfig engineConfig, Optional<DuckDbIcebergCatalog> attachedCatalog) {
    super(
        Dialect.DUCKDB,
        new GenericCreateTableDdlFactory(
            DuckDbSqlDialect.DEFAULT)); // Iceberg creates the tables, DuckDB only queries

    var scanCteCardinalityDivisor =
        Integer.parseInt(engineConfig.getProperty(SCAN_CTE_CARDINALITY_DIVISOR));
    checkArgument(
        Double.isFinite(scanCteCardinalityDivisor) && scanCteCardinalityDivisor > 0,
        "'%s' must be a positive finite number",
        SCAN_CTE_CARDINALITY_DIVISOR);
    materializedScanCtePlanner = new DuckDbMaterializedScanCtePlanner(scanCteCardinalityDivisor);
    this.attachedCatalog = attachedCatalog;
  }

  @Override
  protected SqlDataTypeSpec getSqlType(RelDataType type, Optional<DataTypeHint> hint) {
    return (SqlDataTypeSpec) DuckDbSqlDialect.DEFAULT.getCastSpec(type);
  }

  /**
   * DuckDB reads an Iceberg table in one of two ways. A table of the attached catalog keeps its
   * table scan and is named {@code <alias>.<database>.<table>} by {@link #getTableNameMapping}.
   * Every other table scan is replaced at the RelNode level with an {@code iceberg_scan} call on
   * the table's directory. An external table is read only through the attached catalog, and its
   * columns are selected by name, see {@link NamedColumnsProject}.
   */
  @Override
  public QueryResult createQuery(
      Query query, boolean withView, Map<String, JdbcEngineCreateTable> tableIdMap) {

    // Collect tables before the scans are replaced with iceberg_scan calls
    var referencedTables =
        getReferencedTables(
            query.relNode(), tableIdMap, DuckDbStatementFactory::getReferencedTableName);
    var ctes = materializedScanCtePlanner.getMaterializedScanCtes(query.relNode(), tableIdMap);
    if (ctes.isEmpty()) {
      var replaced = query.relNode().accept(new IcebergTableScanRewriter(tableIdMap, Set.of()));
      return createQueryInternal(
          query.function().getSimpleName(),
          replaced,
          true,
          getTableNameMapping(tableIdMap),
          referencedTables,
          query.function());
    }

    var tableNameMapping = new HashMap<>(getTableNameMapping(tableIdMap));
    ctes.forEach(
        cte ->
            tableNameMapping.put(cte.tableId(), new SqlIdentifier(cte.name(), SqlParserPos.ZERO)));

    var materializedTableIds =
        ctes.stream().map(MaterializedScanCte::tableId).collect(Collectors.toSet());
    var queryRelNode =
        query.relNode().accept(new IcebergTableScanRewriter(tableIdMap, materializedTableIds));
    var querySql = toSql(queryRelNode, tableNameMapping);
    var cteSql =
        ctes.stream()
            .map(
                cte ->
                    "%s AS MATERIALIZED (%s)"
                        .formatted(
                            cte.name(),
                            toSql(
                                cte.source()
                                    .accept(new IcebergTableScanRewriter(tableIdMap, Set.of())),
                                getTableNameMapping(tableIdMap))))
            .collect(Collectors.joining(", "));

    return createQueryInternal(
        query.function().getSimpleName(),
        query.relNode().getRowType(),
        true,
        "WITH %s %s".formatted(cteSql, querySql),
        referencedTables,
        query.function());
  }

  /** Names the tables of the attached catalog by catalog, database and table. */
  @Override
  protected Map<String, SqlIdentifier> getTableNameMapping(
      Map<String, JdbcEngineCreateTable> tableIdMap) {
    return tableIdMap.entrySet().stream()
        .collect(
            Collectors.toMap(Map.Entry::getKey, entry -> getTableIdentifier(entry.getValue())));
  }

  /**
   * The name that the plan lists a table by among the tables that a view reads: the name of its
   * statement. An external table has no statement and can have the name of a table in another
   * database, so it is listed with its database.
   */
  private static String getReferencedTableName(JdbcEngineCreateTable table) {
    return table.role() == Role.SOURCE
        ? getDatabaseName(table) + "." + table.tableName()
        : table.tableName();
  }

  private static String getDatabaseName(JdbcEngineCreateTable table) {
    return table
        .table()
        .getConnectorOptions()
        .getOrDefault(ICEBERG_CATALOG_DATABASE_KEY, FLINK_DEFAULT_DATABASE);
  }

  private SqlIdentifier getTableIdentifier(JdbcEngineCreateTable table) {
    return getCatalog(table)
        .map(
            catalog ->
                new SqlIdentifier(
                    List.of(catalog.alias(), getDatabaseName(table), table.tableName()),
                    SqlParserPos.ZERO))
        .orElseGet(() -> new SqlIdentifier(table.tableName(), SqlParserPos.ZERO));
  }

  /**
   * Returns the catalog a table is read through, or empty when it is read by path. The server
   * attaches the catalog of the Iceberg connector only, so a table whose own options name another
   * catalog cannot be read.
   */
  private Optional<DuckDbIcebergCatalog> getCatalog(JdbcEngineCreateTable table) {
    var tableCatalog = DuckDbIcebergCatalog.of(table.table().getConnectorOptions());
    checkArgument(
        tableCatalog.isEmpty() || tableCatalog.equals(attachedCatalog),
        """
        Table '%s' is in another Iceberg catalog than the '%s' connector configures%s. The DuckDB\
         engine attaches the catalog of the connector only.""",
        table.tableName(),
        IcebergEngineFactory.ENGINE_NAME,
        table.role() == Role.MUTATION
            ? ": the '%s' connector or the table's WITH options set another catalog"
                .formatted(IcebergEngineFactory.MUTATION_CONNECTOR_NAME)
            : "");

    return tableCatalog;
  }

  private String toSql(RelNode relNode, Map<String, SqlIdentifier> tableNameMapping) {
    var rewrittenRelNode = dialectCallConverter.convert(relNode);
    return sqlConverters.convert(sqlConverters.convert(rewrittenRelNode, tableNameMapping));
  }

  @Override
  public JdbcStatement addIndex(IndexDefinition indexDefinition) {
    throw new UnsupportedOperationException("DuckDB does not support indexes");
  }

  private class IcebergTableScanRewriter extends RelShuttleImpl {

    private final Map<String, JdbcEngineCreateTable> tableIdMap;
    private final Set<String> materializedTableIds;
    private final RexShuttle subQueryRexShuttle =
        new RexShuttle() {
          @Override
          public RexNode visitSubQuery(RexSubQuery subQuery) {
            var rewritten = subQuery.rel.accept(IcebergTableScanRewriter.this);
            return subQuery.clone(rewritten);
          }
        };

    IcebergTableScanRewriter(
        Map<String, JdbcEngineCreateTable> tableIdMap, Set<String> materializedTableIds) {
      this.tableIdMap = tableIdMap;
      this.materializedTableIds = materializedTableIds;
    }

    @Override
    public RelNode visit(TableScan scan) {
      var tableId = DuckDbMaterializedScanCtePlanner.getTableId(scan);
      if (materializedTableIds.contains(tableId)) {
        return scan;
      }
      var createTable = tableIdMap.get(tableId);
      var stored = readStoredTable(scan, createTable);

      // The pipeline does not create an external table, so its stored columns can differ in
      // order and number from the columns that the script declares
      return createTable.role() == Role.SOURCE ? NamedColumnsProject.of(stored) : stored;
    }

    private RelNode readStoredTable(TableScan scan, JdbcEngineCreateTable createTable) {
      if (getCatalog(createTable).isPresent()) {
        // Read through the attached catalog, under the name getTableNameMapping gives it
        return scan;
      }
      var connector = createTable.table().getConnectorOptions();

      var warehouse = connector.get(ICEBERG_WAREHOUSE_KEY);
      var databaseName = getDatabaseName(createTable);
      var rexBuilder = new RexBuilder(new TypeFactory());
      if (warehouse.startsWith("file://")) {
        warehouse = warehouse.substring(7);
      }

      var allowMovedPaths =
          rexBuilder.makeCall(
              SqlStdOperatorTable.EQUALS,
              rexBuilder.makeFlag(Params.ALLOW_MOVED_PATHS),
              rexBuilder.makeLiteral(true));
      var rexNode =
          rexBuilder.makeCall(
              lightweightOp("iceberg_scan"),
              rexBuilder.makeLiteral(
                  warehouse + "/" + databaseName + "/" + createTable.tableName()),
              allowMovedPaths);

      return new LogicalTableFunctionScan(
          scan.getCluster(),
          scan.getTraitSet(),
          List.of(),
          rexNode,
          Object.class,
          scan.getRowType(),
          Set.of());
    }

    @Override
    public RelNode visit(LogicalFilter filter) {
      var visited = (LogicalFilter) super.visit(filter);
      return visited.accept(subQueryRexShuttle);
    }

    @Override
    public RelNode visit(LogicalProject project) {
      var visited = (LogicalProject) super.visit(project);
      return visited.accept(subQueryRexShuttle);
    }

    enum Params {
      ALLOW_MOVED_PATHS
    }
  }
}
