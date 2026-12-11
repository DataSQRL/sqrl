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

import static com.datasqrl.engine.EngineFeature.STANDARD_TABLE_FORMAT;

import com.datasqrl.config.ConnectorFactoryFactory;
import com.datasqrl.config.EngineType;
import com.datasqrl.config.PackageJson.EngineConfig;
import com.datasqrl.engine.EngineFeature;
import com.datasqrl.engine.EnginePhysicalPlan;
import com.datasqrl.engine.database.AnalyticDatabaseEngine;
import com.datasqrl.engine.database.CombinedEnginePlan;
import com.datasqrl.engine.database.DatabaseEngine;
import com.datasqrl.engine.database.EngineCreateTable;
import com.datasqrl.engine.database.QueryEngine;
import com.datasqrl.engine.export.ExportEngine;
import com.datasqrl.engine.log.MutationEngine;
import com.datasqrl.engine.pipeline.ExecutionStage;
import com.datasqrl.io.tables.TableType;
import com.datasqrl.planner.analyzer.TableAnalysis;
import com.datasqrl.planner.dag.plan.MaterializationStagePlan;
import com.datasqrl.planner.hint.PlannerHints;
import com.datasqrl.planner.tables.FlinkTableBuilder;
import com.datasqrl.server.jdbc.DatabaseType;
import com.google.common.base.Preconditions;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import lombok.NonNull;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.SqlOperator;
import org.apache.flink.table.catalog.ObjectIdentifier;

/**
 * Abstract implementation of a relational table format database engine. A table format database
 * only persists data and does not provide an integrated query engine like implementations of {@link
 * AbstractJDBCDatabaseEngine} do.
 *
 * <p>Hence, a compatible {@link QueryEngine} must be registered with implementations of this class
 * for query execution.
 *
 * <p>The {@link com.datasqrl.engine.EnginePhysicalPlan} produced by a table format database has two
 * components: 1) The DDL statement for the Iceberg table that is created and the corresponding
 * catalog registration. 2) An {@link com.datasqrl.engine.EnginePhysicalPlan} for each registered
 * {@link QueryEngine} which contains a) the DDL for importing the Iceberg table from the catalog
 * and b) the queries translated to that engine.
 */
public abstract class AbstractJDBCTableFormatEngine extends AbstractJDBCEngine
    implements DatabaseEngine, AnalyticDatabaseEngine, ExportEngine, MutationEngine {

  final ConnectorFactoryFactory connectorFactory;
  final Map<String, QueryEngine> queryEngines = new LinkedHashMap<>();

  public AbstractJDBCTableFormatEngine(
      String name, @NonNull EngineConfig engineConfig, ConnectorFactoryFactory connectorFactory) {
    super(name, EngineType.DATABASE, STANDARD_TABLE_FORMAT, engineConfig, connectorFactory);
    this.connectorFactory = connectorFactory;
  }

  @Override
  public void addQueryEngine(QueryEngine queryEngine) {
    if (!supportsQueryEngine(queryEngine)) {
      throw new UnsupportedOperationException(
          getName() + " table format does not support query engine: " + queryEngine);
    }
    Preconditions.checkState(
        !queryEngines.containsKey(queryEngine.getName()),
        "Query engine already added: %s",
        queryEngine.getName());
    queryEngines.put(queryEngine.getName(), queryEngine);
  }

  @Override
  protected DatabaseType getDatabaseType() {
    return DatabaseType.NONE;
  }

  @Override
  public boolean supports(EngineFeature capability) {
    return super.supports(capability)
        || queryEngines.values().stream().allMatch(queryEngine -> queryEngine.supports(capability));
  }

  /** Whether every query engine of the table format supports the function. */
  @Override
  public boolean supportsFunction(SqlOperator operator) {
    return queryEngines.values().stream()
        .allMatch(queryEngine -> queryEngine.supportsFunction(operator));
  }

  @Override
  public JdbcEngineCreateTable createMutation(
      ExecutionStage stage,
      String originalTableName,
      FlinkTableBuilder tableBuilder,
      RelDataType relDataType,
      MutationSettings settings) {
    // The table gets the maintenance hint only: with the other hints of the CREATE TABLE the
    // statement factory would also partition it and give it a TTL
    var tableAnalysis =
        TableAnalysis.buildPlaceholder()
            .type(tableBuilder.getPrimaryKey().isPresent() ? TableType.STATE : TableType.STREAM)
            .hints(PlannerHints.of(settings.maintenance().stream().toList()))
            .build();
    return createTable(
        stage,
        originalTableName,
        tableBuilder,
        relDataType,
        tableAnalysis,
        JdbcEngineCreateTable.Role.MUTATION);
  }

  /**
   * The query engines read a table of this format where it is stored, if every one of them can, see
   * {@link QueryEngine#readsSourceTable}: a mutation table of this engine, or an external table
   * with the connector of this engine.
   */
  @Override
  public Optional<EngineCreateTable> readSourceTable(
      ExecutionStage stage,
      TableAnalysis sourceTable,
      TableAnalysis scannedTable,
      RelDataType relDataType) {
    var source = sourceTable.getSourceSinkTable().orElseThrow();
    var tableId = sourceTable.getObjectIdentifier();
    var mutation = source.mutationDefinition();

    if (mutation != null) {
      if (!mutation.getStage().equals(stage)
          || !(mutation.getCreateTable() instanceof JdbcEngineCreateTable mutationTable)) {
        return Optional.empty();
      }
      return getStoredTableOptions(tableId, mutationTable.table().getConnectorOptions())
          .filter(options -> allQueryEnginesRead(options, true))
          .map(options -> mutationTable.readAs(scannedTable, options));
    }

    var externalOptions =
        getStoredTableOptions(tableId, source.connectorConfig().options())
            .filter(options -> allQueryEnginesRead(options, false));
    if (externalOptions.isEmpty()) {
      return Optional.empty();
    }

    var tableName = tableId.getObjectName();
    var tableBuilder = new FlinkTableBuilder();
    tableBuilder.setName(tableName);
    tableBuilder.setColumns(relDataType);
    tableBuilder.setConnectorOptions(externalOptions.get());
    var primaryKey = sourceTable.getPrimaryKey();
    if (primaryKey.isDefined() && primaryKey.getLength() > 0) {
      var fieldNames = relDataType.getFieldNames();
      tableBuilder.setPrimaryKey(primaryKey.asSimpleList().stream().map(fieldNames::get).toList());
    }

    return Optional.of(
        new JdbcEngineCreateTable(
            getConnectorTableName(tableBuilder),
            tableName,
            JdbcEngineCreateTable.Role.SOURCE,
            tableBuilder,
            relDataType,
            scannedTable));
  }

  /** Without a query engine, no query reads the table, so the stream engine copies it as before. */
  private boolean allQueryEnginesRead(Map<String, String> connectorOptions, boolean engineManaged) {
    return !queryEngines.isEmpty()
        && queryEngines.values().stream()
            .allMatch(engine -> engine.readsSourceTable(connectorOptions, engineManaged));
  }

  /**
   * Returns the connector options of a source table if it is stored in this format, completed with
   * the defaults of the connector that say where the table is, so that a query engine finds it. The
   * connector may derive them from the name that the table has in Flink, which differs from the
   * names of the tables that the pipeline materializes. Empty for a table of another connector.
   *
   * @param tableId the identifier of the table in Flink
   * @param connectorOptions the connector options of the table
   */
  protected Optional<Map<String, String>> getStoredTableOptions(
      ObjectIdentifier tableId, Map<String, String> connectorOptions) {
    return Optional.empty();
  }

  @Override
  public EnginePhysicalPlan plan(MaterializationStagePlan stagePlan) {
    var planBuilder = CombinedEnginePlan.builder();
    planBuilder.plan("", super.plan(stagePlan));

    queryEngines.forEach(
        (name, engine) -> {
          planBuilder.plan(name, engine.plan(stagePlan));
        });

    return planBuilder.build();
  }
}
