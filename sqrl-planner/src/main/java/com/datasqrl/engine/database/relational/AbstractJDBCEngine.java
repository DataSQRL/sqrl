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

import static com.google.common.base.Preconditions.checkArgument;

import com.datasqrl.config.ConnectorConf;
import com.datasqrl.config.ConnectorConf.Context;
import com.datasqrl.config.ConnectorFactoryFactory;
import com.datasqrl.config.EngineType;
import com.datasqrl.config.JdbcDialect;
import com.datasqrl.config.PackageJson.EngineConfig;
import com.datasqrl.engine.EngineFeature;
import com.datasqrl.engine.EnginePhysicalPlan;
import com.datasqrl.engine.ExecutionEngine;
import com.datasqrl.engine.database.relational.JdbcStatementFactory.QueryResult;
import com.datasqrl.engine.pipeline.ExecutionStage;
import com.datasqrl.planner.analyzer.TableAnalysis;
import com.datasqrl.planner.dag.plan.MaterializationStagePlan;
import com.datasqrl.planner.tables.FlinkTableBuilder;
import com.datasqrl.server.jdbc.DatabaseType;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.Getter;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.SqlOperator;

/**
 * This is an abstract engine implementation that provides shared functionalities for
 * relational/jdbc-compatible engines.
 *
 * <p>It implements the physical plan construction by creating DDL statements and queries for the
 * relational database dialect.
 */
@Slf4j
public abstract class AbstractJDBCEngine extends ExecutionEngine.Base implements ExecutionEngine {

  @Getter protected final EngineConfig engineConfig;
  protected final Optional<ConnectorConf> connector;

  // A statement factory loads the dialect's rewrites when it is created, so the function checks of
  // the DAG planning share one
  private final Supplier<JdbcStatementFactory> functionCheckFactory =
      Suppliers.memoize(this::getStatementFactory);

  public AbstractJDBCEngine(
      @NonNull String name,
      @NonNull EngineType type,
      @NonNull EnumSet<EngineFeature> capabilities,
      @NonNull EngineConfig engineConfig,
      @NonNull ConnectorFactoryFactory connectorFactory) {
    super(name, type, capabilities);
    this.engineConfig = engineConfig;
    this.connector = connectorFactory.getOptionalConfig(getName());
  }

  public abstract JdbcStatementFactory getStatementFactory();

  @Override
  public boolean supportsFunction(SqlOperator operator) {
    return functionCheckFactory.get().supportsFunction(operator);
  }

  protected abstract JdbcDialect getDialect();

  protected abstract DatabaseType getDatabaseType();

  protected abstract String getConnectorTableName(FlinkTableBuilder tableBuilder);

  public JdbcEngineCreateTable createTable(
      ExecutionStage stage,
      String originalTableName,
      FlinkTableBuilder tableBuilder,
      RelDataType relDataType,
      TableAnalysis tableAnalysis) {
    return createTable(
        stage,
        originalTableName,
        tableBuilder,
        relDataType,
        tableAnalysis,
        JdbcEngineCreateTable.Role.MATERIALIZATION);
  }

  protected JdbcEngineCreateTable createTable(
      ExecutionStage stage,
      String originalTableName,
      FlinkTableBuilder tableBuilder,
      RelDataType relDataType,
      TableAnalysis tableAnalysis,
      JdbcEngineCreateTable.Role role) {

    if (!supports(EngineFeature.ACCESS_WITHOUT_PARTITION)) {
      var pk = tableBuilder.getPrimaryKey();
      checkArgument(pk.isPresent(), "Missing primary key: " + originalTableName);

      var partitionKey = tableBuilder.getPartition();
      for (String partitionCol : partitionKey) {
        if (!pk.get().contains(partitionCol)) {
          throw new IllegalArgumentException(
              "%s engine requires that the partition key column [%s] is part of the primary key %s for table: %s"
                  .formatted(getName(), partitionCol, pk.get(), originalTableName));
        }
      }
    }

    if (!supports(EngineFeature.PARTITIONED_WRITES)) {
      // Need to remove partitions
      tableBuilder.setPartition(List.of());
    }

    var connCtxBuilder =
        Context.builder().tableName(originalTableName).tableId(tableBuilder.getTableName());
    var connectorOptions = getConnectorOptions(connCtxBuilder, tableAnalysis, role);
    // preserve any existing connector options
    connectorOptions.putAll(tableBuilder.getConnectorOptions());
    tableBuilder.setConnectorOptions(connectorOptions);

    return new JdbcEngineCreateTable(
        getConnectorTableName(tableBuilder),
        originalTableName,
        role,
        tableBuilder,
        relDataType,
        tableAnalysis);
  }

  public EnginePhysicalPlan plan(MaterializationStagePlan stagePlan) {
    var stmtFactory = getStatementFactory();
    var planBuilder = JdbcPhysicalPlan.builder();
    planBuilder.stage(stagePlan.getStage());

    // Create type extensions
    planBuilder.statements(stmtFactory.extractTypeExtensions(stagePlan.getQueries()));

    // Create tables
    var tableNames = new HashSet<String>();
    var duplicateTableNames = new ArrayList<String>();
    var jdbcCreateTables =
        Stream.concat(stagePlan.getTables().stream(), stagePlan.getMutations().stream())
            .map(JdbcEngineCreateTable.class::cast)
            .toList();
    var tableIdMap = new HashMap<String, CreateTableJdbcStatement>();
    var tableId2Create =
        new HashMap<>(
            jdbcCreateTables.stream()
                .collect(Collectors.toMap(tbl -> tbl.table().getTableName(), Function.identity())));
    // The queries also read the sources that are stored where the engine reads them. The plan
    // has no statement for those: the pipeline does not create an external table, and a table
    // that the engine manages is among the mutations
    stagePlan.getSources().stream()
        .map(JdbcEngineCreateTable.class::cast)
        .forEach(tbl -> tableId2Create.put(tbl.table().getTableName(), tbl));
    for (JdbcEngineCreateTable jdbcCreateTable : jdbcCreateTables) {
      var stmt = stmtFactory.createTable(jdbcCreateTable);
      planBuilder.statement(stmt);

      if (stmt instanceof CreateTableJdbcStatement createTbl) {
        var engineTable = createTbl.getEngineTable();
        tableIdMap.put(engineTable.table().getTableName(), createTbl);
      }

      if (!tableNames.add(stmt.getName())) {
        duplicateTableNames.add(stmt.getName());
      }
    }

    if (!duplicateTableNames.isEmpty()) {
      throw new IllegalStateException(
          """
              Duplicate table(s) detected: %s.\
               This most likely occurs with AWS Glue tables, which are automatically lowercased."\
               For AWS Glue, ensure that the SQRL script does not use table names that differ only by case."""
              .formatted(duplicateTableNames));
    }

    planBuilder.tableIdMap(tableIdMap);

    // Create table extensions
    planBuilder.standaloneExtensionStatements(
        stmtFactory.applyTableExtensions(tableIdMap.values()));

    // Create executable queries & views
    if (stmtFactory.supportsQueries()) {
      stagePlan
          .getQueries()
          .forEach(
              query -> {
                planBuilder.query(query);
                var function = query.function();
                QueryResult result;
                if (function.isPassthrough()) {
                  result = stmtFactory.createPassthroughQuery(query, !function.hasParameters());
                } else {
                  result =
                      stmtFactory.createQuery(query, !function.hasParameters(), tableId2Create);
                }
                if (result.execQueryBuilder() != null && function.getExecutableQuery() == null) {
                  function.setExecutableQuery(
                      result
                          .execQueryBuilder()
                          .cacheDuration(function.getCacheDuration())
                          .database(getDatabaseType())
                          .stage(stagePlan.getStage())
                          .build());
                }
                // Only add views that don't clash with tables
                if (result.view() != null && !tableNames.contains(result.view().getName())) {
                  planBuilder.statement(result.view());
                }
              });
    }
    return planBuilder.build();
  }

  protected Map<String, String> getConnectorOptions(
      Context.ContextBuilder ctxBuilder,
      TableAnalysis tableAnalysis,
      JdbcEngineCreateTable.Role role) {
    return getConnectorOptions(ctxBuilder, tableAnalysis);
  }

  protected Map<String, String> getConnectorOptions(
      Context.ContextBuilder ctxBuilder, TableAnalysis tableAnalysis) {

    return connector
        .map(connConf -> connConf.toMapWithSubstitution(ctxBuilder.build()))
        .orElseThrow(
            () ->
                new IllegalArgumentException(
                    "Missing Flink connector configuration for engine: " + getName()));
  }
}
