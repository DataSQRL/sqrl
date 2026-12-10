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

import static com.datasqrl.flinkrunner.connector.postgresql.jdbc.SqrlPostgresOptions.SINK_ON_CONFLICT;
import static com.datasqrl.flinkrunner.connector.postgresql.jdbc.SqrlPostgresOptions.SINK_ON_CONFLICT_COLUMN;

import com.datasqrl.config.ConnectorFactoryFactory;
import com.datasqrl.config.JdbcDialect;
import com.datasqrl.config.PackageJson;
import com.datasqrl.datatype.DataTypeMapping;
import com.datasqrl.datatype.flink.jdbc.FlinkSqrlPostgresDataTypeMapper;
import com.datasqrl.engine.pipeline.ExecutionStage;
import com.datasqrl.flinkrunner.connector.postgresql.jdbc.SqrlPostgresOptions.OnConflictAction;
import com.datasqrl.planner.analyzer.TableAnalysis;
import com.datasqrl.planner.tables.FlinkTableBuilder;
import com.datasqrl.server.jdbc.DatabaseType;
import jakarta.inject.Inject;
import java.util.Map;
import java.util.TreeMap;
import lombok.NonNull;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;

public class PostgresJdbcEngine extends AbstractJDBCDatabaseEngine {

  @Inject
  public PostgresJdbcEngine(@NonNull PackageJson json, ConnectorFactoryFactory connectorFactory) {
    super(
        PostgresEngineFactory.ENGINE_NAME,
        json.getEngines().getEngineConfigOrEmpty(PostgresEngineFactory.ENGINE_NAME),
        connectorFactory);
  }

  @Override
  public DataTypeMapping getTypeMapping() {
    return new FlinkSqrlPostgresDataTypeMapper();
  }

  @Override
  protected JdbcDialect getDialect() {
    return JdbcDialect.Postgres;
  }

  @Override
  protected DatabaseType getDatabaseType() {
    return DatabaseType.POSTGRES;
  }

  @Override
  public JdbcStatementFactory getStatementFactory() {
    return new PostgresStatementFactory(engineConfig);
  }

  /**
   * Creates the table like {@link #createTable} and sets the {@code TIMESTAMP} conflict action on
   * the row time column, so that Postgres keeps the most recent row of each primary key, unless the
   * connector options already set a conflict action.
   */
  @Override
  public JdbcEngineCreateTable createMostRecentDistinctTable(
      ExecutionStage stage,
      String originalTableName,
      FlinkTableBuilder tableBuilder,
      RelDataType relDataType,
      TableAnalysis tableAnalysis) {

    var createdTable =
        createTable(stage, originalTableName, tableBuilder, relDataType, tableAnalysis);
    tableBuilder.setConnectorOptions(
        withTimestampConflict(tableBuilder.getConnectorOptions(), tableAnalysis));

    return createdTable;
  }

  private static Map<String, String> withTimestampConflict(
      Map<String, String> connectorOptions, TableAnalysis tableAnalysis) {

    var rowTimeColumn =
        tableAnalysis.getRowTime().map(tableAnalysis::getField).map(RelDataTypeField::getName);
    if (rowTimeColumn.isEmpty() || connectorOptions.containsKey(SINK_ON_CONFLICT.key())) {
      return connectorOptions;
    }

    var options = new TreeMap<>(connectorOptions);
    options.put(SINK_ON_CONFLICT.key(), OnConflictAction.TIMESTAMP.name());
    options.put(SINK_ON_CONFLICT_COLUMN.key(), rowTimeColumn.get());

    return options;
  }
}
