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

import static com.datasqrl.config.SqrlConstants.ICEBERG_CATALOG_DATABASE_KEY;
import static com.datasqrl.config.SqrlConstants.ICEBERG_CATALOG_IMPL_KEY;
import static com.datasqrl.config.SqrlConstants.ICEBERG_CATALOG_TABLE_KEY;
import static com.datasqrl.config.SqrlConstants.ICEBERG_CATALOG_TYPE_KEY;
import static com.datasqrl.config.SqrlConstants.ICEBERG_GLUE_CATALOG_IMPL;
import static com.datasqrl.config.SqrlConstants.ICEBERG_UPSERT_ENABLED_KEY;

import com.datasqrl.config.ConnectorConf;
import com.datasqrl.config.ConnectorConf.Context;
import com.datasqrl.config.ConnectorFactoryFactory;
import com.datasqrl.config.JdbcDialect;
import com.datasqrl.config.PackageJson;
import com.datasqrl.datatype.DataTypeMapping;
import com.datasqrl.datatype.flink.iceberg.IcebergDataTypeMapper;
import com.datasqrl.engine.database.QueryEngine;
import com.datasqrl.engine.database.relational.JdbcEngineCreateTable.Role;
import com.datasqrl.planner.analyzer.TableAnalysis;
import com.datasqrl.planner.hint.MaintenanceHint;
import com.datasqrl.planner.hint.MaintenanceHint.MaintenanceType;
import com.datasqrl.planner.tables.FlinkConnectorConfigWrapper;
import com.datasqrl.planner.tables.FlinkTableBuilder;
import jakarta.inject.Inject;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.regex.Pattern;
import lombok.NonNull;
import org.apache.flink.table.catalog.ObjectIdentifier;

public class IcebergEngine extends AbstractJDBCTableFormatEngine {

  private static final Pattern GLUE_TABLE_PATTERN = Pattern.compile("^[a-z0-9_]{1,255}$");

  final Optional<ConnectorConf> maintenanceConnector;
  final Optional<ConnectorConf> mutationConnector;

  @Inject
  public IcebergEngine(@NonNull PackageJson json, ConnectorFactoryFactory connectorFactory) {
    super(
        IcebergEngineFactory.ENGINE_NAME,
        json.getEngines().getEngineConfigOrEmpty(IcebergEngineFactory.ENGINE_NAME),
        connectorFactory);
    maintenanceConnector =
        connectorFactory.getOptionalConfig(IcebergEngineFactory.ENGINE_NAME + "-maintenance");
    mutationConnector =
        connectorFactory.getOptionalConfig(IcebergEngineFactory.MUTATION_CONNECTOR_NAME);
  }

  @Override
  public boolean supportsQueryEngine(QueryEngine engine) {
    return engine instanceof SnowflakeEngine
        || engine instanceof DuckDBEngine
        || engine instanceof SparkSqlEngine
        || engine instanceof RedshiftEngine
        || engine instanceof TrinoEngine;
  }

  @Override
  protected JdbcDialect getDialect() {
    return JdbcDialect.Iceberg;
  }

  @Override
  public String getConnectorTableName(FlinkTableBuilder tableBuilder) {
    return tableBuilder.getConnectorOptions().get(ICEBERG_CATALOG_TABLE_KEY);
  }

  @Override
  public JdbcStatementFactory getStatementFactory() {
    return new IcebergStatementFactory();
  }

  @Override
  public DataTypeMapping getTypeMapping() {
    return new IcebergDataTypeMapper();
  }

  @Override
  public boolean isUpsertSink(FlinkTableBuilder tableBuilder) {
    return tableBuilder.hasPrimaryKey()
        && Boolean.parseBoolean(tableBuilder.getConnectorOptions().get(ICEBERG_UPSERT_ENABLED_KEY));
  }

  /**
   * Returns the options of the {@code iceberg} connector for a table. A mutation table gets the
   * options of the optional {@code iceberg-mutation} connector on top, so it shares the catalog and
   * warehouse of the other tables unless that connector sets its own.
   */
  @Override
  protected Map<String, String> getConnectorOptions(
      Context.ContextBuilder ctxBuilder, TableAnalysis tableAnalysis, Role role) {
    var mutableOptions = new TreeMap<>(super.getConnectorOptions(ctxBuilder, tableAnalysis));

    if (role == Role.MUTATION) {
      mutationConnector.ifPresent(
          connConf -> mutableOptions.putAll(connConf.toMapWithSubstitution(ctxBuilder.build())));
    }

    if (isGlueCatalog(mutableOptions)) {
      mutableOptions.compute(
          ICEBERG_CATALOG_TABLE_KEY, (k, tableName) -> validatedGlueTableName(tableName));

    } else if (!mutableOptions.containsKey(ICEBERG_CATALOG_TYPE_KEY)
        && !mutableOptions.containsKey(ICEBERG_CATALOG_IMPL_KEY)) {
      // If not Glue, nor explicitly set, we assume Hadoop catalog
      mutableOptions.put(ICEBERG_CATALOG_TYPE_KEY, "hadoop");
    }

    // Enable upsert for state tables
    if (tableAnalysis.getType().isState()) {
      mutableOptions.put(ICEBERG_UPSERT_ENABLED_KEY, "true");
    }

    tableAnalysis
        .getHints()
        .getHint(MaintenanceHint.class)
        .map(MaintenanceHint::getMaintenanceType)
        .filter(type -> type != MaintenanceType.NONE)
        .ifPresent(
            maintenanceType ->
                mutableOptions.putAll(
                    maintenanceConnector
                        .map(connConf -> connConf.toMapWithSubstitution(ctxBuilder.build()))
                        .orElseThrow(
                            () ->
                                new IllegalArgumentException(
                                    "Missing Iceberg maintenance connector configuration for engine: "
                                        + getName()))));

    return mutableOptions;
  }

  /**
   * A table with the {@code iceberg} connector. Without {@code catalog-database} and {@code
   * catalog-table}, the connector looks the table up under the names it has in Flink, e.g. in the
   * database of the script that declares it.
   */
  @Override
  protected Optional<Map<String, String>> getStoredTableOptions(
      ObjectIdentifier tableId, Map<String, String> connectorOptions) {
    if (!IcebergEngineFactory.ENGINE_NAME.equalsIgnoreCase(
        connectorOptions.get(FlinkConnectorConfigWrapper.CONNECTOR_KEY))) {
      return Optional.empty();
    }

    var options = new TreeMap<>(connectorOptions);
    options.putIfAbsent(ICEBERG_CATALOG_DATABASE_KEY, tableId.getDatabaseName());
    options.putIfAbsent(ICEBERG_CATALOG_TABLE_KEY, tableId.getObjectName());

    return Optional.of(options);
  }

  private boolean isGlueCatalog(Map<String, String> connectorOptions) {
    var catalogImpl = connectorOptions.get(ICEBERG_CATALOG_IMPL_KEY);

    return ICEBERG_GLUE_CATALOG_IMPL.equals(catalogImpl);
  }

  /** AWS GlueCatalog names have to match {@code GLUE_TABLE_PATTERN}. */
  private String validatedGlueTableName(String tableName) {
    var loweredTableName = tableName.toLowerCase();

    if (GLUE_TABLE_PATTERN.matcher(loweredTableName).matches()) {
      return loweredTableName;
    }

    throw new IllegalArgumentException(
        "Invalid AWS Glue table name: '%s'. Name has to match: %s"
            .formatted(loweredTableName, GLUE_TABLE_PATTERN));
  }
}
