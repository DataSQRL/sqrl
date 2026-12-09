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

import static com.datasqrl.config.SqrlConstants.DEFAULT_ICEBERG_WAREHOUSE_DIR;
import static com.datasqrl.config.SqrlConstants.ICEBERG_CATALOG_IMPL_KEY;
import static com.datasqrl.config.SqrlConstants.ICEBERG_CATALOG_TABLE_KEY;
import static com.datasqrl.config.SqrlConstants.ICEBERG_CATALOG_TYPE_KEY;
import static com.datasqrl.config.SqrlConstants.ICEBERG_GLUE_CATALOG_IMPL;
import static com.datasqrl.config.SqrlConstants.ICEBERG_UPSERT_ENABLED_KEY;
import static com.datasqrl.config.SqrlConstants.ICEBERG_WAREHOUSE_KEY;

import com.datasqrl.config.ConnectorConf;
import com.datasqrl.config.ConnectorConf.Context;
import com.datasqrl.config.ConnectorFactoryFactory;
import com.datasqrl.config.JdbcDialect;
import com.datasqrl.config.PackageJson;
import com.datasqrl.datatype.DataTypeMapping;
import com.datasqrl.datatype.flink.iceberg.IcebergDataTypeMapper;
import com.datasqrl.engine.database.QueryEngine;
import com.datasqrl.engine.database.relational.JdbcEngineCreateTable.Role;
import com.datasqrl.error.ErrorCollector;
import com.datasqrl.planner.analyzer.TableAnalysis;
import com.datasqrl.planner.hint.MaintenanceHint;
import com.datasqrl.planner.hint.MaintenanceHint.MaintenanceType;
import com.datasqrl.planner.tables.FlinkTableBuilder;
import jakarta.inject.Inject;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.regex.Pattern;
import lombok.NonNull;

public class IcebergEngine extends AbstractJDBCTableFormatEngine {

  private static final Pattern GLUE_TABLE_PATTERN = Pattern.compile("^[a-z0-9_]{1,255}$");

  private static final String MUTATION_CONNECTOR_NAME =
      IcebergEngineFactory.ENGINE_NAME + "-mutation";

  private static final List<String> CATALOG_KEYS =
      List.of(ICEBERG_WAREHOUSE_KEY, ICEBERG_CATALOG_IMPL_KEY, ICEBERG_CATALOG_TYPE_KEY, "uri");

  final Optional<ConnectorConf> maintenanceConnector;
  final ConnectorConf mutationConnector;
  private final ErrorCollector errors;
  private final List<String> catalogKeysThatDiffer;
  private boolean catalogDifferenceReported = false;

  @Inject
  public IcebergEngine(
      @NonNull PackageJson json, ConnectorFactoryFactory connectorFactory, ErrorCollector errors) {
    super(
        IcebergEngineFactory.ENGINE_NAME,
        json.getEngines().getEngineConfigOrEmpty(IcebergEngineFactory.ENGINE_NAME),
        connectorFactory);
    this.errors = errors;
    maintenanceConnector =
        connectorFactory.getOptionalConfig(IcebergEngineFactory.ENGINE_NAME + "-maintenance");
    mutationConnector = connectorFactory.getConfig(MUTATION_CONNECTOR_NAME);
    var icebergTemplate = connector.map(ConnectorConf::toMap).orElse(Map.of());
    var mutationTemplate = mutationConnector.toMap();
    catalogKeysThatDiffer =
        CATALOG_KEYS.stream()
            .filter(key -> !Objects.equals(icebergTemplate.get(key), mutationTemplate.get(key)))
            .toList();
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

  @Override
  protected Map<String, String> getConnectorOptions(
      Context.ContextBuilder ctxBuilder, TableAnalysis tableAnalysis, Role role) {
    var connectorOptions =
        role == Role.MUTATION
            ? getMutationConnectorOptions(ctxBuilder)
            : super.getConnectorOptions(ctxBuilder, tableAnalysis);
    var mutableOptions = new TreeMap<>(connectorOptions);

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

  private Map<String, String> getMutationConnectorOptions(Context.ContextBuilder ctxBuilder) {
    if (!catalogKeysThatDiffer.isEmpty() && !catalogDifferenceReported) {
      catalogDifferenceReported = true;
      errors.warn(
          """
          The '%s' and '%s' connectors set different %s. Mutation tables use only '%s', so they\
           are written to another catalog or warehouse than the other Iceberg tables. Set\
           the same catalog and warehouse in both connectors unless that is intended. The\
           default warehouse '%s' of '%s' is deleted on every compile, run and test,\
           together with the rows of the mutation tables in it.""",
          getName(),
          MUTATION_CONNECTOR_NAME,
          catalogKeysThatDiffer,
          MUTATION_CONNECTOR_NAME,
          DEFAULT_ICEBERG_WAREHOUSE_DIR,
          MUTATION_CONNECTOR_NAME);
    }
    return mutationConnector.toMapWithSubstitution(ctxBuilder.build());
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
