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

import com.datasqrl.config.ConnectorConf;
import com.datasqrl.config.ConnectorFactoryFactory;
import com.datasqrl.config.JdbcDialect;
import com.datasqrl.config.PackageJson;
import com.datasqrl.error.ErrorCollector;
import com.datasqrl.server.jdbc.DatabaseType;
import jakarta.inject.Inject;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import lombok.NonNull;

public class DuckDBEngine extends AbstractJDBCQueryEngine {

  static final String S3_ENDPOINT_KEY = "s3-endpoint";
  static final String USE_CREDENTIAL_CHAIN_KEY = "use-credential-chain";

  /** The Iceberg catalog the server attaches, when the Iceberg connector names one DuckDB can. */
  private final Optional<DuckDbIcebergCatalog> icebergCatalog;

  /** The options of the Iceberg connector, which say where the tables of the pipeline are. */
  private final Map<String, String> icebergConnector;

  @Inject
  public DuckDBEngine(
      @NonNull PackageJson json, ConnectorFactoryFactory connectorFactory, ErrorCollector errors) {
    super(
        DuckDBEngineFactory.ENGINE_NAME,
        json.getEngines().getEngineConfigOrEmpty(DuckDBEngineFactory.ENGINE_NAME),
        connectorFactory);

    // The package schema checks each package file before the files are merged, so a rule over
    // two keys is checked here, on the merged config. The server checks it again at startup.
    var hasS3Endpoint =
        engineConfig.getPropertyOptional(S3_ENDPOINT_KEY).filter(e -> !e.isBlank()).isPresent();
    var useCredentialChain =
        engineConfig.getPropertyAsOptional(USE_CREDENTIAL_CHAIN_KEY, Boolean.class).orElse(false);
    errors.checkFatal(
        !hasS3Endpoint || useCredentialChain,
        "The DuckDB engine sets '%s' but not '%s': true. The endpoint only applies to the S3"
            + " secret that '%s' creates.",
        S3_ENDPOINT_KEY,
        USE_CREDENTIAL_CHAIN_KEY,
        USE_CREDENTIAL_CHAIN_KEY);

    icebergConnector =
        connectorFactory
            .getOptionalConfig(IcebergEngineFactory.ENGINE_NAME)
            .map(ConnectorConf::toMap)
            .orElse(Map.of());
    icebergCatalog = DuckDbIcebergCatalog.of(icebergConnector);
    icebergCatalog.ifPresent(
        catalog ->
            errors.checkFatal(
                !catalog.hasReservedAlias(),
                "The DuckDB engine cannot attach the Iceberg catalog as '%s': DuckDB keeps that"
                    + " name for one of its own catalogs. Set another '%s' in the '%s' connector.",
                catalog.alias(),
                DuckDbIcebergCatalog.ICEBERG_CATALOG_NAME_KEY,
                IcebergEngineFactory.ENGINE_NAME));
    DuckDbIcebergCatalog.describeIfReadByGuessing(icebergConnector)
        .ifPresent(
            catalog ->
                errors.warn(
                    "The DuckDB engine cannot attach the Iceberg catalog of the '%s' connector"
                        + " (%s). It reads each table from"
                        + " '<warehouse>/<catalog-database>/<catalog-table>', which needs"
                        + " 'use-version-guessing' and can read a metadata file that the catalog"
                        + " did not commit. DuckDB attaches Glue catalogs and REST catalogs without"
                        + " authentication.",
                    IcebergEngineFactory.ENGINE_NAME, catalog));
  }

  /**
   * For an attached catalog, the list the server attaches at startup. A Glue catalog also turns on
   * {@code use-credential-chain}: the ATTACH signs its requests with the secret that key creates.
   */
  @Override
  public Map<String, Object> derivedServerConfig() {
    return icebergCatalog
        .<Map<String, Object>>map(
            catalog -> {
              var catalogs = List.of(catalog.toServerConfig());
              return catalog.type() == DuckDbIcebergCatalog.Type.GLUE
                  ? Map.of(
                      DuckDbIcebergCatalog.SERVER_CONFIG_KEY,
                      catalogs,
                      USE_CREDENTIAL_CHAIN_KEY,
                      true)
                  : Map.of(DuckDbIcebergCatalog.SERVER_CONFIG_KEY, catalogs);
            })
        .orElse(Map.of());
  }

  /**
   * DuckDB reads a source table like it reads the tables that the pipeline materializes, in the
   * database that the table is stored in. A table that the Iceberg engine manages is in the catalog
   * of the connector, like those tables. An external table has to be in the catalog that the server
   * attaches. Without an attached catalog, it has to be a Hadoop catalog table in the warehouse of
   * the connector: DuckDB reads such a table from its directory, and the server reads the tables of
   * the pipeline from that warehouse. The compiler does not know whether DuckDB reaches a table
   * anywhere else, so the stream engine copies it.
   */
  @Override
  public boolean readsSourceTable(Map<String, String> connectorOptions, boolean engineManaged) {
    if (engineManaged) {
      return true;
    }
    var tableCatalog = DuckDbIcebergCatalog.of(connectorOptions);
    if (tableCatalog.isPresent()) {
      return tableCatalog.equals(icebergCatalog);
    }

    return icebergCatalog.isEmpty()
        && DuckDbIcebergCatalog.isReadByPath(connectorOptions)
        && DuckDbIcebergCatalog.isInWarehouseOf(connectorOptions, icebergConnector);
  }

  @Override
  public Optional<String> serverConfigName() {
    return Optional.of("duckDbConfig");
  }

  @Override
  protected JdbcDialect getDialect() {
    return JdbcDialect.Postgres;
  }

  @Override
  protected DatabaseType getDatabaseType() {
    return DatabaseType.DUCKDB;
  }

  @Override
  public JdbcStatementFactory getStatementFactory() {
    return new DuckDbStatementFactory(engineConfig, icebergCatalog);
  }
}
