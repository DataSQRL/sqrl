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
import static org.mockito.Mockito.mock;

import com.datasqrl.config.ConnectorFactoryFactory;
import com.datasqrl.config.ConnectorFactoryFactoryImpl;
import com.datasqrl.error.CollectedException;
import com.datasqrl.error.ErrorCollector;
import com.datasqrl.server.config.JdbcConfig;
import com.datasqrl.server.config.JdbcConfig.IcebergCatalogConfig;
import com.datasqrl.util.ConfigLoaderUtils;
import com.datasqrl.util.JsonUtils;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The check of {@code s3-endpoint} against {@code use-credential-chain} on merged packages, and
 * what the engine derives from the catalog of the Iceberg connector.
 */
class DuckDBEngineTest {

  @TempDir private Path tempDir;

  private final ErrorCollector errors = ErrorCollector.root();

  @Test
  void givenCredentialChainInBaseAndS3EndpointInOverlay_whenEngineCreated_thenAccepted() {
    createEngine(
        "{\"url\": \"jdbc:duckdb:\", \"use-credential-chain\": true}",
        "{\"url\": \"jdbc:duckdb:\", \"s3-endpoint\": \"http://s3mock:9090\"}");

    assertThat(errors).isEmpty();
  }

  @Test
  void givenS3EndpointWithoutCredentialChain_whenEngineCreated_thenRejected() {
    assertThatThrownBy(
            () ->
                createEngine(
                    "{\"url\": \"jdbc:duckdb:\", \"s3-endpoint\": \"http://s3mock:9090\"}"))
        .isInstanceOf(CollectedException.class)
        .hasMessageContaining("'s3-endpoint'")
        .hasMessageContaining("'use-credential-chain': true");
  }

  @Test
  void givenBlankS3EndpointWithoutCredentialChain_whenEngineCreated_thenAccepted() {
    createEngine("{\"url\": \"jdbc:duckdb:\", \"s3-endpoint\": \"\"}");

    assertThat(errors).isEmpty();
  }

  @Test
  void givenGlueCatalog_whenDerivedServerConfig_thenServerAttachesItWithCredentialChain() {
    var engine =
        createEngineWithIcebergConnector(
            "{\"catalog-impl\": \"org.apache.iceberg.aws.glue.GlueCatalog\","
                + " \"catalog-name\": \"lake\", \"glue.id\": \"123456789012\","
                + " \"client.region\": \"${AWS_GLUE_REGION}\"}");

    var serverConfig = readByServer(engine);

    assertThat(serverConfig.isUseCredentialChain()).isTrue();
    assertThat(serverConfig.getIcebergCatalogs())
        .singleElement()
        .extracting(
            IcebergCatalogConfig::getAlias,
            IcebergCatalogConfig::getType,
            IcebergCatalogConfig::getAccount,
            IcebergCatalogConfig::getRegion,
            IcebergCatalogConfig::getUri,
            IcebergCatalogConfig::getWarehouse)
        .containsExactly(
            "lake",
            IcebergCatalogConfig.TYPE_GLUE,
            "123456789012",
            "${AWS_GLUE_REGION}",
            null,
            null);
    assertThat(errors).isEmpty();
  }

  @Test
  void givenRestCatalog_whenDerivedServerConfig_thenAttachesItWithoutCredentialChain() {
    var engine =
        createEngineWithIcebergConnector(
            "{\"catalog-type\": \"rest\", \"uri\": \"http://rest:8181\","
                + " \"warehouse\": \"s3://warehouse/wh\"}");

    var serverConfig = readByServer(engine);

    assertThat(engine.derivedServerConfig()).containsOnlyKeys("iceberg-catalogs");
    assertThat(serverConfig.isUseCredentialChain()).isFalse();
    assertThat(serverConfig.getIcebergCatalogs())
        .singleElement()
        .extracting(
            IcebergCatalogConfig::getAlias,
            IcebergCatalogConfig::getType,
            IcebergCatalogConfig::getAccount,
            IcebergCatalogConfig::getRegion,
            IcebergCatalogConfig::getUri,
            IcebergCatalogConfig::getWarehouse)
        .containsExactly(
            "default_catalog",
            IcebergCatalogConfig.TYPE_REST,
            null,
            null,
            "http://rest:8181",
            "s3://warehouse/wh");
    assertThat(errors).isEmpty();
  }

  @Test
  void givenHadoopCatalog_whenDerivedServerConfig_thenEmptyWithoutWarning() {
    var engine = createEngineWithIcebergConnector("{\"warehouse\": \"/tmp/duckdb\"}");

    assertThat(engine.derivedServerConfig()).isEmpty();
    assertThat(errors).isEmpty();
  }

  @Test
  void givenCatalogDuckDbCannotAttach_whenEngineCreated_thenWarnsAboutVersionGuessing() {
    var engine =
        createEngineWithIcebergConnector(
            "{\"catalog-type\": \"hive\", \"uri\": \"thrift://metastore:9083\"}");

    assertThat(engine.derivedServerConfig()).isEmpty();
    assertThat(errors)
        .singleElement()
        .satisfies(
            warning -> {
              assertThat(warning.isWarning()).isTrue();
              assertThat(warning.getMessage())
                  .contains("'catalog-type': 'hive'")
                  .contains("use-version-guessing");
            });
  }

  @Test
  void givenCatalogNamedLikeADuckDbCatalog_whenEngineCreated_thenRejected() {
    assertThatThrownBy(
            () ->
                createEngineWithIcebergConnector(
                    "{\"catalog-impl\": \"org.apache.iceberg.aws.glue.GlueCatalog\","
                        + " \"catalog-name\": \"memory\"}"))
        .isInstanceOf(CollectedException.class)
        .hasMessageContaining("'memory'")
        .hasMessageContaining("'catalog-name'");
  }

  @Test
  void givenExternalTableInTheAttachedCatalog_whenReadsSourceTable_thenTrue() {
    var engine =
        createEngineWithIcebergConnector(
            "{\"catalog-impl\": \"org.apache.iceberg.aws.glue.GlueCatalog\","
                + " \"catalog-name\": \"lake\", \"catalog-database\": \"sales\"}");

    var readsTable =
        engine.readsSourceTable(
            Map.of(
                "connector", "iceberg",
                "catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog",
                "catalog-name", "lake",
                "catalog-database", "raw",
                "catalog-table", "orders"),
            false);

    assertThat(readsTable).isTrue();
  }

  @Test
  void givenExternalTableInAnotherCatalogThanTheAttachedOne_whenReadsSourceTable_thenFalse() {
    var engine =
        createEngineWithIcebergConnector(
            "{\"catalog-impl\": \"org.apache.iceberg.aws.glue.GlueCatalog\","
                + " \"catalog-name\": \"lake\"}");

    var readsTable =
        engine.readsSourceTable(
            Map.of(
                "connector", "iceberg",
                "catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog",
                "catalog-name", "lake",
                "glue.id", "123456789012",
                "catalog-table", "orders"),
            false);

    assertThat(readsTable).isFalse();
  }

  @Test
  void givenExternalGlueTableAndNoAttachedCatalog_whenReadsSourceTable_thenFalse() {
    var engine = createEngineWithIcebergConnector("{\"warehouse\": \"/tmp/duckdb\"}");

    var readsTable =
        engine.readsSourceTable(
            Map.of(
                "connector", "iceberg",
                "catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog",
                "catalog-table", "orders"),
            false);

    assertThat(readsTable).isFalse();
  }

  @Test
  void givenExternalHadoopTableInTheWarehouseOfTheConnector_whenReadsSourceTable_thenTrue() {
    var engine = createEngineWithIcebergConnector("{\"warehouse\": \"s3://bucket/wh\"}");

    var readsTable =
        engine.readsSourceTable(
            Map.of(
                "connector", "iceberg",
                "catalog-type", "hadoop",
                "warehouse", "s3://bucket/wh",
                "catalog-database", "raw"),
            false);

    assertThat(readsTable).isTrue();
  }

  /** The server may not reach the warehouse, so Flink copies the table. */
  @Test
  void givenExternalHadoopTableInAnotherWarehouse_whenReadsSourceTable_thenFalse() {
    var engine = createEngineWithIcebergConnector("{\"warehouse\": \"s3://bucket/wh\"}");

    for (var warehouse :
        List.of("s3://bucket/raw", "hdfs://namenode:8020/wh", "/mnt/flink-only/wh")) {
      var readsTable =
          engine.readsSourceTable(
              Map.of("connector", "iceberg", "catalog-type", "hadoop", "warehouse", warehouse),
              false);

      assertThat(readsTable).as(warehouse).isFalse();
    }
  }

  @Test
  void givenExternalHadoopTableWithItsOwnS3Options_whenReadsSourceTable_thenFalse() {
    var engine = createEngineWithIcebergConnector("{\"warehouse\": \"s3://bucket/wh\"}");

    var readsTable =
        engine.readsSourceTable(
            Map.of(
                "connector", "iceberg",
                "catalog-type", "hadoop",
                "warehouse", "s3://bucket/wh",
                "s3.endpoint", "http://minio:9000",
                "s3.access-key-id", "key"),
            false);

    assertThat(readsTable).isFalse();
  }

  /** The server reads the tables of the pipeline through the catalog, not from a warehouse. */
  @Test
  void givenExternalHadoopTableAndAttachedCatalog_whenReadsSourceTable_thenFalse() {
    var engine =
        createEngineWithIcebergConnector(
            "{\"catalog-impl\": \"org.apache.iceberg.aws.glue.GlueCatalog\","
                + " \"warehouse\": \"s3://bucket/wh\"}");

    var readsTable =
        engine.readsSourceTable(
            Map.of("connector", "iceberg", "catalog-type", "hadoop", "warehouse", "s3://bucket/wh"),
            false);

    assertThat(readsTable).isFalse();
  }

  @Test
  void givenExternalTableOfCatalogDuckDbCannotAttach_whenReadsSourceTable_thenFalse() {
    var engine = createEngineWithIcebergConnector("{\"warehouse\": \"/tmp/duckdb\"}");

    var readsTable =
        engine.readsSourceTable(
            Map.of(
                "connector", "iceberg",
                "catalog-type", "hive",
                "uri", "thrift://metastore:9083",
                "warehouse", "s3://bucket/raw"),
            false);

    assertThat(readsTable).isFalse();
  }

  @Test
  void givenTableThatTheIcebergEngineManages_whenReadsSourceTable_thenTrue() {
    var engine = createEngineWithIcebergConnector("{\"warehouse\": \"/tmp/duckdb\"}");

    var readsTable =
        engine.readsSourceTable(
            Map.of("connector", "iceberg", "catalog-database", "capture", "catalog-table", "t"),
            true);

    assertThat(readsTable).isTrue();
  }

  /** The derived keys as the server reads them from its DuckDB config. */
  private static JdbcConfig.DuckDbConfig readByServer(DuckDBEngine engine) {
    return JsonUtils.MAPPER.convertValue(
        engine.derivedServerConfig(), JdbcConfig.DuckDbConfig.class);
  }

  /** Loads a package with the duckdb engine and the given iceberg connector. */
  @SneakyThrows
  private DuckDBEngine createEngineWithIcebergConnector(String icebergConnector) {
    var packageFile = tempDir.resolve("package.json");
    Files.writeString(
        packageFile,
        "{\"version\": \"1\", \"engines\": {\"duckdb\": {\"url\": \"jdbc:duckdb:\"}},"
            + " \"connectors\": {\"iceberg\": "
            + icebergConnector
            + "}}");

    var packageJson = ConfigLoaderUtils.loadUnresolvedConfig(errors, List.of(packageFile));

    return new DuckDBEngine(packageJson, new ConnectorFactoryFactoryImpl(packageJson), errors);
  }

  /** Loads the package files as {@code sqrl compile} does, each with the given duckdb engine. */
  @SneakyThrows
  private DuckDBEngine createEngine(String... duckDbConfigs) {
    var packageFiles = new ArrayList<Path>();
    for (var duckDbConfig : duckDbConfigs) {
      var packageFile = tempDir.resolve("package-" + packageFiles.size() + ".json");
      Files.writeString(
          packageFile, "{\"version\": \"1\", \"engines\": {\"duckdb\": " + duckDbConfig + "}}");
      packageFiles.add(packageFile);
    }

    var packageJson = ConfigLoaderUtils.loadUnresolvedConfig(errors, packageFiles);

    return new DuckDBEngine(packageJson, mock(ConnectorFactoryFactory.class), errors);
  }
}
