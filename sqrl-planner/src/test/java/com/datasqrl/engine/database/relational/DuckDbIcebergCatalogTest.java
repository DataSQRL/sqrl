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

import com.datasqrl.engine.database.relational.DuckDbIcebergCatalog.Type;
import com.datasqrl.server.config.JdbcConfig.IcebergCatalogConfig;
import com.datasqrl.util.JsonUtils;
import com.fasterxml.jackson.core.type.TypeReference;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Which Iceberg catalogs DuckDB attaches, and with which parameters. */
class DuckDbIcebergCatalogTest {

  private static final String GLUE_CATALOG_IMPL = "org.apache.iceberg.aws.glue.GlueCatalog";

  @Test
  void givenGlueCatalog_whenOf_thenAttachesCallerAccountUnderCatalogName() {
    var catalog =
        DuckDbIcebergCatalog.of(
            Map.of(
                "catalog-impl", GLUE_CATALOG_IMPL,
                "catalog-name", "lake",
                "warehouse", "s3://bucket/warehouse"));

    assertThat(catalog)
        .contains(new DuckDbIcebergCatalog("lake", Type.GLUE, ":", null, null, null));
  }

  @Test
  void givenGlueCatalogWithAccountAndRegion_whenOf_thenKeepsBoth() {
    var catalog =
        DuckDbIcebergCatalog.of(
            Map.of(
                "catalog-impl", GLUE_CATALOG_IMPL,
                "glue.id", "123456789012",
                "client.region", "eu-west-1"));

    assertThat(catalog)
        .contains(
            new DuckDbIcebergCatalog(
                "default_catalog", Type.GLUE, "123456789012", "eu-west-1", null, null));
  }

  @Test
  void givenGlueCatalogWithGlueEndpoint_whenOf_thenEndpointIsNotTheAttachUri() {
    // glue.endpoint is the Glue API; DuckDB calls the Glue Iceberg REST endpoint of the region
    var catalog =
        DuckDbIcebergCatalog.of(
            Map.of(
                "catalog-impl",
                GLUE_CATALOG_IMPL,
                "glue.endpoint",
                "https://vpce-1.glue.us-east-1.vpce.amazonaws.com"));

    assertThat(catalog).get().extracting(DuckDbIcebergCatalog::uri).isNull();
  }

  @ParameterizedTest
  @ValueSource(strings = {"rest", "REST"})
  void givenRestCatalogType_whenOf_thenAttachesUriAndWarehouse(String catalogType) {
    var catalog =
        DuckDbIcebergCatalog.of(
            Map.of(
                "catalog-type", catalogType,
                "catalog-name", "sqrl_rest",
                "uri", "http://rest:8181",
                "warehouse", "s3://warehouse/wh"));

    assertThat(catalog)
        .contains(
            new DuckDbIcebergCatalog(
                "sqrl_rest", Type.REST, null, null, "http://rest:8181", "s3://warehouse/wh"));
  }

  @Test
  void givenRestCatalogImplWithoutWarehouse_whenOf_thenAttachesUriOnly() {
    var catalog =
        DuckDbIcebergCatalog.of(
            Map.of("catalog-impl", "org.apache.iceberg.rest.RESTCatalog", "uri", "${ICEBERG_URI}"));

    assertThat(catalog)
        .contains(
            new DuckDbIcebergCatalog(
                "default_catalog", Type.REST, null, null, "${ICEBERG_URI}", null));
  }

  @ParameterizedTest
  @CsvSource({
    "credential, client:secret",
    "token, abc",
    "oauth2-server-uri, http://auth:8080/token",
    "header.X-Key, abc",
    "rest.sigv4-enabled, true",
    "rest.sigv4-enabled, ${REST_SIGV4_ENABLED}",
    "rest.auth.type, sigv4",
    "rest.auth.type, oauth2",
    "rest.auth.type, ${REST_AUTH_TYPE}"
  })
  void givenRestCatalogWithAuthentication_whenOf_thenNotAttached(String authKey, String value) {
    var connector = Map.of("catalog-type", "rest", "uri", "http://rest:8181", authKey, value);

    assertThat(DuckDbIcebergCatalog.of(connector)).isEmpty();
    assertThat(DuckDbIcebergCatalog.describeIfReadByGuessing(connector))
        .contains("a REST catalog with authentication");
  }

  @ParameterizedTest
  @CsvSource({
    "rest.sigv4-enabled, false",
    "rest.sigv4-enabled, FALSE",
    "rest.auth.type, none",
    "rest.auth.type, NONE"
  })
  void givenRestCatalogWithAuthenticationTurnedOff_whenOf_thenAttached(String key, String value) {
    var connector = Map.of("catalog-type", "rest", "uri", "http://rest:8181", key, value);

    assertThat(DuckDbIcebergCatalog.of(connector))
        .contains(
            new DuckDbIcebergCatalog(
                "default_catalog", Type.REST, null, null, "http://rest:8181", null));
    assertThat(DuckDbIcebergCatalog.describeIfReadByGuessing(connector)).isEmpty();
  }

  @Test
  void givenHadoopCatalogs_whenOf_thenReadByPathWithoutGuessing() {
    var connectors =
        List.of(
            Map.of("warehouse", "/tmp/duckdb"),
            Map.of("catalog-type", "hadoop"),
            Map.of("catalog-impl", "org.apache.iceberg.hadoop.HadoopCatalog"));

    for (var connector : connectors) {
      assertThat(DuckDbIcebergCatalog.of(connector)).isEmpty();
      assertThat(DuckDbIcebergCatalog.describeIfReadByGuessing(connector)).isEmpty();
    }
  }

  @Test
  void givenTableOfHadoopCatalogWithWarehouse_whenIsReadByPath_thenTrue() {
    var tables =
        List.of(
            Map.of("catalog-type", "hadoop", "warehouse", "/tmp/duckdb"),
            Map.of(
                "catalog-impl", "org.apache.iceberg.hadoop.HadoopCatalog",
                "warehouse", "s3://bucket/wh"));

    for (var table : tables) {
      assertThat(DuckDbIcebergCatalog.isReadByPath(table)).isTrue();
    }
  }

  @Test
  void givenTableWithoutHadoopCatalogOrWarehouse_whenIsReadByPath_thenFalse() {
    var tables =
        List.of(
            // An iceberg connector without a catalog type uses a Hive catalog
            Map.of("warehouse", "/tmp/duckdb"),
            Map.of("catalog-type", "hadoop"),
            Map.of("catalog-type", "hive", "warehouse", "s3://bucket/wh"),
            Map.of(
                "catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog",
                "warehouse", "s3://bucket/wh"));

    for (var table : tables) {
      assertThat(DuckDbIcebergCatalog.isReadByPath(table)).isFalse();
    }
  }

  @Test
  void givenTableInTheWarehouseOfTheConnector_whenIsInWarehouseOf_thenTrue() {
    var connector = Map.of("warehouse", "/tmp/duckdb", "s3.endpoint", "http://s3mock:9090");
    var tables =
        List.of(
            Map.of("catalog-type", "hadoop", "warehouse", "/tmp/duckdb"),
            Map.of("catalog-type", "hadoop", "warehouse", "file:///tmp/duckdb/"),
            // Reaches the files like the connector does
            Map.of(
                "catalog-type", "hadoop",
                "warehouse", "/tmp/duckdb",
                "s3.endpoint", "http://s3mock:9090"));

    for (var table : tables) {
      assertThat(DuckDbIcebergCatalog.isInWarehouseOf(table, connector)).isTrue();
    }
  }

  @Test
  void givenTableInAnotherWarehouse_whenIsInWarehouseOf_thenFalse() {
    var connector = Map.of("warehouse", "s3://bucket/wh");
    var tables =
        List.of(
            Map.of("catalog-type", "hadoop", "warehouse", "s3://bucket/raw"),
            Map.of("catalog-type", "hadoop", "warehouse", "hdfs://namenode:8020/wh"),
            Map.of(
                "catalog-type",
                "hadoop",
                "warehouse",
                "abfss://lake@account.dfs.core.windows.net/wh"),
            Map.of("catalog-type", "hadoop"));

    for (var table : tables) {
      assertThat(DuckDbIcebergCatalog.isInWarehouseOf(table, connector)).isFalse();
    }
    assertThat(
            DuckDbIcebergCatalog.isInWarehouseOf(
                Map.of("catalog-type", "hadoop", "warehouse", "s3://bucket/wh"), Map.of()))
        .isFalse();
  }

  /** The server reads with its own S3 settings, which are those for the connector's tables. */
  @Test
  void givenTableWithItsOwnStorageOptions_whenIsInWarehouseOf_thenFalse() {
    var connector = Map.of("warehouse", "s3://bucket/wh", "client.region", "eu-central-1");
    var tables =
        List.of(
            Map.of(
                "catalog-type", "hadoop",
                "warehouse", "s3://bucket/wh",
                "s3.endpoint", "http://minio:9000"),
            Map.of(
                "catalog-type", "hadoop",
                "warehouse", "s3://bucket/wh",
                "s3.access-key-id", "key"),
            Map.of(
                "catalog-type", "hadoop",
                "warehouse", "s3://bucket/wh",
                "client.region", "us-east-1"),
            Map.of(
                "catalog-type", "hadoop",
                "warehouse", "s3://bucket/wh",
                "io-impl", "org.apache.iceberg.aws.s3.S3FileIO"));

    for (var table : tables) {
      assertThat(DuckDbIcebergCatalog.isInWarehouseOf(table, connector)).isFalse();
    }
  }

  @Test
  void givenAttachedCatalog_whenDescribeIfReadByGuessing_thenEmpty() {
    assertThat(
            DuckDbIcebergCatalog.describeIfReadByGuessing(
                Map.of("catalog-impl", GLUE_CATALOG_IMPL)))
        .isEmpty();
  }

  @Test
  void givenHiveCatalogType_whenOf_thenReadByGuessing() {
    var connector = Map.of("catalog-type", "hive", "uri", "thrift://metastore:9083");

    assertThat(DuckDbIcebergCatalog.of(connector)).isEmpty();
    assertThat(DuckDbIcebergCatalog.describeIfReadByGuessing(connector))
        .contains("'catalog-type': 'hive'");
  }

  @Test
  void givenOtherCatalogImpl_whenOf_thenReadByGuessing() {
    var connector = Map.of("catalog-impl", "org.apache.iceberg.nessie.NessieCatalog");

    assertThat(DuckDbIcebergCatalog.of(connector)).isEmpty();
    assertThat(DuckDbIcebergCatalog.describeIfReadByGuessing(connector))
        .contains("'catalog-impl': 'org.apache.iceberg.nessie.NessieCatalog'");
  }

  @ParameterizedTest
  @ValueSource(strings = {"memory", "system", "temp", "main", "Main"})
  void givenNameOfADuckDbCatalog_whenHasReservedAlias_thenTrue(String alias) {
    assertThat(new DuckDbIcebergCatalog(alias, Type.GLUE, ":", null, null, null).hasReservedAlias())
        .isTrue();
  }

  @Test
  void givenDefaultCatalogName_whenHasReservedAlias_thenFalse() {
    assertThat(DuckDbIcebergCatalog.of(Map.of("catalog-impl", GLUE_CATALOG_IMPL)))
        .get()
        .extracting(DuckDbIcebergCatalog::hasReservedAlias)
        .isEqualTo(false);
  }

  @Test
  void givenGlueCatalog_whenToServerConfig_thenLeavesOutUnsetParameters() {
    var catalog = new DuckDbIcebergCatalog("lake", Type.GLUE, ":", null, null, null);

    assertThat(writtenToServerConfig(catalog))
        .containsOnly(
            Map.entry("alias", "lake"), Map.entry("type", "glue"), Map.entry("account", ":"));
  }

  @Test
  void givenGlueCatalogWithAccountAndRegion_whenToServerConfig_thenHasBoth() {
    var catalog =
        new DuckDbIcebergCatalog("lake", Type.GLUE, "123456789012", "eu-west-1", null, null);

    assertThat(catalog.toServerConfig())
        .extracting(
            IcebergCatalogConfig::getAlias,
            IcebergCatalogConfig::getType,
            IcebergCatalogConfig::getAccount,
            IcebergCatalogConfig::getRegion)
        .containsExactly("lake", IcebergCatalogConfig.TYPE_GLUE, "123456789012", "eu-west-1");
  }

  @Test
  void givenRestCatalog_whenToServerConfig_thenHasUriAndWarehouse() {
    var catalog =
        new DuckDbIcebergCatalog("lake", Type.REST, null, null, "http://rest:8181", "s3://wh");

    assertThat(writtenToServerConfig(catalog))
        .containsOnly(
            Map.entry("alias", "lake"),
            Map.entry("type", "rest"),
            Map.entry("uri", "http://rest:8181"),
            Map.entry("warehouse", "s3://wh"));
  }

  /** The catalog as the compiler writes it to the server config file. */
  private static Map<String, String> writtenToServerConfig(DuckDbIcebergCatalog catalog) {
    return JsonUtils.MAPPER.convertValue(catalog.toServerConfig(), new TypeReference<>() {});
  }
}
