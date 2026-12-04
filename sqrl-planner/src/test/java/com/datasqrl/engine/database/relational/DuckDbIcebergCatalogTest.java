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
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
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
  @ValueSource(
      strings = {"credential", "token", "oauth2-server-uri", "rest.sigv4-enabled", "header.X-Key"})
  void givenRestCatalogWithAuthentication_whenOf_thenNotAttached(String authKey) {
    var connector = Map.of("catalog-type", "rest", "uri", "http://rest:8181", authKey, "value");

    assertThat(DuckDbIcebergCatalog.of(connector)).isEmpty();
    assertThat(DuckDbIcebergCatalog.describeIfReadByGuessing(connector))
        .contains("a REST catalog with authentication");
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

    assertThat(catalog.toServerConfig())
        .containsExactly(
            Map.entry("alias", "lake"), Map.entry("type", "glue"), Map.entry("account", ":"));
  }

  @Test
  void givenRestCatalog_whenToServerConfig_thenHasUriAndWarehouse() {
    var catalog =
        new DuckDbIcebergCatalog("lake", Type.REST, null, null, "http://rest:8181", "s3://wh");

    assertThat(catalog.toServerConfig())
        .containsExactly(
            Map.entry("alias", "lake"),
            Map.entry("type", "rest"),
            Map.entry("uri", "http://rest:8181"),
            Map.entry("warehouse", "s3://wh"));
  }
}
