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
import com.datasqrl.util.ConfigLoaderUtils;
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
  void givenGlueCatalog_whenDerivedServerConfig_thenAttachesItAndTurnsOnCredentialChain() {
    var engine =
        createEngineWithIcebergConnector(
            "{\"catalog-impl\": \"org.apache.iceberg.aws.glue.GlueCatalog\","
                + " \"catalog-name\": \"lake\", \"client.region\": \"${AWS_GLUE_REGION}\"}");

    assertThat(engine.derivedServerConfig())
        .containsOnly(
            Map.entry(
                "iceberg-catalogs",
                List.of(
                    Map.of(
                        "alias", "lake",
                        "type", "glue",
                        "account", ":",
                        "region", "${AWS_GLUE_REGION}"))),
            Map.entry("use-credential-chain", true));
    assertThat(errors).isEmpty();
  }

  @Test
  void givenRestCatalog_whenDerivedServerConfig_thenAttachesItWithoutCredentialChain() {
    var engine =
        createEngineWithIcebergConnector(
            "{\"catalog-type\": \"rest\", \"uri\": \"http://rest:8181\","
                + " \"warehouse\": \"s3://warehouse/wh\"}");

    assertThat(engine.derivedServerConfig())
        .containsOnly(
            Map.entry(
                "iceberg-catalogs",
                List.of(
                    Map.of(
                        "alias", "default_catalog",
                        "type", "rest",
                        "uri", "http://rest:8181",
                        "warehouse", "s3://warehouse/wh"))));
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
