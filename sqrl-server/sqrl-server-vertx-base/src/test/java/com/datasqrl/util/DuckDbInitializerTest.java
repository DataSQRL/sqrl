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
package com.datasqrl.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.datasqrl.server.config.JdbcConfig;
import com.datasqrl.server.config.JdbcConfig.IcebergCatalogConfig;
import com.datasqrl.server.jdbc.DuckDbDataSource;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DuckDbInitializerTest {

  private static final String EXTENSION_DIR = "/opt/duckdb_extensions";

  @Test
  void givenDefaultConfig_whenNoExtensionDir_thenSetsSpillDefaultsOnly() {
    var sql = new DuckDbInitializer(new JdbcConfig.DuckDbConfig()).buildInitSql(null);

    assertThat(sql)
        .isEqualTo(
            "SET GLOBAL temp_directory='"
                + DuckDbInitializer.DEFAULT_TEMP_DIRECTORY
                + "';"
                + "SET GLOBAL max_temp_directory_size='4GB';");
  }

  @Test
  void givenExtensionDir_whenBuildInitSql_thenSpillSettingsPrecedeExtensions() {
    var config = new JdbcConfig.DuckDbConfig();
    config.setMemoryLimit("2GB");
    config.setTempDirectory("/data/spill");
    config.setMaxTempDirectorySize("10GB");

    var sql = new DuckDbInitializer(config).buildInitSql(EXTENSION_DIR);

    assertThat(sql)
        .isEqualTo(
            "SET GLOBAL memory_limit='2GB';SET GLOBAL temp_directory='/data/spill';"
                + "SET GLOBAL max_temp_directory_size='10GB';"
                + "SET GLOBAL extension_directory='"
                + EXTENSION_DIR
                + "';LOAD iceberg;LOAD httpfs;");
  }

  @Test
  void givenCredentialChain_whenBuildInitSql_thenLoadsAwsAndCreatesRefreshingSecret() {
    var config = new JdbcConfig.DuckDbConfig();
    config.setUseCredentialChain(true);

    var sql = new DuckDbInitializer(config).buildInitSql(EXTENSION_DIR);

    assertThat(sql)
        .isEqualTo(
            "SET GLOBAL temp_directory='"
                + DuckDbInitializer.DEFAULT_TEMP_DIRECTORY
                + "';"
                + "SET GLOBAL max_temp_directory_size='4GB';"
                + "SET GLOBAL extension_directory='"
                + EXTENSION_DIR
                + "';LOAD iceberg;LOAD httpfs;"
                + "LOAD aws;"
                + "CREATE OR REPLACE SECRET sqrl_s3_credential_chain "
                + "(TYPE S3, PROVIDER credential_chain, REFRESH auto);");
  }

  @Test
  void givenVersionGuessing_whenBuildInitSql_thenSetsItGlobally() {
    var config = new JdbcConfig.DuckDbConfig();
    config.setUseVersionGuessing(true);

    var sql = new DuckDbInitializer(config).buildInitSql(EXTENSION_DIR);

    // Queries run on duplicates of the connection that ran the init SQL
    assertThat(sql).endsWith("SET GLOBAL unsafe_enable_version_guessing = true;");
  }

  @Test
  void givenCredentialChainWithoutExtensionDir_whenBuildInitSql_thenNoAwsStatements() {
    var config = new JdbcConfig.DuckDbConfig();
    config.setUseCredentialChain(true);

    assertThat(new DuckDbInitializer(config).buildInitSql(null))
        .doesNotContain("LOAD aws")
        .doesNotContain("SECRET");
  }

  @Test
  void givenHttpEndpoint_whenBuildInitSql_thenSecretUsesPathStyleWithoutSsl() {
    var sql = buildWithEndpoint(true, "http://s3mock:9090");

    assertThat(sql)
        .contains(
            "CREATE OR REPLACE SECRET sqrl_s3_credential_chain (TYPE S3, PROVIDER credential_chain, "
                + "REFRESH auto, ENDPOINT 's3mock:9090', URL_STYLE 'path', USE_SSL false);");
  }

  @Test
  void givenHttpsEndpoint_whenBuildInitSql_thenSecretUsesSsl() {
    var sql = buildWithEndpoint(true, "https://s3.example.com");

    assertThat(sql).contains("ENDPOINT 's3.example.com', URL_STYLE 'path', USE_SSL true)");
  }

  @Test
  void givenEndpointWithoutScheme_whenBuildInitSql_thenRejected() {
    assertThatThrownBy(() -> buildWithEndpoint(true, "s3mock:9090"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("http://");
  }

  @Test
  void givenEndpointWithoutCredentialChain_whenBuildInitSql_thenRejected() {
    assertThatThrownBy(() -> buildWithEndpoint(false, "http://s3mock:9090"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("use-credential-chain");
  }

  @Test
  void givenGlueCatalog_whenBuildInitSql_thenAttachesItWithTheCredentialChainSecret() {
    var config = new JdbcConfig.DuckDbConfig();
    config.setUseCredentialChain(true);
    config.setIcebergCatalogs(List.of(glueCatalog("default_catalog", ":", null)));

    var sql = new DuckDbInitializer(config).buildInitSql(EXTENSION_DIR);

    assertThat(sql)
        .endsWith(
            "LOAD aws;"
                + "CREATE OR REPLACE SECRET sqrl_s3_credential_chain "
                + "(TYPE S3, PROVIDER credential_chain, REFRESH auto);"
                + "ATTACH IF NOT EXISTS ':' AS \"default_catalog\" "
                + "(TYPE iceberg, ENDPOINT_TYPE 'glue', "
                + "SECRET 'sqrl_s3_credential_chain', ACCESS_DELEGATION_MODE 'none');"
                + DuckDbInitializer.attachedCheck("default_catalog")
                + ";");
  }

  @Test
  void givenGlueCatalogWithAccountAndRegion_whenBuildInitSql_thenSecretNamesTheRegion() {
    var config = new JdbcConfig.DuckDbConfig();
    config.setUseCredentialChain(true);
    config.setIcebergCatalogs(List.of(glueCatalog("lake", "123456789012", "eu-west-1")));

    var sql = new DuckDbInitializer(config).buildInitSql(EXTENSION_DIR);

    assertThat(sql)
        .contains(
            "CREATE OR REPLACE SECRET sqrl_s3_credential_chain "
                + "(TYPE S3, PROVIDER credential_chain, REFRESH auto, REGION 'eu-west-1');")
        .contains(
            "ATTACH IF NOT EXISTS '123456789012' AS \"lake\" "
                + "(TYPE iceberg, ENDPOINT_TYPE 'glue', ");
  }

  @Test
  void givenGlueCatalogWithoutCredentialChain_whenBuildInitSql_thenRejected() {
    var config = new JdbcConfig.DuckDbConfig();
    config.setIcebergCatalogs(List.of(glueCatalog("lake", ":", null)));

    assertThatThrownBy(() -> new DuckDbInitializer(config).buildInitSql(EXTENSION_DIR))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("use-credential-chain");
  }

  @Test
  void givenRestCatalog_whenBuildInitSql_thenAttachesItWithoutAuthorization() {
    var config = new JdbcConfig.DuckDbConfig();
    config.setIcebergCatalogs(List.of(restCatalog("sqrl_rest", "http://rest:8181", "s3://wh")));

    var sql = new DuckDbInitializer(config).buildInitSql(EXTENSION_DIR);

    assertThat(sql)
        .endsWith(
            "LOAD iceberg;LOAD httpfs;"
                + "ATTACH IF NOT EXISTS 's3://wh' AS \"sqrl_rest\" "
                + "(TYPE iceberg, URI 'http://rest:8181', "
                + "AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none');"
                + DuckDbInitializer.attachedCheck("sqrl_rest")
                + ";");
  }

  @Test
  void givenRestCatalogWithoutWarehouse_whenBuildInitSql_thenAttachesEmptyPath() {
    var config = new JdbcConfig.DuckDbConfig();
    config.setIcebergCatalogs(List.of(restCatalog("sqrl_rest", "http://rest:8181", null)));

    assertThat(new DuckDbInitializer(config).buildInitSql(EXTENSION_DIR))
        .contains(
            "ATTACH IF NOT EXISTS '' AS \"sqrl_rest\" (TYPE iceberg, URI 'http://rest:8181', ");
  }

  @Test
  void givenCatalogBeforeOtherExtensionSettings_whenBuildInitSql_thenAttachFollowsTheSecret() {
    var config = new JdbcConfig.DuckDbConfig();
    config.setUseCredentialChain(true);
    config.setUseDiskCache(true);
    config.setIcebergCatalogs(List.of(restCatalog("sqrl_rest", "http://rest:8181", null)));

    var sql = new DuckDbInitializer(config).buildInitSql(EXTENSION_DIR);

    assertThat(sql.indexOf("CREATE OR REPLACE SECRET"))
        .isLessThan(sql.indexOf("ATTACH "))
        .isPositive();
    assertThat(sql)
        .endsWith(
            "ACCESS_DELEGATION_MODE 'none');"
                + DuckDbInitializer.attachedCheck("sqrl_rest")
                + ";LOAD cache_httpfs;");
  }

  @Test
  void givenMaxTableStaleness_whenBuildInitSql_thenAttachSetsIt() {
    var config = new JdbcConfig.DuckDbConfig();
    config.setMaxTableStaleness("5 seconds");
    config.setIcebergCatalogs(List.of(restCatalog("sqrl_rest", "http://rest:8181", null)));

    assertThat(new DuckDbInitializer(config).buildInitSql(EXTENSION_DIR))
        .contains("ACCESS_DELEGATION_MODE 'none', MAX_TABLE_STALENESS '5 seconds');");
  }

  @Test
  void givenQuotesInCatalogValues_whenBuildInitSql_thenEscaped() {
    var config = new JdbcConfig.DuckDbConfig();
    config.setMaxTableStaleness("1' second");
    config.setIcebergCatalogs(List.of(restCatalog("my\"cat", "http://rest:8181/'x", "wh'1")));

    assertThat(new DuckDbInitializer(config).buildInitSql(EXTENSION_DIR))
        .contains(
            "ATTACH IF NOT EXISTS 'wh''1' AS \"my\"\"cat\" "
                + "(TYPE iceberg, URI 'http://rest:8181/''x', "
                + "AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none', "
                + "MAX_TABLE_STALENESS '1'' second');")
        .endsWith(DuckDbInitializer.attachedCheck("my\"cat") + ";");
  }

  @Test
  void givenTwoCatalogs_whenBuildInitSql_thenEachAttachIsFollowedByItsCheck() {
    var config = new JdbcConfig.DuckDbConfig();
    config.setIcebergCatalogs(
        List.of(
            restCatalog("first", "http://rest:8181", null),
            restCatalog("second", "http://rest:8182", null)));

    var sql = new DuckDbInitializer(config).buildInitSql(EXTENSION_DIR);

    assertThat(sql)
        .containsSubsequence(
            "ATTACH IF NOT EXISTS '' AS \"first\"",
            DuckDbInitializer.attachedCheck("first"),
            "ATTACH IF NOT EXISTS '' AS \"second\"",
            DuckDbInitializer.attachedCheck("second"));
  }

  @Test
  void givenCatalogNamedLikeTheDatabaseFile_whenInitSqlRuns_thenServerDataSourceFails(
      @TempDir Path tmp) {
    // lake.duckdb opens as the database "lake", so DuckDB skips the ATTACH without an error and
    // only the check that follows it notices
    var url = "jdbc:duckdb:" + tmp.resolve("lake.duckdb");
    var initSql =
        "ATTACH IF NOT EXISTS ':memory:' AS \"LAKE\";"
            + DuckDbInitializer.attachedCheck("LAKE")
            + ";SET GLOBAL memory_limit='1GB';";

    assertThatThrownBy(() -> new DuckDbDataSource(url, initSql))
        .isInstanceOf(SQLException.class)
        .hasMessageContaining("Cannot attach the Iceberg catalog as \"LAKE\"")
        .hasMessageContaining("'catalog-name'");
  }

  @Test
  void givenAliasWithQuotes_whenAttachedCheckRuns_thenFailsWithoutSyntaxError() throws Exception {
    try (var conn = DriverManager.getConnection("jdbc:duckdb:");
        var stmt = conn.createStatement()) {
      assertThatThrownBy(() -> stmt.execute(DuckDbInitializer.attachedCheck("it's \"mine\"")))
          .isInstanceOf(SQLException.class)
          .hasMessageContaining("Cannot attach the Iceberg catalog as \"it's \"mine\"\"");
    }
  }

  @Test
  void givenCatalogWithoutExtensionDir_whenBuildInitSql_thenRejected() {
    var config = new JdbcConfig.DuckDbConfig();
    config.setIcebergCatalogs(List.of(restCatalog("sqrl_rest", "http://rest:8181", null)));

    assertThatThrownBy(() -> new DuckDbInitializer(config).buildInitSql(null))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("DUCKDB_EXTENSIONS_DIR");
  }

  @Test
  void givenRestCatalogWithoutUri_whenBuildInitSql_thenRejected() {
    var config = new JdbcConfig.DuckDbConfig();
    config.setIcebergCatalogs(List.of(restCatalog("sqrl_rest", null, "s3://wh")));

    assertThatThrownBy(() -> new DuckDbInitializer(config).buildInitSql(EXTENSION_DIR))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("uri");
  }

  @Test
  void givenUnknownCatalogType_whenBuildInitSql_thenRejected() {
    var catalog = restCatalog("lake", "http://rest:8181", null);
    catalog.setType("hive");
    var config = new JdbcConfig.DuckDbConfig();
    config.setIcebergCatalogs(List.of(catalog));

    assertThatThrownBy(() -> new DuckDbInitializer(config).buildInitSql(EXTENSION_DIR))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'hive'")
        .hasMessageContaining("'lake'");
  }

  private static IcebergCatalogConfig glueCatalog(String alias, String account, String region) {
    var catalog = new IcebergCatalogConfig();
    catalog.setAlias(alias);
    catalog.setType(IcebergCatalogConfig.TYPE_GLUE);
    catalog.setAccount(account);
    catalog.setRegion(region);
    return catalog;
  }

  private static IcebergCatalogConfig restCatalog(String alias, String uri, String warehouse) {
    var catalog = new IcebergCatalogConfig();
    catalog.setAlias(alias);
    catalog.setType(IcebergCatalogConfig.TYPE_REST);
    catalog.setUri(uri);
    catalog.setWarehouse(warehouse);
    return catalog;
  }

  private static String buildWithEndpoint(boolean useCredentialChain, String endpoint) {
    var config = new JdbcConfig.DuckDbConfig();
    config.setUseCredentialChain(useCredentialChain);
    config.setS3Endpoint(endpoint);
    return new DuckDbInitializer(config).buildInitSql(EXTENSION_DIR);
  }

  @Test
  void givenTempDirectoryWithQuote_whenAppliedToDuckDb_thenDuckDbSeesExactPath(@TempDir Path tmp)
      throws Exception {
    var dir = tmp.resolve("it's").toString();
    var config = new JdbcConfig.DuckDbConfig();
    config.setTempDirectory(dir);

    try (var conn = DriverManager.getConnection("jdbc:duckdb:");
        var stmt = conn.createStatement()) {
      stmt.execute(new DuckDbInitializer(config).buildInitSql(null));

      try (var rs = stmt.executeQuery("SELECT current_setting('temp_directory')")) {
        assertThat(rs.next()).isTrue();
        assertThat(rs.getString(1)).isEqualTo(dir);
      }
    }
  }

  @Test
  void givenSmallSpillCap_whenQueryNeedsMoreDisk_thenDuckDbRejectsIt(@TempDir Path tmp)
      throws Exception {
    var config = new JdbcConfig.DuckDbConfig();
    config.setMemoryLimit("50MB");
    config.setTempDirectory(tmp.toString());
    config.setMaxTempDirectorySize("1MB");

    try (var conn = DriverManager.getConnection("jdbc:duckdb:");
        var stmt = conn.createStatement()) {
      stmt.execute(new DuckDbInitializer(config).buildInitSql(null));

      assertThatThrownBy(
              () ->
                  stmt.executeQuery(
                      "SELECT count(*) FROM (SELECT i, count(*) FROM range(5000000) r(i) GROUP BY i)"))
          .isInstanceOf(SQLException.class)
          .hasMessageContaining("failed to offload");
    }
  }
}
