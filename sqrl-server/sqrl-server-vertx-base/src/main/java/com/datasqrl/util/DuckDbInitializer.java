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

import static com.datasqrl.env.EnvVariableNames.DUCKDB_EXTENSIONS_DIR;

import com.datasqrl.server.config.JdbcConfig;
import com.datasqrl.server.config.JdbcConfig.IcebergCatalogConfig;
import jakarta.annotation.Nullable;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.StringJoiner;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

@RequiredArgsConstructor
@Slf4j
public final class DuckDbInitializer {

  /**
   * DuckDB's own default is {@code .tmp} under the working directory, which is the read-only config
   * mount in the server image.
   */
  public static final String DEFAULT_TEMP_DIRECTORY =
      Path.of(System.getProperty("java.io.tmpdir"), "sqrl-duckdb").toString();

  private static final String INVALID_S3_ENDPOINT =
      "s3-endpoint must be an http:// or https:// URL, for example http://localhost:9090";

  private static final String CREDENTIAL_CHAIN_SECRET = "sqrl_s3_credential_chain";

  private static final String CREDENTIAL_CHAIN_SECRET_OPTIONS =
      "TYPE S3, PROVIDER credential_chain, REFRESH auto";

  private final JdbcConfig.DuckDbConfig config;

  public String buildInitSql() {
    var extensionDir = System.getenv(DUCKDB_EXTENSIONS_DIR);

    if (StringUtils.isBlank(extensionDir)) {
      log.warn(
          "Environment variable {} is not set, extensions will not be loaded.",
          DUCKDB_EXTENSIONS_DIR);
      extensionDir = null;
    }

    return buildInitSql(extensionDir);
  }

  /**
   * Builds the init SQL; a {@code null} extension directory skips loading extensions.
   *
   * <p>Every setting is a {@code SET GLOBAL}: the init SQL runs on one connection and queries run
   * on duplicates of it, which do not see session settings such as a plain {@code SET} of an
   * extension option.
   */
  String buildInitSql(@Nullable String extensionDir) {
    var s3EndpointOptions = s3EndpointOptions();
    var joiner = new StringJoiner(";", "", ";");

    if (StringUtils.isNotBlank(config.getMemoryLimit())) {
      joiner.add("SET GLOBAL memory_limit=" + sqlString(config.getMemoryLimit()));
    }

    var tempDirectory =
        StringUtils.isNotBlank(config.getTempDirectory())
            ? config.getTempDirectory()
            : DEFAULT_TEMP_DIRECTORY;
    joiner.add("SET GLOBAL temp_directory=" + sqlString(tempDirectory));
    joiner.add("SET GLOBAL max_temp_directory_size=" + sqlString(config.getMaxTempDirectorySize()));

    if (extensionDir != null) {
      addExtensions(joiner, extensionDir, s3EndpointOptions);
    } else if (!config.getIcebergCatalogs().isEmpty()) {
      // Without the iceberg extension no catalog is attached, and every query on its tables fails
      throw new IllegalStateException(
          "The DuckDB engine reads Iceberg tables through an attached catalog, which needs the"
              + " DuckDB extensions. Set "
              + DUCKDB_EXTENSIONS_DIR
              + " to the directory they are installed in.");
    }

    return joiner.toString();
  }

  /** Secret options for {@code s3-endpoint}, or an empty string when it is not set. */
  private String s3EndpointOptions() {
    var endpoint = config.getS3Endpoint();
    if (StringUtils.isBlank(endpoint)) {
      return "";
    }
    if (!config.isUseCredentialChain()) {
      throw new IllegalArgumentException("s3-endpoint requires use-credential-chain");
    }

    URI uri;
    try {
      uri = new URI(endpoint);
    } catch (URISyntaxException e) {
      throw new IllegalArgumentException(INVALID_S3_ENDPOINT, e);
    }
    var scheme = uri.getScheme();
    if (!("http".equals(scheme) || "https".equals(scheme)) || uri.getAuthority() == null) {
      throw new IllegalArgumentException(INVALID_S3_ENDPOINT);
    }

    return ", ENDPOINT "
        + sqlString(uri.getAuthority())
        + ", URL_STYLE 'path', USE_SSL "
        + "https".equals(scheme);
  }

  private void addExtensions(StringJoiner joiner, String extensionDir, String s3EndpointOptions) {
    joiner.add("SET GLOBAL extension_directory=" + sqlString(extensionDir));
    joiner.add("LOAD iceberg");
    joiner.add("LOAD httpfs");

    if (config.isUseCredentialChain()) {
      // The default chain covers environment variables, profiles and the EKS IRSA web-identity
      // token. With REFRESH auto, DuckDB re-runs the chain when S3 rejects expired credentials.
      // A Glue ATTACH signs its catalog requests with this secret too. There the iceberg extension
      // re-runs the chain before a request once 300 seconds have passed since its last refresh
      // (MaybeRefreshSecret in sigv4.cpp), and only for a secret with REFRESH auto. A 403 from
      // Glue does not trigger a refresh, so a key that expires between two refreshes fails until
      // the next one.
      joiner.add("LOAD aws");
      joiner.add(
          "CREATE OR REPLACE SECRET "
              + CREDENTIAL_CHAIN_SECRET
              + " ("
              + CREDENTIAL_CHAIN_SECRET_OPTIONS
              + s3EndpointOptions
              + glueRegionOption()
              + ")");
    }

    // Attached on the connection that runs the init SQL; its duplicates see the catalogs
    for (var catalog : config.getIcebergCatalogs()) {
      joiner.add(attachStatement(catalog));
      joiner.add(attachedCheck(catalog.getAlias()));
    }

    if (config.isUseDiskCache()) {
      joiner.add("LOAD cache_httpfs");
    }

    if (config.isUseVersionGuessing()) {
      joiner.add("SET GLOBAL unsafe_enable_version_guessing = true");
    }
  }

  /**
   * A Glue ATTACH takes its region from the secret. The credential chain finds one in {@code
   * AWS_REGION}, so the secret names a region only when the catalog sets one.
   */
  private String glueRegionOption() {
    return config.getIcebergCatalogs().stream()
        .filter(catalog -> IcebergCatalogConfig.TYPE_GLUE.equals(catalog.getType()))
        .map(IcebergCatalogConfig::getRegion)
        .filter(StringUtils::isNotBlank)
        .findFirst()
        .map(region -> ", REGION " + sqlString(region))
        .orElse("");
  }

  /**
   * Builds the ATTACH of an Iceberg catalog. Data files are read with the credentials of the
   * server, not with credentials the catalog hands out, hence {@code ACCESS_DELEGATION_MODE
   * 'none'}.
   *
   * <p>{@code IF NOT EXISTS}: the server runs the init SQL once per API version, and with a file
   * {@code url} every run opens the same database, where the first run already attached the alias.
   */
  private String attachStatement(IcebergCatalogConfig catalog) {
    if (StringUtils.isBlank(catalog.getAlias())) {
      throw new IllegalArgumentException("An Iceberg catalog needs an alias");
    }

    String path;
    String options;
    if (IcebergCatalogConfig.TYPE_GLUE.equals(catalog.getType())) {
      if (!config.isUseCredentialChain()) {
        throw new IllegalArgumentException("A Glue Iceberg catalog requires use-credential-chain");
      }
      path = StringUtils.defaultIfBlank(catalog.getAccount(), ":");
      options = "ENDPOINT_TYPE 'glue', SECRET " + sqlString(CREDENTIAL_CHAIN_SECRET);
    } else if (IcebergCatalogConfig.TYPE_REST.equals(catalog.getType())) {
      if (StringUtils.isBlank(catalog.getUri())) {
        throw new IllegalArgumentException("A REST Iceberg catalog needs a uri");
      }
      path = StringUtils.defaultString(catalog.getWarehouse());
      // Without an authorization type, DuckDB asks the catalog for an OAuth2 token
      options = "URI " + sqlString(catalog.getUri()) + ", AUTHORIZATION_TYPE 'none'";
    } else {
      throw new IllegalArgumentException(
          "Unknown Iceberg catalog type '%s' of catalog '%s'"
              .formatted(catalog.getType(), catalog.getAlias()));
    }

    var staleness =
        StringUtils.isBlank(config.getMaxTableStaleness())
            ? ""
            : ", MAX_TABLE_STALENESS " + sqlString(config.getMaxTableStaleness());

    return "ATTACH IF NOT EXISTS "
        + sqlString(path)
        + " AS "
        + sqlIdentifier(catalog.getAlias())
        + " (TYPE iceberg, "
        + options
        + ", ACCESS_DELEGATION_MODE 'none'"
        + staleness
        + ")";
  }

  /**
   * Fails the init SQL when the alias is not an attached Iceberg catalog. {@code ATTACH IF NOT
   * EXISTS} does nothing, and does not call the catalog, when DuckDB already has a database of that
   * name: with {@code url: jdbc:duckdb:/data/lake.duckdb} that is {@code lake}. Queries would then
   * look for the tables in the database file. DuckDB compares database names without case.
   */
  static String attachedCheck(String alias) {
    var message =
        "Cannot attach the Iceberg catalog as \"%s\": DuckDB already has a database of that name,"
                .formatted(alias)
            + " the one its 'url' opens. Set another 'catalog-name' in the iceberg connector.";

    return "SELECT CASE WHEN (SELECT type FROM duckdb_databases()"
        + " WHERE lower(database_name) = lower("
        + sqlString(alias)
        + ")) = 'iceberg' THEN true ELSE error("
        + sqlString(message)
        + ") END";
  }

  private static String sqlIdentifier(String name) {
    return '"' + name.replace("\"", "\"\"") + '"';
  }

  private static String sqlString(String value) {
    return "'" + value.replace("'", "''") + "'";
  }
}
