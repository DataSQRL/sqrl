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

import static com.datasqrl.config.SqrlConstants.FLINK_DEFAULT_CATALOG;
import static com.datasqrl.config.SqrlConstants.ICEBERG_CATALOG_IMPL_KEY;
import static com.datasqrl.config.SqrlConstants.ICEBERG_CATALOG_TYPE_KEY;
import static com.datasqrl.config.SqrlConstants.ICEBERG_GLUE_CATALOG_IMPL;
import static com.datasqrl.config.SqrlConstants.ICEBERG_WAREHOUSE_KEY;

import com.datasqrl.server.config.JdbcConfig.IcebergCatalogConfig;
import jakarta.annotation.Nullable;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import lombok.Getter;
import lombok.RequiredArgsConstructor;

/**
 * An Iceberg catalog that the server attaches to DuckDB, derived from the options of the Iceberg
 * connector. DuckDB reads a table of an attached catalog as {@code <alias>.<database>.<table>} and
 * asks the catalog for the table's current metadata file on each query.
 *
 * <p>DuckDB attaches AWS Glue catalogs and REST catalogs that need no authentication. Tables of
 * every other catalog are read with {@code iceberg_scan} from the table's directory.
 *
 * @param alias the name the catalog is attached under, the connector's {@code catalog-name}
 * @param account for Glue, the AWS account id of the catalog, or {@code :} for the caller's account
 * @param region for Glue, the connector's {@code client.region}; {@code null} leaves the region to
 *     the AWS environment of the server
 * @param uri for REST, the URL of the catalog
 * @param warehouse for REST, the warehouse the catalog is asked for; may be {@code null}
 */
public record DuckDbIcebergCatalog(
    String alias,
    Type type,
    @Nullable String account,
    @Nullable String region,
    @Nullable String uri,
    @Nullable String warehouse) {

  /** Key of the catalog list in the DuckDB config of the server. */
  public static final String SERVER_CONFIG_KEY = "iceberg-catalogs";

  static final String ICEBERG_CATALOG_NAME_KEY = "catalog-name";
  static final String ICEBERG_REST_CATALOG_IMPL = "org.apache.iceberg.rest.RESTCatalog";

  private static final String ICEBERG_HADOOP_CATALOG_IMPL =
      "org.apache.iceberg.hadoop.HadoopCatalog";
  private static final String HADOOP_CATALOG_TYPE = "hadoop";
  private static final String REST_CATALOG_TYPE = "rest";
  private static final String GLUE_ID_KEY = "glue.id";
  private static final String CLIENT_REGION_KEY = "client.region";
  private static final String URI_KEY = "uri";
  private static final String CALLER_ACCOUNT = ":";

  /** Connector options that make a REST catalog check who is calling, whatever their value. */
  private static final List<String> REST_AUTH_KEYS =
      List.of("credential", "token", "oauth2-server-uri");

  private static final String REST_SIGV4_ENABLED_KEY = "rest.sigv4-enabled";
  private static final String REST_AUTH_TYPE_KEY = "rest.auth.type";
  private static final String REST_AUTH_TYPE_NONE = "none";

  private static final String IO_IMPL_KEY = "io-impl";

  /** Prefixes of the connector options that say how the files of a table are reached. */
  private static final List<String> STORAGE_KEY_PREFIXES = List.of("s3.", "client.");

  private static final String FILE_SCHEME = "file://";

  /** Names DuckDB keeps for its own catalogs. */
  private static final Set<String> RESERVED_ALIASES = Set.of("memory", "system", "temp", "main");

  @Getter
  @RequiredArgsConstructor
  public enum Type {
    GLUE(IcebergCatalogConfig.TYPE_GLUE),
    REST(IcebergCatalogConfig.TYPE_REST);

    /** The {@code type} of the catalog in the server config. */
    private final String configValue;
  }

  /**
   * Returns the catalog DuckDB attaches for an Iceberg connector with these options, or empty when
   * DuckDB reads its tables by path.
   */
  public static Optional<DuckDbIcebergCatalog> of(Map<String, String> connectorOptions) {
    var alias = connectorOptions.getOrDefault(ICEBERG_CATALOG_NAME_KEY, FLINK_DEFAULT_CATALOG);

    if (isGlue(connectorOptions)) {
      return Optional.of(
          new DuckDbIcebergCatalog(
              alias,
              Type.GLUE,
              connectorOptions.getOrDefault(GLUE_ID_KEY, CALLER_ACCOUNT),
              connectorOptions.get(CLIENT_REGION_KEY),
              null,
              null));
    }

    if (isRest(connectorOptions)
        && connectorOptions.containsKey(URI_KEY)
        && !hasRestAuthentication(connectorOptions)) {
      return Optional.of(
          new DuckDbIcebergCatalog(
              alias,
              Type.REST,
              null,
              null,
              connectorOptions.get(URI_KEY),
              connectorOptions.get(ICEBERG_WAREHOUSE_KEY)));
    }

    return Optional.empty();
  }

  /**
   * Describes the catalog of these connector options when DuckDB can neither attach it nor rely on
   * the {@code version-hint.text} of a Hadoop catalog, so reading its tables by path depends on
   * version guessing. Empty for catalogs DuckDB attaches and for Hadoop catalogs.
   */
  public static Optional<String> describeIfReadByGuessing(Map<String, String> connectorOptions) {
    if (of(connectorOptions).isPresent() || isHadoop(connectorOptions)) {
      return Optional.empty();
    }
    if (isRest(connectorOptions)) {
      return Optional.of(
          connectorOptions.containsKey(URI_KEY)
              ? "a REST catalog with authentication"
              : "a REST catalog without '" + URI_KEY + "'");
    }

    var catalogImpl = connectorOptions.get(ICEBERG_CATALOG_IMPL_KEY);
    return Optional.of(
        catalogImpl != null
            ? "'%s': '%s'".formatted(ICEBERG_CATALOG_IMPL_KEY, catalogImpl)
            : "'%s': '%s'"
                .formatted(
                    ICEBERG_CATALOG_TYPE_KEY, connectorOptions.get(ICEBERG_CATALOG_TYPE_KEY)));
  }

  /**
   * Whether these options name a table that DuckDB can read by its path without guessing: a table
   * of a Hadoop catalog, which stores it in {@code <warehouse>/<database>/<table>} and keeps a
   * {@code version-hint.text} there. Unlike {@link #describeIfReadByGuessing}, this takes the
   * options as an {@code iceberg} connector reads them, where a table without a catalog type is in
   * a Hive catalog.
   */
  static boolean isReadByPath(Map<String, String> connectorOptions) {
    var catalogImpl = connectorOptions.get(ICEBERG_CATALOG_IMPL_KEY);
    var isHadoop =
        catalogImpl == null
            ? HADOOP_CATALOG_TYPE.equalsIgnoreCase(connectorOptions.get(ICEBERG_CATALOG_TYPE_KEY))
            : ICEBERG_HADOOP_CATALOG_IMPL.equals(catalogImpl);

    return isHadoop && connectorOptions.containsKey(ICEBERG_WAREHOUSE_KEY);
  }

  /**
   * Whether a table that DuckDB reads by its path, see {@link #isReadByPath}, is stored where the
   * server reads the tables of the pipeline: in the warehouse of the {@code iceberg} connector,
   * with no option of its own for reaching the files ({@code io-impl}, {@code s3.*}, {@code
   * client.*}) that the connector does not set to the same value. The compiler cannot tell whether
   * the server reaches another warehouse, e.g. on a file system that only Flink mounts or in a
   * bucket with its own credentials.
   *
   * @param tableOptions the connector options of the table
   * @param icebergConnector the options of the {@code iceberg} connector of the project
   */
  static boolean isInWarehouseOf(
      Map<String, String> tableOptions, Map<String, String> icebergConnector) {
    var warehouse = icebergConnector.get(ICEBERG_WAREHOUSE_KEY);
    var tableWarehouse = tableOptions.get(ICEBERG_WAREHOUSE_KEY);
    if (warehouse == null
        || tableWarehouse == null
        || !normalizeWarehouse(warehouse).equals(normalizeWarehouse(tableWarehouse))) {
      return false;
    }

    return tableOptions.entrySet().stream()
        .filter(option -> isStorageKey(option.getKey()))
        .allMatch(option -> option.getValue().equals(icebergConnector.get(option.getKey())));
  }

  private static boolean isStorageKey(String key) {
    return IO_IMPL_KEY.equals(key) || STORAGE_KEY_PREFIXES.stream().anyMatch(key::startsWith);
  }

  /** {@code file:///tmp/wh/} and {@code /tmp/wh} are the same warehouse. */
  private static String normalizeWarehouse(String warehouse) {
    var path =
        warehouse.startsWith(FILE_SCHEME) ? warehouse.substring(FILE_SCHEME.length()) : warehouse;

    return path.length() > 1 && path.endsWith("/") ? path.substring(0, path.length() - 1) : path;
  }

  /** DuckDB resolves these names to its own catalogs, whatever is attached under them. */
  public boolean hasReservedAlias() {
    return RESERVED_ALIASES.contains(alias.toLowerCase());
  }

  /** The catalog as an entry of {@link #SERVER_CONFIG_KEY} in the DuckDB config of the server. */
  public IcebergCatalogConfig toServerConfig() {
    var config = new IcebergCatalogConfig();
    config.setAlias(alias);
    config.setType(type.getConfigValue());
    config.setAccount(account);
    config.setRegion(region);
    config.setUri(uri);
    config.setWarehouse(warehouse);
    return config;
  }

  private static boolean isGlue(Map<String, String> connectorOptions) {
    return ICEBERG_GLUE_CATALOG_IMPL.equals(connectorOptions.get(ICEBERG_CATALOG_IMPL_KEY));
  }

  private static boolean isRest(Map<String, String> connectorOptions) {
    return ICEBERG_REST_CATALOG_IMPL.equals(connectorOptions.get(ICEBERG_CATALOG_IMPL_KEY))
        || REST_CATALOG_TYPE.equalsIgnoreCase(connectorOptions.get(ICEBERG_CATALOG_TYPE_KEY));
  }

  /** The Iceberg engine sets {@code catalog-type: hadoop} when the connector names no catalog. */
  private static boolean isHadoop(Map<String, String> connectorOptions) {
    var catalogImpl = connectorOptions.get(ICEBERG_CATALOG_IMPL_KEY);
    var catalogType = connectorOptions.get(ICEBERG_CATALOG_TYPE_KEY);

    return catalogImpl == null
        ? catalogType == null || HADOOP_CATALOG_TYPE.equalsIgnoreCase(catalogType)
        : ICEBERG_HADOOP_CATALOG_IMPL.equals(catalogImpl);
  }

  /**
   * Iceberg signs requests only for {@code rest.sigv4-enabled: true} and sends none of its
   * authentication for {@code rest.auth.type: none}. Any other value counts as authentication,
   * including a {@code ${VAR}} that the compiler does not resolve.
   */
  private static boolean hasRestAuthentication(Map<String, String> connectorOptions) {
    return REST_AUTH_KEYS.stream().anyMatch(connectorOptions::containsKey)
        || connectorOptions.keySet().stream().anyMatch(key -> key.startsWith("header."))
        || isSetToOtherThan(connectorOptions, REST_SIGV4_ENABLED_KEY, Boolean.FALSE.toString())
        || isSetToOtherThan(connectorOptions, REST_AUTH_TYPE_KEY, REST_AUTH_TYPE_NONE);
  }

  private static boolean isSetToOtherThan(
      Map<String, String> connectorOptions, String key, String value) {
    var actual = connectorOptions.get(key);
    return actual != null && !value.equalsIgnoreCase(actual.trim());
  }
}
