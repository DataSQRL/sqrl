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
package com.datasqrl.server.jdbc;

import com.datasqrl.server.config.JdbcConfig;
import com.datasqrl.server.config.ServerConfig;
import com.datasqrl.util.DuckDbInitializer;
import com.google.common.collect.ImmutableMap;
import io.vertx.core.Vertx;
import io.vertx.jdbcclient.JDBCConnectOptions;
import io.vertx.jdbcclient.JDBCPool;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.SqlClient;
import java.sql.SQLException;
import java.util.Map;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;

/**
 * Configuration class responsible for creating and managing database clients for different database
 * types (PostgreSQL, DuckDB, Snowflake).
 */
@RequiredArgsConstructor
@Slf4j
public class JdbcClientsConfig implements AutoCloseable {

  static final String DUCKDB_POOL_NAME = "duckdb-pool";

  private final Vertx vertx;
  private final ServerConfig config;

  /** This API version's share of the DuckDB database that all API versions read through. */
  private DuckDbDataSource duckDbDataSource;

  /** Creates a map of database clients for all configured database types. */
  public Map<DatabaseType, SqlClient> createClients() {
    var clientsMapBuilder = ImmutableMap.<DatabaseType, SqlClient>builder();

    // PostgreSQL is always required and initializes synchronously
    clientsMapBuilder.put(DatabaseType.POSTGRES, initPostgresSqlClient());

    // DuckDB initializes synchronously
    initDuckdbSqlClient().ifPresent(client -> clientsMapBuilder.put(DatabaseType.DUCKDB, client));

    // Snowflake initializes synchronously
    initSnowflakeClient()
        .ifPresent(client -> clientsMapBuilder.put(DatabaseType.SNOWFLAKE, client));

    return clientsMapBuilder.build();
  }

  @SneakyThrows
  private Optional<SqlClient> initSnowflakeClient() {
    var snowflakeConf = config.getSnowflakeConfig();
    if (snowflakeConf == null) {
      return Optional.empty();
    }

    // No need for Class.forName() - Snowflake JDBC driver auto-registers via JDBC 4.0+
    // ServiceLoader
    var url = snowflakeConf.getUrl();
    url += "?CLIENT_SESSION_KEEP_ALIVE=true";

    return Optional.of(
        JDBCPool.pool(
            vertx,
            new JDBCConnectOptions().setJdbcUrl(url).setMetricsName("snowflake"),
            new PoolOptions(this.config.getPoolOptions()).setName("snowflake-pool")));
  }

  @SneakyThrows
  private Optional<SqlClient> initDuckdbSqlClient() {
    var duckDbConf = config.getDuckDbConfig();
    if (duckDbConf == null) {
      return Optional.empty();
    }

    // No need for Class.forName() - DuckDB JDBC driver auto-registers via JDBC 4.0+ ServiceLoader
    var initSql = new DuckDbInitializer(duckDbConf).buildInitSql();
    log.debug("DuckDB init SQL: {}", initSql);

    duckDbDataSource = DuckDbDataSource.shared(duckDbConf.getUrl(), initSql);

    return Optional.of(
        createDuckDbPool(vertx, duckDbDataSource, duckDbConf, this.config.getPoolOptions()));
  }

  /**
   * Creates the pool of {@code pool-size} duplicated connections to the DuckDB database of {@code
   * dataSource}, or returns the one another API version of this server created. Vert.x closes a
   * shared pool when its last user closes it.
   */
  static Pool createDuckDbPool(
      Vertx vertx, DuckDbDataSource dataSource, JdbcConfig.DuckDbConfig conf, PoolOptions base) {
    var poolOptions =
        new PoolOptions(base)
            .setName(DUCKDB_POOL_NAME)
            .setShared(true)
            .setMaxSize(conf.getPoolSize())
            .setMaxLifetime(0)
            .setIdleTimeout(0);

    return JDBCPool.pool(vertx, dataSource, poolOptions);
  }

  /**
   * Gives up this API version's use of the DuckDB database. The pools are closed by Vert.x when the
   * verticle that created them stops.
   */
  @Override
  public void close() throws SQLException {
    if (duckDbDataSource != null) {
      duckDbDataSource.close();
      duckDbDataSource = null;
    }
  }

  private SqlClient initPostgresSqlClient() {
    var poolOptions = new PoolOptions(this.config.getPoolOptions()).setName("postgres-pool");
    // Note: setPipelined() method was removed in Vert.x 5, pipelining is now always enabled
    return Pool.pool(vertx, this.config.getPgConnectOptions(), poolOptions);
  }
}
