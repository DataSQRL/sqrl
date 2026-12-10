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
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.core.net.NetClientOptions;
import io.vertx.jdbcclient.JDBCConnectOptions;
import io.vertx.jdbcclient.JDBCPool;
import io.vertx.jdbcclient.impl.FakeDriver;
import io.vertx.jdbcclient.impl.FakeSqlConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.SqlClient;
import java.sql.SQLException;
import java.util.Map;
import java.util.Optional;
import javax.sql.DataSource;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;

/**
 * Configuration class responsible for creating and managing database clients for different database
 * types (PostgreSQL, DuckDB, Snowflake).
 */
@RequiredArgsConstructor
@Slf4j
public class JdbcClientsConfig {

  private final Vertx vertx;
  private final ServerConfig config;

  /**
   * Creates a map of database clients for all configured database types. The DuckDB client belongs
   * to the server, which passes the same one to every API version.
   */
  public Map<DatabaseType, SqlClient> createClients(Optional<SqlClient> duckDbClient) {
    var clientsMapBuilder = ImmutableMap.<DatabaseType, SqlClient>builder();

    // PostgreSQL is always required and initializes synchronously
    clientsMapBuilder.put(DatabaseType.POSTGRES, initPostgresSqlClient());

    duckDbClient.ifPresent(client -> clientsMapBuilder.put(DatabaseType.DUCKDB, client));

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

  /** Opens the DuckDB database of the server and runs the init SQL on it. */
  public static DuckDbDataSource createDuckDbDataSource(JdbcConfig.DuckDbConfig conf)
      throws SQLException {
    // No need for Class.forName() - DuckDB JDBC driver auto-registers via JDBC 4.0+ ServiceLoader
    var initSql = new DuckDbInitializer(conf).buildInitSql();
    log.debug("DuckDB init SQL: {}", initSql);

    return new DuckDbDataSource(conf.getUrl(), initSql);
  }

  /**
   * Creates a pool of {@code pool-size} duplicated connections to the DuckDB database of {@code
   * dataSource}, so queries run concurrently and share the database's settings and {@code
   * memory_limit}.
   */
  public static Pool createDuckDbPool(
      Vertx vertx, DuckDbDataSource dataSource, JdbcConfig.DuckDbConfig conf, PoolOptions base) {
    var poolOptions =
        new PoolOptions(base)
            .setName("duckdb-pool")
            .setMaxSize(conf.getPoolSize())
            .setMaxLifetime(0)
            .setIdleTimeout(0);

    return duckDbPool(vertx, dataSource, poolOptions);
  }

  /**
   * Creates a pool on a DuckDB data source that decodes with {@link NestedTypeJdbcDecoder}, as no
   * other pool does. {@link JDBCPool#pool(Vertx, DataSource, PoolOptions)} cannot set a decoder, so
   * this builds the pool the way that method does, with the decoder in the connect options.
   */
  static Pool duckDbPool(Vertx vertx, DataSource dataSource, PoolOptions poolOptions) {
    var connectOptions =
        new JDBCConnectOptions()
            .setExtraConfig(
                new JsonObject().put("decoderCls", NestedTypeJdbcDecoder.class.getName()));

    return new FakeDriver(dataSource::getConnection)
        .createPool(
            vertx,
            () -> Future.succeededFuture(new FakeSqlConnectOptions(connectOptions)),
            poolOptions,
            new NetClientOptions(),
            null);
  }

  private SqlClient initPostgresSqlClient() {
    var poolOptions = new PoolOptions(this.config.getPoolOptions()).setName("postgres-pool");
    // Note: setPipelined() method was removed in Vert.x 5, pipelining is now always enabled
    return Pool.pool(vertx, this.config.getPgConnectOptions(), poolOptions);
  }
}
