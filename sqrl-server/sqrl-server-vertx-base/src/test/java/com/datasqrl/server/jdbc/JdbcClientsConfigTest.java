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

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.datasqrl.server.config.JdbcConfig;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.PoolOptions;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class JdbcClientsConfigTest {

  private Vertx vertx;
  private DuckDbDataSource dataSource;

  @BeforeEach
  void setUp() throws Exception {
    vertx = Vertx.vertx();
    dataSource = new DuckDbDataSource("jdbc:duckdb:", "SELECT 1");
  }

  @AfterEach
  void tearDown() throws Exception {
    await(vertx.close());
    dataSource.close();
  }

  @Test
  void givenPoolSizeTwo_whenTwoConnectionsHeldAtOnce_thenBothUseOneDatabase() throws Exception {
    var pool = JdbcClientsConfig.createDuckDbPool(vertx, dataSource, conf(2), new PoolOptions());

    var first = await(pool.getConnection());
    await(first.query("CREATE TABLE t AS SELECT 42 AS v").execute());
    // A pool of one connection would time out here, because first is still held
    var second = await(pool.getConnection());
    var rows = await(second.query("SELECT v FROM t").execute());

    assertThat(rows.size()).isEqualTo(1);
    assertThat(rows.iterator().next().getInteger("v")).isEqualTo(42);

    await(first.close());
    await(second.close());
    await(pool.close());
  }

  @Test
  void givenTwoApiVersions_whenOneHoldsTheOnlyConnection_thenTheOtherWaitsForIt() throws Exception {
    var base = new PoolOptions().setConnectionTimeout(300).setConnectionTimeoutUnit(MILLISECONDS);
    var v1 = JdbcClientsConfig.createDuckDbPool(vertx, dataSource, conf(1), base);
    var v2 = JdbcClientsConfig.createDuckDbPool(vertx, dataSource, conf(1), base);

    var held = await(v1.getConnection());
    await(held.query("CREATE TABLE t AS SELECT 42 AS v").execute());

    // pool-size counts the queries of all API versions: v2 has no connection of its own
    assertThatThrownBy(() -> await(v2.getConnection()))
        .isInstanceOf(ExecutionException.class)
        .hasMessageContaining("Timeout");

    await(held.close());
    var rows = await(v2.query("SELECT v FROM t").execute());
    assertThat(rows.iterator().next().getInteger("v")).isEqualTo(42);

    await(v1.close());
    await(v2.close());
  }

  @Test
  void givenTwoApiVersions_whenOneClosesItsPool_thenTheOtherStillQueries() throws Exception {
    var v1 = JdbcClientsConfig.createDuckDbPool(vertx, dataSource, conf(1), new PoolOptions());
    var v2 = JdbcClientsConfig.createDuckDbPool(vertx, dataSource, conf(1), new PoolOptions());
    await(v1.query("CREATE TABLE t AS SELECT 42 AS v").execute());

    await(v1.close());

    var rows = await(v2.query("SELECT v FROM t").execute());
    assertThat(rows.iterator().next().getInteger("v")).isEqualTo(42);

    await(v2.close());
  }

  private static JdbcConfig.DuckDbConfig conf(int poolSize) {
    var conf = new JdbcConfig.DuckDbConfig();
    conf.setUrl("jdbc:duckdb:");
    conf.setPoolSize(poolSize);
    return conf;
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(10, SECONDS);
  }
}
