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

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.jdbcclient.JDBCPool;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Reads rows the way the server does: through a JDBC pool on a {@link DuckDbDataSource} and {@code
 * Row.toJson()}.
 */
class NestedTypeJdbcDecoderTest {

  private Vertx vertx;
  private DuckDbDataSource dataSource;
  private Pool pool;

  @BeforeEach
  void setUp() throws Exception {
    vertx = Vertx.vertx();
    dataSource = new DuckDbDataSource("jdbc:duckdb:", "SET GLOBAL TimeZone='Europe/Budapest'");
    pool = JdbcClientsConfig.duckDbPool(vertx, dataSource, new PoolOptions().setMaxSize(1));
  }

  @AfterEach
  void tearDown() throws Exception {
    await(vertx.close());
    dataSource.close();
  }

  @Test
  void givenStructColumn_whenRead_thenJsonObjectWithFieldNames() throws Exception {
    assertThat(read("SELECT {'city': 'Paris', 'zip': 75001} AS addr").encode())
        .isEqualTo("{\"addr\":{\"city\":\"Paris\",\"zip\":75001}}");
  }

  @Test
  void givenListOfStructs_whenRead_thenJsonArrayOfObjects() throws Exception {
    assertThat(read("SELECT [{'sku': 'a', 'qty': 1}, {'sku': 'b', 'qty': 2}] AS items").encode())
        .isEqualTo("{\"items\":[{\"sku\":\"a\",\"qty\":1},{\"sku\":\"b\",\"qty\":2}]}");
  }

  @Test
  void givenMapColumn_whenRead_thenJsonObjectWithMapKeys() throws Exception {
    assertThat(read("SELECT MAP {'k1': 1, 'k2': 2} AS attrs, MAP {7: 'seven'} AS by_id").encode())
        .isEqualTo("{\"attrs\":{\"k1\":1,\"k2\":2},\"by_id\":{\"7\":\"seven\"}}");
  }

  @Test
  void givenNestedValues_whenRead_thenEveryLevelIsJson() throws Exception {
    var row =
        read(
            "SELECT {'tags': ['x', 'y'], 'inner': {'price': 1.50::DECIMAL(5,2), 'none': NULL::INTEGER},"
                + " 'counts': MAP {'a': [1, 2]}, 'grid': [[{'n': 1}], []]} AS deep");

    assertThat(row.encode())
        .isEqualTo(
            "{\"deep\":{\"tags\":[\"x\",\"y\"],\"inner\":{\"price\":1.50,\"none\":null},"
                + "\"counts\":{\"a\":[1,2]},\"grid\":[[{\"n\":1}],[]]}}");
  }

  @Test
  void givenTemporalValuesInsideStruct_whenRead_thenSameFormAsTopLevelColumns() throws Exception {
    var row =
        read(
            "SELECT TIMESTAMPTZ '2026-12-08 12:34:56.123+00' AS at, DATE '2026-12-08' AS day,"
                + " TIMESTAMP '2026-12-08 12:34:56' AS local,"
                + " {'at': TIMESTAMPTZ '2026-12-08 12:34:56.123+00', 'day': DATE '2026-12-08',"
                + " 'local': TIMESTAMP '2026-12-08 12:34:56'} AS s");

    var nested = row.getJsonObject("s");
    assertThat(nested.getString("at")).isEqualTo(row.getString("at")).endsWith("Z");
    assertThat(nested.getString("day")).isEqualTo(row.getString("day")).isEqualTo("2026-12-08");
    assertThat(nested.getString("local")).isEqualTo(row.getString("local"));
  }

  @Test
  void givenNullStructAndPlainColumns_whenRead_thenUnchanged() throws Exception {
    assertThat(
            read("SELECT NULL::STRUCT(a INTEGER) AS missing, [1, 2] AS plain, 'x' AS s").encode())
        .isEqualTo("{\"missing\":null,\"plain\":[1,2],\"s\":\"x\"}");
  }

  @Test
  void givenPlainJdbcPool_whenReadStruct_thenNotDecodedAsJson() throws Exception {
    var plainPool = JDBCPool.pool(vertx, dataSource, new PoolOptions().setMaxSize(1));

    assertThat(read(plainPool, "SELECT {'city': 'Paris'} AS addr").getValue("addr"))
        .isNotInstanceOf(JsonObject.class);
  }

  private JsonObject read(String sql) throws Exception {
    return read(pool, sql);
  }

  private static JsonObject read(Pool pool, String sql) throws Exception {
    return await(pool.preparedQuery(sql).execute()).iterator().next().toJson();
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(10, SECONDS);
  }
}
