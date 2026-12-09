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

import com.datasqrl.server.config.JdbcConfig;
import com.datasqrl.util.DuckDbInitializer;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonArray;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.Tuple;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class DuckDbVertxDatabaseParameterConverterTest {

  private final VertxParamArgumentTypeMapper mapper = new VertxParamArgumentTypeMapper();

  static Stream<Arguments> listParameters() {
    return Stream.of(
        Arguments.of("BIGINT", List.of(1, 3L), "BIGINT", "['1', '2', '3']", List.of("1", "3")),
        Arguments.of(
            "DOUBLE", List.of(1, 2.5), "DOUBLE", "['1', '2', '2.5']", List.of("1.0", "2.5")),
        Arguments.of(
            "DECIMAL(20,0)",
            List.of(new BigDecimal("9007199254740993")),
            "DECIMAL(20,0)",
            "['9007199254740992', '9007199254740993', '9007199254740994']",
            List.of("9007199254740993")),
        Arguments.of(
            "DECIMAL(10,2)",
            List.of(1.25, "2"),
            "DECIMAL(10,2)",
            "['1.25', '1.5', '2']",
            List.of("1.25", "2.00")),
        Arguments.of(
            "DECIMAL(20,2)",
            List.of(1.0E7),
            "DECIMAL(20,2)",
            "['1000000', '10000000']",
            List.of("10000000.00")),
        Arguments.of("BIGINT", List.of(), "BIGINT", "['1', '2']", List.of()),
        Arguments.of("VARCHAR", List.of("a", "c"), "VARCHAR", "['a', 'b', 'c']", List.of("a", "c")),
        Arguments.of(
            "DATE",
            List.of("2024-01-02"),
            "DATE",
            "['2024-01-01', '2024-01-02']",
            List.of("2024-01-02")),
        Arguments.of(
            "TIMESTAMP",
            List.of("2024-01-01T10:00:00"),
            "TIMESTAMP",
            "['2024-01-01 10:00:00', '2024-01-01 11:00:00']",
            List.of("2024-01-01 10:00:00")),
        Arguments.of("INTEGER", List.of(1, 3), "INTEGER", "['1', '2', '3']", List.of("1", "3")),
        Arguments.of("SMALLINT", List.of(1, 3), "SMALLINT", "['1', '2', '3']", List.of("1", "3")),
        Arguments.of("TINYINT", List.of(1, 3), "TINYINT", "['1', '2', '3']", List.of("1", "3")),
        Arguments.of("BOOLEAN", List.of(true), "BOOLEAN", "['true', 'false']", List.of("true")),
        Arguments.of("FLOAT", List.of(1.5), "FLOAT", "['1.5', '2.5']", List.of("1.5")),
        Arguments.of("REAL", List.of(1.5), "FLOAT", "['1.5', '2.5']", List.of("1.5")),
        Arguments.of("CHAR", List.of("a"), "VARCHAR", "['a', 'b']", List.of("a")),
        Arguments.of(
            "TIME", List.of("10:00:00"), "TIME", "['10:00:00', '11:00:00']", List.of("10:00:00")),
        Arguments.of(
            "TIMESTAMP_WITH_LOCAL_TIME_ZONE",
            List.of("2024-01-01T12:00:00+02:00"),
            "TIMESTAMPTZ",
            "['2024-01-01 10:00:00+00', '2024-01-01 11:00:00+00']",
            List.of("2024-01-01 10:00:00+00")),
        Arguments.of(null, List.of(1, 2.5), "DOUBLE", "['1', '2', '2.5']", List.of("1.0", "2.5")),
        Arguments.of(
            null,
            List.of(new BigDecimal("9007199254740993")),
            "DECIMAL(20,0)",
            "['9007199254740992', '9007199254740993', '9007199254740994']",
            List.of("9007199254740993")),
        Arguments.of(
            null,
            List.of(new BigInteger("170141183460469231731687303715884105727")),
            "HUGEINT",
            "['1', '170141183460469231731687303715884105727']",
            List.of("170141183460469231731687303715884105727")));
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("listParameters")
  void givenListParameter_whenDuckDbFiltersByBareParameter_thenMatchesListedValues(
      String elementSqlType,
      List<?> list,
      String columnType,
      String columnValues,
      List<String> expected)
      throws Exception {
    var param =
        mapper.map(
            list, Optional.of("ARRAY"), Optional.ofNullable(elementSqlType), DatabaseType.DUCKDB);
    var sql =
        """
        SELECT CAST(v AS VARCHAR) AS v
        FROM (SELECT CAST(unnest(%s) AS %s) AS v)
        WHERE array_contains(?, v)
        ORDER BY 1
        """
            .formatted(columnValues, columnType);

    var matches = new ArrayList<String>();
    try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
      // TIMESTAMPTZ values are rendered in the session time zone
      try (var setup = connection.createStatement()) {
        setup.execute("SET TimeZone = 'UTC'");
      }
      try (var statement = connection.prepareStatement(sql)) {
        statement.setObject(1, param);
        try (var rows = statement.executeQuery()) {
          while (rows.next()) {
            matches.add(rows.getString("v"));
          }
        }
      }
    }

    assertThat(matches).containsExactlyElementsOf(expected);
  }

  @Test
  void givenListArgumentAndJwtArrayClaim_whenDuckDbQueryBindsThem_thenFiltersByBothLists()
      throws Exception {
    var vertx = Vertx.vertx();
    var conf = new JdbcConfig.DuckDbConfig();
    conf.setUrl("jdbc:duckdb:");
    var dataSource =
        new DuckDbDataSource(conf.getUrl(), new DuckDbInitializer(conf).buildInitSql());
    var pool = JdbcClientsConfig.createDuckDbPool(vertx, dataSource, conf, new PoolOptions());
    await(
        pool.query(
                """
                CREATE TABLE rollup AS
                SELECT * FROM (VALUES ('d1', 'g1'), ('d2', 'g1'), ('d3', 'g2')) t(deploymentId, dataGroupId)
                """)
            .execute());
    var deploymentIds =
        mapper.map(
            List.of("d1", "d3"), Optional.of("ARRAY"), Optional.of("VARCHAR"), DatabaseType.DUCKDB);
    var authDataGroupIds =
        mapper.map(
            new JsonArray().add("g1"),
            Optional.of("ARRAY"),
            Optional.of("VARCHAR"),
            DatabaseType.DUCKDB);

    var rows =
        await(
            pool.preparedQuery(
                    """
                    SELECT deploymentId FROM rollup
                    WHERE array_contains(?, dataGroupId) AND array_contains(?, deploymentId)
                    """)
                .execute(Tuple.of(authDataGroupIds, deploymentIds)));

    assertThat(rows).extracting(row -> row.getString("deploymentId")).containsExactly("d1");

    await(pool.close());
    await(vertx.close());
    dataSource.close();
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(10, SECONDS);
  }
}
