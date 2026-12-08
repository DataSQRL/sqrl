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

import static org.assertj.core.api.Assertions.assertThat;

import io.vertx.core.json.JsonArray;
import java.sql.Array;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class VertxParamArgumentTypeMapperTest {

  private final VertxParamArgumentTypeMapper mapper = new VertxParamArgumentTypeMapper();

  @Test
  void givenPostgresTimestamp_whenMapping_thenReturnsUtcOffsetDateTime() {
    var result =
        mapper.map(
            "2025-09-09T10:15:30",
            Optional.of("TIMESTAMP"),
            Optional.empty(),
            DatabaseType.POSTGRES);

    assertThat(result).isEqualTo(OffsetDateTime.of(2025, 9, 9, 10, 15, 30, 0, ZoneOffset.UTC));
  }

  @Test
  void givenDuckdbTimestamp_whenMapping_thenReturnsLocalDateTime() {
    var result =
        mapper.map(
            "2025-09-09T10:15:30", Optional.of("TIMESTAMP"), Optional.empty(), DatabaseType.DUCKDB);

    assertThat(result).isEqualTo(LocalDateTime.of(2025, 9, 9, 10, 15, 30));
  }

  @Test
  void givenPostgresList_whenMapping_thenReturnsPlainArray() {
    var result =
        mapper.map(
            List.of("a", "b"), Optional.of("ARRAY"), Optional.of("VARCHAR"), DatabaseType.POSTGRES);

    assertThat(result).isEqualTo(new Object[] {"a", "b"});
  }

  @Test
  void givenPostgresIntegerJsonArray_whenMapping_thenReturnsUnconvertedElements() {
    var result =
        mapper.map(
            new JsonArray().add(1).add(2),
            Optional.of("ARRAY"),
            Optional.of("BIGINT"),
            DatabaseType.POSTGRES);

    assertThat(result).isEqualTo(new Object[] {1, 2});
  }

  @Test
  void givenDuckdbIntegerList_whenMapping_thenReturnsBigintSqlArray() throws Exception {
    var duckdbArray =
        (Array)
            mapper.map(List.of(1, 2L), Optional.of("ARRAY"), Optional.empty(), DatabaseType.DUCKDB);

    assertThat(duckdbArray.getBaseTypeName()).isEqualTo("BIGINT");
    assertThat((Object[]) duckdbArray.getArray()).containsExactly(1L, 2L);
  }

  @Test
  void givenDuckdbEmptyList_whenMapping_thenReturnsVarcharSqlArray() throws Exception {
    var result =
        (Array) mapper.map(List.of(), Optional.of("ARRAY"), Optional.empty(), DatabaseType.DUCKDB);

    assertThat(result.getBaseTypeName()).isEqualTo("VARCHAR");
    assertThat((Object[]) result.getArray()).isEmpty();
  }

  @Test
  void givenRegisteredDatabaseConverter_whenMapping_thenUsesRegisteredConverter() {
    var mapper =
        new VertxParamArgumentTypeMapper(
            Map.of(DatabaseType.SNOWFLAKE, (param, sqlType, elementSqlType) -> "snowflake-value"),
            (param, sqlType, elementSqlType) -> param);

    var result = mapper.map("value", Optional.empty(), Optional.empty(), DatabaseType.SNOWFLAKE);

    assertThat(result).isEqualTo("snowflake-value");
  }
}
