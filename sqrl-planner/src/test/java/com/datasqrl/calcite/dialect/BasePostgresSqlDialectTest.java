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
package com.datasqrl.calcite.dialect;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.stream.Stream;
import org.apache.calcite.sql.SqlDialect;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.TimestampString;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class BasePostgresSqlDialectTest {

  @ParameterizedTest
  @MethodSource("dialects")
  void givenTimestampLtzLiteral_whenUnparse_thenWritesTimestampWithTimeZoneInUtc(
      SqlDialect dialect) {
    var literal =
        SqlLiteral.createTimestamp(
            SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE,
            new TimestampString("2024-01-02 03:04:05.123"),
            3,
            SqlParserPos.ZERO);

    assertThat(literal.toSqlString(dialect).getSql())
        .isEqualTo("TIMESTAMP WITH TIME ZONE '2024-01-02 03:04:05.123+00'");
  }

  @ParameterizedTest
  @MethodSource("dialects")
  void givenTimestampLiteral_whenUnparse_thenWritesTimestamp(SqlDialect dialect) {
    var literal =
        SqlLiteral.createTimestamp(
            SqlTypeName.TIMESTAMP,
            new TimestampString("2024-01-02 03:04:05"),
            0,
            SqlParserPos.ZERO);

    assertThat(literal.toSqlString(dialect).getSql()).isEqualTo("TIMESTAMP '2024-01-02 03:04:05'");
  }

  static Stream<SqlDialect> dialects() {
    return Stream.of(ExtendedPostgresSqlDialect.DEFAULT, DuckDbSqlDialect.DEFAULT);
  }
}
