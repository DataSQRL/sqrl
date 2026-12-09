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
package com.datasqrl.server.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class SqlTypeConverterTest {

  @ParameterizedTest
  @MethodSource("scalarValues")
  void givenRegisteredSqlType_whenConverting_thenReturnsExpectedJavaValue(
      String sqlType, Object value, Object expected) {
    assertThat(SqlTypeConverter.convert(value, sqlType)).isEqualTo(expected);
  }

  @ParameterizedTest
  @MethodSource("unreadableValues")
  void givenUnreadableValue_whenConverting_thenNamesValueAndSqlType(
      String sqlType, Object value, String expectedMessage) {
    assertThatThrownBy(() -> SqlTypeConverter.convert(value, sqlType))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(expectedMessage);
  }

  private static Stream<Arguments> unreadableValues() {
    return Stream.of(
        Arguments.of("BIGINT", "text", "Value [text] can not be converted to BIGINT"),
        Arguments.of("BIGINT", "1e3", "Value [1e3] can not be converted to BIGINT"),
        Arguments.of("INTEGER", "4294967306", "Value [4294967306] can not be converted to INTEGER"),
        Arguments.of("INTEGER", 4294967306L, "Value [4294967306] can not be converted to INTEGER"),
        Arguments.of("SMALLINT", 70000, "Value [70000] can not be converted to SMALLINT"),
        Arguments.of("TINYINT", "128", "Value [128] can not be converted to TINYINT"),
        Arguments.of(
            "BOOLEAN", "not-a-boolean", "Value [not-a-boolean] can not be converted to BOOLEAN"),
        Arguments.of("BOOLEAN", "2", "Value [2] can not be converted to BOOLEAN"),
        Arguments.of("BOOLEAN", " true", "Value [ true] can not be converted to BOOLEAN"),
        Arguments.of("DECIMAL", "1,5", "Value [1,5] can not be converted to DECIMAL"),
        Arguments.of("DATE", "2025-13-01", "Value [2025-13-01] can not be converted to DATE"),
        Arguments.of(
            "TIMESTAMP_WITH_LOCAL_TIME_ZONE",
            "yesterday",
            "Value [yesterday] can not be converted to TIMESTAMP_WITH_LOCAL_TIME_ZONE"));
  }

  private static Stream<Arguments> scalarValues() {
    return Stream.of(
        Arguments.of("INTEGER", "42", 42),
        Arguments.of("INTEGER", 42L, 42),
        Arguments.of("INTEGER", " 42 ", 42),
        Arguments.of("BIGINT", "42", 42L),
        Arguments.of("BIGINT", "-1.9", -1L),
        Arguments.of("BIGINT", 1.9D, 1L),
        Arguments.of("SMALLINT", "42", (short) 42),
        Arguments.of("TINYINT", "42", (byte) 42),
        Arguments.of("FLOAT", "4.2", 4.2F),
        Arguments.of("REAL", "4.2", 4.2F),
        Arguments.of("DOUBLE", "4.2", 4.2D),
        Arguments.of("DECIMAL", "4.20", new BigDecimal("4.20")),
        Arguments.of("DECIMAL", 1.0E7, new BigDecimal("10000000")),
        Arguments.of("DECIMAL", new BigDecimal("1E+7"), new BigDecimal("10000000")),
        Arguments.of("BOOLEAN", "true", true),
        Arguments.of("BOOLEAN", "Yes", true),
        Arguments.of("BOOLEAN", "t", true),
        Arguments.of("BOOLEAN", "1", true),
        Arguments.of("BOOLEAN", "FALSE", false),
        Arguments.of("BOOLEAN", "n", false),
        Arguments.of("BOOLEAN", "0", false),
        Arguments.of("BOOLEAN", false, false),
        Arguments.of("CHAR", 42, "42"),
        Arguments.of("DATE", "2025-09-09", LocalDate.parse("2025-09-09")),
        Arguments.of("TIME", "10:15:30", LocalTime.parse("10:15:30")),
        Arguments.of(
            "TIME_WITH_LOCAL_TIME_ZONE", "10:15:30+02:00", OffsetTime.parse("10:15:30+02:00")),
        Arguments.of(
            "TIME_WITH_LOCAL_TIME_ZONE",
            OffsetDateTime.parse("2025-09-09T10:15:30+02:00"),
            OffsetTime.parse("10:15:30+02:00")),
        Arguments.of(
            "TIMESTAMP", "2025-09-09T10:15:30", LocalDateTime.parse("2025-09-09T10:15:30")),
        Arguments.of(
            "TIMESTAMP_WITH_LOCAL_TIME_ZONE",
            "2025-09-09T10:15:30+02:00",
            OffsetDateTime.parse("2025-09-09T10:15:30+02:00")),
        Arguments.of(
            "TIMESTAMP_WITH_LOCAL_TIME_ZONE",
            "2025-09-09T10:15:30",
            OffsetDateTime.parse("2025-09-09T10:15:30Z")));
  }
}
