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

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.function.Function;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.apache.flink.table.api.TableException;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.data.binary.BinaryStringDataUtil;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class SqlTypeConverter {

  /**
   * Maps a SQL type name from a Calcite {@code RelDataType} to the corresponding Java class.
   *
   * @param sqlTypeName the SQL type name as returned by {@code
   *     RelDataType#getSqlTypeName().name()};
   * @return the corresponding Java class, or {@code null} if {@code sqlTypeName} is {@code null}
   */
  public static Class<?> sqlTypeNameToJavaClass(String sqlTypeName) {
    if (sqlTypeName == null) {
      return null;
    }

    return switch (sqlTypeName) {
      case "INTEGER" -> Integer.class;
      case "BIGINT" -> Long.class;
      case "SMALLINT" -> Short.class;
      case "TINYINT" -> Byte.class;
      case "FLOAT", "REAL" -> Float.class;
      case "DOUBLE" -> Double.class;
      case "DECIMAL" -> BigDecimal.class;
      case "BOOLEAN" -> Boolean.class;
      case "DATE" -> LocalDate.class;
      case "TIME" -> LocalTime.class;
      case "TIME_WITH_LOCAL_TIME_ZONE" -> OffsetTime.class;
      case "TIMESTAMP" -> LocalDateTime.class;
      case "TIMESTAMP_WITH_LOCAL_TIME_ZONE", "TIMESTAMP_WITH_TIME_ZONE" -> OffsetDateTime.class;
      case "CHAR", "VARCHAR" -> String.class;
      default -> String.class;
    };
  }

  /**
   * Converts a JSON-compatible parameter value to the Java type expected for the SQL type.
   *
   * @throws IllegalArgumentException when the value can't be read as the SQL type, like the claim
   *     "text" for a BIGINT parameter
   */
  public static Object convert(Object value, String sqlTypeName) {
    if (value == null || sqlTypeName == null) {
      return value;
    }

    try {
      return convertValue(value, sqlTypeName);
    } catch (NumberFormatException
        | ArithmeticException
        | DateTimeParseException
        | TableException e) {
      throw new IllegalArgumentException(
          "Value [%s] can not be converted to %s".formatted(value, sqlTypeName), e);
    }
  }

  private static Object convertValue(Object value, String sqlTypeName) {
    return switch (sqlTypeName) {
      case "INTEGER" -> integer(value, BigDecimal::intValueExact, BinaryStringDataUtil::toInt);
      case "BIGINT" -> integer(value, BigDecimal::longValueExact, BinaryStringDataUtil::toLong);
      case "SMALLINT" -> integer(value, BigDecimal::shortValueExact, BinaryStringDataUtil::toShort);
      case "TINYINT" -> integer(value, BigDecimal::byteValueExact, BinaryStringDataUtil::toByte);
      case "FLOAT", "REAL" -> number(value).floatValue();
      case "DOUBLE" -> number(value).doubleValue();
      case "DECIMAL" -> decimal(value);
      case "BOOLEAN" -> toBoolean(value);
      case "DATE" -> value instanceof LocalDate ? value : LocalDate.parse(value.toString());
      case "TIME" -> value instanceof LocalTime ? value : LocalTime.parse(value.toString());
      case "TIME_WITH_LOCAL_TIME_ZONE" -> toOffsetTime(value);
      case "TIMESTAMP" -> toLocalDateTime(value);
      case "TIMESTAMP_WITH_LOCAL_TIME_ZONE", "TIMESTAMP_WITH_TIME_ZONE" -> toOffsetDateTime(value);
      case "CHAR", "VARCHAR" -> value.toString();
      default -> value;
    };
  }

  private static Number number(Object value) {
    return value instanceof Number number ? number : new BigDecimal(value.toString());
  }

  /**
   * Reads a decimal with a scale of at least 0. A Double like 1.0E7 reads with scale -6, which
   * DuckDB's driver rejects.
   */
  private static BigDecimal decimal(Object value) {
    var decimal =
        value instanceof BigDecimal bigDecimal ? bigDecimal : new BigDecimal(value.toString());

    return decimal.scale() < 0 ? decimal.setScale(0) : decimal;
  }

  /**
   * Reads a string like Flink's CAST to an integer type, which trims it and drops a fraction. A
   * number loses its fraction too, and fails when it is out of the range of the type.
   */
  private static <T> T integer(
      Object value, Function<BigDecimal, T> fromNumber, Function<BinaryStringData, T> fromString) {
    if (value instanceof Number number) {
      return fromNumber.apply(new BigDecimal(number.toString()).setScale(0, RoundingMode.DOWN));
    }

    return fromString.apply(BinaryStringData.fromString(value.toString()).trim());
  }

  /** Reads a string like Flink's CAST to BOOLEAN: true, t, yes, y or 1, false, f, no, n or 0. */
  private static Boolean toBoolean(Object value) {
    if (value instanceof Boolean bool) {
      return bool;
    }

    return BinaryStringDataUtil.toBoolean(BinaryStringData.fromString(value.toString()));
  }

  private static LocalDateTime toLocalDateTime(Object value) {
    if (value instanceof LocalDateTime localDateTime) {
      return localDateTime;
    }

    if (value instanceof OffsetDateTime offsetDateTime) {
      return offsetDateTime.toLocalDateTime();
    }

    return LocalDateTime.parse(value.toString());
  }

  private static OffsetTime toOffsetTime(Object value) {
    if (value instanceof OffsetTime offsetTime) {
      return offsetTime;
    }

    if (value instanceof OffsetDateTime offsetDateTime) {
      return offsetDateTime.toOffsetTime();
    }

    return OffsetTime.parse(value.toString());
  }

  private static OffsetDateTime toOffsetDateTime(Object value) {
    if (value instanceof OffsetDateTime offsetDateTime) {
      return offsetDateTime;
    }

    if (value instanceof LocalDateTime localDateTime) {
      return localDateTime.atOffset(ZoneOffset.UTC);
    }

    try {
      return OffsetDateTime.parse(value.toString());
    } catch (DateTimeParseException e) {
      return LocalDateTime.parse(value.toString()).atOffset(ZoneOffset.UTC);
    }
  }
}
