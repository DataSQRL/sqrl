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

import com.datasqrl.server.util.SqlTypeConverter;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import org.duckdb.user.DuckDBUserArray;

/**
 * Binds lists as {@link DuckDBUserArray}, because DuckDB's JDBC driver rejects plain Java arrays.
 * The array takes the element type that the plan declares, and each element is converted to it. An
 * empty list binds with that type too. Plans from older compilers have no element type: then the
 * type comes from the elements, and a mix of numbers takes the widest type. That is DOUBLE when a
 * floating-point number is in the mix, or when a decimal needs more than 38 digits, and a DOUBLE
 * can lose digits.
 */
@RequiredArgsConstructor(access = AccessLevel.PACKAGE)
final class DuckDbVertxDatabaseParameterConverter implements VertxDatabaseParameterConverter {

  private static final int MAX_DECIMAL_PRECISION = 38;
  private static final List<String> NUMERIC_TYPES_BY_WIDTH =
      List.of("BIGINT", "HUGEINT", "DECIMAL", "DOUBLE");

  private final VertxDatabaseParameterConverter delegate;

  @Override
  public Object convert(Object param, Optional<String> sqlType, Optional<String> elementSqlType) {
    var converted = delegate.convert(param, sqlType, elementSqlType);
    if (converted instanceof Object[] elements) {
      return elementSqlType
          .flatMap(type -> declaredArray(type, elements))
          .orElseGet(() -> inferredArray(elements));
    }

    return converted;
  }

  private static Optional<DuckDBUserArray> declaredArray(String sqlType, Object[] elements) {
    return duckDbTypeName(sqlType)
        .map(duckDbType -> toDuckDbArray(duckDbType, baseTypeName(sqlType), elements));
  }

  private static DuckDBUserArray inferredArray(Object[] elements) {
    var duckDbType = inferDuckDbElementTypeName(elements);
    return toDuckDbArray(duckDbType, baseTypeName(duckDbType), elements);
  }

  private static DuckDBUserArray toDuckDbArray(
      String duckDbType, String elementType, Object[] elements) {
    var converted =
        Arrays.stream(elements).map(element -> convertElement(element, elementType)).toArray();
    return new DuckDBUserArray(duckDbType, converted);
  }

  private static Object convertElement(Object element, String elementType) {
    // The driver can't bind a BigInteger, but reads a HUGEINT from its digits
    if (element != null && elementType.equals("HUGEINT")) {
      return element.toString();
    }

    return SqlTypeConverter.convert(element, elementType);
  }

  private static String baseTypeName(String typeName) {
    var parenthesis = typeName.indexOf('(');
    return parenthesis < 0 ? typeName : typeName.substring(0, parenthesis);
  }

  private static Optional<String> duckDbTypeName(String sqlType) {
    return Optional.ofNullable(
        switch (baseTypeName(sqlType)) {
          case "BOOLEAN",
              "TINYINT",
              "SMALLINT",
              "INTEGER",
              "BIGINT",
              "DOUBLE",
              "DECIMAL",
              "VARCHAR",
              "DATE",
              "TIME",
              "TIMESTAMP" ->
              sqlType;
          case "FLOAT", "REAL" -> "FLOAT";
          case "CHAR" -> "VARCHAR";
          case "TIMESTAMP_WITH_LOCAL_TIME_ZONE", "TIMESTAMP_WITH_TIME_ZONE" -> "TIMESTAMPTZ";
          default -> null;
        });
  }

  private static String inferDuckDbElementTypeName(Object[] elements) {
    var values = Arrays.stream(elements).filter(Objects::nonNull).toList();
    var typeNames =
        values.stream()
            .map(DuckDbVertxDatabaseParameterConverter::inferDuckDbTypeName)
            .collect(Collectors.toSet());
    if (typeNames.isEmpty()) {
      return "VARCHAR";
    }

    if (NUMERIC_TYPES_BY_WIDTH.containsAll(typeNames)) {
      var widest =
          NUMERIC_TYPES_BY_WIDTH.stream().filter(typeNames::contains).reduce((a, b) -> b).get();
      return widest.equals("DECIMAL") ? inferDecimalTypeName(values) : widest;
    }

    return typeNames.size() == 1 ? typeNames.iterator().next() : "VARCHAR";
  }

  private static String inferDecimalTypeName(List<Object> numbers) {
    var decimals = numbers.stream().map(number -> new BigDecimal(number.toString())).toList();
    var scale = decimals.stream().mapToInt(decimal -> Math.max(decimal.scale(), 0)).max().orElse(0);
    var integerDigits =
        decimals.stream()
            .mapToInt(decimal -> Math.max(decimal.precision() - decimal.scale(), 1))
            .max()
            .orElse(1);
    var precision = integerDigits + scale;
    return precision > MAX_DECIMAL_PRECISION
        ? "DOUBLE"
        : "DECIMAL(%d,%d)".formatted(precision, scale);
  }

  private static String inferDuckDbTypeName(Object element) {
    if (element instanceof Boolean) {
      return "BOOLEAN";
    }
    if (element instanceof Byte
        || element instanceof Short
        || element instanceof Integer
        || element instanceof Long) {
      return "BIGINT";
    }
    if (element instanceof BigInteger) {
      return "HUGEINT";
    }
    if (element instanceof BigDecimal) {
      return "DECIMAL";
    }
    if (element instanceof Number) {
      return "DOUBLE";
    }
    if (element instanceof LocalDate) {
      return "DATE";
    }
    if (element instanceof LocalDateTime) {
      return "TIMESTAMP";
    }
    if (element instanceof OffsetDateTime) {
      return "TIMESTAMPTZ";
    }
    if (element instanceof UUID) {
      return "UUID";
    }
    return "VARCHAR";
  }
}
