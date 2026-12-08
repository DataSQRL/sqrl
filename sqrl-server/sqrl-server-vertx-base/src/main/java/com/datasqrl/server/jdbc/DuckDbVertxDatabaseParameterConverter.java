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

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import org.duckdb.user.DuckDBUserArray;

/**
 * Binds lists as {@link DuckDBUserArray}: DuckDB's JDBC driver rejects plain Java arrays, and needs
 * the element type, which it reads from the first non-null element since the plan only knows the
 * parameter is an {@code ARRAY}.
 */
@RequiredArgsConstructor(access = AccessLevel.PACKAGE)
final class DuckDbVertxDatabaseParameterConverter implements VertxDatabaseParameterConverter {

  private final VertxDatabaseParameterConverter delegate;

  @Override
  public Object convert(Object param, Optional<String> sqlType) {
    return delegate.convert(param, sqlType);
  }

  @Override
  public Object convertArray(Object[] elements) {
    return new DuckDBUserArray(elementType(elements), elements);
  }

  private static String elementType(Object[] elements) {
    return Arrays.stream(elements)
        .filter(Objects::nonNull)
        .findFirst()
        .map(DuckDbVertxDatabaseParameterConverter::duckDbType)
        .orElse("VARCHAR");
  }

  private static String duckDbType(Object element) {
    if (element instanceof Boolean) {
      return "BOOLEAN";
    }
    if (element instanceof Byte
        || element instanceof Short
        || element instanceof Integer
        || element instanceof Long) {
      return "BIGINT";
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
