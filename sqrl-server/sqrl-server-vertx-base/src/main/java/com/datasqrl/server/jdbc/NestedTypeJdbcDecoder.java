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

import io.vertx.core.buffer.Buffer;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.jdbcclient.impl.actions.JDBCColumnDescriptor;
import io.vertx.jdbcclient.impl.actions.SQLValueProvider;
import io.vertx.jdbcclient.spi.JDBCDecoderImpl;
import java.lang.reflect.Array;
import java.sql.SQLException;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoField;
import java.time.temporal.Temporal;
import java.util.ArrayList;
import java.util.Map;
import org.duckdb.DuckDBStruct;

/**
 * Decodes the nested values DuckDB returns for Iceberg {@code ROW} and {@code MAP} columns into
 * JSON, the shape the PostgreSQL client returns for the same columns.
 *
 * <p>The Vert.x decoder turns a {@link java.sql.Struct} into a tuple without field names and leaves
 * a {@link Map} as it is; both end up in the response as their {@code toString()}. Here a DuckDB
 * struct becomes a {@link JsonObject} keyed by field name and a map a {@link JsonObject} keyed by
 * the map keys, at any depth: inside lists, structs and maps.
 *
 * <p>Vert.x loads this class through {@code META-INF/services}, so it decodes for every JDBC pool
 * of the server. Values of other databases are decoded as before.
 */
public class NestedTypeJdbcDecoder extends JDBCDecoderImpl {

  @Override
  public Object cast(Object value) throws SQLException {
    if (isNested(value)) {
      return toJson(value);
    }

    return super.cast(value);
  }

  /** DuckDB reports a {@code MAP} column as a type that the Vert.x decoder would print. */
  @Override
  protected Object decodeUnhandledType(
      SQLValueProvider valueProvider, JDBCColumnDescriptor descriptor) throws SQLException {
    var value = valueProvider.apply(null);
    if (isNested(value)) {
      return toJson(value);
    }

    return super.decodeUnhandledType(cls -> value, descriptor);
  }

  @Override
  protected Object decodeSpecificVendorType(
      SQLValueProvider valueProvider, JDBCColumnDescriptor descriptor) throws SQLException {
    var value = valueProvider.apply(null);
    if (isNested(value)) {
      return toJson(value);
    }

    return super.decodeSpecificVendorType(cls -> value, descriptor);
  }

  private static boolean isNested(Object value) {
    return value instanceof DuckDBStruct || value instanceof Map;
  }

  /**
   * Converts a value from inside a struct, map or list. Scalars get the form {@link
   * io.vertx.sqlclient.Row#toJson()} gives a column of the same type, so a timestamp reads the same
   * at any depth.
   */
  private Object toJson(Object value) throws SQLException {
    if (value == null) {
      return null;
    }
    if (value instanceof DuckDBStruct struct) {
      return toJsonObject(struct.getMap());
    }
    if (value instanceof Map<?, ?> map) {
      return toJsonObject(map);
    }
    if (value instanceof java.sql.Array array) {
      try {
        return toJsonArray(array.getArray());
      } finally {
        array.free();
      }
    }

    var scalar = super.cast(value);
    if (scalar == null
        || scalar instanceof String
        || scalar instanceof Boolean
        || scalar instanceof Number
        || scalar instanceof Buffer) {
      return scalar;
    }
    if (scalar.getClass().isArray()) {
      return toJsonArray(scalar);
    }
    if (scalar instanceof Temporal temporal && temporal.isSupported(ChronoField.INSTANT_SECONDS)) {
      return DateTimeFormatter.ISO_INSTANT.format(temporal);
    }

    return scalar.toString();
  }

  private JsonObject toJsonObject(Map<?, ?> entries) throws SQLException {
    var json = new JsonObject();
    for (var entry : entries.entrySet()) {
      json.put(String.valueOf(toJson(entry.getKey())), toJson(entry.getValue()));
    }

    return json;
  }

  private JsonArray toJsonArray(Object array) throws SQLException {
    var length = Array.getLength(array);
    var json = new JsonArray(new ArrayList<>(length));
    for (var i = 0; i < length; i++) {
      json.add(toJson(Array.get(array, i)));
    }

    return json;
  }
}
