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
package com.datasqrl.calcite.convert;

import com.datasqrl.calcite.Dialect;
import com.datasqrl.calcite.dialect.ExtendedPostgresSqlDialect;
import com.google.auto.service.AutoService;
import org.apache.calcite.rel.type.RelDataType;

@AutoService(SqlConverters.class)
public class PostgresSqlConverters extends AbstractSqlConverters {

  public PostgresSqlConverters() {
    super(Dialect.POSTGRES, ExtendedPostgresSqlDialect.DEFAULT, false);
  }

  /**
   * Postgres cannot take the type of a parameter from a function that accepts any type, as in
   * {@code jsonb_build_array($1)} or {@code cardinality($1)}. The server's Vert.x client then
   * prepares the query again with the types of the bound values, but it has no Postgres type for a
   * DECIMAL, TIME, ARRAY, MAP or ROW value (a BigDecimal, LocalTime, array or map), so the query
   * fails on every call. The other types stay untyped, because Postgres functions take only some of
   * them, like no BIGINT length in SUBSTRING and no DOUBLE PRECISION in ROUND with a scale.
   */
  @Override
  protected boolean writesArgumentType(RelDataType type) {
    return switch (type.getSqlTypeName()) {
      case DECIMAL, TIME, ARRAY, MAP, ROW -> true;
      default -> false;
    };
  }
}
