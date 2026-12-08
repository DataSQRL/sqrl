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
   * Casts DECIMAL, TIME, ARRAY, MAP and ROW arguments. Postgres can't type a parameter in a
   * function that takes any type, as in {@code jsonb_build_array($1)}, and when the server's Vert.x
   * client prepares again with the bound values, it has no Postgres type for these. Other types
   * stay untyped, since some Postgres functions don't take them, e.g. SUBSTRING takes no BIGINT
   * length.
   */
  @Override
  protected boolean writesArgumentType(RelDataType type) {
    return switch (type.getSqlTypeName()) {
      case DECIMAL, TIME, ARRAY, MAP, ROW -> true;
      default -> false;
    };
  }

  /** Postgres types a parameter from its first occurrence in the query. */
  @Override
  protected boolean typesParameterOnce() {
    return true;
  }
}
