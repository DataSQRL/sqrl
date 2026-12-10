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

import com.datasqrl.calcite.Dialect;
import org.apache.calcite.avatica.util.Casing;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.rel.type.RelDataTypeSystemImpl;
import org.apache.calcite.sql.SqlAlienSystemTypeNameSpec;
import org.apache.calcite.sql.SqlDataTypeSpec;
import org.apache.calcite.sql.SqlDialect;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.validate.SqlConformance;

public class DuckDbSqlDialect extends BasePostgresSqlDialect {

  /**
   * A DuckDB {@code DECIMAL} holds 38 digits, like Flink's. With Calcite's default of 19, a cast to
   * {@code DECIMAL(38, 7)} is written as {@code DECIMAL(19, 7)}.
   */
  private static final RelDataTypeSystem TYPE_SYSTEM =
      new RelDataTypeSystemImpl() {
        private static final int MAX_DECIMAL_DIGITS = 38;

        @Override
        public int getMaxPrecision(SqlTypeName typeName) {
          return typeName == SqlTypeName.DECIMAL
              ? MAX_DECIMAL_DIGITS
              : super.getMaxPrecision(typeName);
        }

        @Override
        public int getMaxScale(SqlTypeName typeName) {
          return typeName == SqlTypeName.DECIMAL ? MAX_DECIMAL_DIGITS : super.getMaxScale(typeName);
        }
      };

  public static final SqlDialect.Context DEFAULT_CONTEXT =
      SqlDialect.EMPTY_CONTEXT
          .withDatabaseProduct(DatabaseProduct.POSTGRESQL)
          .withIdentifierQuoteString("\"")
          .withUnquotedCasing(Casing.TO_LOWER)
          .withDataTypeSystem(TYPE_SYSTEM);

  public static final SqlDialect DEFAULT = new DuckDbSqlDialect(DEFAULT_CONTEXT);

  public DuckDbSqlDialect(Context context) {
    super(context);
  }

  @Override
  public SqlDataTypeSpec getCastSpec(RelDataType type) {
    String castSpec;
    switch (type.getSqlTypeName()) {
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
        castSpec = "TIMESTAMP WITH TIME ZONE";
        break;
      case TIME:
        // DuckDB's TIME takes no precision
        castSpec = "TIME";
        break;
      default:
        return (SqlDataTypeSpec) super.getCastSpec(type);
    }

    return new SqlDataTypeSpec(
        new SqlAlienSystemTypeNameSpec(castSpec, type.getSqlTypeName(), SqlParserPos.ZERO),
        SqlParserPos.ZERO);
  }

  @Override
  public SqlConformance getConformance() {
    return new SortByAliasConformance(super.getConformance());
  }

  @Override
  protected Dialect getTranslationDialect() {
    return Dialect.DUCKDB;
  }
}
