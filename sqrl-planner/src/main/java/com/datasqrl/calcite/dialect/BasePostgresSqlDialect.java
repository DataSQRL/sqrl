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

import static org.apache.calcite.sql.SqlKind.COLLECTION_TABLE;

import com.datasqrl.calcite.Dialect;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.sql.SqlAbstractDateTimeLiteral;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.dialect.PostgresqlSqlDialect;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;

abstract class BasePostgresSqlDialect extends PostgresqlSqlDialect {

  public BasePostgresSqlDialect(Context context) {
    super(context);
  }

  protected abstract Dialect getTranslationDialect();

  /**
   * Lets Calcite drop a cast in a comparison only between character types. Postgres and DuckDB
   * don't convert a string to a number or date implicitly, so without the cast a comparison like
   * {@code text = bigint} fails.
   */
  @Override
  public boolean supportsImplicitTypeCoercion(RexCall call) {
    return super.supportsImplicitTypeCoercion(call) && SqlTypeUtil.isCharacter(call.getType());
  }

  /**
   * Writes a {@code TIMESTAMP_LTZ} literal as a {@code TIMESTAMP WITH TIME ZONE} in UTC, where
   * Calcite keeps its instant. Calcite would write the type name {@code
   * TIMESTAMP_WITH_LOCAL_TIME_ZONE}, which Postgres and DuckDB don't know.
   */
  @Override
  public void unparseDateTimeLiteral(
      SqlWriter writer, SqlAbstractDateTimeLiteral literal, int leftPrec, int rightPrec) {
    if (literal.getTypeName() != SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
      super.unparseDateTimeLiteral(writer, literal, leftPrec, rightPrec);
      return;
    }

    writer.literal("TIMESTAMP WITH TIME ZONE '" + literal.toFormattedString() + "+00'");
  }

  @Override
  public void unparseCall(SqlWriter writer, SqlCall call, int leftPrec, int rightPrec) {
    if (call.getOperator().getKind() == COLLECTION_TABLE) { // skip FROM TABLE(..) call
      unparseCall(writer, (SqlCall) call.getOperandList().get(0), leftPrec, rightPrec);
      return;
    }

    if (SqlTranslationDispatcher.tryUnparseTranslatedCall(
        getTranslationDialect(), call, writer, leftPrec, rightPrec)) {
      return;
    }
    try {
      super.unparseCall(writer, call, leftPrec, rightPrec);
    } catch (UnsupportedOperationException e) {
      throw new UnsupportedOperationException(
          "Could not unparse:"
              + call.getOperator().getName()
              + " -> "
              + call.getOperandList().toString(),
          e);
    }
  }
}
