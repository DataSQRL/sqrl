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
package com.datasqrl.function.translation.postgres.builtinflink;

import com.datasqrl.calcite.function.OperatorRuleTransform;
import com.datasqrl.function.CalciteFunctionUtil;
import com.datasqrl.function.translation.SqlTranslation;
import com.google.auto.service.AutoService;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;

/**
 * Writes Flink's {@code ARRAY_SORT(array[, ascending[, nullsFirst]])} with {@code array_sort(array,
 * descending, nulls_first)} of Postgres 18. Flink sorts ascending by default and puts nulls first
 * when it sorts ascending, Postgres when it sorts descending. Strings are sorted by code point, as
 * in Flink.
 */
@AutoService({SqlTranslation.class, OperatorRuleTransform.class})
public class ArraySortSqlTranslation extends AbstractArrayOrderSqlTranslation {

  public ArraySortSqlTranslation() {
    super(BuiltInFunctionDefinitions.ARRAY_SORT);
  }

  @Override
  public void unparse(SqlCall call, SqlWriter writer, int leftPrec, int rightPrec) {
    SqlNode ascending = SqlLiteral.createBoolean(true, SqlParserPos.ZERO);
    if (call.operandCount() > 1) {
      ascending = call.operand(1);
    }
    var nullsFirst = ascending;
    if (call.operandCount() > 2) {
      nullsFirst = call.operand(2);
    }

    CalciteFunctionUtil.writeFunction(
        "array_sort", writer, call.operand(0), not(ascending), nullsFirst);
  }

  private static SqlNode not(SqlNode condition) {
    if (condition instanceof SqlLiteral literal && literal.getValue() instanceof Boolean value) {
      return SqlLiteral.createBoolean(!value, SqlParserPos.ZERO);
    }

    return SqlStdOperatorTable.NOT.createCall(SqlParserPos.ZERO, condition);
  }
}
