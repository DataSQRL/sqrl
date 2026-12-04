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

import com.datasqrl.function.CalciteFunctionUtil;
import com.datasqrl.function.translation.PostgresSqlTranslation;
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
 * Flink's {@code TRANSLATE(expr, fromStr, toStr)} returns {@code expr} unchanged when {@code
 * fromStr} is null and treats a null {@code toStr} as empty, while Postgres' {@code translate}
 * returns null when any argument is null.
 */
@AutoService(SqlTranslation.class)
public class TranslateSqlTranslation extends PostgresSqlTranslation {

  public TranslateSqlTranslation() {
    super(BuiltInFunctionDefinitions.TRANSLATE);
  }

  @Override
  public void unparse(SqlCall call, SqlWriter writer, int leftPrec, int rightPrec) {
    CalciteFunctionUtil.lightweightOp("translate")
        .createCall(
            SqlParserPos.ZERO,
            call.operand(0),
            emptyIfNull(call.operand(1)),
            emptyIfNull(call.operand(2)))
        .unparse(writer, leftPrec, rightPrec);
  }

  private static SqlNode emptyIfNull(SqlNode operand) {
    if (operand instanceof SqlLiteral literal && literal.getValue() != null) {
      return operand;
    }
    return SqlStdOperatorTable.COALESCE.createCall(
        SqlParserPos.ZERO, operand, SqlLiteral.createCharString("", SqlParserPos.ZERO));
  }
}
