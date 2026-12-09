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

import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.call;
import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.caseWhen;
import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.intValue;
import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.number;
import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.string;

import com.datasqrl.function.translation.PostgresSqlTranslation;
import com.datasqrl.function.translation.SqlTranslation;
import com.google.auto.service.AutoService;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlCharStringLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;

/**
 * Writes Flink's {@code LOCATE(needle, haystack[, from])} with {@code strpos}. Flink searches from
 * the first character when {@code from} is below 1, returns 0 when it starts past the end, and
 * finds an empty {@code needle} at 1 wherever it starts.
 */
@AutoService(SqlTranslation.class)
public class LocateSqlTranslation extends PostgresSqlTranslation {

  public LocateSqlTranslation() {
    super(BuiltInFunctionDefinitions.LOCATE);
  }

  @Override
  public void unparse(SqlCall call, SqlWriter writer, int leftPrec, int rightPrec) {
    var needle = call.operand(0);
    var haystack = call.operand(1);
    if (call.operandCount() < 3
        || intValue(call.operand(2)).filter(from -> from <= 1).isPresent()) {
      call("strpos", haystack, needle).unparse(writer, leftPrec, rightPrec);
      return;
    }

    var start = start(call.operand(2));
    var found = call("strpos", call("substr", haystack, start), needle);
    var position =
        SqlStdOperatorTable.MINUS.createCall(
            SqlParserPos.ZERO,
            SqlStdOperatorTable.PLUS.createCall(SqlParserPos.ZERO, found, start),
            number(1));

    var whens = new SqlNodeList(SqlParserPos.ZERO);
    var thens = new SqlNodeList(SqlParserPos.ZERO);
    whens.add(SqlStdOperatorTable.EQUALS.createCall(SqlParserPos.ZERO, found, number(0)));
    thens.add(number(0));
    if (!isNonEmptyString(needle)) {
      // strpos finds an empty needle at the start, Flink at 1
      whens.add(SqlStdOperatorTable.EQUALS.createCall(SqlParserPos.ZERO, needle, string("")));
      thens.add(found);
    }

    SqlStdOperatorTable.CASE
        .createCall(null, SqlParserPos.ZERO, null, whens, thens, position)
        .unparse(writer, leftPrec, rightPrec);
  }

  /** The position to search from: {@code from}, or 1 if it's below 1. */
  private static SqlNode start(SqlNode from) {
    if (intValue(from).isPresent()) {
      return from;
    }

    return caseWhen(
        SqlStdOperatorTable.LESS_THAN.createCall(SqlParserPos.ZERO, from, number(1)),
        number(1),
        from);
  }

  private static boolean isNonEmptyString(SqlNode node) {
    return node instanceof SqlCharStringLiteral literal && !literal.toValue().isEmpty();
  }
}
