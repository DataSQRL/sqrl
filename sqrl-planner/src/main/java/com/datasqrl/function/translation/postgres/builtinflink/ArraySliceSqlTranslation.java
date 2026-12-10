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
import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.intValue;
import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.number;

import com.datasqrl.function.translation.PostgresSqlTranslation;
import com.datasqrl.function.translation.SqlTranslation;
import com.google.auto.service.AutoService;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;

/**
 * Writes Flink's {@code ARRAY_SLICE(array, start[, end])} as the Postgres slice {@code
 * (array)[start:end]}. Flink counts a negative position from the end, reads an {@code end} of 0 as
 * 1, and includes {@code end}. Postgres clamps the slice to the array and returns an empty array
 * for a slice that ends before it starts.
 */
@AutoService(SqlTranslation.class)
public class ArraySliceSqlTranslation extends PostgresSqlTranslation {

  public ArraySliceSqlTranslation() {
    super(BuiltInFunctionDefinitions.ARRAY_SLICE);
  }

  @Override
  public void unparse(SqlCall call, SqlWriter writer, int leftPrec, int rightPrec) {
    var array = call.operand(0);
    var parentheses = writer.startList("(", ")");
    array.unparse(writer, 0, 0);
    writer.endList(parentheses);

    var brackets = writer.startList("[", "]");
    start(array, call.operand(1)).unparse(writer, 0, 0);
    writer.print(":");
    if (call.operandCount() > 2) {
      end(array, call.operand(2)).unparse(writer, 0, 0);
    }
    writer.endList(brackets);
  }

  /** {@code start}, counted from the end if it's negative. */
  private static SqlNode start(SqlNode array, SqlNode start) {
    if (intValue(start).filter(value -> value >= 0).isPresent()) {
      return start;
    }

    return PostgresSqlNodes.caseWhen(
        SqlStdOperatorTable.LESS_THAN.createCall(SqlParserPos.ZERO, start, number(0)),
        fromEnd(array, start),
        start);
  }

  /** {@code end}, counted from the end if it's negative, and 1 if that's 0. */
  private static SqlNode end(SqlNode array, SqlNode end) {
    var literalEnd = intValue(end);
    if (literalEnd.filter(value -> value > 0).isPresent()) {
      return end;
    }
    if (literalEnd.filter(value -> value == 0).isPresent()) {
      return number(1);
    }

    var fromEnd = fromEnd(array, end);
    var whens = new SqlNodeList(SqlParserPos.ZERO);
    var thens = new SqlNodeList(SqlParserPos.ZERO);
    whens.add(
        SqlStdOperatorTable.OR.createCall(
            SqlParserPos.ZERO,
            SqlStdOperatorTable.EQUALS.createCall(SqlParserPos.ZERO, end, number(0)),
            SqlStdOperatorTable.EQUALS.createCall(SqlParserPos.ZERO, fromEnd, number(0))));
    thens.add(number(1));
    whens.add(SqlStdOperatorTable.LESS_THAN.createCall(SqlParserPos.ZERO, end, number(0)));
    thens.add(fromEnd);
    return SqlStdOperatorTable.CASE.createCall(null, SqlParserPos.ZERO, null, whens, thens, end);
  }

  /** {@code cardinality(array) + position + 1}, a negative position counted from the end. */
  private static SqlNode fromEnd(SqlNode array, SqlNode position) {
    var length = call("cardinality", array);
    return SqlStdOperatorTable.PLUS.createCall(
        SqlParserPos.ZERO,
        SqlStdOperatorTable.PLUS.createCall(SqlParserPos.ZERO, length, position),
        number(1));
  }
}
