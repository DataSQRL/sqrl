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
import java.util.ArrayList;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.flink.table.functions.FunctionDefinition;

/**
 * Writes Flink's {@code SUBSTRING(string, start[, length])} and {@code SUBSTR}. Flink starts at the
 * first character for a {@code start} of 0, counts a negative {@code start} from the end, returns
 * an empty string for a negative {@code start} before the beginning, and null for a negative {@code
 * length}, which Postgres rejects.
 */
abstract class AbstractSubstringSqlTranslation extends PostgresSqlTranslation {

  private final String functionName;

  AbstractSubstringSqlTranslation(FunctionDefinition function, String functionName) {
    super(function);
    this.functionName = functionName;
  }

  @Override
  public void unparse(SqlCall call, SqlWriter writer, int leftPrec, int rightPrec) {
    var string = call.operand(0);
    var operands = new ArrayList<SqlNode>();
    operands.add(string);
    operands.add(start(string, call.operand(1)));
    if (call.operandCount() < 3) {
      call(functionName, operands.toArray(SqlNode[]::new)).unparse(writer, leftPrec, rightPrec);
      return;
    }

    var length = call.operand(2);
    operands.add(length);
    var substring = call(functionName, operands.toArray(SqlNode[]::new));
    if (intValue(length).filter(value -> value >= 0).isPresent()) {
      substring.unparse(writer, leftPrec, rightPrec);
      return;
    }

    PostgresSqlNodes.caseWhen(
            SqlStdOperatorTable.LESS_THAN.createCall(SqlParserPos.ZERO, length, number(0)),
            SqlLiteral.createNull(SqlParserPos.ZERO),
            substring)
        .unparse(writer, leftPrec, rightPrec);
  }

  /** The Postgres position of Flink's {@code start}. */
  private static SqlNode start(SqlNode string, SqlNode start) {
    var literalStart = intValue(start);
    if (literalStart.filter(value -> value > 0).isPresent()) {
      return start;
    }
    if (literalStart.filter(value -> value == 0).isPresent()) {
      return number(1);
    }

    var length = call("char_length", string);
    var fromEnd = SqlStdOperatorTable.PLUS.createCall(SqlParserPos.ZERO, length, start);
    var whens = new SqlNodeList(SqlParserPos.ZERO);
    var thens = new SqlNodeList(SqlParserPos.ZERO);
    if (literalStart.isEmpty()) {
      whens.add(SqlStdOperatorTable.GREATER_THAN.createCall(SqlParserPos.ZERO, start, number(0)));
      thens.add(start);
      whens.add(SqlStdOperatorTable.EQUALS.createCall(SqlParserPos.ZERO, start, number(0)));
      thens.add(number(1));
    }
    // Before the beginning: past the end, so the substring is empty
    whens.add(SqlStdOperatorTable.LESS_THAN.createCall(SqlParserPos.ZERO, fromEnd, number(0)));
    thens.add(SqlStdOperatorTable.PLUS.createCall(SqlParserPos.ZERO, length, number(1)));

    return SqlStdOperatorTable.CASE.createCall(
        null,
        SqlParserPos.ZERO,
        null,
        whens,
        thens,
        SqlStdOperatorTable.PLUS.createCall(SqlParserPos.ZERO, fromEnd, number(1)));
  }
}
