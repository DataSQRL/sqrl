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
import java.util.List;
import java.util.Optional;
import lombok.experimental.UtilityClass;
import org.apache.calcite.avatica.util.TimeUnitRange;
import org.apache.calcite.sql.SqlBasicCall;
import org.apache.calcite.sql.SqlBasicTypeNameSpec;
import org.apache.calcite.sql.SqlDataTypeSpec;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlNumericLiteral;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;

/** Builds the SQL nodes that the Postgres translations write. */
@UtilityClass
class PostgresSqlNodes {

  /** {@code CAST(node AS type)}. */
  static SqlNode cast(SqlNode node, SqlTypeName type) {
    var typeSpec =
        new SqlDataTypeSpec(new SqlBasicTypeNameSpec(type, SqlParserPos.ZERO), SqlParserPos.ZERO);

    return SqlStdOperatorTable.CAST.createCall(SqlParserPos.ZERO, node, typeSpec);
  }

  /** {@code CASE WHEN condition THEN then ELSE otherwise END}. */
  static SqlNode caseWhen(SqlNode condition, SqlNode then, SqlNode otherwise) {
    return SqlStdOperatorTable.CASE.createCall(
        null, SqlParserPos.ZERO, null, SqlNodeList.of(condition), SqlNodeList.of(then), otherwise);
  }

  /** {@code EXTRACT(unit FROM node)}. */
  static SqlNode extract(TimeUnitRange unit, SqlNode node) {
    return SqlStdOperatorTable.EXTRACT.createCall(
        SqlParserPos.ZERO, SqlLiteral.createSymbol(unit, SqlParserPos.ZERO), node);
  }

  /**
   * A call of the Postgres function {@code name}, written as it is, without the translation of a
   * Flink function of the same name: a translation that writes such a function would translate its
   * own call again.
   */
  static SqlNode call(String name, SqlNode... operands) {
    return new FunctionCall(CalciteFunctionUtil.lightweightOp(name), operands);
  }

  /** The value of an integer literal. */
  static Optional<Integer> intValue(SqlNode node) {
    if (node instanceof SqlNumericLiteral literal && literal.isInteger()) {
      return Optional.of(literal.intValue(true));
    }
    return Optional.empty();
  }

  static SqlNode number(long value) {
    return SqlLiteral.createExactNumeric(String.valueOf(value), SqlParserPos.ZERO);
  }

  static SqlNode string(String value) {
    return SqlLiteral.createCharString(value, SqlParserPos.ZERO);
  }

  /** Writes a function call directly, not through the dialect and its translations. */
  private static class FunctionCall extends SqlBasicCall {

    FunctionCall(SqlOperator operator, SqlNode[] operands) {
      super(operator, List.of(operands), SqlParserPos.ZERO);
    }

    @Override
    public void unparse(SqlWriter writer, int leftPrec, int rightPrec) {
      CalciteFunctionUtil.writeFunction(getOperator().getName(), writer, getOperandList());
    }
  }
}
