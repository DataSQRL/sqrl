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

import com.datasqrl.calcite.convert.ExpressionTransform;
import com.datasqrl.calcite.convert.SimpleCallTransform;
import com.datasqrl.calcite.function.OperatorRuleTransform;
import com.datasqrl.function.translation.PostgresSqlTranslation;
import java.util.ArrayList;
import java.util.List;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlSpecialOperator;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.type.ReturnTypes;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.tools.RelBuilder;
import org.apache.flink.table.functions.FunctionDefinition;

/**
 * Translates a Flink function that orders the elements of an array. Flink orders strings by code
 * point, Postgres by the collation of the database, which can put {@code a} before {@code B}. So
 * before the translation writes the call, the transform collates an array of strings with {@code
 * "C"}, which orders them by code point.
 */
abstract class AbstractArrayOrderSqlTranslation extends PostgresSqlTranslation
    implements OperatorRuleTransform {

  private static final SqlOperator COLLATE_C = new CollateCOperator();

  AbstractArrayOrderSqlTranslation(FunctionDefinition function) {
    super(function);
  }

  @Override
  public List<ExpressionTransform> transform(SqlOperator operator) {
    return List.of(
        new SimpleCallTransform(operator, AbstractArrayOrderSqlTranslation::collateStrings));
  }

  @Override
  public String getRuleOperatorName() {
    return getOperator().getName();
  }

  /** Collates the array, the first operand of the call, with "C" if its elements are strings. */
  private static RexNode collateStrings(RelBuilder relBuilder, RexCall call) {
    var array = call.getOperands().get(0);
    var elementType = array.getType().getComponentType();
    if (elementType == null || !SqlTypeUtil.inCharFamily(elementType)) {
      return call;
    }
    if (RexLiteral.isNullLiteral(array) || isCollated(array)) {
      return call;
    }

    var collated = relBuilder.getRexBuilder().makeCall(array.getType(), COLLATE_C, List.of(array));
    var operands = new ArrayList<>(call.getOperands());
    operands.set(0, collated);

    return call.clone(call.getType(), operands);
  }

  private static boolean isCollated(RexNode array) {
    return array instanceof RexCall arrayCall && arrayCall.getOperator() == COLLATE_C;
  }

  /** Writes {@code value COLLATE "C"}. */
  private static class CollateCOperator extends SqlSpecialOperator {

    CollateCOperator() {
      super("COLLATE", SqlKind.OTHER, 100, true, ReturnTypes.ARG0, null, null);
    }

    @Override
    public void unparse(SqlWriter writer, SqlCall call, int leftPrec, int rightPrec) {
      call.operand(0).unparse(writer, leftPrec, getLeftPrec());
      writer.keyword("COLLATE");
      writer.identifier("C", true);
    }
  }
}
