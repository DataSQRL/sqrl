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
package com.datasqrl.function.translation.duckdb.math;

import com.datasqrl.calcite.Dialect;
import com.datasqrl.calcite.convert.ExpressionTransform;
import com.datasqrl.calcite.convert.SimpleCallTransform;
import com.datasqrl.calcite.function.OperatorRuleTransform;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.tools.RelBuilder;

/**
 * Rewrites {@code ROUND} or {@code TRUNCATE} of a {@code DECIMAL} to a number of digits that isn't
 * a constant, such as a column. DuckDB needs the digits when it binds the query, because the type
 * of the result depends on them, and rejects the call otherwise.
 *
 * <p>The rewrite is a {@code CASE} with one arm for each number of digits that changes a value of
 * the type, each calling the function with a literal. For {@code ROUND(x, k)} and {@code x} of type
 * {@code DECIMAL(5, 2)}:
 *
 * <pre>{@code
 * CASE WHEN k >= 2 THEN x
 *   WHEN k = 1 THEN CAST(ROUND(x, 1) AS DECIMAL(5, 2))
 *   WHEN k = 0 THEN CAST(ROUND(x, 0) AS DECIMAL(5, 2))
 *   WHEN k = -1 THEN CAST(ROUND(x, -1) AS DECIMAL(5, 2))
 *   WHEN k = -2 THEN CAST(ROUND(x, -2) AS DECIMAL(5, 2))
 *   WHEN k = -3 THEN CAST(ROUND(CAST(x AS DECIMAL(6, 2)), -3) AS DECIMAL(5, 2))
 *   WHEN k < -3 AND x IS NOT NULL THEN CAST(0 AS DECIMAL(5, 2))
 *   ELSE NULL END
 * }</pre>
 *
 * <p>Every arm is cast to the type of the call, which in Flink is the type of {@code x}. DuckDB
 * would otherwise unify the types of the arms itself, and for a wide {@code DECIMAL} that drops the
 * fraction digits. A value that rounds up to more integer digits than the type has, such as {@code
 * ROUND(999.99, 0)}, fails that cast. A {@code DECIMAL} of 38 digits can't be cast to a wider type
 * for the {@code k = -3} arm, which checks {@code x IS NOT NULL} then.
 */
@RequiredArgsConstructor
abstract class AbstractDecimalDigitsSqlTranslation implements OperatorRuleTransform {

  /** The most digits a DuckDB {@code DECIMAL} holds. */
  private static final int MAX_PRECISION = 38;

  private final String operatorName;

  @Override
  public List<ExpressionTransform> transform(SqlOperator operator) {
    return List.of(new SimpleCallTransform(operator, AbstractDecimalDigitsSqlTranslation::rewrite));
  }

  @Override
  public Dialect getDialect() {
    return Dialect.DUCKDB;
  }

  @Override
  public String getRuleOperatorName() {
    return operatorName;
  }

  /**
   * Leaves a call with constant digits as it is. That also ends the rewrite, since the arms call
   * the function with a literal.
   */
  private static RexNode rewrite(RelBuilder relBuilder, RexCall call) {
    var operands = call.getOperands();
    if (operands.size() != 2) {
      return call;
    }
    var value = operands.get(0);
    var digits = operands.get(1);
    if (value.getType().getSqlTypeName() != SqlTypeName.DECIMAL || RexUtil.isConstant(digits)) {
      return call;
    }

    var rexBuilder = relBuilder.getRexBuilder();
    var typeFactory = rexBuilder.getTypeFactory();
    var type = call.getType();
    var scale = value.getType().getScale();
    var integerDigits = value.getType().getPrecision() - scale;

    var arms = new ArrayList<RexNode>();
    arms.add(compare(rexBuilder, SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, digits, scale));
    arms.add(
        SqlTypeUtil.equalSansNullability(typeFactory, type, value.getType())
            ? value
            : rexBuilder.makeAbstractCast(type, value, false));
    for (var d = scale - 1; d > -integerDigits; d--) {
      arms.add(compare(rexBuilder, SqlStdOperatorTable.EQUALS, digits, d));
      arms.add(literalCall(rexBuilder, call, value, d));
    }
    // DuckDB 1.5 returns 0 for the negated integer digits of the type, whatever the value is: also
    // for NULL, and for a value that rounds up to the next power of ten. With one more integer
    // digit it computes the result, and the cast of the arm fails if that doesn't fit the type.
    var wider = widen(rexBuilder, value);
    var atIntegerDigits = compare(rexBuilder, SqlStdOperatorTable.EQUALS, digits, -integerDigits);
    arms.add(wider == value ? andNotNull(rexBuilder, atIntegerDigits, value) : atIntegerDigits);
    arms.add(literalCall(rexBuilder, call, wider, -integerDigits));
    // Fewer digits leave nothing of the value
    arms.add(
        andNotNull(
            rexBuilder,
            compare(rexBuilder, SqlStdOperatorTable.LESS_THAN, digits, -integerDigits),
            value));
    arms.add(rexBuilder.makeAbstractCast(type, literal(rexBuilder, 0), false));
    // NULL digits match no arm
    arms.add(rexBuilder.makeNullLiteral(type));

    return rexBuilder.makeCall(type, SqlStdOperatorTable.CASE, arms);
  }

  /** Calls the function with literal digits and casts the result to the type of the call. */
  private static RexNode literalCall(
      RexBuilder rexBuilder, RexCall call, RexNode value, int digits) {
    var literalCall = rexBuilder.makeCall(call.getOperator(), value, literal(rexBuilder, digits));

    return rexBuilder.makeAbstractCast(call.getType(), literalCall, false);
  }

  /** Adds {@code AND value IS NOT NULL} to the condition if the value is nullable. */
  private static RexNode andNotNull(RexBuilder rexBuilder, RexNode condition, RexNode value) {
    if (!value.getType().isNullable()) {
      return condition;
    }

    return rexBuilder.makeCall(
        SqlStdOperatorTable.AND,
        condition,
        rexBuilder.makeCall(SqlStdOperatorTable.IS_NOT_NULL, value));
  }

  /**
   * Adds an integer digit to the type of the value, or returns the value if its type already has
   * the most digits.
   */
  private static RexNode widen(RexBuilder rexBuilder, RexNode value) {
    var type = value.getType();
    if (type.getPrecision() >= MAX_PRECISION) {
      return value;
    }
    var typeFactory = rexBuilder.getTypeFactory();
    var wider =
        typeFactory.createSqlType(SqlTypeName.DECIMAL, type.getPrecision() + 1, type.getScale());

    return rexBuilder.makeAbstractCast(
        typeFactory.createTypeWithNullability(wider, type.isNullable()), value, false);
  }

  private static RexNode compare(
      RexBuilder rexBuilder, SqlOperator comparison, RexNode digits, int bound) {
    return rexBuilder.makeCall(comparison, digits, literal(rexBuilder, bound));
  }

  private static RexNode literal(RexBuilder rexBuilder, int digits) {
    return rexBuilder.makeExactLiteral(BigDecimal.valueOf(digits));
  }
}
