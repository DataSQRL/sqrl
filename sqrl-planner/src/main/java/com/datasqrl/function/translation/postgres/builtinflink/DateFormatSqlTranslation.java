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

import com.datasqrl.calcite.Dialect;
import com.datasqrl.calcite.convert.ExpressionTransform;
import com.datasqrl.calcite.convert.SimpleCallTransform;
import com.datasqrl.calcite.function.OperatorRuleTransform;
import com.datasqrl.function.CalciteFunctionUtil;
import com.google.auto.service.AutoService;
import java.util.List;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlSpecialOperator;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.RelBuilder;

/**
 * Formats a {@code TIMESTAMP} or {@code TIMESTAMP_LTZ} like Flink's {@code DATE_FORMAT(timestamp,
 * pattern)}, with {@code to_char} and the pattern converted by {@link JavaDateTimePattern}. Both
 * format a {@code TIMESTAMP_LTZ} in their session time zone.
 *
 * <p>Flink parses a string leniently, rolling fields that are out of range over, where Postgres
 * fails the query, so the string must be cast to a timestamp first.
 */
@AutoService(OperatorRuleTransform.class)
public class DateFormatSqlTranslation implements OperatorRuleTransform {

  private static final SqlOperator TO_CHAR = new ToCharOperator();

  @Override
  public List<ExpressionTransform> transform(SqlOperator operator) {
    return List.of(new SimpleCallTransform(operator, DateFormatSqlTranslation::rewrite));
  }

  @Override
  public Dialect getDialect() {
    return Dialect.POSTGRES;
  }

  @Override
  public String getRuleOperatorName() {
    return "date_format";
  }

  private static RexNode rewrite(RelBuilder relBuilder, RexCall call) {
    var timestamp = call.getOperands().get(0);
    var typeName = timestamp.getType().getSqlTypeName();
    if (typeName != SqlTypeName.TIMESTAMP
        && typeName != SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
      throw new IllegalArgumentException(
          "Postgres can only run DATE_FORMAT on a TIMESTAMP, not on a %s: cast it to one first"
              .formatted(typeName));
    }
    if (!(call.getOperands().get(1) instanceof RexLiteral literal)
        || literal.getValueAs(String.class) == null) {
      throw new IllegalArgumentException(
          "Postgres can only run DATE_FORMAT with a literal pattern");
    }

    var rexBuilder = relBuilder.getRexBuilder();
    var pattern = JavaDateTimePattern.toPostgres(literal.getValueAs(String.class));
    if (RexLiteral.isNullLiteral(timestamp)) {
      // Postgres can't pick a to_char for an untyped NULL
      return rexBuilder.makeNullLiteral(call.getType());
    }

    return rexBuilder.makeCall(
        call.getType(), TO_CHAR, List.of(timestamp, rexBuilder.makeLiteral(pattern)));
  }

  /** Writes {@code to_char(timestamp, pattern)}. */
  private static class ToCharOperator extends SqlSpecialOperator {

    ToCharOperator() {
      super("TO_CHAR", SqlKind.OTHER_FUNCTION);
    }

    @Override
    public void unparse(SqlWriter writer, SqlCall call, int leftPrec, int rightPrec) {
      CalciteFunctionUtil.writeFunction("to_char", writer, call);
    }
  }
}
