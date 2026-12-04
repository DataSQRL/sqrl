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

import static com.datasqrl.function.CalciteFunctionUtil.lightweightOp;

import com.datasqrl.calcite.Dialect;
import com.datasqrl.calcite.convert.SimpleCallTransform.SimpleCallTransformConfig;
import com.datasqrl.calcite.function.OperatorRuleTransform;
import com.google.auto.service.AutoService;
import java.util.List;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;

/**
 * Flink's {@code HEX} of an integer is the number in upper-case hex digits, which needs the
 * argument type, so it is rewritten here. {@link HexSqlTranslation} writes {@code HEX} of a string.
 */
@AutoService(OperatorRuleTransform.class)
public class HexIntegerSqlTranslation implements OperatorRuleTransform {

  private static final SqlFunction PG_TO_HEX = lightweightOp("to_hex");

  @Override
  public List<RelRule> transform(SqlOperator operator) {
    return List.of(
        (RelRule)
            SimpleCallTransformConfig.createConfig(
                    operator,
                    (relBuilder, call) -> {
                      var value = call.getOperands().get(0);
                      if (!SqlTypeUtil.isIntType(value.getType())) {
                        return call;
                      }
                      var rexBuilder = relBuilder.getRexBuilder();
                      var typeFactory = rexBuilder.getTypeFactory();
                      var bigint =
                          typeFactory.createTypeWithNullability(
                              typeFactory.createSqlType(SqlTypeName.BIGINT),
                              value.getType().isNullable());
                      // upper(to_hex(CAST(<value> AS BIGINT))), Flink writes a negative integer
                      // as a 64-bit two's complement, which to_hex only does for a BIGINT.
                      // Postgres reads a number literal as an INTEGER, and an abstract cast is
                      // not folded into the literal.
                      var bigintValue =
                          value.getType().getSqlTypeName() == SqlTypeName.BIGINT
                                  && !(value instanceof RexLiteral)
                              ? value
                              : rexBuilder.makeAbstractCast(bigint, value, false);
                      var hex =
                          rexBuilder.makeCall(call.getType(), PG_TO_HEX, List.of(bigintValue));
                      return rexBuilder.makeCall(
                          call.getType(), SqlStdOperatorTable.UPPER, List.of(hex));
                    })
                .toRule());
  }

  @Override
  public Dialect getDialect() {
    return Dialect.POSTGRES;
  }

  @Override
  public String getRuleOperatorName() {
    return "hex";
  }
}
