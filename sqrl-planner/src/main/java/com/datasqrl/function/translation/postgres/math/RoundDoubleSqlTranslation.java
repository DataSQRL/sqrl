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
package com.datasqrl.function.translation.postgres.math;

import com.datasqrl.calcite.Dialect;
import com.datasqrl.calcite.convert.SimpleCallTransform.SimpleCallTransformConfig;
import com.datasqrl.calcite.function.OperatorRuleTransform;
import com.google.auto.service.AutoService;
import java.util.ArrayList;
import java.util.List;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;

/**
 * Rounds a {@code DOUBLE} or {@code FLOAT} as a {@code NUMERIC}: {@code CAST(ROUND(CAST(x AS
 * NUMERIC), 2) AS DOUBLE PRECISION)}. Postgres has no {@code round(double precision, integer)}, and
 * its {@code round(double precision)} rounds half to even, while Flink and the {@code NUMERIC}
 * round half away from zero.
 */
@AutoService(OperatorRuleTransform.class)
public class RoundDoubleSqlTranslation implements OperatorRuleTransform {

  @Override
  public List<RelRule> transform(SqlOperator operator) {
    return List.of(
        (RelRule)
            SimpleCallTransformConfig.createConfig(
                    operator,
                    (relBuilder, call) -> {
                      var value = call.getOperands().get(0);
                      if (!SqlTypeUtil.isApproximateNumeric(value.getType())) {
                        return call;
                      }
                      var rexBuilder = relBuilder.getRexBuilder();
                      var typeFactory = rexBuilder.getTypeFactory();
                      var numeric =
                          typeFactory.createTypeWithNullability(
                              typeFactory.createSqlType(SqlTypeName.DECIMAL),
                              value.getType().isNullable());
                      var operands = new ArrayList<>(call.getOperands());
                      operands.set(0, rexBuilder.makeAbstractCast(numeric, value, false));
                      var rounded = rexBuilder.makeCall(numeric, call.getOperator(), operands);
                      return rexBuilder.makeAbstractCast(call.getType(), rounded, false);
                    })
                .toRule());
  }

  @Override
  public Dialect getDialect() {
    return Dialect.POSTGRES;
  }

  @Override
  public String getRuleOperatorName() {
    return "round";
  }
}
