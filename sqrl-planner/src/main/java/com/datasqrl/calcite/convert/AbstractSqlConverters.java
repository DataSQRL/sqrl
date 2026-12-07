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
package com.datasqrl.calcite.convert;

import com.datasqrl.calcite.Dialect;
import com.datasqrl.calcite.DynamicParamSqlPrettyWriter;
import com.datasqrl.calcite.SqrlConfigurations;
import com.datasqrl.util.CalciteUtil;
import java.util.List;
import java.util.Map;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.rel2sql.RelToSqlConverterWithHints;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexDynamicParam;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.sql.CalciteFixes;
import org.apache.calcite.sql.SqlDialect;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.pretty.SqlPrettyWriter;
import org.apache.calcite.sql.type.SqlTypeUtil;

@RequiredArgsConstructor(access = AccessLevel.PACKAGE)
abstract class AbstractSqlConverters implements SqlConverters {

  private final Dialect dialect;
  private final SqlDialect calciteSqlDialect;
  private final boolean appendSelectLists;

  @Override
  public final SqlNode convert(RelNode relNode, Map<String, SqlIdentifier> tableNameMapping) {
    var sqlNode =
        new RelToSqlConverterWithHints(calciteSqlDialect, tableNameMapping)
            .visitRoot(castParametersToOwnType(relNode))
            .asStatement();

    IntervalLiterals.useValueUnits(sqlNode);
    if (appendSelectLists) {
      CalciteFixes.appendSelectLists(sqlNode);
    }

    return sqlNode;
  }

  /**
   * Casts a parameter that the query casts to another type to its own type first, as in {@code
   * CAST(CAST($1 AS TEXT) AS BIGINT)}. The database infers the type of a parameter from the query,
   * which makes it the target type of the cast, but the server binds the value with the type of the
   * parameter.
   */
  private static RelNode castParametersToOwnType(RelNode relNode) {
    var rexBuilder = relNode.getCluster().getRexBuilder();
    return CalciteUtil.applyRexShuttleRecursively(
        relNode,
        new RexShuttle() {
          @Override
          public RexNode visitCall(RexCall call) {
            if (call.getKind() == SqlKind.CAST
                && call.getOperands().get(0) instanceof RexDynamicParam parameter
                && !SqlTypeUtil.equalSansNullability(call.getType(), parameter.getType())) {
              return call.clone(
                  call.getType(),
                  List.of(rexBuilder.makeAbstractCast(parameter.getType(), parameter)));
            }
            return super.visitCall(call);
          }
        });
  }

  @Override
  public final String convert(SqlNode sqlNode) {
    var writer = createWriter();
    sqlNode.unparse(writer, 0, 0);

    return writer.toSqlString().getSql();
  }

  @Override
  public final Dialect getDialect() {
    return dialect;
  }

  @Override
  public final SqlDialect getCalciteSqlDialect() {
    return calciteSqlDialect;
  }

  protected SqlPrettyWriter createWriter() {
    var baseConfig = SqlPrettyWriter.config().withDialect(calciteSqlDialect);
    var config = SqrlConfigurations.SQL_TO_STRING.apply(baseConfig);

    return new DynamicParamSqlPrettyWriter(config);
  }
}
