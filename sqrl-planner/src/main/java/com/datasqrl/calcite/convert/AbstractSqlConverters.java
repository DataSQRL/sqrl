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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.rel2sql.RelToSqlConverterWithHints;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexDynamicParam;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.sql.CalciteFixes;
import org.apache.calcite.sql.SqlDialect;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.pretty.SqlPrettyWriter;
import org.apache.calcite.sql.type.SqlTypeName;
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
            .visitRoot(compareIntegersDirectly(writeParameterTypes(relNode)))
            .asStatement();

    IntervalLiterals.useValueUnits(sqlNode);
    if (appendSelectLists) {
      CalciteFixes.appendSelectLists(sqlNode);
    }

    return sqlNode;
  }

  /**
   * Writes each parameter with its type, as in {@code CAST($1 AS BIGINT)}. The database infers the
   * type of an untyped parameter from the query, but the server binds the value with the type of
   * the parameter: Postgres makes {@code $1} an integer in {@code "small" * $1}, so the server's
   * 1.5 becomes 1, and it cannot type {@code $1 + $2} at all.
   *
   * <p>A parameter stays untyped where the database infers its type from the query:
   *
   * <ul>
   *   <li>The query compares it with a value, as in {@code "id" = $1 OR $1 IS NULL}: the parameter
   *       has the type of the value.
   *   <li>It is an argument of a function, as in {@code SUBSTRING("name", 1, $1)}, unless {@link
   *       #writesArgumentType} says otherwise: the database takes the type from the signature of
   *       the function, which may not accept the type of the parameter, like Postgres takes no
   *       BIGINT length.
   *   <li>It is an OFFSET or FETCH.
   * </ul>
   *
   * <p>A parameter that the query casts to another type is cast to its own type first, as in {@code
   * CAST(CAST($1 AS TEXT) AS BIGINT)}, because the database would make it the type of the cast.
   * Only a TIMESTAMP cast to TIMESTAMP_LTZ stays as it is: the server binds the value as an instant
   * in UTC, and a cast through TIMESTAMP would read it in the time zone of the database session.
   */
  private RelNode writeParameterTypes(RelNode relNode) {
    var comparedParameters = new HashSet<Integer>();
    forEachExpression(
        relNode,
        new SubQueryShuttle() {
          @Override
          public RexNode visitCall(RexCall call) {
            if (call.getKind().belongsTo(SqlKind.BINARY_COMPARISON)) {
              var left = call.getOperands().get(0);
              var right = call.getOperands().get(1);
              if (left instanceof RexDynamicParam parameter
                  && !(right instanceof RexDynamicParam)) {
                comparedParameters.add(parameter.getIndex());
              }
              if (right instanceof RexDynamicParam parameter
                  && !(left instanceof RexDynamicParam)) {
                comparedParameters.add(parameter.getIndex());
              }
            }
            return super.visitCall(call);
          }
        });
    var rexBuilder = relNode.getCluster().getRexBuilder();
    return forEachExpression(
        relNode,
        new SubQueryShuttle() {
          @Override
          public RexNode visitDynamicParam(RexDynamicParam parameter) {
            return SqlTypeUtil.isAtomic(parameter.getType())
                    && !comparedParameters.contains(parameter.getIndex())
                ? rexBuilder.makeAbstractCast(parameter.getType(), parameter)
                : parameter;
          }

          @Override
          public RexNode visitCall(RexCall call) {
            if (call.getKind() == SqlKind.CAST
                && call.getOperands().get(0) instanceof RexDynamicParam parameter) {
              return castKeepsType(parameter.getType(), call.getType())
                  ? call
                  : call.clone(
                      call.getType(),
                      List.of(rexBuilder.makeAbstractCast(parameter.getType(), parameter)));
            }
            if (call.getOperator() instanceof SqlFunction) {
              var operands =
                  call.getOperands().stream()
                      .map(
                          operand ->
                              operand instanceof RexDynamicParam parameter
                                  ? writeArgumentType(parameter)
                                  : operand.accept(this))
                      .toList();
              return operands.equals(call.getOperands())
                  ? call
                  : call.clone(call.getType(), operands);
            }
            return super.visitCall(call);
          }

          private RexNode writeArgumentType(RexDynamicParam parameter) {
            return writesArgumentType(parameter.getType())
                    && !comparedParameters.contains(parameter.getIndex())
                ? rexBuilder.makeAbstractCast(parameter.getType(), parameter)
                : parameter;
          }
        });
  }

  /**
   * Whether to write the type of a parameter that is an argument of a function, which the database
   * otherwise takes from the signature of the function.
   */
  protected boolean writesArgumentType(RelDataType type) {
    return false;
  }

  /**
   * Compares integers without widening one of them, as in {@code "small" = CAST($1 AS BIGINT) + 1}
   * instead of {@code CAST("small" AS BIGINT) = ...}: databases compare integers of different sizes
   * directly, and Postgres uses an index on the column only without the cast. The cast stays when
   * the other operand is an untyped parameter, which would get the smaller type.
   */
  private static RelNode compareIntegersDirectly(RelNode relNode) {
    return forEachExpression(
        relNode,
        new SubQueryShuttle() {
          @Override
          public RexNode visitCall(RexCall call) {
            var visited = (RexCall) super.visitCall(call);
            if (!visited.getKind().belongsTo(SqlKind.BINARY_COMPARISON)) {
              return visited;
            }
            var left = visited.getOperands().get(0);
            var right = visited.getOperands().get(1);
            var operands = List.of(withoutWidening(left, right), withoutWidening(right, left));
            return operands.equals(visited.getOperands())
                ? visited
                : visited.clone(visited.getType(), operands);
          }
        });
  }

  private static RexNode withoutWidening(RexNode operand, RexNode other) {
    return CalciteUtil.isIntegerWidening(operand) && !(other instanceof RexDynamicParam)
        ? ((RexCall) operand).getOperands().get(0)
        : operand;
  }

  /** Whether the database reads a parameter of the type as the target type of a cast. */
  private static boolean castKeepsType(RelDataType type, RelDataType targetType) {
    return SqlTypeUtil.equalSansNullability(targetType, type)
        || (type.getSqlTypeName() == SqlTypeName.TIMESTAMP
            && targetType.getSqlTypeName() == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE);
  }

  /** Applies the shuttle to the expressions of each node, except to the OFFSET and FETCH. */
  private static RelNode forEachExpression(RelNode relNode, RexShuttle rexShuttle) {
    return relNode.accept(
        new RelHomogeneousShuttle() {
          @Override
          public RelNode visit(RelNode other) {
            var visited = super.visit(other);
            return visited instanceof Sort ? visited : visited.accept(rexShuttle);
          }
        });
  }

  /** A shuttle that also visits the expressions of subqueries. */
  private abstract static class SubQueryShuttle extends RexShuttle {
    @Override
    public RexNode visitSubQuery(RexSubQuery subQuery) {
      var visited = (RexSubQuery) super.visitSubQuery(subQuery);
      return visited.clone(forEachExpression(visited.rel, this));
    }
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
