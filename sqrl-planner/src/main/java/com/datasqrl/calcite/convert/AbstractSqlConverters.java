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
import java.util.Set;
import java.util.function.Predicate;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.rel2sql.RelToSqlConverterWithHints;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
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
   * Casts each parameter to its type, as in {@code CAST($1 AS BIGINT)}. Otherwise the database
   * infers the type from the query: Postgres makes {@code $1} an integer in {@code "small" * $1},
   * so the server's 1.5 becomes 1, and can't type {@code $1 + $2}.
   *
   * <p>A parameter stays untyped when:
   *
   * <ul>
   *   <li>it is compared with a value, as in {@code "id" = $1}, and gets the value's type.
   *   <li>it is a function argument, as in {@code SUBSTRING("name", 1, $1)}, and gets the type of
   *       the function's signature, since the function may not take its type (Postgres has no
   *       BIGINT length). {@link #writesArgumentType} can cast it anyway.
   *   <li>it is an OFFSET or FETCH.
   * </ul>
   *
   * <p>A parameter cast to another type is first cast to its own type, as in {@code CAST(CAST($1 AS
   * TEXT) AS BIGINT)}, since the database would give it the outer type. A TIMESTAMP cast to
   * TIMESTAMP_LTZ stays as it is: the server binds it as a UTC instant, and a cast through
   * TIMESTAMP would apply the session time zone.
   */
  private RelNode writeParameterTypes(RelNode relNode) {
    var comparedParameters = new ComparedParameterCollector();
    forEachExpression(relNode, comparedParameters);

    var typeWriter =
        new ParameterTypeWriter(
            relNode.getCluster().getRexBuilder(),
            comparedParameters.indexes,
            this::writesArgumentType);

    return forEachExpression(relNode, typeWriter);
  }

  /** Whether to cast a parameter of this type when it is a function argument. */
  protected boolean writesArgumentType(RelDataType type) {
    return false;
  }

  /**
   * Drops the widening cast from an integer comparison: {@code "small" = CAST($1 AS BIGINT) + 1}
   * instead of {@code CAST("small" AS BIGINT) = ...}, so Postgres can use an index on the column.
   * The cast stays when the other side is an untyped parameter, which would get the smaller type.
   */
  private static RelNode compareIntegersDirectly(RelNode relNode) {
    return forEachExpression(relNode, new IntegerWideningRemover());
  }

  /** Whether {@code CAST($1 AS targetType)} needs no inner cast for a parameter of {@code type}. */
  private static boolean castKeepsType(RelDataType type, RelDataType targetType) {
    if (SqlTypeUtil.equalSansNullability(targetType, type)) {
      return true;
    }

    return type.getSqlTypeName() == SqlTypeName.TIMESTAMP
        && targetType.getSqlTypeName() == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE;
  }

  /** Applies the shuttle to the expressions of each node, except to the OFFSET and FETCH. */
  private static RelNode forEachExpression(RelNode relNode, RexShuttle rexShuttle) {
    return relNode.accept(
        new RelHomogeneousShuttle() {
          @Override
          public RelNode visit(RelNode other) {
            var visited = super.visit(other);
            if (visited instanceof Sort) {
              return visited;
            }
            return visited.accept(rexShuttle);
          }
        });
  }

  /** Returns the call with the operands, or the same call if they are unchanged. */
  private static RexNode withOperands(RexCall call, List<RexNode> operands) {
    if (operands.equals(call.getOperands())) {
      return call;
    }
    return call.clone(call.getType(), operands);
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

  /** A shuttle that also visits the expressions of subqueries. */
  private abstract static class SubQueryShuttle extends RexShuttle {
    @Override
    public RexNode visitSubQuery(RexSubQuery subQuery) {
      var visited = (RexSubQuery) super.visitSubQuery(subQuery);
      return visited.clone(forEachExpression(visited.rel, this));
    }
  }

  /** Collects the indexes of the parameters compared with a value. */
  private static class ComparedParameterCollector extends SubQueryShuttle {

    private final Set<Integer> indexes = new HashSet<>();

    @Override
    public RexNode visitCall(RexCall call) {
      if (call.getKind().belongsTo(SqlKind.BINARY_COMPARISON)) {
        var left = call.getOperands().get(0);
        var right = call.getOperands().get(1);
        collectIfComparedWithValue(left, right);
        collectIfComparedWithValue(right, left);
      }
      return super.visitCall(call);
    }

    private void collectIfComparedWithValue(RexNode operand, RexNode other) {
      if (operand instanceof RexDynamicParam parameter && !(other instanceof RexDynamicParam)) {
        indexes.add(parameter.getIndex());
      }
    }
  }

  /** Casts the parameters, see {@link #writeParameterTypes}. */
  @RequiredArgsConstructor
  private static class ParameterTypeWriter extends SubQueryShuttle {

    private final RexBuilder rexBuilder;
    private final Set<Integer> comparedParameters;
    private final Predicate<RelDataType> writesArgumentType;

    @Override
    public RexNode visitDynamicParam(RexDynamicParam parameter) {
      if (!SqlTypeUtil.isAtomic(parameter.getType()) || isCompared(parameter)) {
        return parameter;
      }
      return withType(parameter);
    }

    @Override
    public RexNode visitCall(RexCall call) {
      if (call.getKind() == SqlKind.CAST
          && call.getOperands().get(0) instanceof RexDynamicParam parameter) {
        return visitCastOfParameter(call, parameter);
      }

      if (call.getOperator() instanceof SqlFunction) {
        var arguments = call.getOperands().stream().map(this::visitArgument).toList();
        return withOperands(call, arguments);
      }

      return super.visitCall(call);
    }

    private RexNode visitCastOfParameter(RexCall cast, RexDynamicParam parameter) {
      if (castKeepsType(parameter.getType(), cast.getType())) {
        return cast;
      }

      return cast.clone(cast.getType(), List.of(withType(parameter)));
    }

    private RexNode visitArgument(RexNode argument) {
      if (!(argument instanceof RexDynamicParam parameter)) {
        return argument.accept(this);
      }

      if (!writesArgumentType.test(parameter.getType()) || isCompared(parameter)) {
        return parameter;
      }

      return withType(parameter);
    }

    private boolean isCompared(RexDynamicParam parameter) {
      return comparedParameters.contains(parameter.getIndex());
    }

    private RexNode withType(RexDynamicParam parameter) {
      return rexBuilder.makeAbstractCast(parameter.getType(), parameter);
    }
  }

  /** Drops the integer widening casts, see {@link #compareIntegersDirectly}. */
  private static class IntegerWideningRemover extends SubQueryShuttle {

    @Override
    public RexNode visitCall(RexCall call) {
      var visited = (RexCall) super.visitCall(call);
      if (!visited.getKind().belongsTo(SqlKind.BINARY_COMPARISON)) {
        return visited;
      }

      var left = visited.getOperands().get(0);
      var right = visited.getOperands().get(1);

      return withOperands(
          visited, List.of(withoutWidening(left, right), withoutWidening(right, left)));
    }

    private static RexNode withoutWidening(RexNode operand, RexNode other) {
      if (!CalciteUtil.isIntegerWidening(operand) || other instanceof RexDynamicParam) {
        return operand;
      }

      return ((RexCall) operand).getOperands().get(0);
    }
  }
}
