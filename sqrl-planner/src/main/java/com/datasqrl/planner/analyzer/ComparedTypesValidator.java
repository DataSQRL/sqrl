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
package com.datasqrl.planner.analyzer;

import static com.datasqrl.plan.index.ExpressionRenderer.typeName;

import com.datasqrl.calcite.type.TypeCompatibility;
import com.datasqrl.error.ErrorCode;
import com.datasqrl.error.ErrorCollector;
import com.datasqrl.plan.index.ExpressionRenderer;
import com.datasqrl.planner.parser.SqrlTableFunctionStatement.ParsedArgument;
import java.util.List;
import java.util.function.BiConsumer;
import javax.annotation.Nullable;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.RequiredArgsConstructor;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelVisitor;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexDynamicParam;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.rex.RexVisitorImpl;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.util.Util;

/**
 * Rejects comparisons of a number with a string, which Flink can't run (see {@link
 * TypeCompatibility#isComparable}).
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class ComparedTypesValidator {

  /**
   * Fails on the first comparison of a number with a string in the plan. Comparisons with
   * parameters are left to {@link #checkParameters}, which knows their names and declared types.
   */
  public static void checkComparisons(RelNode plan, ErrorCollector errors) {
    forEachComparison(
        plan,
        List.of(),
        (comparison, renderer) -> {
          if (!hasParameter(comparison)) {
            checkOperands(comparison, renderer, errors);
          }
        });
  }

  /**
   * Fails on the first comparison of a parameter with a value where one is a number and the other a
   * string, going by the parameter's declared type. In the plan, the parameter has the value's
   * type, but the server binds the declared type.
   *
   * @param plan the table function's plan, with the parameters indexed by argument
   * @param arguments the table function's arguments, by index
   */
  public static void checkParameters(
      RelNode plan, List<ParsedArgument> arguments, ErrorCollector errors) {
    forEachComparison(
        plan,
        arguments.stream().map(argument -> argument.getName().get()).toList(),
        (comparison, renderer) -> {
          if (!hasParameter(comparison)) {
            return;
          }
          var operands = comparison.getOperands();
          for (var i = 0; i < 2; i++) {
            if (operands.get(i) instanceof RexDynamicParam parameter) {
              var argument = arguments.get(parameter.getIndex());
              var declaredType = argument.getResolvedRelDataType();
              var valueType = operands.get(1 - i).getType();
              errors.checkFatal(
                  TypeCompatibility.isComparable(declaredType, valueType),
                  ErrorCode.INCOMPARABLE_TYPES,
                  "Cannot compare %s of type %s with %s in `%s`. %s",
                  describe(argument),
                  typeName(declaredType),
                  typeName(valueType),
                  renderer.render(comparison),
                  remedy(argument, valueType));
              return;
            }
          }
          checkOperands(comparison, renderer, errors);
        });
  }

  /** Like {@code parameter `id`}, or {@code parent field `id`} for a {@code this.id} field. */
  private static String describe(ParsedArgument argument) {
    if (argument.isParentField()) {
      return "parent field `%s`".formatted(argument.getName().get());
    }
    return "parameter `%s`".formatted(argument.getName().get());
  }

  /** Declare the parameter with the value's type, or cast a parent field, which isn't declared. */
  private static String remedy(ParsedArgument argument, RelDataType valueType) {
    if (argument.isParentField()) {
      return "Cast `this.%s` to %s".formatted(argument.getName().get(), typeName(valueType));
    }
    return "Declare the parameter as %s".formatted(typeName(valueType));
  }

  private static void checkOperands(
      RexCall comparison, ExpressionRenderer renderer, ErrorCollector errors) {
    var left = comparison.getOperands().get(0).getType();
    var right = comparison.getOperands().get(1).getType();
    errors.checkFatal(
        TypeCompatibility.isComparable(left, right),
        ErrorCode.INCOMPARABLE_TYPES,
        "Cannot compare %s with %s in `%s`. Cast one side to the type of the other",
        typeName(left),
        typeName(right),
        renderer.render(comparison));
  }

  private static boolean hasParameter(RexNode node) {
    var finder =
        new RexVisitorImpl<Void>(true) {
          @Override
          public Void visitDynamicParam(RexDynamicParam dynamicParam) {
            throw Util.FoundOne.NULL;
          }
        };
    try {
      node.accept(finder);
      return false;
    } catch (Util.FoundOne e) {
      return true;
    }
  }

  /**
   * Calls the action for each binary comparison in the plan and its subqueries, with a renderer for
   * the expressions of the comparison's node.
   */
  private static void forEachComparison(
      RelNode plan, List<String> parameterNames, BiConsumer<RexCall, ExpressionRenderer> action) {
    new ComparisonVisitor(parameterNames, action).go(plan);
  }

  /** Visits the nodes of a plan for {@link #forEachComparison}. */
  @RequiredArgsConstructor
  private static class ComparisonVisitor extends RelVisitor {

    private final List<String> parameterNames;
    private final BiConsumer<RexCall, ExpressionRenderer> action;

    @Override
    public void visit(RelNode node, int ordinal, @Nullable RelNode parent) {
      node.accept(new ExpressionVisitor(rendererFor(node)));
      super.visit(node, ordinal, parent);
    }

    private ExpressionRenderer rendererFor(RelNode node) {
      var inputColumns =
          node.getInputs().stream()
              .flatMap(input -> input.getRowType().getFieldNames().stream())
              .toList();

      return new ExpressionRenderer(inputColumns, parameterNames);
    }

    /** Visits the expressions of one node, and the plan of each subquery in them. */
    @RequiredArgsConstructor
    private class ExpressionVisitor extends RexShuttle {

      private final ExpressionRenderer renderer;

      @Override
      public RexNode visitCall(RexCall call) {
        if (call.getKind().belongsTo(SqlKind.BINARY_COMPARISON)) {
          action.accept(call, renderer);
        }

        return super.visitCall(call);
      }

      @Override
      public RexNode visitSubQuery(RexSubQuery subQuery) {
        new ComparisonVisitor(parameterNames, action).go(subQuery.rel);

        return super.visitSubQuery(subQuery);
      }
    }
  }
}
