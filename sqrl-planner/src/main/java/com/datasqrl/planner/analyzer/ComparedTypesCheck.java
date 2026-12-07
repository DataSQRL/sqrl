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
import java.util.List;
import java.util.function.BiConsumer;
import javax.annotation.Nullable;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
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
 * Rejects the comparisons of a number with a character string, which Flink cannot run (see {@link
 * TypeCompatibility#isComparable}).
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class ComparedTypesCheck {

  /**
   * Fails on the first comparison of a number with a character string in the plan. Comparisons with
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
   * Fails on the first comparison with a parameter of a table function that compares a number with
   * a character string. A parameter compared with a value has the type of the value in the plan, so
   * its declared type, which the server binds, must be comparable with that type.
   *
   * @param plan the plan of the table function, with the parameters indexed by argument
   * @param names the names of the arguments, by index
   * @param declaredTypes the declared types of the arguments, by index
   */
  public static void checkParameters(
      RelNode plan, List<String> names, List<RelDataType> declaredTypes, ErrorCollector errors) {
    forEachComparison(
        plan,
        names,
        (comparison, renderer) -> {
          if (!hasParameter(comparison)) {
            return;
          }
          var operands = comparison.getOperands();
          for (var i = 0; i < 2; i++) {
            if (operands.get(i) instanceof RexDynamicParam parameter) {
              var declaredType = declaredTypes.get(parameter.getIndex());
              var valueType = operands.get(1 - i).getType();
              errors.checkFatal(
                  TypeCompatibility.isComparable(declaredType, valueType),
                  ErrorCode.INCOMPARABLE_TYPES,
                  "Cannot compare parameter `%s` of type %s with %s in `%s`. Declare the parameter"
                      + " as %s",
                  names.get(parameter.getIndex()),
                  typeName(declaredType),
                  typeName(valueType),
                  renderer.render(comparison),
                  typeName(valueType));
              return;
            }
          }
          checkOperands(comparison, renderer, errors);
        });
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
   * Calls the action for each binary comparison in the plan, including those in subqueries, with a
   * renderer for the expressions of the node the comparison belongs to.
   */
  private static void forEachComparison(
      RelNode plan, List<String> parameterNames, BiConsumer<RexCall, ExpressionRenderer> action) {
    new RelVisitor() {
      @Override
      public void visit(RelNode node, int ordinal, @Nullable RelNode parent) {
        var inputColumns =
            node.getInputs().stream()
                .flatMap(input -> input.getRowType().getFieldNames().stream())
                .toList();
        var renderer = new ExpressionRenderer(inputColumns, parameterNames);
        node.accept(
            new RexShuttle() {
              @Override
              public RexNode visitCall(RexCall call) {
                if (call.getKind().belongsTo(SqlKind.BINARY_COMPARISON)) {
                  action.accept(call, renderer);
                }
                return super.visitCall(call);
              }

              @Override
              public RexNode visitSubQuery(RexSubQuery subQuery) {
                forEachComparison(subQuery.rel, parameterNames, action);
                return super.visitSubQuery(subQuery);
              }
            });
        super.visit(node, ordinal, parent);
      }
    }.go(plan);
  }
}
