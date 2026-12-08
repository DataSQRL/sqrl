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

import lombok.RequiredArgsConstructor;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.RelBuilder;

/**
 * Rewrites the predicates of a filter condition that have a call of an operator as an operand, as
 * in {@code text_search(...) > 0}.
 */
@RequiredArgsConstructor
public class SimplePredicateTransform implements ExpressionTransform {

  private final SqlOperator operator;
  private final Transform transform;

  /** Rewrites a predicate that has a call of the operator as an operand. */
  public interface Transform {
    RexNode transform(RexBuilder rexBuilder, RexCall predicate);
  }

  @Override
  public RelNode apply(RelNode node, RelBuilder relBuilder) {
    if (!(node instanceof LogicalFilter)) {
      return node;
    }

    return node.accept(new PredicateRewriter(relBuilder.getRexBuilder()));
  }

  /** Rewrites the outermost predicates that have a call of the operator as an operand. */
  @RequiredArgsConstructor
  private class PredicateRewriter extends RexShuttle {

    private final RexBuilder rexBuilder;

    @Override
    public RexNode visitCall(RexCall call) {
      if (isPredicateOfOperator(call)) {
        var transformed = transform.transform(rexBuilder, call);
        if (!transformed.equals(call)) {
          return transformed;
        }
      }

      return super.visitCall(call);
    }

    private boolean isPredicateOfOperator(RexCall call) {
      if (call.getType().getSqlTypeName() != SqlTypeName.BOOLEAN) {
        return false;
      }

      return call.getOperands().stream()
          .anyMatch(
              operand ->
                  operand instanceof RexCall operandCall
                      && operandCall.getOperator().equals(operator));
    }
  }
}
