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
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.tools.RelBuilder;

/** Rewrites the calls of an operator in the expressions of any plan node. */
@RequiredArgsConstructor
public class SimpleCallTransform implements ExpressionTransform {

  private final SqlOperator operator;
  private final Transform transform;

  /** Rewrites a call of the operator, or returns the call to leave it as it is. */
  public interface Transform {
    RexNode transform(RelBuilder relBuilder, RexCall call);
  }

  @Override
  public RelNode apply(RelNode node, RelBuilder relBuilder) {
    return node.accept(new CallRewriter(relBuilder));
  }

  /**
   * Rewrites the outermost calls of the operator. A rewritten call is not visited again, the caller
   * applies the transform until nothing changes.
   */
  @RequiredArgsConstructor
  private class CallRewriter extends RexShuttle {

    private final RelBuilder relBuilder;

    @Override
    public RexNode visitCall(RexCall call) {
      if (call.getOperator().equals(operator)) {
        var transformed = transform.transform(relBuilder, call);
        if (!transformed.equals(call)) {
          return transformed;
        }
      }

      return super.visitCall(call);
    }
  }
}
