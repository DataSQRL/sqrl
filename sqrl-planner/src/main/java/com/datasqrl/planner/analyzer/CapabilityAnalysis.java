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

import com.datasqrl.calcite.SqrlRexUtil;
import com.datasqrl.engine.EngineFeature;
import com.datasqrl.plan.rules.EngineCapability;
import com.datasqrl.plan.rules.EngineCapability.Feature;
import com.datasqrl.plan.rules.EngineCapability.Function;
import java.util.HashSet;
import java.util.Set;
import lombok.Getter;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexVisitorImpl;
import org.apache.calcite.sql.SqlOperator;

/** Analyzes the engine capabilities needed to execute a particular query */
public class CapabilityAnalysis extends RexVisitorImpl<Void> {

  @Getter private final Set<EngineCapability> requiredCapabilities = new HashSet<>();

  public CapabilityAnalysis() {
    super(true);
  }

  public void add(EngineFeature feature) {
    requiredCapabilities.add(new Feature(feature));
  }

  public void add(SqlOperator operator) {
    requiredCapabilities.add(new Function(operator));
  }

  @Override
  public Void visitCall(RexCall call) {
    if (SqrlRexUtil.isNOW(call.getOperator())) {
      add(EngineFeature.NOW);
    } else {
      add(call.getOperator());
    }
    return super.visitCall(call);
  }

  public void analyzeRexNode(Iterable<RexNode> rexNodes) {
    rexNodes.forEach(rexNode -> rexNode.accept(this));
  }

  public void analyzeRexNode(RexNode rexNode) {
    rexNode.accept(this);
  }

  /**
   * Records the functions that the given expressions call, but no features. Unlike a filter or a
   * join condition, a projection does not make the query depend on the query time, so a call of
   * {@code NOW()} in it is skipped.
   */
  public void analyzeFunctionCalls(Iterable<RexNode> rexNodes) {
    var functionCalls =
        new RexVisitorImpl<Void>(true) {
          @Override
          public Void visitCall(RexCall call) {
            if (!SqrlRexUtil.isNOW(call.getOperator())) {
              add(call.getOperator());
            }
            return super.visitCall(call);
          }
        };

    rexNodes.forEach(rexNode -> rexNode.accept(functionCalls));
  }

  public void analyzeAggregates(Iterable<AggregateCall> aggregates) {
    aggregates.forEach(aggregate -> add(aggregate.getAggregation()));
  }
}
