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
package com.datasqrl.calcite;

import com.datasqrl.calcite.convert.ExpressionTransform;
import com.datasqrl.calcite.function.OperatorRuleTransform;
import com.datasqrl.canonicalizer.Name;
import com.datasqrl.function.translation.SqlTranslation;
import com.datasqrl.util.ServiceLoaderDiscovery;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.RelFactories;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.tools.RelBuilder;

/**
 * Rewrites the functions of a plan for a database dialect with the {@link OperatorRuleTransform}s
 * of the dialect, in every node of the plan and of its subqueries.
 *
 * <p>Simpler transformations that only require switching out the function name or parameter order
 * should be implemented via {@link SqlTranslation} which happen during unparsing.
 */
public class OperatorRuleTransformer {

  @Getter private final Dialect dialect;
  private final Map<Name, OperatorRuleTransform> transformMap;

  public OperatorRuleTransformer(Dialect dialect) {
    this.dialect = dialect;
    // Lookup all transformations for this dialect by service discovery
    this.transformMap =
        ServiceLoaderDiscovery.getAll(OperatorRuleTransform.class).stream()
            .filter(transform -> transform.getDialect() == dialect)
            .collect(Collectors.toMap(t -> Name.lower(t.getRuleOperatorName()), t -> t));
  }

  /** Whether this transformer rewrites calls of the operator for its dialect. */
  public boolean transforms(SqlOperator operator) {
    return transformMap.containsKey(Name.lower(operator.getName()));
  }

  /**
   * Applies the transforms of the functions that the plan calls to each node, in order, until none
   * changes the node.
   */
  public RelNode convert(RelNode relNode) {
    var transforms =
        findTransforms(relNode).entrySet().stream()
            .flatMap(entry -> entry.getValue().transform(entry.getKey()).stream())
            .toList();
    if (transforms.isEmpty()) {
      return relNode;
    }

    var relBuilder = RelFactories.LOGICAL_BUILDER.create(relNode.getCluster(), null);

    return forEachNode(relNode, node -> applyUntilUnchanged(node, transforms, relBuilder));
  }

  private Map<SqlOperator, OperatorRuleTransform> findTransforms(RelNode relNode) {
    var finder = new TransformFinder();
    forEachNode(relNode, node -> node.accept(finder));

    return finder.transforms;
  }

  private static RelNode applyUntilUnchanged(
      RelNode node, List<ExpressionTransform> transforms, RelBuilder relBuilder) {
    var transformed = node;
    RelNode previous;
    do {
      previous = transformed;
      for (var transform : transforms) {
        transformed = transform.apply(transformed, relBuilder);
      }
    } while (transformed != previous);

    return transformed;
  }

  /** Applies the action to each node of the plan and of its subqueries, inputs first. */
  private static RelNode forEachNode(RelNode relNode, UnaryOperator<RelNode> action) {
    return relNode.accept(new NodeVisitor(action));
  }

  /** Finds the operators of the plan's calls that the dialect has a transform for. */
  private class TransformFinder extends RexShuttle {

    private final Map<SqlOperator, OperatorRuleTransform> transforms = new LinkedHashMap<>();

    @Override
    public RexNode visitCall(RexCall call) {
      var transform = transformMap.get(Name.lower(call.getOperator().getName()));
      if (transform != null) {
        transforms.put(call.getOperator(), transform);
      }

      return super.visitCall(call);
    }
  }

  /** Applies the action to a node after its inputs and the plans of its subqueries. */
  @RequiredArgsConstructor
  private static class NodeVisitor extends RelHomogeneousShuttle {

    private final UnaryOperator<RelNode> action;

    @Override
    public RelNode visit(RelNode other) {
      var visited = super.visit(other);

      return action.apply(visited.accept(new SubQueryVisitor(this)));
    }
  }

  /** Visits the plan of each subquery with the node visitor. */
  @RequiredArgsConstructor
  private static class SubQueryVisitor extends RexShuttle {

    private final NodeVisitor nodeVisitor;

    @Override
    public RexNode visitSubQuery(RexSubQuery subQuery) {
      var visited = (RexSubQuery) super.visitSubQuery(subQuery);
      var rel = visited.rel.accept(nodeVisitor);
      if (rel == visited.rel) {
        return visited;
      }

      return visited.clone(rel);
    }
  }
}
