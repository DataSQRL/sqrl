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

import static org.assertj.core.api.Assertions.assertThat;

import com.datasqrl.calcite.convert.SqlConvertersFactory;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.prepare.RelOptTableImpl;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;

class OperatorRuleTransformerTest {

  private static final String ROUNDED_AMOUNT =
      "CAST(ROUND(CAST(\"amount\" AS NUMERIC), 2) AS DOUBLE PRECISION)";

  private final RexBuilder rexBuilder = new RexBuilder(new JavaTypeFactoryImpl());
  private final RelOptCluster cluster = RelOptCluster.create(new VolcanoPlanner(), rexBuilder);

  @Test
  void givenRoundInFilterCondition_whenConvert_thenRewritesCondition() {
    var scan = scan();
    var filter = LogicalFilter.create(scan, equalsOneAndHalf(round(amount(scan), 2)));

    assertThat(convertToPostgres(filter)).contains("WHERE " + ROUNDED_AMOUNT + " = 1.5");
  }

  @Test
  void givenRoundInJoinCondition_whenConvert_thenRewritesCondition() {
    var left = scan();
    var right = scan();
    var rightAmount = rexBuilder.makeInputRef(amount(right).getType(), 3);
    var condition =
        rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN, round(amount(left), 2), rightAmount);
    var join = LogicalJoin.create(left, right, List.of(), condition, Set.of(), JoinRelType.INNER);

    assertThat(convertToPostgres(join))
        .contains("ON CAST(ROUND(CAST(\"Records\".\"amount\" AS NUMERIC), 2) AS DOUBLE PRECISION)");
  }

  @Test
  void givenRoundInSubQuery_whenConvert_thenRewritesSubQueryPlan() {
    var inner = scan();
    var subQuery = LogicalFilter.create(inner, equalsOneAndHalf(round(amount(inner), 2)));
    var filter = LogicalFilter.create(scan(), RexSubQuery.exists(subQuery));

    assertThat(convertToPostgres(filter))
        .contains("EXISTS (SELECT")
        .contains(ROUNDED_AMOUNT + " = 1.5");
  }

  @Test
  void givenRoundOfRound_whenConvert_thenRewritesBothCalls() {
    var scan = scan();
    var roundOfRound = round(round(amount(scan), 2), 1);
    var project = LogicalProject.create(scan, List.of(), List.of(roundOfRound), List.of("r"));

    assertThat(convertToPostgres(project))
        .contains("CAST(ROUND(CAST(" + ROUNDED_AMOUNT + " AS NUMERIC), 1) AS DOUBLE PRECISION)");
  }

  @Test
  void givenNoCallWithTransform_whenConvert_thenReturnsSamePlan() {
    var scan = scan();
    var filter = LogicalFilter.create(scan, equalsOneAndHalf(amount(scan)));

    assertThat(new OperatorRuleTransformer(Dialect.POSTGRES).convert(filter)).isSameAs(filter);
  }

  private String convertToPostgres(RelNode relNode) {
    var converted = new OperatorRuleTransformer(Dialect.POSTGRES).convert(relNode);
    var converters = SqlConvertersFactory.get(Dialect.POSTGRES);

    return converters.convert(converters.convert(converted, Map.of()));
  }

  /** Scans {@code Records(name VARCHAR, amount DOUBLE)}. */
  private RelNode scan() {
    var rowType =
        rexBuilder
            .getTypeFactory()
            .builder()
            .add("name", SqlTypeName.VARCHAR)
            .add("amount", SqlTypeName.DOUBLE)
            .build();
    var table = RelOptTableImpl.create(null, rowType, List.of("Records"), (Expression) null);

    return LogicalTableScan.create(cluster, table, List.of());
  }

  private RexNode amount(RelNode scan) {
    return rexBuilder.makeInputRef(scan, 1);
  }

  private RexNode round(RexNode value, int scale) {
    return rexBuilder.makeCall(
        SqlStdOperatorTable.ROUND, value, rexBuilder.makeExactLiteral(BigDecimal.valueOf(scale)));
  }

  private RexNode equalsOneAndHalf(RexNode value) {
    return rexBuilder.makeCall(
        SqlStdOperatorTable.EQUALS, value, rexBuilder.makeApproxLiteral(new BigDecimal("1.5")));
  }
}
