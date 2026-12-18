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
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.table.planner.calcite.FlinkTypeSystem;
import org.junit.jupiter.api.Test;

class OperatorRuleTransformerTest {

  private static final String ROUNDED_AMOUNT =
      "CAST(ROUND(CAST(\"amount\" AS NUMERIC), 2) AS DOUBLE PRECISION)";

  private final RexBuilder rexBuilder =
      new RexBuilder(new JavaTypeFactoryImpl(FlinkTypeSystem.INSTANCE));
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

  @Test
  void givenRoundOfDecimalToColumnDigits_whenConvertToDuckDb_thenWritesOneArmPerDigits() {
    var scan = prices();
    var project = project(scan, round(price(scan), digits(scan)));

    assertThat(convertToDuckDb(project))
        .isEqualToIgnoringWhitespace(
            """
            SELECT CASE WHEN "digits" >= 2 THEN "price"
            WHEN "digits" = 1 THEN CAST(ROUND("price", 1) AS DECIMAL(5, 2))
            WHEN "digits" = 0 THEN CAST(ROUND("price", 0) AS DECIMAL(5, 2))
            WHEN "digits" = -1 THEN CAST(ROUND("price", -1) AS DECIMAL(5, 2))
            WHEN "digits" = -2 THEN CAST(ROUND("price", -2) AS DECIMAL(5, 2))
            WHEN "digits" = -3 THEN CAST(ROUND(CAST("price" AS DECIMAL(6, 2)), -3) AS DECIMAL(5, 2))
            WHEN "digits" < -3 AND "price" IS NOT NULL THEN CAST(0 AS DECIMAL(5, 2))
            ELSE NULL END AS "r"
            FROM "Prices"            """);
  }

  @Test
  void givenRoundOfDecimalToColumnDigits_whenConvertToDuckDb_thenKeepsTypeOfCall() {
    var scan = prices();
    var project = project(scan, round(price(scan), digits(scan)));

    var converted = new OperatorRuleTransformer(Dialect.DUCKDB).convert(project);

    assertThat(converted.getRowType()).isEqualTo(project.getRowType());
  }

  @Test
  void givenRoundOfDecimalToLiteralDigits_whenConvertToDuckDb_thenReturnsSamePlan() {
    var scan = prices();
    var project = project(scan, round(price(scan), 1));

    assertThat(new OperatorRuleTransformer(Dialect.DUCKDB).convert(project)).isSameAs(project);
  }

  @Test
  void givenRoundOfDecimalToCastLiteralDigits_whenConvertToDuckDb_thenReturnsSamePlan() {
    var scan = prices();
    var integer = rexBuilder.getTypeFactory().createSqlType(SqlTypeName.INTEGER);
    var castLiteral =
        rexBuilder.makeAbstractCast(
            integer, rexBuilder.makeExactLiteral(BigDecimal.ONE, bigint()), false);
    var project = project(scan, round(price(scan), castLiteral));

    assertThat(new OperatorRuleTransformer(Dialect.DUCKDB).convert(project)).isSameAs(project);
  }

  @Test
  void givenRoundOfDoubleToColumnDigits_whenConvertToDuckDb_thenReturnsSamePlan() {
    var scan = prices();
    var project = project(scan, round(rexBuilder.makeInputRef(scan, 0), digits(scan)));

    assertThat(new OperatorRuleTransformer(Dialect.DUCKDB).convert(project)).isSameAs(project);
  }

  @Test
  void givenRoundOfDecimalWithoutDigits_whenConvertToDuckDb_thenReturnsSamePlan() {
    var scan = prices();
    var project = project(scan, rexBuilder.makeCall(SqlStdOperatorTable.ROUND, price(scan)));

    assertThat(new OperatorRuleTransformer(Dialect.DUCKDB).convert(project)).isSameAs(project);
  }

  @Test
  void givenRoundOfRoundToColumnDigits_whenConvertToDuckDb_thenRewritesBothCalls() {
    var scan = prices();
    var project = project(scan, round(round(price(scan), digits(scan)), digits(scan)));

    var sql = convertToDuckDb(project);

    // The outer CASE repeats the inner CASE in each of its 7 arms, the inner CASE has 5 calls
    assertThat(sql).doesNotContain("\"digits\")");
    assertThat(sql.split("ROUND\\((CAST\\()?\"price\"[^,]*, -?\\d\\)", -1)).hasSize(7 * 5 + 1);
    assertThat(sql.split("ROUND\\((CAST\\()?CASE", -1)).hasSize(5 + 1);
  }

  @Test
  void givenRoundOfNotNullDecimal_whenConvertToDuckDb_thenZeroArmHasNoNullCheck() {
    var scan = prices();
    var project = project(scan, round(rexBuilder.makeInputRef(scan, 3), digits(scan)));

    assertThat(convertToDuckDb(project))
        .contains("WHEN \"digits\" >= 0 THEN \"quantity\"")
        .contains("WHEN \"digits\" = -2 THEN CAST(ROUND(\"quantity\", -2) AS DECIMAL(3, 0))")
        .contains(
            "WHEN \"digits\" = -3"
                + " THEN CAST(ROUND(CAST(\"quantity\" AS DECIMAL(4, 0)), -3) AS DECIMAL(3, 0))")
        .contains("WHEN \"digits\" < -3 THEN CAST(0 AS DECIMAL(3, 0)) ")
        .doesNotContain("IS NOT NULL");
  }

  @Test
  void givenRoundOfDecimalWithMostDigits_whenConvertToDuckDb_thenChecksNullInsteadOfWidening() {
    var scan = prices();
    var project = project(scan, round(rexBuilder.makeInputRef(scan, 4), digits(scan)));

    assertThat(convertToDuckDb(project))
        .contains("WHEN \"digits\" = -1 THEN CAST(ROUND(\"total\", -1) AS DECIMAL(38, 36))")
        .contains(
            "WHEN \"digits\" = -2 AND \"total\" IS NOT NULL"
                + " THEN CAST(ROUND(\"total\", -2) AS DECIMAL(38, 36))")
        .contains("WHEN \"digits\" < -2 AND \"total\" IS NOT NULL THEN CAST(0 AS DECIMAL(38, 36))");
  }

  private String convertToPostgres(RelNode relNode) {
    return convertTo(Dialect.POSTGRES, relNode);
  }

  private String convertToDuckDb(RelNode relNode) {
    return convertTo(Dialect.DUCKDB, relNode);
  }

  private String convertTo(Dialect dialect, RelNode relNode) {
    var converted = new OperatorRuleTransformer(dialect).convert(relNode);
    var converters = SqlConvertersFactory.get(dialect);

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

  /**
   * Scans {@code Prices(amount DOUBLE, price DECIMAL(5, 2), digits INTEGER, quantity DECIMAL(3, 0)
   * NOT NULL, total DECIMAL(38, 36))}.
   */
  private RelNode prices() {
    var rowType =
        rexBuilder
            .getTypeFactory()
            .builder()
            .add("amount", SqlTypeName.DOUBLE)
            .add("price", SqlTypeName.DECIMAL, 5, 2)
            .nullable(true)
            .add("digits", SqlTypeName.INTEGER)
            .nullable(true)
            .add("quantity", SqlTypeName.DECIMAL, 3, 0)
            .add("total", SqlTypeName.DECIMAL, 38, 36)
            .nullable(true)
            .build();
    var table = RelOptTableImpl.create(null, rowType, List.of("Prices"), (Expression) null);

    return LogicalTableScan.create(cluster, table, List.of());
  }

  private RelNode project(RelNode input, RexNode expression) {
    return LogicalProject.create(input, List.of(), List.of(expression), List.of("r"));
  }

  private RexNode amount(RelNode scan) {
    return rexBuilder.makeInputRef(scan, 1);
  }

  private RexNode price(RelNode prices) {
    return rexBuilder.makeInputRef(prices, 1);
  }

  private RexNode digits(RelNode prices) {
    return rexBuilder.makeInputRef(prices, 2);
  }

  private RelDataType bigint() {
    return rexBuilder.getTypeFactory().createSqlType(SqlTypeName.BIGINT);
  }

  private RexNode round(RexNode value, int scale) {
    return round(value, rexBuilder.makeExactLiteral(BigDecimal.valueOf(scale)));
  }

  private RexNode round(RexNode value, RexNode digits) {
    return rexBuilder.makeCall(SqlStdOperatorTable.ROUND, value, digits);
  }

  private RexNode equalsOneAndHalf(RexNode value) {
    return rexBuilder.makeCall(
        SqlStdOperatorTable.EQUALS, value, rexBuilder.makeApproxLiteral(new BigDecimal("1.5")));
  }
}
