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

import static org.assertj.core.api.Assertions.assertThat;

import com.datasqrl.calcite.Dialect;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.stream.IntStream;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.prepare.RelOptTableImpl;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;

class SqlConvertersQueryParameterTest {

  @Test
  void givenParameterCastAndFunctionArgument_whenConvertQuery_thenArgumentGetsOwnParameter() {
    var query =
        convertQuery(Dialect.POSTGRES, SqlConvertersQueryParameterTest::plusOneAndSubstring);

    assertThat(query.sql())
        .contains("CAST($1 AS BIGINT) + 1")
        .contains("SUBSTRING(\"name\", 1, $2)");
    assertThat(query.parameterMap()).contains(List.of(0, 0));
  }

  @Test
  void givenParameterCastToTwoTypes_whenConvertQuery_thenEachTypeGetsOwnParameter() {
    var query =
        convertQuery(
            Dialect.POSTGRES,
            (rexBuilder, scan) -> {
              var since = parameter(rexBuilder, SqlTypeName.TIMESTAMP, 3);
              var sinceLtz =
                  rexBuilder.makeAbstractCast(
                      type(rexBuilder, SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 3), since);
              var after =
                  rexBuilder.makeCall(
                      SqlStdOperatorTable.GREATER_THAN, rexBuilder.makeInputRef(scan, 2), sinceLtz);

              return List.of(
                  rexBuilder.makeCall(
                      SqlStdOperatorTable.OR,
                      rexBuilder.makeCall(SqlStdOperatorTable.IS_NULL, since),
                      after));
            });

    assertThat(query.sql())
        .contains("CAST($1 AS TIMESTAMP WITHOUT TIME ZONE) IS NULL")
        .contains("CAST($2 AS TIMESTAMP WITH TIME ZONE)");
    assertThat(query.parameterMap()).contains(List.of(0, 0));
  }

  @Test
  void givenParameterComparedAndCast_whenConvertQuery_thenComparisonGetsOwnParameter() {
    var query =
        convertQuery(
            Dialect.POSTGRES,
            (rexBuilder, scan) -> {
              var id = parameter(rexBuilder, SqlTypeName.BIGINT, 0);
              var idText =
                  rexBuilder.makeAbstractCast(type(rexBuilder, SqlTypeName.VARCHAR, 0), id);

              return List.of(
                  rexBuilder.makeCall(
                      SqlStdOperatorTable.EQUALS, rexBuilder.makeInputRef(scan, 1), id),
                  rexBuilder.makeCall(
                      SqlStdOperatorTable.EQUALS, rexBuilder.makeInputRef(scan, 0), idText));
            });

    assertThat(query.sql())
        .contains("\"small\" = $2")
        .contains("\"name\" = CAST(CAST($1 AS BIGINT) AS TEXT)");
    assertThat(query.parameterMap()).contains(List.of(0, 0));
  }

  @Test
  void givenUntypedParameterWithoutCall_whenConvertQuery_thenKeepsParameterOfCast() {
    var query =
        convertQuery(
            Dialect.POSTGRES,
            (rexBuilder, scan) -> {
              var varchar = type(rexBuilder, SqlTypeName.VARCHAR, 0);
              var arrayType = rexBuilder.getTypeFactory().createArrayType(varchar, -1);
              var tags = rexBuilder.makeDynamicParam(arrayType, 0);

              return List.of(
                  rexBuilder.makeCall(SqlStdOperatorTable.IS_NULL, tags),
                  rexBuilder.makeCall(SqlStdOperatorTable.CARDINALITY, tags));
            });

    assertThat(query.sql())
        .contains("$1 IS NULL")
        .contains("CARDINALITY(CAST($1 AS")
        .doesNotContain("$2");
    assertThat(query.parameterMap()).isEmpty();
  }

  @Test
  void givenParameterWrittenOneWay_whenConvertQuery_thenReturnsNoParameterMap() {
    var query =
        convertQuery(
            Dialect.POSTGRES,
            (rexBuilder, scan) -> {
              var len = parameter(rexBuilder, SqlTypeName.BIGINT, 0);

              return List.of(
                  rexBuilder.makeCall(SqlStdOperatorTable.PLUS, len, bigintOne(rexBuilder)),
                  rexBuilder.makeCall(SqlStdOperatorTable.MULTIPLY, len, bigintOne(rexBuilder)));
            });

    assertThat(query.sql()).contains("CAST($1 AS BIGINT) + 1").contains("CAST($1 AS BIGINT) * 1");
    assertThat(query.parameterMap()).isEmpty();
  }

  @Test
  void givenDialectThatTypesEachOccurrence_whenConvertQuery_thenKeepsParameters() {
    var query = convertQuery(Dialect.DUCKDB, SqlConvertersQueryParameterTest::plusOneAndSubstring);

    assertThat(query.sql()).doesNotContain("$2");
    assertThat(query.parameterMap()).isEmpty();
  }

  @Test
  void givenTimeParameter_whenConvertQueryForDuckDb_thenCastsWithoutPrecision() {
    var query =
        convertQuery(
            Dialect.DUCKDB,
            (rexBuilder, scan) ->
                List.of(
                    rexBuilder.makeCall(
                        SqlStdOperatorTable.IS_NULL, parameter(rexBuilder, SqlTypeName.TIME, 0))));

    assertThat(query.sql()).contains("CAST($1 AS TIME) IS NULL").doesNotContain("TIME(");
  }

  @Test
  void givenTimestampLtzParameter_whenConvertQueryForSnowflake_thenCastsToTimestampLtz() {
    var query =
        convertQuery(
            Dialect.SNOWFLAKE,
            (rexBuilder, scan) ->
                List.of(
                    rexBuilder.makeCall(
                        SqlStdOperatorTable.IS_NULL,
                        parameter(rexBuilder, SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 3))));

    assertThat(query.sql()).contains("AS TIMESTAMP_LTZ(3)) IS NULL");
  }

  /** Builds {@code :len + 1} and {@code SUBSTRING(name, 1, :len)} for a BIGINT {@code :len}. */
  private static List<RexNode> plusOneAndSubstring(RexBuilder rexBuilder, RelNode scan) {
    var len = parameter(rexBuilder, SqlTypeName.BIGINT, 0);
    var one = rexBuilder.makeExactLiteral(BigDecimal.ONE);

    return List.of(
        rexBuilder.makeCall(SqlStdOperatorTable.PLUS, len, bigintOne(rexBuilder)),
        rexBuilder.makeCall(
            SqlStdOperatorTable.SUBSTRING, rexBuilder.makeInputRef(scan, 0), one, len));
  }

  private static RexNode bigintOne(RexBuilder rexBuilder) {
    return rexBuilder.makeExactLiteral(BigDecimal.ONE, type(rexBuilder, SqlTypeName.BIGINT, 0));
  }

  private static RexNode parameter(RexBuilder rexBuilder, SqlTypeName typeName, int precision) {
    return rexBuilder.makeDynamicParam(type(rexBuilder, typeName, precision), 0);
  }

  private static RelDataType type(RexBuilder rexBuilder, SqlTypeName typeName, int precision) {
    var typeFactory = rexBuilder.getTypeFactory();
    if (precision == 0) {
      return typeFactory.createSqlType(typeName);
    }

    return typeFactory.createSqlType(typeName, precision);
  }

  /** Builds and converts {@code SELECT <expressions> FROM Records}, with the parameter count 1. */
  private static Converted convertQuery(
      Dialect dialect, BiFunction<RexBuilder, RelNode, List<RexNode>> expressions) {
    var typeFactory = new JavaTypeFactoryImpl();
    var rexBuilder = new RexBuilder(typeFactory);
    var cluster = RelOptCluster.create(new VolcanoPlanner(), rexBuilder);
    var rowType =
        typeFactory
            .builder()
            .add("name", SqlTypeName.VARCHAR)
            .add("small", SqlTypeName.INTEGER)
            .add("ts", SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 3)
            .build();
    var table = RelOptTableImpl.create(null, rowType, List.of("Records"), (Expression) null);
    var scan = LogicalTableScan.create(cluster, table, List.of());
    var projects = expressions.apply(rexBuilder, scan);
    var names = IntStream.range(0, projects.size()).mapToObj(i -> "c" + i).toList();
    var project = LogicalProject.create(scan, List.of(), projects, names);

    var converters = SqlConvertersFactory.get(dialect);
    var query = converters.convertQuery(project, Map.of(), 1);

    return new Converted(converters.convert(query.sqlNode()), query.parameterMap());
  }

  private record Converted(String sql, Optional<List<Integer>> parameterMap) {}
}
