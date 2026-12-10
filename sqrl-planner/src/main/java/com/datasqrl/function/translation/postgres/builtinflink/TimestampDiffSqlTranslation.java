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
package com.datasqrl.function.translation.postgres.builtinflink;

import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.caseWhen;
import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.cast;
import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.extract;
import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.number;

import com.datasqrl.calcite.Dialect;
import com.datasqrl.calcite.convert.ExpressionTransform;
import com.datasqrl.calcite.convert.SimpleCallTransform;
import com.datasqrl.calcite.function.OperatorRuleTransform;
import com.google.auto.service.AutoService;
import java.util.List;
import org.apache.calcite.avatica.util.TimeUnit;
import org.apache.calcite.avatica.util.TimeUnitRange;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlSpecialOperator;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.fun.SqlDatetimeSubtractionOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.RelBuilder;

/**
 * Computes the difference of two time points in {@code TIMESTAMPDIFF} like Flink does. Calcite
 * writes {@code TIMESTAMPDIFF(DAY, start, end)} as {@code CAST(/INT(Reinterpret(MINUS_DATE(end,
 * start)), 86400000) AS INTEGER)}, and Postgres has no {@code Reinterpret}. This rewrites the
 * {@code Reinterpret(MINUS_DATE(end, start))} into the difference that Flink computes for it, and
 * the division and cast around it turn that into the unit:
 *
 * <ul>
 *   <li>for a day-time unit, the difference of the epoch milliseconds, each rounded down to the
 *       millisecond;
 *   <li>for a year-month unit, the whole months from {@code start} to {@code end} as Flink's {@code
 *       DateTimeUtils.subtractMonths} counts them. Adding the months to {@code start} keeps its
 *       time of day and moves its day of month to the last day of a shorter month.
 * </ul>
 *
 * <p>Flink computes both differences of a {@code TIMESTAMP_LTZ} in UTC, so they don't depend on the
 * session time zone.
 */
@AutoService(OperatorRuleTransform.class)
public class TimestampDiffSqlTranslation implements OperatorRuleTransform {

  private static final SqlOperator MILLIS_BETWEEN = new MillisBetweenOperator();
  private static final SqlOperator MONTHS_BETWEEN = new MonthsBetweenOperator();
  private static final SqlOperator AT_UTC = new AtUtcOperator();

  @Override
  public List<ExpressionTransform> transform(SqlOperator operator) {
    return List.of(new SimpleCallTransform(operator, TimestampDiffSqlTranslation::rewrite));
  }

  @Override
  public Dialect getDialect() {
    return Dialect.POSTGRES;
  }

  @Override
  public String getRuleOperatorName() {
    return "reinterpret";
  }

  private static RexNode rewrite(RelBuilder relBuilder, RexCall reinterpret) {
    if (!(reinterpret.getOperands().get(0) instanceof RexCall difference)
        || !(difference.getOperator() instanceof SqlDatetimeSubtractionOperator)) {
      return reinterpret;
    }

    var rexBuilder = relBuilder.getRexBuilder();
    var end = difference.getOperands().get(0);
    var start = difference.getOperands().get(1);
    if (difference.getType().getSqlTypeName().getFamily() == SqlTypeFamily.INTERVAL_DAY_TIME) {
      return rexBuilder.makeCall(reinterpret.getType(), MILLIS_BETWEEN, List.of(end, start));
    }

    return rexBuilder.makeCall(
        reinterpret.getType(),
        MONTHS_BETWEEN,
        List.of(wallClock(relBuilder, end), wallClock(relBuilder, start)));
  }

  /** Returns the time point as the {@code TIMESTAMP} whose calendar Flink counts months on. */
  private static RexNode wallClock(RelBuilder relBuilder, RexNode timePoint) {
    var rexBuilder = relBuilder.getRexBuilder();
    var typeFactory = rexBuilder.getTypeFactory();
    var timestamp =
        typeFactory.createTypeWithNullability(
            typeFactory.createSqlType(SqlTypeName.TIMESTAMP, 3), timePoint.getType().isNullable());

    var typeName = timePoint.getType().getSqlTypeName();
    if (typeName == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
      return rexBuilder.makeCall(timestamp, AT_UTC, List.of(timePoint));
    }
    if (typeName == SqlTypeName.DATE) {
      return rexBuilder.makeAbstractCast(timestamp, timePoint, false);
    }
    if (typeName == SqlTypeName.TIMESTAMP) {
      return timePoint;
    }

    // Flink counts the months of TIME values from the epoch day, which has no use
    throw new IllegalArgumentException(
        "Postgres can't compute TIMESTAMPDIFF in months or years of %s values".formatted(typeName));
  }

  /**
   * Writes {@code end - start} in milliseconds: {@code CAST(FLOOR(EXTRACT(EPOCH FROM end) * 1000)
   * AS BIGINT) - CAST(FLOOR(EXTRACT(EPOCH FROM start) * 1000) AS BIGINT)}. The cast keeps the
   * division around it an integer division.
   */
  private static class MillisBetweenOperator extends SqlSpecialOperator {

    MillisBetweenOperator() {
      super("MILLIS_BETWEEN", SqlKind.OTHER_FUNCTION);
    }

    @Override
    public void unparse(SqlWriter writer, SqlCall call, int leftPrec, int rightPrec) {
      SqlStdOperatorTable.MINUS
          .createCall(SqlParserPos.ZERO, epochMillis(call.operand(0)), epochMillis(call.operand(1)))
          .unparse(writer, leftPrec, rightPrec);
    }

    private static SqlNode epochMillis(SqlNode timePoint) {
      var millis =
          SqlStdOperatorTable.MULTIPLY.createCall(
              SqlParserPos.ZERO, extract(TimeUnitRange.EPOCH, timePoint), number(1000));
      var floor = SqlStdOperatorTable.FLOOR.createCall(SqlParserPos.ZERO, millis);

      return cast(floor, SqlTypeName.BIGINT);
    }
  }

  /**
   * Writes the whole months from {@code start} to {@code end}, two {@code TIMESTAMP}s. The months
   * between the calendar months of the two dates are one too many if {@code start} moved by them
   * passes the date of {@code end}, and the result is one less if it lands on that date at a later
   * time of day.
   */
  private static class MonthsBetweenOperator extends SqlSpecialOperator {

    MonthsBetweenOperator() {
      super("MONTHS_BETWEEN", SqlKind.OTHER_FUNCTION);
    }

    @Override
    public void unparse(SqlWriter writer, SqlCall call, int leftPrec, int rightPrec) {
      var end = call.operand(0);
      var start = call.operand(1);
      var endDate = cast(end, SqlTypeName.DATE);
      var startDate = cast(start, SqlTypeName.DATE);

      // Flink counts from the earlier date: moving it by the months must not pass the later one
      var months = calendarMonths(end, start);
      var forward = minusOneIf(greaterThan(plusMonths(startDate, months), endDate), months);
      var backward =
          plus(
              months,
              oneIf(
                  greaterThan(
                      SqlStdOperatorTable.MINUS.createCall(
                          SqlParserPos.ZERO, endDate, monthsInterval(months)),
                      startDate)));
      var wholeMonths =
          caseWhen(
              SqlStdOperatorTable.GREATER_THAN_OR_EQUAL.createCall(
                  SqlParserPos.ZERO, endDate, startDate),
              forward,
              backward);

      var sameDateEarlierTime =
          SqlStdOperatorTable.AND.createCall(
              SqlParserPos.ZERO,
              SqlStdOperatorTable.EQUALS.createCall(
                  SqlParserPos.ZERO, plusMonths(startDate, wholeMonths), endDate),
              SqlStdOperatorTable.LESS_THAN.createCall(
                  SqlParserPos.ZERO, cast(end, SqlTypeName.TIME), cast(start, SqlTypeName.TIME)));

      minusOneIf(sameDateEarlierTime, wholeMonths).unparse(writer, leftPrec, rightPrec);
    }

    /** The months between the calendar months of {@code start} and {@code end}. */
    private static SqlNode calendarMonths(SqlNode end, SqlNode start) {
      var years =
          SqlStdOperatorTable.MINUS.createCall(
              SqlParserPos.ZERO,
              extract(TimeUnitRange.YEAR, end),
              extract(TimeUnitRange.YEAR, start));
      var months =
          SqlStdOperatorTable.MINUS.createCall(
              SqlParserPos.ZERO,
              plus(
                  SqlStdOperatorTable.MULTIPLY.createCall(SqlParserPos.ZERO, years, number(12)),
                  extract(TimeUnitRange.MONTH, end)),
              extract(TimeUnitRange.MONTH, start));

      return cast(months, SqlTypeName.INTEGER);
    }

    private static SqlNode plusMonths(SqlNode date, SqlNode months) {
      return plus(date, monthsInterval(months));
    }

    private static SqlNode monthsInterval(SqlNode months) {
      var oneMonth =
          SqlLiteral.createInterval(
              1,
              "1",
              new SqlIntervalQualifier(TimeUnit.MONTH, null, SqlParserPos.ZERO),
              SqlParserPos.ZERO);

      return SqlStdOperatorTable.MULTIPLY.createCall(SqlParserPos.ZERO, months, oneMonth);
    }

    private static SqlNode minusOneIf(SqlNode condition, SqlNode value) {
      return SqlStdOperatorTable.MINUS.createCall(SqlParserPos.ZERO, value, oneIf(condition));
    }

    private static SqlNode oneIf(SqlNode condition) {
      return caseWhen(condition, number(1), number(0));
    }

    private static SqlNode greaterThan(SqlNode left, SqlNode right) {
      return SqlStdOperatorTable.GREATER_THAN.createCall(SqlParserPos.ZERO, left, right);
    }

    private static SqlNode plus(SqlNode left, SqlNode right) {
      return SqlStdOperatorTable.PLUS.createCall(SqlParserPos.ZERO, left, right);
    }
  }

  /** Writes {@code (timestamp AT TIME ZONE 'UTC')}, the UTC wall clock of a {@code timestamptz}. */
  private static class AtUtcOperator extends SqlSpecialOperator {

    AtUtcOperator() {
      super("AT_UTC", SqlKind.OTHER_FUNCTION);
    }

    @Override
    public void unparse(SqlWriter writer, SqlCall call, int leftPrec, int rightPrec) {
      var frame = writer.startList("(", ")");
      call.operand(0).unparse(writer, 0, 0);
      writer.keyword("AT TIME ZONE");
      SqlLiteral.createCharString("UTC", SqlParserPos.ZERO).unparse(writer, 0, 0);
      writer.endList(frame);
    }
  }
}
