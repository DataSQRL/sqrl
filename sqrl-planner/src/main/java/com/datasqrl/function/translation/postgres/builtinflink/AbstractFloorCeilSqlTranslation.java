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

import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.call;
import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.caseWhen;
import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.cast;
import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.string;

import com.datasqrl.calcite.Dialect;
import com.datasqrl.calcite.convert.ExpressionTransform;
import com.datasqrl.calcite.convert.SimpleCallTransform;
import com.datasqrl.calcite.function.OperatorRuleTransform;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.calcite.avatica.util.TimeUnit;
import org.apache.calcite.avatica.util.TimeUnitRange;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlSpecialOperator;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.RelBuilder;

/**
 * Rounds a {@code DATE}, {@code TIMESTAMP} or {@code TIMESTAMP_LTZ} down or up to a time unit like
 * Flink's {@code FLOOR(value TO unit)} and {@code CEIL(value TO unit)}, with {@code date_trunc}:
 *
 * <ul>
 *   <li>Flink's weeks start on Sunday, those of Postgres on Monday.
 *   <li>Flink rounds up to a day or a longer unit by the date alone, ignoring the time of day. It
 *       moves on to the next unit unless the date starts one: a year and a quarter start on January
 *       1, a month on its first day and a week on Sunday. It always moves on to the next decade,
 *       century and millennium, and a {@code DATE} to the next day.
 *   <li>A {@code DATE} rounded to a unit shorter than a day stays as it is.
 * </ul>
 *
 * <p>Both round a {@code TIMESTAMP_LTZ} in their session time zone.
 */
abstract class AbstractFloorCeilSqlTranslation implements OperatorRuleTransform {

  private static final List<SqlTypeName> ROUNDED_TYPES =
      List.of(SqlTypeName.DATE, SqlTypeName.TIMESTAMP, SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE);

  private static final Set<TimeUnitRange> SHORTER_THAN_DAY =
      EnumSet.of(
          TimeUnitRange.HOUR,
          TimeUnitRange.MINUTE,
          TimeUnitRange.SECOND,
          TimeUnitRange.MILLISECOND);

  /** The {@code date_trunc} field of each unit and the interval to the next unit. */
  private static final Map<TimeUnitRange, UnitStep> UNITS =
      Map.ofEntries(
          Map.entry(TimeUnitRange.MILLENNIUM, new UnitStep("millennium", "1000", TimeUnit.YEAR)),
          Map.entry(TimeUnitRange.CENTURY, new UnitStep("century", "100", TimeUnit.YEAR)),
          Map.entry(TimeUnitRange.DECADE, new UnitStep("decade", "10", TimeUnit.YEAR)),
          Map.entry(TimeUnitRange.YEAR, new UnitStep("year", "1", TimeUnit.YEAR)),
          Map.entry(TimeUnitRange.QUARTER, new UnitStep("quarter", "3", TimeUnit.MONTH)),
          Map.entry(TimeUnitRange.MONTH, new UnitStep("month", "1", TimeUnit.MONTH)),
          Map.entry(TimeUnitRange.WEEK, new UnitStep("week", "7", TimeUnit.DAY)),
          Map.entry(TimeUnitRange.DAY, new UnitStep("day", "1", TimeUnit.DAY)),
          Map.entry(TimeUnitRange.HOUR, new UnitStep("hour", "1", TimeUnit.HOUR)),
          Map.entry(TimeUnitRange.MINUTE, new UnitStep("minute", "1", TimeUnit.MINUTE)),
          Map.entry(TimeUnitRange.SECOND, new UnitStep("second", "1", TimeUnit.SECOND)),
          Map.entry(
              TimeUnitRange.MILLISECOND, new UnitStep("milliseconds", "0.001", TimeUnit.SECOND)));

  private final String functionName;
  private final SqlOperator dateOperator;
  private final SqlOperator timestampOperator;

  AbstractFloorCeilSqlTranslation(String functionName, boolean ceil) {
    this.functionName = functionName;
    this.dateOperator = new RoundOperator("DATE_" + functionName, ceil, true);
    this.timestampOperator = new RoundOperator("TIMESTAMP_" + functionName, ceil, false);
  }

  @Override
  public List<ExpressionTransform> transform(SqlOperator operator) {
    return List.of(new SimpleCallTransform(operator, this::rewrite));
  }

  @Override
  public Dialect getDialect() {
    return Dialect.POSTGRES;
  }

  @Override
  public String getRuleOperatorName() {
    return functionName;
  }

  private RexNode rewrite(RelBuilder relBuilder, RexCall call) {
    // A number rounded to an integer has no unit
    if (call.getOperands().size() != 2) {
      return call;
    }

    var value = call.getOperands().get(0);
    var typeName = value.getType().getSqlTypeName();
    if (!ROUNDED_TYPES.contains(typeName)) {
      return call;
    }

    var unit = ((RexLiteral) call.getOperands().get(1)).getValueAs(TimeUnitRange.class);
    if (!UNITS.containsKey(unit)) {
      throw new IllegalArgumentException(
          "Postgres can't compute %s to %s".formatted(functionName, unit));
    }

    // The unit stays an operand: calls that differ in it only must not look alike
    var rexBuilder = relBuilder.getRexBuilder();
    if (typeName == SqlTypeName.DATE) {
      return rexBuilder.makeCall(call.getType(), dateOperator, call.getOperands());
    }
    return rexBuilder.makeCall(call.getType(), timestampOperator, call.getOperands());
  }

  private record UnitStep(String field, String stepValue, TimeUnit stepUnit) {

    SqlNode step() {
      return SqlLiteral.createInterval(
          1,
          stepValue,
          new SqlIntervalQualifier(stepUnit, null, SqlParserPos.ZERO),
          SqlParserPos.ZERO);
    }
  }

  /** Writes the rounding of {@code value} to {@code unit}, the two operands of its call. */
  private static class RoundOperator extends SqlSpecialOperator {

    private final boolean ceil;
    private final boolean date;

    RoundOperator(String name, boolean ceil, boolean date) {
      super(name, SqlKind.OTHER_FUNCTION);
      this.ceil = ceil;
      this.date = date;
    }

    @Override
    public void unparse(SqlWriter writer, SqlCall call, int leftPrec, int rightPrec) {
      var value = call.operand(0);
      var unit = ((SqlLiteral) call.operand(1)).getValueAs(TimeUnitRange.class);
      round(value, unit).unparse(writer, leftPrec, rightPrec);
    }

    private SqlNode round(SqlNode value, TimeUnitRange unit) {
      if (!date) {
        return roundTimestamp(value, unit);
      }
      if (SHORTER_THAN_DAY.contains(unit)) {
        return value;
      }
      if (unit == TimeUnitRange.DAY && !ceil) {
        return value;
      }
      if (unit == TimeUnitRange.DAY) {
        return cast(plus(value, UNITS.get(unit).step()), SqlTypeName.DATE);
      }

      return cast(roundTimestamp(cast(value, SqlTypeName.TIMESTAMP), unit), SqlTypeName.DATE);
    }

    private SqlNode roundTimestamp(SqlNode value, TimeUnitRange unit) {
      var floor = floor(value, unit);
      if (!ceil) {
        return floor;
      }

      var next = plus(floor, UNITS.get(unit).step());
      return switch (unit) {
        case MILLENNIUM, CENTURY, DECADE -> next;
        case YEAR, QUARTER ->
            caseWhen(startsOn(value, floor(value, TimeUnitRange.YEAR)), floor, next);
        case MONTH, WEEK -> caseWhen(startsOn(value, floor), floor, next);
        default -> caseWhen(equal(floor, value), value, next);
      };
    }

    /** Whether the date of {@code value} is the date {@code start}. */
    private static SqlNode startsOn(SqlNode value, SqlNode start) {
      return equal(floor(value, TimeUnitRange.DAY), start);
    }

    private static SqlNode floor(SqlNode value, TimeUnitRange unit) {
      if (unit != TimeUnitRange.WEEK) {
        return call("date_trunc", string(UNITS.get(unit).field()), value);
      }

      // Shifts Sunday to the Monday that starts a Postgres week
      var oneDay = UNITS.get(TimeUnitRange.DAY).step();
      var monday = call("date_trunc", string("week"), plus(value, oneDay));
      return SqlStdOperatorTable.MINUS.createCall(SqlParserPos.ZERO, monday, oneDay);
    }

    private static SqlNode equal(SqlNode left, SqlNode right) {
      return SqlStdOperatorTable.EQUALS.createCall(SqlParserPos.ZERO, left, right);
    }

    private static SqlNode plus(SqlNode left, SqlNode right) {
      return SqlStdOperatorTable.PLUS.createCall(SqlParserPos.ZERO, left, right);
    }
  }
}
