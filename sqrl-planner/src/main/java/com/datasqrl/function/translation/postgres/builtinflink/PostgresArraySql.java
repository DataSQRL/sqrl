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

import java.util.List;
import lombok.experimental.UtilityClass;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlUtil;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;

/**
 * Writes the subqueries over the elements of an array that the Postgres array translations use.
 * Their names start with {@code __sqrl_}, so they don't hide the columns of the enclosing query.
 */
@UtilityClass
class PostgresArraySql {

  private static final String TABLE = "__sqrl_t";
  private static final String ELEMENT = "__sqrl_elem";
  private static final String POSITION = "__sqrl_pos";
  private static final String OTHER_TABLE = "__sqrl_o";
  private static final String OTHER_ELEMENT = "__sqrl_other";

  /** Which elements of the first array {@link #writeDistinct} keeps by the second array. */
  enum Filter {
    ALL,
    IN_OTHER,
    NOT_IN_OTHER
  }

  /**
   * Writes {@code CASE WHEN a IS NULL OR ... THEN NULL ELSE body END}: Flink returns null if any of
   * the arrays is null.
   */
  static void writeNullIfAnyNull(SqlWriter writer, List<SqlNode> arrays, Runnable body) {
    if (arrays.stream().anyMatch(array -> SqlUtil.isNullLiteral(array, true))) {
      // Postgres can't type unnest(NULL), even where the CASE doesn't run it
      writer.keyword("NULL");
      return;
    }

    SqlNode anyNull = null;
    for (var array : arrays) {
      var isNull = SqlStdOperatorTable.IS_NULL.createCall(SqlParserPos.ZERO, array);
      if (anyNull == null) {
        anyNull = isNull;
      } else {
        anyNull = SqlStdOperatorTable.OR.createCall(SqlParserPos.ZERO, anyNull, isNull);
      }
    }

    writer.keyword("CASE");
    writer.keyword("WHEN");
    anyNull.unparse(writer, 0, 0);
    writer.keyword("THEN");
    writer.keyword("NULL");
    writer.keyword("ELSE");
    body.run();
    writer.keyword("END");
  }

  /**
   * Writes the array of the distinct elements of {@code array} in the order they first occur in it,
   * with one null for its nulls, and only those that {@code filter} keeps by {@code other}:
   *
   * <pre>
   * ARRAY(SELECT e FROM unnest(array) WITH ORDINALITY AS t(e, p)
   *   [WHERE [NOT] EXISTS (SELECT 1 FROM unnest(other) AS o(x) WHERE x IS NOT DISTINCT FROM e)]
   *   GROUP BY e ORDER BY min(p))
   * </pre>
   */
  static void writeDistinct(SqlWriter writer, SqlNode array, Filter filter, SqlNode other) {
    writer.keyword("ARRAY");
    var query = writer.startList("(", ")");
    writer.keyword("SELECT");
    writer.identifier(ELEMENT, true);
    writeFromUnnest(writer, array, TABLE, ELEMENT, POSITION);
    if (filter != Filter.ALL) {
      writer.keyword("WHERE");
      if (filter == Filter.NOT_IN_OTHER) {
        writer.keyword("NOT");
      }
      writer.keyword("EXISTS");
      var exists = writer.startList("(", ")");
      writer.keyword("SELECT 1");
      writeFromUnnest(writer, other, OTHER_TABLE, OTHER_ELEMENT, null);
      writer.keyword("WHERE");
      writer.identifier(OTHER_ELEMENT, true);
      writer.keyword("IS NOT DISTINCT FROM");
      writer.identifier(ELEMENT, true);
      writer.endList(exists);
    }
    writer.keyword("GROUP BY");
    writer.identifier(ELEMENT, true);
    writer.keyword("ORDER BY");
    var min = writer.startFunCall("min");
    writer.identifier(POSITION, true);
    writer.endFunCall(min);
    writer.endList(query);
  }

  /**
   * Writes {@code (SELECT function(e) FROM unnest(array) AS t(e))}, the aggregate of the elements.
   */
  static void writeAggregate(SqlWriter writer, String function, SqlNode array) {
    var query = writer.startList("(", ")");
    writer.keyword("SELECT");
    var aggregate = writer.startFunCall(function);
    writer.identifier(ELEMENT, true);
    writer.endFunCall(aggregate);
    writeFromUnnest(writer, array, TABLE, ELEMENT, null);
    writer.endList(query);
  }

  /** Writes {@code FROM unnest(array) [WITH ORDINALITY] AS table(element[, position])}. */
  private static void writeFromUnnest(
      SqlWriter writer, SqlNode array, String table, String element, String position) {
    writer.keyword("FROM");
    var unnest = writer.startFunCall("unnest");
    array.unparse(writer, 0, 0);
    writer.endFunCall(unnest);
    if (position != null) {
      writer.keyword("WITH ORDINALITY");
    }
    writer.keyword("AS");
    writer.identifier(table, true);
    var columns = writer.startList("(", ")");
    writer.identifier(element, true);
    if (position != null) {
      writer.sep(",", true);
      writer.identifier(position, true);
    }
    writer.endList(columns);
  }
}
