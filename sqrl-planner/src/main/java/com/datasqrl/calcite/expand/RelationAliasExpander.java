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
package com.datasqrl.calcite.expand;

import com.datasqrl.calcite.schema.sql.SqlDataTypeSpecBuilder;
import com.datasqrl.engine.stream.flink.FlinkSqlNodePlanner;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlJoin;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlWith;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.apache.calcite.sql.validate.SqlValidatorUtil;

/**
 * Expands a bare relation alias in a SELECT list into a ROW value over the columns of that
 * relation, which neither Calcite nor Flink support natively.
 *
 * <p>For example, {@code SELECT p AS project FROM Projects p} is rewritten to {@code SELECT
 * CAST(ROW(p.id, p.name) AS ROW(id BIGINT, name VARCHAR)) AS project FROM Projects p} so that a
 * table's entire row can be nested under a single field without re-listing its columns.
 *
 * <p>The columns an alias contributes are resolved by validating a probe query built from the FROM
 * clause alone, wrapped back into the {@code WITH} bindings visible at that point so that CTEs stay
 * in scope. A column of the same name takes precedence over the relation alias. A FROM clause that
 * does not validate on its own - a correlated or LATERAL join referencing the enclosing query - is
 * left untouched, so that the regular validation reports the error.
 *
 * <p>It also expands the remaining-columns wildcard {@code alias.+}: like {@code alias.*}, but
 * without the columns whose names the SELECT list already produces. {@code SELECT b.userId, u.+
 * FROM User u JOIN B b ...} selects every column of {@code u} except {@code userId}.
 */
@Slf4j
@RequiredArgsConstructor
public final class RelationAliasExpander {

  private final FlinkSqlNodePlanner sqlNodePlanner;

  /** Rewrites the given statement in place and returns it. */
  public SqlNode expand(SqlNode statement) {
    statement.accept(new SelectListVisitor());
    return statement;
  }

  /**
   * Tracks the CTE bindings visible at each SELECT so probes can be built in their scope. A CTE
   * definition only sees the bindings declared before it, the body sees all of them.
   */
  private class SelectListVisitor extends SqlBasicVisitor<Void> {

    private final Deque<SqlNodeList> visibleWithLists = new ArrayDeque<>();

    @Override
    public Void visit(SqlCall call) {
      if (call instanceof SqlWith with) {
        var visible = new SqlNodeList(SqlParserPos.ZERO);
        visibleWithLists.push(visible);
        for (SqlNode item : with.withList) {
          item.accept(this);
          visible.add(item);
        }
        with.body.accept(this);
        visibleWithLists.pop();
        return null;
      }

      super.visit(call);
      if (call instanceof SqlSelect select) {
        expandSelect(select, visibleWithLists);
      }

      return null;
    }
  }

  /**
   * Quotes the {@code +} of every {@code alias.+} outside literals and comments, so that the Flink
   * parser reads it as the column identifier {@code alias.`+`}.
   */
  public static String quoteRemainingColumnsWildcards(String sql) {
    var result = new StringBuilder(sql.length());
    var i = 0;
    while (i < sql.length()) {
      var c = sql.charAt(i);
      var end = i + 1;
      var isIdentifier = false;
      if (c == '\'' || c == '"' || c == '`') {
        end = skipQuoted(sql, i);
        isIdentifier = c == '`';
      } else if (sql.startsWith("--", i)) {
        end = sql.indexOf('\n', i);
        end = end < 0 ? sql.length() : end;
      } else if (sql.startsWith("/*", i)) {
        end = sql.indexOf("*/", i + 2);
        end = end < 0 ? sql.length() : end + 2;
      } else if (Character.isLetterOrDigit(c) || c == '_' || c == '$') {
        while (end < sql.length() && isWordPart(sql.charAt(end))) {
          end++;
        }
        isIdentifier = !Character.isDigit(c);
      }

      result.append(sql, i, end);
      if (isIdentifier && sql.startsWith(".+", end)) {
        result.append(".`+`");
        end += 2;
      }
      i = end;
    }

    return result.toString();
  }

  private static boolean isWordPart(char c) {
    return Character.isLetterOrDigit(c) || c == '_' || c == '$';
  }

  private static int skipQuoted(String sql, int start) {
    var quote = sql.charAt(start);
    var i = start + 1;
    while (i < sql.length()) {
      if (sql.charAt(i) == quote) {
        if (i + 1 < sql.length() && sql.charAt(i + 1) == quote) {
          i += 2;
          continue;
        }
        return i + 1;
      }
      i++;
    }

    return sql.length();
  }

  private void expandSelect(SqlSelect select, Deque<SqlNodeList> visibleWithLists) {
    if (select.getFrom() == null) {
      return;
    }
    expandRemainingColumns(select, visibleWithLists);

    var relationAliases = new HashSet<String>();
    collectAliases(select.getFrom(), relationAliases);
    var selectList = select.getSelectList();
    if (selectList.stream().noneMatch(item -> relationAliases.contains(bareName(item)))) {
      return;
    }

    var queryType = resolveType(SqlIdentifier.star(SqlParserPos.ZERO), select, visibleWithLists);
    if (queryType == null) {
      return;
    }

    var columns = Set.copyOf(queryType.getFieldNames());
    for (var i = 0; i < selectList.size(); i++) {
      var item = selectList.get(i);
      var alias = bareName(item);
      if (alias == null || !relationAliases.contains(alias) || columns.contains(alias)) {
        continue;
      }

      var star = new SqlIdentifier(alias, SqlParserPos.ZERO).plusStar();
      var rowType = resolveType(star, select, visibleWithLists);

      if (rowType != null) {
        var expandedNode =
            SqlValidatorUtil.addAlias(rowValue(alias, rowType), SqlValidatorUtil.alias(item));
        selectList.set(i, expandedNode);
      }
    }
  }

  /**
   * Replaces each {@code alias.+} with the columns of that relation whose names no other output
   * column of the SELECT list takes.
   */
  private void expandRemainingColumns(SqlSelect select, Deque<SqlNodeList> visibleWithLists) {
    var selectList = select.getSelectList();
    if (selectList.stream().noneMatch(RelationAliasExpander::isRemainingColumnsWildcard)) {
      return;
    }

    var taken = new HashSet<String>();
    for (var item : selectList) {
      if (isRemainingColumnsWildcard(item)) {
        continue;
      }
      if (item instanceof SqlIdentifier id && id.isStar()) {
        var rowType = resolveType(id, select, visibleWithLists);
        if (rowType != null) {
          taken.addAll(rowType.getFieldNames());
        }
        continue;
      }

      var name = SqlValidatorUtil.alias(item);
      if (name != null) {
        taken.add(name);
      }
    }

    var expanded = new SqlNodeList(selectList.getParserPosition());
    for (var item : selectList) {
      if (!isRemainingColumnsWildcard(item)) {
        expanded.add(item);
        continue;
      }

      var alias = ((SqlIdentifier) item).names.get(0);
      var rowType =
          resolveType(
              new SqlIdentifier(alias, SqlParserPos.ZERO).plusStar(), select, visibleWithLists);
      if (rowType == null) {
        expanded.add(item);
        continue;
      }

      for (var field : rowType.getFieldNames()) {
        if (taken.add(field)) {
          expanded.add(new SqlIdentifier(List.of(alias, field), item.getParserPosition()));
        }
      }
    }
    select.setSelectList(expanded);
  }

  private static boolean isRemainingColumnsWildcard(SqlNode selectItem) {
    return selectItem instanceof SqlIdentifier id
        && id.names.size() == 2
        && id.names.get(1).equals("+");
  }

  /**
   * Validates a copy of the query that selects only the given item and keeps only the FROM clause,
   * and returns the row type it produces. The probe is re-parsed from its serialized form because
   * validation modifies the {@link SqlNode} tree it is given.
   */
  private @Nullable RelDataType resolveType(
      SqlIdentifier item, SqlSelect select, Deque<SqlNodeList> visibleWithLists) {

    var probe = (SqlSelect) select.clone(SqlParserPos.ZERO);
    probe.setSelectList(new SqlNodeList(List.of(item), SqlParserPos.ZERO));
    probe.setWhere(null);
    probe.setGroupBy(null);
    probe.setHaving(null);
    probe.setQualify(null);
    probe.setOrderBy(null);
    probe.setOffset(null);
    probe.setFetch(null);

    SqlNode statement = probe;
    for (SqlNodeList withList : visibleWithLists) {
      if (!withList.isEmpty()) {
        statement = new SqlWith(SqlParserPos.ZERO, withList, statement);
      }
    }

    try {
      return sqlNodePlanner.getValidatedNodeType(statement);
    } catch (Exception e) {
      log.debug("Could not resolve the row type of [{}]", statement, e);
      return null;
    }
  }

  private static SqlNode rowValue(String alias, RelDataType rowType) {
    var fields =
        rowType.getFieldNames().stream()
            .map(field -> (SqlNode) new SqlIdentifier(List.of(alias, field), SqlParserPos.ZERO))
            .toList();

    return SqlStdOperatorTable.CAST.createCall(
        SqlParserPos.ZERO,
        SqlStdOperatorTable.ROW.createCall(SqlParserPos.ZERO, fields),
        SqlDataTypeSpecBuilder.convertTypeToSpec(rowType));
  }

  private static void collectAliases(SqlNode from, Set<String> aliases) {
    if (from instanceof SqlJoin join) {
      collectAliases(join.getLeft(), aliases);
      collectAliases(join.getRight(), aliases);
      return;
    }

    var alias = SqlValidatorUtil.alias(from);
    if (alias != null) {
      aliases.add(alias);
    }
  }

  private static String bareName(SqlNode selectItem) {
    SqlNode node = selectItem;
    if (selectItem.getKind() == SqlKind.AS && selectItem instanceof SqlCall selectCall) {
      node = selectCall.operand(0);
    }

    String name = null;
    if (node instanceof SqlIdentifier id && id.names.size() == 1 && !id.isStar()) {
      name = id.getSimple();
    }

    return name;
  }
}
