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
package com.datasqrl.planner.coverage;

import com.datasqrl.engine.stream.flink.sql.RelToFlinkSql;
import com.datasqrl.error.ErrorLocation;
import com.datasqrl.error.ErrorLocation.FileLocation;
import com.datasqrl.planner.PlannerListener;
import com.datasqrl.planner.Sqrl2FlinkSQLTranslator;
import com.datasqrl.planner.analyzer.TableAnalysis;
import com.datasqrl.planner.analyzer.TableOrFunctionAnalysis;
import com.datasqrl.planner.analyzer.TableOrFunctionAnalysis.UniqueIdentifier;
import com.datasqrl.planner.coverage.CoverageCondition.Kind;
import com.datasqrl.planner.parser.ParsedStatement;
import com.datasqrl.planner.parser.SQLStatement;
import com.datasqrl.planner.parser.SqrlPassthroughTableFunctionStatement;
import com.datasqrl.planner.parser.SqrlTableDefinition;
import com.datasqrl.planner.parser.SqrlTableFunctionStatement;
import com.datasqrl.planner.tables.SqrlTableFunction;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import lombok.RequiredArgsConstructor;
import org.apache.calcite.sql.JoinConditionType;
import org.apache.calcite.sql.JoinType;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlDynamicParam;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlJoin;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlOrderBy;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.fun.SqlCase;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.flink.table.operations.ddl.CreateTableOperation;

/**
 * Collects the atomic conditions of the table and function definitions while the scripts are
 * planned, and adds an insert to the Flink job for each branch of each condition that writes the
 * input rows that take it into the sink of {@link CoverageSinkFactory}.
 *
 * <p>A branch of a condition is counted over the input of the condition: the FROM clause for a
 * WHERE or CASE condition, the left join of both sides for a JOIN condition, whose false branch is
 * a left row without a match, and the groups for a HAVING condition. Conditions on parameters are
 * left out, since only a query sets their value.
 */
@RequiredArgsConstructor
public class CoverageCollector implements PlannerListener {

  private static final String SINK =
      "CREATE TABLE `sqrl_coverage_sink` (`branch` STRING) WITH ('connector' = '%s')"
          .formatted(CoverageSinkFactory.IDENTIFIER);
  private static final String JOIN_MARKER = "sqrl_coverage_match";
  private static final String KEY_PLACEHOLDER = "sqrl_coverage_branch";
  private static final SqlParserPos POS = SqlParserPos.ZERO;

  private final Path buildDir;

  private final Deque<Statement> statements = new ArrayDeque<>();
  private final List<Branches> collected = new ArrayList<>();
  private final List<TableOrFunctionAnalysis> definitions = new ArrayList<>();

  private record MarkedRight(SqlNode relation, SqlIdentifier marker) {}

  private record Statement(SQLStatement sql, ErrorLocation location, Set<Branches> branches) {}

  private record Branches(
      String file,
      int line,
      String definition,
      Kind kind,
      String condition,
      String trueQuery,
      String falseQuery) {

    Branches named(String name) {
      return new Branches(file, line, name, kind, condition, trueQuery, falseQuery);
    }
  }

  @Override
  public void statementStarted(ParsedStatement statement, ErrorLocation location) {
    statements.push(new Statement(statement.statement().get(), location, new LinkedHashSet<>()));
  }

  @Override
  public void statementFinished() {
    statements.pop();
  }

  @Override
  public void tableDefined(TableAnalysis table, ErrorLocation location) {
    defined(table.getName(), table);
  }

  @Override
  public void functionDefined(SqrlTableFunction function, ErrorLocation location) {
    defined(function.getFullPath().getDisplay(), function);
  }

  @Override
  public void queryValidated(SqlNode query, SqlValidator validator) {
    var statement = statements.peek();
    if (statement != null
        && isDefinition(statement.sql())
        && statement.location().hasFile()
        && statement.location().getSourcePath().isPresent()) {
      collectQuery(query, statement);
    }
  }

  /**
   * Adds the inserts that count the branches to the Flink job. A condition that Flink can't
   * evaluate outside of its query is not instrumented, e.g. one on a temporal join.
   *
   * @return the conditions in script order
   */
  public List<CoverageCondition> instrument(Sqrl2FlinkSQLTranslator flink) {
    if (collected.isEmpty()) {
      return List.of();
    }
    var sink =
        ((CreateTableOperation) flink.executeSQL(SINK)).getTableIdentifier().asSerializableString();

    return IntStream.range(0, collected.size())
        .mapToObj(
            i -> {
              var branches = collected.get(i);
              var condition =
                  new CoverageCondition(
                      "c" + (i + 1),
                      branches.file(),
                      branches.line(),
                      branches.definition(),
                      branches.kind(),
                      branches.condition(),
                      false,
                      List.of(),
                      List.of());
              if (branches.trueQuery() == null) {
                return condition;
              }
              var inserts =
                  List.of(
                      insert(sink, condition.trueKey(), branches.trueQuery()),
                      insert(sink, condition.falseKey(), branches.falseQuery()));
              if (!inserts.stream().allMatch(flink::isPlannable)) {
                return condition;
              }
              inserts.forEach(flink::addCheckedInsert);
              return condition.withInstrumented(true);
            })
        .toList();
  }

  private static String insert(String sink, String key, String query) {
    return "INSERT INTO %s %s"
        .formatted(sink, query.replace("'" + KEY_PLACEHOLDER + "'", "'" + key + "'"));
  }

  private static boolean isDefinition(SQLStatement sql) {
    return sql instanceof SqrlTableDefinition
        || (sql instanceof SqrlTableFunctionStatement
            && !(sql instanceof SqrlPassthroughTableFunctionStatement));
  }

  private void defined(String name, TableOrFunctionAnalysis definition) {
    var statement = statements.peek();
    if (statement == null) {
      return;
    }
    statement
        .branches()
        .forEach(
            branches -> {
              collected.add(branches.named(name));
              definitions.add(definition);
            });
    statement.branches().clear();
  }

  /**
   * A filter removes the rows of its false branch, so a test only reads them when it also reads an
   * input of the definition without going through the definition.
   */
  public List<CoverageCondition> withTests(
      List<CoverageCondition> conditions, Map<String, List<SqrlTableFunction>> testReads) {
    return IntStream.range(0, conditions.size())
        .mapToObj(
            i -> {
              var condition = conditions.get(i);
              var definition = definitions.get(i).getIdentifier();
              var inputs =
                  inputs(definitions.get(i)).stream()
                      .map(TableOrFunctionAnalysis::getIdentifier)
                      .collect(Collectors.toSet());
              var trueTests =
                  testReads.entrySet().stream()
                      .filter(test -> upstream(test.getValue(), null).contains(definition))
                      .map(Map.Entry::getKey)
                      .sorted()
                      .toList();
              var upstreamTests =
                  testReads.entrySet().stream()
                      .filter(
                          test ->
                              upstream(test.getValue(), definition).stream()
                                  .anyMatch(inputs::contains))
                      .map(Map.Entry::getKey)
                      .sorted()
                      .toList();
              var falseTests =
                  condition.kind() == Kind.CASE || trueTests.isEmpty() ? trueTests : upstreamTests;
              return condition.withTests(trueTests, falseTests);
            })
        .toList();
  }

  private static Set<UniqueIdentifier> upstream(
      List<SqrlTableFunction> reads, UniqueIdentifier excluded) {
    var seen = new HashSet<UniqueIdentifier>();
    var pending = new ArrayDeque<TableOrFunctionAnalysis>(reads);
    while (!pending.isEmpty()) {
      var next = pending.pop();
      if (!next.getIdentifier().equals(excluded) && seen.add(next.getIdentifier())) {
        pending.addAll(inputs(next));
      }
    }
    return seen;
  }

  private static List<TableOrFunctionAnalysis> inputs(TableOrFunctionAnalysis definition) {
    return definition instanceof SqrlTableFunction function
        ? function.getFunctionAnalysis().getFromTables()
        : ((TableAnalysis) definition).getFromTables();
  }

  private void collectQuery(SqlNode query, Statement statement) {
    if (query instanceof SqlOrderBy orderBy) {
      collectQuery(orderBy.query, statement);
    } else if (query instanceof SqlSelect select) {
      collectSelect(select, statement);
    } else if (query instanceof SqlCall call && call.getKind().belongsTo(SqlKind.SET_QUERY)) {
      call.getOperandList().forEach(operand -> collectQuery(operand, statement));
    }
  }

  private void collectSelect(SqlSelect select, Statement statement) {
    var from = select.getFrom();
    if (from == null) {
      return;
    }
    collectFrom(from, statement);
    var where = select.getWhere();
    if (where != null) {
      atoms(where)
          .forEach(
              atom ->
                  add(
                      statement,
                      Kind.WHERE,
                      atom,
                      query(from, atom, null, null),
                      query(from, not(atom), null, null)));
    }
    caseConditions(select.getSelectList())
        .forEach(
            condition ->
                add(
                    statement,
                    Kind.CASE,
                    condition,
                    query(from, and(where, condition), null, null),
                    query(from, and(where, not(condition)), null, null)));
    var having = select.getHaving();
    if (having != null) {
      atoms(having)
          .forEach(
              atom ->
                  add(
                      statement,
                      Kind.HAVING,
                      atom,
                      query(from, where, select.getGroup(), atom),
                      query(from, where, select.getGroup(), not(atom))));
    }
  }

  private void collectFrom(SqlNode from, Statement statement) {
    if (from instanceof SqlJoin join) {
      collectFrom(join.getLeft(), statement);
      collectFrom(join.getRight(), statement);
      var condition = join.getCondition();
      if (join.getConditionType() == JoinConditionType.ON
          && condition != null
          && !hasParameter(condition)) {
        var marked = markedRight(join.getRight());
        var joined =
            marked.map(
                right ->
                    new SqlJoin(
                        POS,
                        join.getLeft(),
                        SqlLiteral.createBoolean(false, POS),
                        JoinType.LEFT.symbol(POS),
                        right.relation(),
                        JoinConditionType.ON.symbol(POS),
                        condition));
        add(
            statement,
            Kind.JOIN,
            condition,
            joined
                .map(
                    j ->
                        query(
                            j,
                            SqlStdOperatorTable.IS_NOT_NULL.createCall(POS, marked.get().marker()),
                            null,
                            null))
                .orElse(null),
            joined
                .map(
                    j ->
                        query(
                            j,
                            SqlStdOperatorTable.IS_NULL.createCall(POS, marked.get().marker()),
                            null,
                            null))
                .orElse(null));
      }
    } else if (from instanceof SqlCall call && call.getKind() == SqlKind.AS) {
      collectQuery(call.operand(0), statement);
    } else {
      collectQuery(from, statement);
    }
  }

  /**
   * The right side of a join with a column that is only null for a left row without a match, which
   * needs the alias of the right side to keep the condition as it is.
   */
  private static Optional<MarkedRight> markedRight(SqlNode right) {
    if (!(right instanceof SqlCall call
        && call.getKind() == SqlKind.AS
        && call.operandCount() == 2
        && call.operand(1) instanceof SqlIdentifier alias)) {
      return Optional.empty();
    }
    var marked =
        select(
            SqlNodeList.of(
                SqlStdOperatorTable.AS.createCall(
                    POS, SqlLiteral.createBoolean(true, POS), new SqlIdentifier(JOIN_MARKER, POS)),
                SqlIdentifier.star(POS)),
            call.operand(0),
            null,
            null,
            null);

    return Optional.of(
        new MarkedRight(
            SqlStdOperatorTable.AS.createCall(POS, marked, alias),
            new SqlIdentifier(List.of(alias.getSimple(), JOIN_MARKER), POS)));
  }

  private static String query(SqlNode from, SqlNode where, SqlNodeList group, SqlNode having) {
    return sql(
        select(
            SqlNodeList.of(SqlLiteral.createCharString(KEY_PLACEHOLDER, POS)),
            from,
            where,
            group,
            having));
  }

  private static SqlSelect select(
      SqlNodeList selectList, SqlNode from, SqlNode where, SqlNodeList group, SqlNode having) {
    return new SqlSelect(
        POS, null, selectList, from, where, group, having, null, null, null, null, null);
  }

  private static SqlNode and(SqlNode left, SqlNode right) {
    return left == null ? right : SqlStdOperatorTable.AND.createCall(POS, left, right);
  }

  private static SqlNode not(SqlNode condition) {
    return SqlStdOperatorTable.NOT.createCall(POS, condition);
  }

  private void add(
      Statement statement, Kind kind, SqlNode condition, String trueQuery, String falseQuery) {
    var location = statement.location();
    var position = condition.getParserPosition();
    var start = fileLocation(statement, position.getLineNum(), position.getColumnNum());
    var end = fileLocation(statement, position.getEndLineNum(), position.getEndColumnNum());
    statement
        .branches()
        .add(
            new Branches(
                file(location),
                start.line(),
                null,
                kind,
                sourceText(location, start, end).orElseGet(() -> oneLine(sql(condition))),
                trueQuery,
                falseQuery));
  }

  private static FileLocation fileLocation(Statement statement, int line, int column) {
    var base = statement.location().getFileLocation();
    if (line < 1) {
      return base;
    }
    return base.add(statement.sql().mapSqlLocation(new FileLocation(line, Math.max(column, 1))));
  }

  private String file(ErrorLocation location) {
    var path = Path.of(location.getSourcePath().orElseThrow());
    var build = buildDir.toAbsolutePath().normalize();

    return (path.startsWith(build) ? build.relativize(path) : path).toString().replace('\\', '/');
  }

  private static Optional<String> sourceText(
      ErrorLocation location, FileLocation start, FileLocation end) {
    if (location.getSourceMap() == null || end.line() < start.line()) {
      return Optional.empty();
    }
    var lines = location.getSourceMap().getSource().split("\n", -1);
    if (end.line() > lines.length) {
      return Optional.empty();
    }
    var text = new StringBuilder();
    for (var line = start.line(); line <= end.line(); line++) {
      var content = lines[line - 1];
      var from = line == start.line() ? start.offset() - 1 : 0;
      var to = line == end.line() ? Math.min(end.offset(), content.length()) : content.length();
      if (from < 0 || from > to) {
        return Optional.empty();
      }
      text.append(content, from, to).append(' ');
    }
    var result = oneLine(text.toString());
    return result.isEmpty() ? Optional.empty() : Optional.of(result);
  }

  private static String oneLine(String text) {
    return text.replaceAll("\\s+", " ").trim();
  }

  private static List<SqlNode> atoms(SqlNode condition) {
    var atoms = new ArrayList<SqlNode>();
    addAtoms(condition, atoms);
    return atoms.stream().filter(atom -> !hasParameter(atom)).toList();
  }

  private static void addAtoms(SqlNode condition, List<SqlNode> atoms) {
    if (condition instanceof SqlCall call
        && (call.getKind() == SqlKind.AND || call.getKind() == SqlKind.OR)) {
      call.getOperandList().forEach(operand -> addAtoms(operand, atoms));
    } else {
      atoms.add(condition);
    }
  }

  private static List<SqlNode> caseConditions(SqlNode selectList) {
    var conditions = new ArrayList<SqlNode>();
    selectList.accept(
        new SqlBasicVisitor<Void>() {
          @Override
          public Void visit(SqlCall call) {
            if (call instanceof SqlSelect) {
              return null;
            }
            if (call instanceof SqlCase sqlCase) {
              sqlCase.getWhenOperands().stream()
                  .filter(condition -> !hasParameter(condition))
                  .forEach(conditions::add);
            }
            return super.visit(call);
          }
        });
    return conditions;
  }

  private static boolean hasParameter(SqlNode node) {
    var found = new AtomicBoolean();
    node.accept(
        new SqlBasicVisitor<Void>() {
          @Override
          public Void visit(SqlDynamicParam param) {
            found.set(true);
            return null;
          }
        });
    return found.get();
  }

  private static String sql(SqlNode node) {
    return RelToFlinkSql.convertToString(node);
  }
}
