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
package com.datasqrl.engine.database.relational;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;

import com.datasqrl.calcite.Dialect;
import com.datasqrl.calcite.OperatorRuleTransformer;
import com.datasqrl.calcite.convert.SqlConverters;
import com.datasqrl.calcite.convert.SqlConvertersFactory;
import com.datasqrl.calcite.dialect.SqlTranslationDispatcher;
import com.datasqrl.canonicalizer.Name;
import com.datasqrl.deployment.model.JdbcStatementModel.Field;
import com.datasqrl.deployment.model.JdbcStatementModel.PartitionType;
import com.datasqrl.deployment.model.JdbcStatementModel.Type;
import com.datasqrl.engine.database.relational.CreateTableJdbcStatement.CreateTableDdlFactory;
import com.datasqrl.engine.database.relational.ddl.GenericCreateViewDdlFactory;
import com.datasqrl.engine.database.relational.ddl.ViewIdentifierResolver;
import com.datasqrl.planner.dag.plan.MaterializationStagePlan.Query;
import com.datasqrl.planner.hint.DataTypeHint;
import com.datasqrl.planner.hint.PartitionKeyHint;
import com.datasqrl.planner.hint.PlannerHints;
import com.datasqrl.planner.hint.TtlHint;
import com.datasqrl.planner.parser.SqrlStatementParser;
import com.datasqrl.planner.tables.SqrlTableFunction;
import com.datasqrl.planner.util.Documented.Documentation;
import com.datasqrl.sql.DatabaseTypeExtension;
import com.datasqrl.util.CalciteUtil;
import com.datasqrl.util.FunctionUtil;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.regex.MatchResult;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.pretty.SqlPrettyWriter;
import org.apache.calcite.util.Util;
import org.apache.flink.table.functions.BuiltInFunctionDefinition;
import org.apache.flink.table.planner.plan.schema.RawRelDataType;

@RequiredArgsConstructor(access = AccessLevel.PROTECTED)
public abstract class AbstractJdbcStatementFactory implements JdbcStatementFactory {

  private static final Pattern POSITIONAL_ARG_PATTERN =
      Pattern.compile(Pattern.quote(SqrlStatementParser.POSITIONAL_ARGUMENT_PREFIX) + "(\\d+)");

  protected final OperatorRuleTransformer dialectCallConverter;
  protected final SqlConverters sqlConverters;
  protected final CreateTableDdlFactory createTableDdlFactory;

  protected AbstractJdbcStatementFactory(
      Dialect dialect, CreateTableDdlFactory createTableDdlFactory) {
    this(
        new OperatorRuleTransformer(dialect),
        SqlConvertersFactory.get(dialect),
        createTableDdlFactory);
  }

  /**
   * A function that Flink runs as Java code, a UDF or a built-in with a runtime class, is supported
   * only if the dialect rewrites or translates it, or for a built-in, if {@link
   * #supportsUntranslatedBuiltInFunction}.
   */
  @Override
  public boolean supportsFunction(SqlOperator operator) {
    var bridgedFunction = FunctionUtil.getBridgedFunction(operator);

    if (bridgedFunction.isEmpty()
        || dialectCallConverter.transforms(operator)
        || SqlTranslationDispatcher.hasTranslation(dialectCallConverter.getDialect(), operator)) {
      return true;
    }

    return bridgedFunction.get() instanceof BuiltInFunctionDefinition
        && supportsUntranslatedBuiltInFunction(operator);
  }

  /** Whether the database runs an untranslated Flink built-in function as Calcite writes it. */
  protected boolean supportsUntranslatedBuiltInFunction(SqlOperator operator) {
    return true;
  }

  protected abstract SqlNode getSqlType(RelDataType type, Optional<DataTypeHint> hint);

  protected GenericCreateViewDdlFactory getCreateViewDdlFactory() {
    return new GenericCreateViewDdlFactory(
        sqlConverters.getCalciteSqlDialect(), getViewIdentifierResolver());
  }

  protected ViewIdentifierResolver getViewIdentifierResolver() {
    return viewName -> new SqlIdentifier(viewName, SqlParserPos.ZERO);
  }

  @Override
  public QueryResult createQuery(
      Query query, boolean withView, Map<String, JdbcEngineCreateTable> tableIdMap) {

    return createQueryInternal(
        query.function().getSimpleName(),
        query.relNode(),
        withView,
        getTableNameMapping(tableIdMap),
        withView ? getReferencedTables(query.relNode(), tableIdMap) : null,
        query.function());
  }

  /**
   * Returns the sorted names of the tables that the query reads, including tables read in
   * sub-queries.
   */
  protected static List<String> getReferencedTables(
      RelNode relNode, Map<String, JdbcEngineCreateTable> tableIdMap) {
    return getReferencedTables(relNode, tableIdMap, JdbcEngineCreateTable::tableName);
  }

  /**
   * Returns the sorted names of the tables that the query reads, including tables read in
   * sub-queries.
   *
   * @param tableNamer gives the name that the plan lists a table by
   */
  protected static List<String> getReferencedTables(
      RelNode relNode,
      Map<String, JdbcEngineCreateTable> tableIdMap,
      Function<JdbcEngineCreateTable, String> tableNamer) {
    var collector = new ReferencedTablesCollector(tableIdMap, tableNamer);
    relNode.accept(collector);
    return List.copyOf(collector.tableNames);
  }

  protected Map<String, SqlIdentifier> getTableNameMapping(
      Map<String, JdbcEngineCreateTable> tableIdMap) {
    return tableIdMap.entrySet().stream()
        .collect(
            Collectors.toMap(
                Map.Entry::getKey,
                e -> new SqlIdentifier(e.getValue().tableName(), SqlParserPos.ZERO)));
  }

  @Override
  public QueryResult createPassthroughQuery(Query query, boolean withView) {
    var passthroughSql = query.function().getFunctionAnalysis().getOriginalSql();

    // Replace all argument references
    var formattedSql =
        POSITIONAL_ARG_PATTERN
            .matcher(passthroughSql)
            .replaceAll(matchResult -> replacePassthroughArg(matchResult, passthroughSql));

    var qBuilder = ExecutableJdbcReadQuery.builder().sql(formattedSql);
    if (!withView) {
      return new QueryResult(qBuilder, null);
    }

    var viewName = query.function().getSimpleName();
    var rowType = query.relNode().getRowType();
    var viewSql =
        getCreateViewDdlFactory().createView(viewName, rowType.getFieldNames(), passthroughSql);
    var view = createViewStatement(viewName, rowType, viewSql, null, query.function());

    return new QueryResult(qBuilder, view);
  }

  protected QueryResult createQueryInternal(
      String viewName,
      RelNode relNode,
      boolean withView,
      Map<String, SqlIdentifier> tableNameMapping,
      List<String> referencedTables,
      SqrlTableFunction function) {
    var rewrittenRelNode = dialectCallConverter.convert(relNode);
    var query =
        sqlConverters.convertQuery(
            rewrittenRelNode, tableNameMapping, function.getParameters().size());
    var sqlNode = query.sqlNode();
    var sql = sqlConverters.convert(sqlNode);
    var qBuilder = ExecutableJdbcReadQuery.builder();
    qBuilder.sql(sql);
    qBuilder.parameterMap(query.parameterMap());

    JdbcStatement view = null;
    if (withView) {
      view = getViewStatement(viewName, relNode.getRowType(), sqlNode, referencedTables, function);
    }
    return new JdbcStatementFactory.QueryResult(qBuilder, view);
  }

  /**
   * Creates a query from database-specific SQL constructed by a child statement factory.
   *
   * <p>Use this when a database feature cannot be represented through the shared Calcite SQL node
   * interface.
   */
  protected QueryResult createQueryInternal(
      String viewName,
      RelDataType rowType,
      boolean withView,
      String sql,
      List<String> referencedTables,
      SqrlTableFunction function) {
    var qBuilder = ExecutableJdbcReadQuery.builder();
    qBuilder.sql(sql);

    JdbcStatement view = null;
    if (withView) {
      var viewSql = getCreateViewDdlFactory().createView(viewName, rowType.getFieldNames(), sql);

      view = createViewStatement(viewName, rowType, viewSql, referencedTables, function);
    }
    return new JdbcStatementFactory.QueryResult(qBuilder, view);
  }

  @Override
  public JdbcStatement createTable(JdbcEngineCreateTable createTable) {
    var tableName = createTable.tableName();
    List<String> primaryKeys = createTable.table().getPrimaryKey().orElse(List.of());
    List<String> partitionKeys =
        createTable
            .tableAnalysis()
            .getHints()
            .getHint(PartitionKeyHint.class)
            .map(PartitionKeyHint::getColumnNames)
            .orElse(List.of());
    // DagPlanner validates that partition keys are part of primary key

    PartitionType partitionType = getPartitionType(createTable, partitionKeys);
    var ttlHint = createTable.tableAnalysis().getHints().getHint(TtlHint.class);
    Duration ttl = ttlHint.flatMap(TtlHint::getTtl).orElse(Duration.ZERO);
    ChronoUnit ttlUnit = ttlHint.flatMap(TtlHint::getTtlUnit).orElse(null);
    String partitionInterval = derivePartitionInterval(partitionType, ttl, ttlUnit).orElse(null);

    return new CreateTableJdbcStatement(
        tableName,
        createTable.tableAnalysis().getDocumentation().docString(),
        getColumns(
            createTable.datatype().getFieldList(),
            createTable.tableAnalysis().getHints(),
            createTable.tableAnalysis().getDocumentation()),
        primaryKeys,
        partitionKeys,
        partitionType,
        partitionType == PartitionType.NONE ? 0 : 1,
        ttl,
        partitionInterval,
        createTable,
        createTableDdlFactory);
  }

  protected PartitionType getPartitionType(
      JdbcEngineCreateTable createTable, List<String> partitionKey) {
    return partitionKey.isEmpty() ? PartitionType.NONE : PartitionType.LIST;
  }

  /**
   * The width of the partitions for range-partitioned tables with a TTL - empty when the dialect
   * does not support time-based partitioning.
   */
  protected Optional<String> derivePartitionInterval(
      PartitionType partitionType, Duration ttl, ChronoUnit ttlUnit) {
    return Optional.empty();
  }

  protected List<Field> getColumns(
      List<RelDataTypeField> fields, PlannerHints hints, Documentation documentation) {
    return fields.stream()
        .map(field -> toField(field, hints, documentation))
        .collect(Collectors.toList());
  }

  protected Field toField(RelDataTypeField field, PlannerHints hints, Documentation documentation) {
    var castSpec =
        getSqlType(
            field.getType(),
            hints
                .getHints(DataTypeHint.class)
                .filter(hint -> hint.getColumnIndex() == field.getIndex())
                .findFirst());
    var sqlPrettyWriter = new SqlPrettyWriter();
    castSpec.unparse(sqlPrettyWriter, 0, 0);
    var typeName = sqlPrettyWriter.toSqlString().getSql();

    var datatype = field.getType();

    return new Field(
        field.getName(),
        typeName,
        datatype.isNullable(),
        documentation.getColumn(field.getName(), null));
  }

  protected Set<DatabaseTypeExtension> extractTypeExtensions(
      Stream<RelNode> relNodes, List<DatabaseTypeExtension> extensions) {
    return relNodes
        .map(relNode -> extractTypeExtensions(relNode, extensions))
        .flatMap(Collection::stream)
        .collect(Collectors.toSet());
  }

  protected Set<DatabaseTypeExtension> extractTypeExtensions(
      RelNode relNode, List<DatabaseTypeExtension> extensions) {
    Set<DatabaseTypeExtension> matchedExtensions = new HashSet<>();
    for (RelDataTypeField field : relNode.getRowType().getFieldList()) {
      // See if we use a type from an extension by matching on class
      for (DatabaseTypeExtension extension : extensions) {
        if (field.getType() instanceof RawRelDataType
            && ((RawRelDataType) field.getType())
                .getRawType()
                .getOriginatingClass()
                .equals(extension.typeClass())) {
          matchedExtensions.add(extension);
        }
      }
    }

    // See if we match the extension by operator
    CalciteUtil.applyRexShuttleRecursively(
        relNode,
        new RexShuttle() {
          @Override
          public RexNode visitCall(RexCall call) {
            for (DatabaseTypeExtension extension : extensions) {
              for (Name functionName : extension.operators()) {
                if (functionName.equals(Name.system(call.getOperator().getName()))) {
                  matchedExtensions.add(extension);
                }
              }
            }

            return super.visitCall(call);
          }
        });

    return matchedExtensions;
  }

  private String replacePassthroughArg(MatchResult matchResult, String sql) {
    int number = Integer.parseInt(matchResult.group(1));
    checkArgument(number >= 0, "Invalid index: %s [%s]", number, sql);

    return "\\$" + (number + 1);
  }

  private JdbcStatement getViewStatement(
      String viewName,
      RelDataType rowType,
      SqlNode sqlNode,
      List<String> referencedTables,
      SqrlTableFunction function) {
    var viewDdlFactory = getCreateViewDdlFactory();
    var viewNameIdentifier = viewDdlFactory.getViewIdentifier(viewName);
    var viewSql =
        viewDdlFactory.createView(
            viewNameIdentifier, rowType.getFieldNames(), sqlConverters.convert(sqlNode));

    return createViewStatement(viewName, rowType, viewSql, referencedTables, function);
  }

  /** Creates the statement of a view that the function's queries read, with its tags. */
  private JdbcStatement createViewStatement(
      String viewName,
      RelDataType rowType,
      String viewSql,
      List<String> referencedTables,
      SqrlTableFunction function) {
    var documentation = function.getDocumentation();
    return new GenericJdbcStatement(
        viewName,
        Type.VIEW,
        viewSql,
        documentation.getDocString(null),
        null,
        getColumns(rowType.getFieldList(), PlannerHints.EMPTY, documentation),
        null,
        referencedTables,
        function.getTags().toValueMap());
  }

  @RequiredArgsConstructor
  private static class ReferencedTablesCollector extends RelHomogeneousShuttle {

    private final Map<String, JdbcEngineCreateTable> tableIdMap;
    private final Function<JdbcEngineCreateTable, String> tableNamer;
    private final Set<String> tableNames = new TreeSet<>();
    private final RexShuttle subQueryShuttle =
        new RexShuttle() {
          @Override
          public RexNode visitSubQuery(RexSubQuery subQuery) {
            subQuery.rel.accept(ReferencedTablesCollector.this);
            return super.visitSubQuery(subQuery);
          }
        };

    @Override
    public RelNode visit(RelNode other) {
      if (other instanceof TableScan scan) {
        var tableId = Util.last(scan.getTable().getQualifiedName());
        var createTable = tableIdMap.get(tableId);
        checkState(createTable != null, "Query reads unknown table: %s", tableId);
        tableNames.add(tableNamer.apply(createTable));
      }
      other.accept(subQueryShuttle);
      return super.visit(other);
    }
  }
}
