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
package com.datasqrl.planner.analyzer;

import static com.datasqrl.io.tables.TableType.STATE;
import static com.datasqrl.io.tables.TableType.STREAM;
import static com.datasqrl.util.CalciteUtil.CAST_TRANSFORM;
import static com.datasqrl.util.CalciteUtil.COALESCE_TRANSFORM;

import com.datasqrl.calcite.SqrlRexUtil;
import com.datasqrl.calcite.SqrlRexUtil.JoinConditionDecomposition.EqualityCondition;
import com.datasqrl.canonicalizer.Name;
import com.datasqrl.engine.EngineFeature;
import com.datasqrl.error.ErrorCode;
import com.datasqrl.error.ErrorCollector;
import com.datasqrl.io.tables.TableType;
import com.datasqrl.plan.rules.Side;
import com.datasqrl.plan.rules.SqrlRelMetadataQuery;
import com.datasqrl.plan.rules.SqrlRelShuttle;
import com.datasqrl.plan.table.TableStatistic;
import com.datasqrl.plan.util.IndexMap;
import com.datasqrl.plan.util.PrimaryKeyMap;
import com.datasqrl.planner.TableAnalysisLookup;
import com.datasqrl.planner.analyzer.cost.CostAnalysis;
import com.datasqrl.planner.analyzer.cost.JoinCostAnalysis;
import com.datasqrl.planner.hint.HintsAndDoc;
import com.datasqrl.planner.hint.PlannerHints;
import com.datasqrl.planner.hint.PrimaryKeyHint;
import com.datasqrl.planner.hint.RowCountHint;
import com.datasqrl.planner.tables.SqrlTableFunction;
import com.datasqrl.planner.util.Documented;
import com.datasqrl.util.CalciteUtil;
import com.google.common.base.Preconditions;
import com.google.common.collect.LinkedHashMultimap;
import com.google.common.collect.Lists;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.calcite.linq4j.Ord;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelShuttleImpl;
import org.apache.calcite.rel.SingleRel;
import org.apache.calcite.rel.core.TableFunctionScan;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.core.Uncollect;
import org.apache.calcite.rel.hint.Hintable;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rel.logical.LogicalCalc;
import org.apache.calcite.rel.logical.LogicalCorrelate;
import org.apache.calcite.rel.logical.LogicalExchange;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalIntersect;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalMatch;
import org.apache.calcite.rel.logical.LogicalMinus;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSnapshot;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.logical.LogicalUnion;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexOver;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.validate.SqlUserDefinedTableFunction;
import org.apache.calcite.tools.RelBuilder;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.functions.BuiltInFunctionDefinition;
import org.apache.flink.table.functions.ChangelogFunction;
import org.apache.flink.table.functions.ChangelogFunction.ChangelogContext;
import org.apache.flink.table.functions.ChangelogModeStrategy;
import org.apache.flink.table.functions.FunctionDefinition;
import org.apache.flink.table.functions.FunctionKind;
import org.apache.flink.table.planner.calcite.FlinkPlannerImpl;
import org.apache.flink.table.planner.calcite.FlinkRelBuilder;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.functions.bridging.BridgingSqlFunction;
import org.apache.flink.table.planner.functions.sql.SqlWindowTableFunction;
import org.apache.flink.table.planner.plan.schema.TableSourceTable;
import org.apache.flink.table.types.logical.utils.LogicalTypeCasts;
import org.apache.flink.types.RowKind;

/**
 * Analyzes a view to produce a {@link ViewAnalysis} which includes the {@link TableAnalysis} that
 * has information about the query needed for subsequent planning and optimization.
 *
 * <p>As the query is analyzed, the analyzer detects inefficiencies or optimization opportunities
 * and creates info messages through the {@link ErrorCollector} for the user. It extracts
 * information needed by the {@link com.datasqrl.planner.dag.DAGPlanner} such as {@link
 * CostAnalysis} which is used to find the optimal stage for executing a table.
 *
 * <p>The analysis is implemented as a SqrlRelShuttle which traverses the RelNode tree from the
 * root.
 */
@Slf4j
public class SQRLLogicalPlanAnalyzer implements SqrlRelShuttle {

  @NonNull final RelNode originalRelnode;
  @NonNull final SqrlRexUtil rexUtil;
  @NonNull final TableAnalysisLookup tableLookup;
  @NonNull final String viewName;
  @NonNull final Set<ObjectIdentifier> referencedViews;
  @NonNull final FlinkRelBuilder relBuilder;
  @NonNull final CalciteCatalogReader catalog;
  @NonNull final ErrorCollector errors;

  /** The sources for this relational tree */
  private final List<TableOrFunctionAnalysis> sourceTables = new ArrayList<>();

  /** The capabilities required to execute this query */
  private final CapabilityAnalysis capabilityAnalysis = new CapabilityAnalysis();

  /**
   * A cost analysis that is used to determine whether there are more efficient ways to write the
   * query TODO: Generalize to general cost hints
   */
  private final List<CostAnalysis> costAnalyses = new ArrayList<>();

  /**
   * Whether this query contains a distinct/deduplication by rowtime (i.e. filter over rownum
   * ordered by rowtime desc)
   */
  private boolean hasMostRecentDistinct = false;

  /** Whether this query deduplicates its input by filtering on a partitioned row number */
  private boolean isDeduplication = false;

  /** Whether this query preserves a base table from the input (FROM) */
  private boolean preservesBaseTable = true;

  protected RelNodeAnalysis intermediateAnalysis = null;

  public SQRLLogicalPlanAnalyzer(
      RelNode relNode,
      TableAnalysisLookup tableLookup,
      String viewName,
      Set<ObjectIdentifier> referencedViews,
      FlinkRelBuilder relBuilder,
      FlinkPlannerImpl flinkPlanner,
      ErrorCollector errors) {
    this.originalRelnode = relNode;
    this.rexUtil = new SqrlRexUtil(relNode.getCluster().getRexBuilder());
    this.tableLookup = tableLookup;
    this.viewName = viewName;
    this.referencedViews = referencedViews == null ? Set.of() : referencedViews;
    this.relBuilder = relBuilder;
    this.catalog =
        flinkPlanner
            .getOrCreateSqlValidator()
            .getCatalogReader()
            .unwrap(CalciteCatalogReader.class);
    this.errors = errors;
  }

  /**
   * The analysis of a view.
   *
   * @param relNode the plan of the view, rewritten by the analysis
   * @param relBuilder a builder positioned on the rewritten plan
   * @param tableAnalysis the analysis of the table that the view defines
   * @param hasMostRecentDistinct whether the view deduplicates by the most recent row time
   * @param originalRelnode the plan that was analyzed
   */
  public record ViewAnalysis(
      RelNode relNode,
      RelBuilder relBuilder,
      TableAnalysis.TableAnalysisBuilder tableAnalysis,
      boolean hasMostRecentDistinct,
      RelNode originalRelnode) {}

  public ViewAnalysis analyze(HintsAndDoc hintsAndDoc) {
    ComparedTypesValidator.checkComparisons(originalRelnode, errors);
    originalRelnode.accept(this);
    var analysis = this.intermediateAnalysis;

    if (!isTemporalJoinResult(originalRelnode)) {
      var rowTimeColumns =
          analysis.getRowType().getFieldList().stream()
              .filter(field -> CalciteUtil.isRowTime(field.getType()))
              .map(RelDataTypeField::getName)
              .toList();

      errors.checkFatal(
          rowTimeColumns.size() <= 1,
          ErrorCode.MULTIPLE_ROWTIME_COLUMNS,
          "Multiple ROWTIME columns in table [%s]: %s",
          viewName,
          String.join(", ", rowTimeColumns));
    }

    if (analysis.type.isStream() && analysis.getRowTime().isEmpty()) {
      // If we don't have a rowtime, let's check if we lost it when all inputs had a rowtime
      if (sourceTables.stream()
          .map(TableOrFunctionAnalysis::getRowTime)
          .allMatch(Optional::isPresent)) {
        errors.notice(
            "This table does not propagate the source row time columns: %s",
            sourceTables.stream()
                .map(
                    tbl ->
                        tbl.getIdentifier()
                            + "["
                            + tbl.getRowTime().map(tbl::getFieldName).get()
                            + "]")
                .collect(Collectors.joining(", ")));
      }
    }

    Optional<RelDataTypeField> rowTimeField = analysis.getRowTime().map(analysis::getField);
    if (rowTimeField.filter(field -> field.getType().isNullable()).isPresent()) {
      errors.warn(
          ErrorCode.ROWTIME_IS_NULLABLE,
          "The rowtime column '%s' for this table is nullable",
          rowTimeField.get().getName());
    }

    var hints = hintsAndDoc.hints();
    hints.updateColumnNamesHints(analysis.getRowType());
    // See if the primary key is being explicitly set:
    Optional<PrimaryKeyHint> pkHint = hints.getHint(PrimaryKeyHint.class);
    if (pkHint.isPresent()) {
      // The hint only declares the key for SQRL, it does not make it unique for Flink
      var pkHintIndexes = pkHint.get().getColumnIndexes();
      if (analysis.getType().isState()
          && (!analysis.primaryKey.coveredBy(Set.copyOf(pkHintIndexes))
              || hasNonInjectiveCast(analysis.relNode, pkHintIndexes))) {
        errors.warn(
            ErrorCode.PRIMARY_KEY_NOT_UNIQUE,
            "Primary key %s of table [%s] is not unique, the primary_key hint does not deduplicate",
            pkHint.get().getColumnNames(),
            viewName);
      }
      analysis =
          analysis.toBuilder()
              .primaryKey(PrimaryKeyMap.of(pkHint.get().getColumnIndexes()))
              .build();
    }

    var tableStatistic = getTableStatistic(hints, analysis.relNode);

    // To "be" a most recent distinct is must have one and not change the selected columns on a
    // stream.
    var isMostRecentDistinct =
        hasMostRecentDistinct
            && sourceTables.size() == 1
            && sourceTables.get(0).getRowType().equals(originalRelnode.getRowType())
            && sourceTables.get(0).getType().isStream();

    // The base table is the right-most table in the relational tree that has the same type as the
    // result
    var sameTypeSource =
        Lists.reverse(sourceTables).stream()
            .filter(AbstractAnalysis::hasRowType)
            .filter(tbl -> tbl.getRowType().equals(originalRelnode.getRowType()))
            .findFirst();

    var baseTable =
        sameTypeSource
            .filter(tbl -> preservesBaseTable)
            .map(TableOrFunctionAnalysis::getBaseTable)
            .filter(tbl -> !Name.isHiddenString(tbl.getName()));

    // A table without a doc string of its own that keeps the rows of its source table, filtered or
    // deduplicated, takes the documentation (and tags) of the source, even if it is hidden
    var documentation = hintsAndDoc.getDocumentation();
    if (documentation.isEmpty() && (preservesBaseTable || isDeduplication)) {
      documentation =
          sameTypeSource
              .filter(Documented.class::isInstance)
              .map(source -> ((Documented) source).getDocumentation())
              .orElse(documentation);
    }

    var tableAnalysis =
        TableAnalysis.builder()
            .collapsedRelnode(analysis.relNode)
            .originalRelnode(tableLookup.normalizeRelnode(originalRelnode))
            .type(analysis.getType())
            .primaryKey(analysis.primaryKey)
            .isMostRecentDistinct(isMostRecentDistinct)
            .optionalBaseTable(baseTable)
            .documentation(documentation)
            .streamRoot(analysis.streamRoot)
            .fromTables(sourceTables)
            .requiredCapabilities(capabilityAnalysis.getRequiredCapabilities())
            .costs(costAnalyses)
            .hints(hints)
            .tableStatistic(tableStatistic)
            .errors(errors);

    return new ViewAnalysis(
        analysis.relNode, relBuilder, tableAnalysis, hasMostRecentDistinct, originalRelnode);
  }

  /**
   * Because Flink automatically expands views we are trying to "undo" this here by detecting
   * whether a particular RelNode tree is associated with a previously defined table through the
   * tableLookup interface. See {@link TableAnalysisLookup} for more information.
   *
   * @param input
   * @return
   */
  protected RelNodeAnalysis analyzeRelNode(RelNode input) {
    var tableAnalysis = tableLookup.lookupView(input, referencedViews);
    if (tableAnalysis.isPresent()) {
      return fromSource(tableAnalysis.get(), input);
    } else {
      input.accept(this);
      var analysis = this.intermediateAnalysis;
      this.intermediateAnalysis = null;
      return analysis;
    }
  }

  /**
   * The row count from a {@code row_count} hint, or else the metadata estimate, and the most rows
   * that the plan allows, like the size of a {@code VALUES} list. Any table scan is unbounded. The
   * {@code row_count} hints that name columns give the distinct counts.
   */
  private TableStatistic getTableStatistic(PlannerHints hints, RelNode relNode) {
    // Our custom metadata query looks up the statistics of other tables from tableLookup
    var mq = new SqrlRelMetadataQuery(tableLookup);
    var maxRowCount = mq.getMaxRowCount(relNode);

    return hints
        .getHints(RowCountHint.class)
        .filter(RowCountHint::isTableRowCount)
        .findFirst()
        .map(hint -> TableStatistic.fromHint(hint.getRowCount(), maxRowCount))
        .orElseGet(() -> TableStatistic.fromEstimate(mq.getRowCount(relNode), maxRowCount))
        .withDistinctCounts(RowCountHint.distinctCounts(hints.getHints(RowCountHint.class)));
  }

  private RelNodeAnalysis fromSource(TableAnalysis tableAnalysis, RelNode input) {
    sourceTables.add(tableAnalysis);
    RelOptTable table = catalog.getTable(tableAnalysis.getObjectIdentifier().toList());
    var scan =
        new LogicalTableScan(
            input.getCluster(),
            input.getTraitSet(),
            (input instanceof Hintable h) ? h.getHints() : List.of(),
            table);
    return tableAnalysis.toRelNode(scan);
  }

  private final RelShuttleImpl subQueryRelShuttle =
      new RelShuttleImpl() {
        @Override
        public RelNode visit(TableScan tableScan) {
          var tableAnalysis = tableLookup.lookupView(tableScan);
          return tableAnalysis
              .map(analysis -> fromSource(analysis, tableScan).relNode)
              .orElse(tableScan);
        }

        @Override
        protected RelNode visitChild(RelNode parent, int i, RelNode child) {
          if (i == 0) {
            var tableAnalysis = tableLookup.lookupView(parent);
            if (tableAnalysis.isPresent()) { // We replace this relnode sub-tree
              parent = fromSource(tableAnalysis.get(), parent).relNode;
              return parent;
            } else { // otherwise we recurse
              parent = parent.accept(subQueryRexShuttle);
            }
          }
          return super.visitChild(parent, i, child);
        }
      };

  /** To process sub-queries inside RexNodes */
  private final RexShuttle subQueryRexShuttle =
      new RexShuttle() {

        @Override
        public RexNode visitSubQuery(RexSubQuery subQuery) {
          var rewritten = subQuery.rel.accept(subQueryRelShuttle);
          return subQuery.clone(rewritten);
        }
      };

  protected RelNodeAnalysis getInputAnalysis(SingleRel relNode) {
    return analyzeRelNode(relNode.getInput());
  }

  protected List<RelNodeAnalysis> getInputAnalyses(RelNode relNode) {
    return relNode.getInputs().stream().map(this::analyzeRelNode).collect(Collectors.toList());
  }

  private RelNode updateRelnode(RelNode relNode, List<RelNode> newInputs) {
    return relNode.copy(relNode.getTraitSet(), newInputs);
  }

  protected RelNode setProcessResult(RelNodeAnalysis analysis) {
    this.intermediateAnalysis = analysis;
    RelNode result = analysis.relNode;
    return result;
  }

  @Override
  public RelNode visit(RelNode relNode) {
    if (relNode instanceof TableFunctionScan scan) {
      return visit(scan);
    } else if (relNode instanceof Uncollect uncollect) {
      return visit(uncollect);
    }

    // Default handling: if it has a single child, pass through, else use defaults
    var children = getInputAnalyses(relNode);
    if (relNode.getInputs().size() == 1) {
      var child = children.get(0);
      return setProcessResult(
          child.toBuilder().relNode(updateRelnode(relNode, List.of(child.relNode))).build());
    } else {
      return setProcessResult(
          RelNodeAnalysis.builder()
              .relNode(
                  updateRelnode(
                      relNode,
                      children.stream()
                          .map(RelNodeAnalysis::getRelNode)
                          .collect(Collectors.toList())))
              .build());
    }
  }

  public RelNode visit(Uncollect uncollect) {
    return setProcessResult(
        RelNodeAnalysis.builder().type(TableType.STATIC).relNode(uncollect).build());
  }

  @Override
  public RelNode visit(TableScan tableScan) {
    var table = tableScan.getTable();
    Preconditions.checkArgument(table instanceof TableSourceTable);
    var scannedTable = (TableSourceTable) table;
    var tablePath = scannedTable.contextResolvedTable().getIdentifier();
    var tableAnalysis = tableLookup.lookupSourceTable(tablePath);
    errors.checkFatal(tableAnalysis != null, "Could not find table: %s", tablePath);
    sourceTables.add(tableAnalysis);
    var analysis = tableAnalysis.toRelNode(tableScan);
    if (analysis.getType() == STREAM && emitsChanges(scannedTable)) {
      analysis = analysis.toBuilder().type(TableType.RELATION).streamRoot(Optional.empty()).build();
    }
    return sourceTable(analysis);
  }

  /**
   * The connector gives the table type of a source, but the format decides if its rows change: a
   * Kafka source with the format {@code debezium-json} reads inserts, updates and deletes. So the
   * planner asks the source for its changelog mode, as Flink does.
   */
  private static boolean emitsChanges(TableSourceTable sourceTable) {
    return sourceTable.tableSource() instanceof ScanTableSource scanSource
        && !scanSource.getChangelogMode().containsOnly(RowKind.INSERT);
  }

  private RelNode sourceTable(RelNodeAnalysis tableAnalysis) {
    if (CalciteUtil.hasNestedTable(tableAnalysis.getRowType())) {
      capabilityAnalysis.add(EngineFeature.DENORMALIZE);
    }
    return setProcessResult(tableAnalysis);
  }

  @Override
  public RelNode visit(TableFunctionScan functionScan) {
    var call = (RexCall) functionScan.getCall();
    if (call.getOperator() instanceof SqlUserDefinedTableFunction) {
      var tableFunction = ((SqlUserDefinedTableFunction) call.getOperator()).getFunction();
      if (tableFunction instanceof SqrlTableFunction sqrlFct) {
        capabilityAnalysis.add(EngineFeature.TABLE_FUNCTION_SCAN);
        sourceTables.add(sqrlFct);
        return sourceTable(sqrlFct.getFunctionAnalysis().toRelNode(functionScan));
      }
    } else if (call.getOperator() instanceof SqlWindowTableFunction) {
      // It's a flink time window function
      capabilityAnalysis.add(EngineFeature.STREAM_WINDOW_AGGREGATION);
      if (functionScan.getInputs().size() == 1) {
        var input = getInputAnalyses(functionScan).get(0);
        if (input.hasNowFilter) {
          errors.notice(
              "Rewrite now-filter followed by a window aggregation to a sliding time window");
        }
        return setProcessResult(
            input.toBuilder()
                .relNode(updateRelnode(functionScan, List.of(input.relNode)))
                .hasNowFilter(false)
                .build());
      }
    } else if (call.getOperator() instanceof BridgingSqlFunction function
        && function.getDefinition().getKind() == FunctionKind.PROCESS_TABLE) {
      capabilityAnalysis.analyzeFunctionCalls(List.of(call));
      // PTFs carry TABLE arguments as relational inputs that form DAG dependencies.
      var inputs = getInputAnalyses(functionScan);
      var changelogContext =
          new ProcessTableFunctionChangelogContext(
              call.getOperands(), inputs.stream().map(RelNodeAnalysis::getType).toList());
      var type =
          inferChangelogMode(function.getDefinition(), changelogContext)
                  .containsOnly(RowKind.INSERT)
              ? STREAM
              : TableType.RELATION;
      return setProcessResult(
          RelNodeAnalysis.builder()
              .relNode(
                  updateRelnode(
                      functionScan, inputs.stream().map(RelNodeAnalysis::getRelNode).toList()))
              .type(type)
              .build());
    }
    // Generic table function call, such as a Java table function in LATERAL TABLE(...)
    capabilityAnalysis.analyzeFunctionCalls(List.of(call));
    return setProcessResult(RelNodeAnalysis.builder().relNode(functionScan).build());
  }

  /**
   * Infers the changelog mode of a process table function as Flink does in {@code
   * FlinkChangelogModeInferenceProgram#queryPtfChangelogMode}, so that the table type agrees with
   * the changes that Flink produces: a {@link ChangelogFunction} declares its changelog mode, a
   * built-in function can declare it with a {@link ChangelogModeStrategy} (FROM_CHANGELOG), and any
   * other function only inserts rows.
   */
  private static ChangelogMode inferChangelogMode(
      FunctionDefinition definition, ChangelogContext changelogContext) {
    if (definition instanceof ChangelogFunction changelogFunction) {
      return changelogFunction.getChangelogMode(changelogContext);
    }
    if (definition instanceof BuiltInFunctionDefinition builtIn
        && builtIn.getChangelogModeStrategy().isPresent()) {
      return builtIn.getChangelogModeStrategy().get().inferChangelogMode(changelogContext);
    }
    return ChangelogMode.insertOnly();
  }

  @Override
  public RelNode visit(LogicalValues logicalValues) {
    var pk = determinePK(logicalValues);
    return setProcessResult(
        RelNodeAnalysis.builder()
            .relNode(logicalValues)
            .type(TableType.STATIC)
            .primaryKey(pk)
            .build());
  }

  /**
   * Determines the primary key of values using the simple heuristic of selecting the first non-null
   * scalar column.
   *
   * @param logicalValues
   * @return
   */
  private PrimaryKeyMap determinePK(LogicalValues logicalValues) {
    var tuples = logicalValues.getTuples();
    if (tuples.size() <= 1) {
      return PrimaryKeyMap.none();
    }
    var rowType = logicalValues.getRowType();
    var fields = rowType.getFieldList();
    for (var i = 0; i < fields.size(); i++) {
      var type = fields.get(i).getType();
      if (!CalciteUtil.isPotentialPrimaryKeyType(type)) {
        continue;
      }
      // TODO: add check for unique column values
      return PrimaryKeyMap.of(List.of(i));
    }
    return PrimaryKeyMap.UNDEFINED;
  }

  private static final SqrlRexUtil.RexFinder FIND_NOW =
      SqrlRexUtil.findFunction(SqrlRexUtil::isNOW);
  private static final SqrlRexUtil.RexFinder FIND_ROWTIME_REF =
      SqrlRexUtil.findInputRef(ref -> CalciteUtil.isTimeIndicator(ref.getType()));

  @Override
  public RelNode visit(LogicalFilter logicalFilter) {
    var input = getInputAnalysis(logicalFilter);
    logicalFilter = (LogicalFilter) logicalFilter.accept(subQueryRexShuttle);
    var condition = logicalFilter.getCondition();
    var conjunctions = rexUtil.getConjunctions(condition);
    capabilityAnalysis.analyzeRexNode(conjunctions);

    // Identify any columns that are constrained to a constant value and a) remove as pk if they are
    // or b) update pk if filter is on row_number
    Set<PrimaryKeyMap.ColumnSet> pksToRemove = new HashSet<>();
    List<Integer> newPk = null;
    var isMostRecentDistinct = false;
    var isWindowDeduplication = false;
    for (RexNode node : conjunctions) {
      var idxOpt = CalciteUtil.isEqualToConstant(node);
      // It's a constrained primary key, remove it from the list
      idxOpt.flatMap(input.primaryKey::getForIndex).ifPresent(pksToRemove::add);
      // Check if this is the row_number of a partitioned window-over
      if (idxOpt.isPresent() && input.relNode instanceof LogicalProject project) {
        var column = project.getProjects().get(idxOpt.orElseThrow());
        // to be most recent distinct: a) only single filter on row_number, b) all other projects
        // are RexInputRef,
        // c) over is ordered by timestamp DESC
        isMostRecentDistinct =
            conjunctions.size() == 1 // a
                && IntStream.range(0, project.getProjects().size())
                    .filter(i -> i != idxOpt.get())
                    .mapToObj(project.getProjects()::get)
                    .map(CalciteUtil::getInputRef)
                    .allMatch(Optional::isPresent); // b
        if (column instanceof RexOver over && column.isA(SqlKind.ROW_NUMBER)) {
          var window = over.getWindow();
          newPk =
              window.partitionKeys.stream()
                  .map(
                      n ->
                          CalciteUtil.getInputRefThroughTransform(
                              n, List.of(CAST_TRANSFORM, COALESCE_TRANSFORM)))
                  .map(opt -> opt.orElse(-1))
                  .toList();
          if (newPk.stream().anyMatch(idx -> idx < 0)) {
            newPk = null; // Not all partition RexNodes are input refs
            isMostRecentDistinct = false;
          }
          isDeduplication |= newPk != null;
          if (window.orderKeys.isEmpty()) {
            isMostRecentDistinct = false;
          } else {
            var collation = window.orderKeys.get(0);
            if (!collation.getDirection().isDescending()
                || !CalciteUtil.isTimeIndicator(collation.getKey().getType())) {
              isMostRecentDistinct = false;
            }
          }
          isWindowDeduplication = newPk != null && isWindowDeduplication(project, over, node);
        }
      }
    }
    if (isMostRecentDistinct) {
      hasMostRecentDistinct = true;
    }
    PrimaryKeyMap pk = input.primaryKey;
    TableType type = input.getType();
    if (newPk != null) {
      pk = PrimaryKeyMap.of(newPk);
      if (type == STREAM && !isWindowDeduplication) { // Update type
        type = TableType.VERSIONED_STATE;
      }
    } else if (!pksToRemove.isEmpty()) { // Remove them
      pk =
          new PrimaryKeyMap(
              pk.asList().stream()
                  .filter(Predicate.not(pksToRemove::contains))
                  .collect(Collectors.toList()));
    }

    var hasNowFilter = FIND_NOW.foundIn(condition);
    return setProcessResult(
        input.toBuilder()
            .relNode(updateRelnode(logicalFilter, List.of(input.relNode)))
            .type(type)
            .primaryKey(pk)
            .hasNowFilter(hasNowFilter)
            .build());
  }

  /**
   * SQRL maps the primary key through any CAST, but Flink only keeps a unique key through an
   * injective CAST. A lossy CAST (e.g. BIGINT to INT) can turn distinct keys into the same value
   * and hides the key from Flink.
   */
  private static boolean hasNonInjectiveCast(RelNode relNode, List<Integer> columns) {
    if (relNode instanceof LogicalSort sort) {
      relNode = sort.getInput();
    }
    if (!(relNode instanceof LogicalProject project)) {
      return false;
    }
    return columns.stream()
        .map(project.getProjects()::get)
        .anyMatch(SQRLLogicalPlanAnalyzer::isNonInjectiveCast);
  }

  private static boolean isNonInjectiveCast(RexNode rexNode) {
    if (!rexNode.isA(SqlKind.CAST)) {
      return false;
    }
    var operand = ((RexCall) rexNode).getOperands().get(0);
    return !LogicalTypeCasts.supportsInjectiveCast(
            FlinkTypeFactory.toLogicalType(operand.getType()),
            FlinkTypeFactory.toLogicalType(rexNode.getType()))
        || isNonInjectiveCast(operand);
  }

  /**
   * Identifies Flink window deduplication, whose output is append-only because Flink emits only the
   * final record for each closed window. This deliberately matches only the directly-supported
   * TVFs, rather than treating arbitrary window columns as window boundaries.
   */
  private static boolean isWindowDeduplication(
      LogicalProject project, RexOver over, RexNode filterCondition) {

    if (!isRowNumberEqualsOne(filterCondition) || !isSupportedWindowTvf(project.getInput())) {
      return false;
    }

    var inputFields = project.getInput().getRowType().getFieldList();
    var partitionFieldNames =
        over.getWindow().partitionKeys.stream()
            .map(CalciteUtil::getInputRef)
            .flatMap(Optional::stream)
            .map(inputFields::get)
            .map(RelDataTypeField::getName)
            .collect(Collectors.toSet());

    return partitionFieldNames.stream().anyMatch("window_start"::equalsIgnoreCase)
        && partitionFieldNames.stream().anyMatch("window_end"::equalsIgnoreCase);
  }

  private static boolean isRowNumberEqualsOne(RexNode filterCondition) {
    if (!filterCondition.isA(SqlKind.EQUALS)) {
      return false;
    }

    return ((RexCall) filterCondition)
        .getOperands().stream()
            .filter(RexLiteral.class::isInstance)
            .map(RexLiteral.class::cast)
            .anyMatch(
                literal -> !RexLiteral.isNullLiteral(literal) && RexLiteral.intValue(literal) == 1);
  }

  private static boolean isSupportedWindowTvf(RelNode input) {
    if (!(input instanceof TableFunctionScan functionScan)
        || !(functionScan.getCall() instanceof RexCall call)
        || !(call.getOperator() instanceof SqlWindowTableFunction)) {
      return false;
    }

    var functionName = call.getOperator().getName();
    return functionName.equalsIgnoreCase("TUMBLE")
        || functionName.equalsIgnoreCase("HOP")
        || functionName.equalsIgnoreCase("CUMULATE");
  }

  @Override
  public RelNode visit(LogicalCalc logicalCalc) {
    log.warn("Logical Calc not expected during initial planning");
    return visit((RelNode) logicalCalc); // Default treatment
  }

  @Override
  public RelNode visit(LogicalProject logicalProject) {
    var input = getInputAnalysis(logicalProject);
    var inputType = input.relNode.getRowType();
    var resultType = logicalProject.getRowType();
    logicalProject = (LogicalProject) logicalProject.accept(subQueryRexShuttle);
    capabilityAnalysis.analyzeFunctionCalls(logicalProject.getProjects());
    // Keep track of mappings
    LinkedHashMultimap<Integer, Integer> mappedProjects = LinkedHashMultimap.create();

    var isTrivialProject = true;
    for (Ord<RexNode> exp : Ord.<RexNode>zip(logicalProject.getProjects())) {
      CalciteUtil.getNonAlteredInputRef(exp.e)
          .ifPresent(originalIndex -> mappedProjects.put(originalIndex, exp.i));
      // if this isn't mapping to the same underlying column, it's not trivial
      if (CalciteUtil.getInputRef(exp.e)
          .filter(
              idx ->
                  resultType
                      .getFieldNames()
                      .get(exp.i)
                      .equalsIgnoreCase(inputType.getFieldNames().get(idx)))
          .isEmpty()) {
        isTrivialProject = false;
      }
    }
    // Map the primary key columns
    var pk = PrimaryKeyMap.UNDEFINED;
    var lostPrimaryKeyMapping = false;
    if (input.primaryKey.isDefined()) {
      var pkBuilder = PrimaryKeyMap.build();
      for (var colSet : input.primaryKey.asList()) {
        var mappedTo =
            colSet.getIndexes().stream()
                .flatMap(idx -> mappedProjects.get(idx).stream())
                .collect(Collectors.toUnmodifiableSet());
        if (mappedTo.isEmpty()) {
          lostPrimaryKeyMapping = true;
        } else {
          pkBuilder.add(mappedTo);
        }
      }
      if (!lostPrimaryKeyMapping) {
        pk = pkBuilder.build();
      }
    }
    if (logicalProject.getProjects().stream().anyMatch(RexOver.class::isInstance)) {
      preservesBaseTable = false;
    }
    return setProcessResult(
        input.toBuilder()
            .relNode(updateRelnode(logicalProject, List.of(input.relNode)))
            .primaryKey(pk)
            .build());
  }

  @Override
  public RelNode visit(LogicalJoin logicalJoin) {

    var leftIn = analyzeRelNode(logicalJoin.getLeft());
    var rightIn = analyzeRelNode(logicalJoin.getRight());
    var joinType = logicalJoin.getJoinType();

    Optional<TableAnalysis> rootTable = Optional.empty();

    final var leftSideMaxIdx = leftIn.getFieldLength();
    final IndexMap remapRightSide = idx -> idx + leftSideMaxIdx;
    var condition = logicalJoin.getCondition();
    capabilityAnalysis.analyzeRexNode(condition);
    var eqDecomp = rexUtil.decomposeJoinCondition(condition, leftSideMaxIdx);

    /*We are going to detect if all the pk columns on the left or right hand side of the join
    are covered by equality constraints since that determines the resulting pk and is used
    in temporal join detection */
    var isPKConstrained = new EnumMap<Side, Boolean>(Side.class);
    for (Side side : new Side[] {Side.LEFT, Side.RIGHT}) {
      RelNodeAnalysis constrainedInput;
      Function<EqualityCondition, Integer> getEqualityIdx;
      IndexMap remapPk;
      if (side == Side.LEFT) {
        constrainedInput = leftIn;
        remapPk = IndexMap.IDENTITY;
        getEqualityIdx = EqualityCondition::getLeftIndex;
      } else {
        assert side == Side.RIGHT;
        constrainedInput = rightIn;
        remapPk = remapRightSide;
        getEqualityIdx = EqualityCondition::getRightIndex;
      }
      Set<Integer> pkEqualities =
          eqDecomp.getEqualities().stream().map(getEqualityIdx).collect(Collectors.toSet());
      var allCovered =
          constrainedInput.primaryKey.isDefined()
              && constrainedInput.primaryKey.asList().stream()
                  .map(col -> col.remap(remapPk))
                  .allMatch(col -> col.containsAny(pkEqualities));
      isPKConstrained.put(side, allCovered);
    }

    // Determine the joined primary key by removing pk columns that are constrained by the join
    // condition
    var joinedPk = PrimaryKeyMap.UNDEFINED;
    if (leftIn.primaryKey.isDefined() && rightIn.primaryKey.isDefined()) {
      Set<Integer> joinedPKIdx = new HashSet<>();
      List<PrimaryKeyMap.ColumnSet> combinedPkColumns = new ArrayList<>();
      combinedPkColumns.addAll(leftIn.primaryKey.asList());
      combinedPkColumns.addAll(rightIn.primaryKey.remap(remapRightSide).asList());
      Set<Integer> constrainedColumns =
          eqDecomp.getEqualities().stream()
              .map(eq -> eq.isTwoSided() ? eq.getRightIndex() : eq.getOneSidedIndex())
              .collect(Collectors.toUnmodifiableSet());
      combinedPkColumns.removeIf(columnSet -> columnSet.containsAny(constrainedColumns));
      joinedPk = new PrimaryKeyMap(combinedPkColumns);
    }

    // What is this for??
    var singletonSide = Side.NONE;
    for (Side side : new Side[] {Side.LEFT, Side.RIGHT}) {
      if (isPKConstrained.get(side)) {
        singletonSide = side;
      }
    }

    // See if this join could be written as a temporal join and detect temporal join
    var isTemporalJoin = false;
    if ((leftIn.type.isStream()
            && rightIn.type.supportsTemporalJoin()
            && isPKConstrained.get(Side.RIGHT))
        || (rightIn.type.isStream()
            && leftIn.type.supportsTemporalJoin()
            && isPKConstrained.get(Side.LEFT))) {
      // This could be a temporal join, check for snapshot
      var temporalSide = leftIn.type.isStream() ? rightIn : leftIn;
      var streamSide = leftIn.type.isStream() ? leftIn : rightIn;
      if (containsSnapshot(temporalSide.getRelNode())) {
        isTemporalJoin = true;
        rootTable = streamSide.streamRoot;
      } else {
        var streamType = streamSide.getRowType();
        var rowTimeIdx = CalciteUtil.findBestRowTimeIndex(streamType);
        rowTimeIdx.ifPresent(
            integer ->
                errors.notice(
                    "You can rewrite the join as a temporal join for greater efficiency by adding: FOR SYSTEM_TIME AS OF `%s`",
                    streamType.getFieldList().get(integer).getName()));
      }
    }

    // Detect interval join
    var isIntervalJoin = false;
    if (leftIn.type.isStream() && rightIn.type.isStream()) {
      // Check if the join condition contains time bounds - we use an approximation and see if
      // the condition references any rowtime columns
      var hasRowTimeConstraint = FIND_ROWTIME_REF.foundIn(condition);
      var sharesRootWithPkConstraint = false;
      /*
      Detect a special case where we are joining two child tables of the same root table (i.e. we
      have equality constraints on the root pk columns for both sides). In that case, we are guaranteed
      that the timestamps must be identical and we can add that condition to convert the join to
      an interval join.
       */
      if (identicalStreamRoots(leftIn.streamRoot, rightIn.streamRoot)) {
        var numRootPks = leftIn.streamRoot.get().getPrimaryKey().getLength();
        if (leftIn.primaryKey.isDefined()
            && rightIn.primaryKey.isDefined()
            && leftIn.primaryKey.getLength() >= numRootPks
            && rightIn.primaryKey.getLength() >= numRootPks) {
          var leftRootPks = leftIn.primaryKey.asSubList(numRootPks);
          List<PrimaryKeyMap.ColumnSet> rightRootPks =
              rightIn.primaryKey.asSubList(numRootPks).stream()
                  .map(col -> col.remap(idx -> idx + leftSideMaxIdx))
                  .toList();
          sharesRootWithPkConstraint = true;
          for (var i = 0; i < numRootPks; i++) {
            PrimaryKeyMap.ColumnSet left = leftRootPks.get(i), right = rightRootPks.get(i);
            if (eqDecomp.getEqualities().stream()
                .noneMatch(
                    eq -> left.contains(eq.getLeftIndex()) && right.contains(eq.getRightIndex()))) {
              sharesRootWithPkConstraint = false;
              break;
            }
          }
          if (sharesRootWithPkConstraint) {
            rootTable = leftIn.streamRoot;
          }
        }
      }

      if (!hasRowTimeConstraint) {
        if (sharesRootWithPkConstraint) {
          Function<RelDataType, Optional<String>> findRowTimeCol =
              dt ->
                  CalciteUtil.findBestRowTimeIndex(dt)
                      .map(dt.getFieldList()::get)
                      .map(RelDataTypeField::getName);
          Optional<String> leftName = findRowTimeCol.apply(leftIn.relNode.getRowType()),
              rightName = findRowTimeCol.apply(rightIn.relNode.getRowType());
          if (leftName.isPresent() && rightName.isPresent()) {
            errors.notice(
                "Add `%s = %s` JOIN condition to significantly improve performance",
                leftName.get(), rightName.get());
          }
        } else {
          // TODO: add notice for inefficiency?
        }

      } else {
        isIntervalJoin = true;
      }
    }

    TableType resultType;
    if (isTemporalJoin || isIntervalJoin) {
      resultType = STREAM;
    } else if (rightIn.type.isStream() && leftIn.type.isStream()) {
      resultType = joinType.isOuterJoin() ? TableType.STATE : STREAM;
    } else {
      resultType = rightIn.type.combine(leftIn.type);
    }

    if (rightIn.type == TableType.STATIC) {
      rootTable = leftIn.streamRoot;
    } else if (leftIn.type == TableType.STATIC) {
      rootTable = rightIn.streamRoot;
    }

    // Default joins without primary key constraints or interval bounds can be expensive, so we
    // create a hint for the cost model
    if (!isIntervalJoin && !isTemporalJoin) {
      costAnalyses.add(
          new JoinCostAnalysis(
              leftIn.type, rightIn.type, eqDecomp.getEqualities().size(), singletonSide));
    }

    return setProcessResult(
        new RelNodeAnalysis(
            updateRelnode(logicalJoin, List.of(leftIn.relNode, rightIn.relNode)),
            resultType,
            joinedPk,
            rootTable,
            leftIn.hasNowFilter || rightIn.hasNowFilter));
  }

  private boolean identicalStreamRoots(
      Optional<TableAnalysis> leftRoot, Optional<TableAnalysis> rightRoot) {
    return leftRoot
        .filter(left -> rightRoot.filter(right -> right.equals(left)).isPresent())
        .isPresent();
  }

  @Override
  public RelNode visit(LogicalCorrelate logicalCorrelate) {
    var leftIn = analyzeRelNode(logicalCorrelate.getLeft());
    var rightIn = analyzeRelNode(logicalCorrelate.getRight());

    final var leftSideMaxIdx = leftIn.getFieldLength();
    var pk = PrimaryKeyMap.UNDEFINED;
    if (leftIn.primaryKey.isDefined() && rightIn.primaryKey.isDefined()) {
      var pkBuilder = leftIn.getPrimaryKey().toBuilder();
      pkBuilder.addAll(rightIn.getPrimaryKey().remap(idx -> idx + leftSideMaxIdx).asList());
      pk = pkBuilder.build();
    }

    return setProcessResult(
        new RelNodeAnalysis(
            updateRelnode(logicalCorrelate, List.of(leftIn.relNode, rightIn.relNode)),
            leftIn.type,
            pk,
            leftIn.getStreamRoot(),
            leftIn.hasNowFilter || rightIn.hasNowFilter));
  }

  /**
   * Returns whether the final query result is a temporal join. Single-input operators preserve the
   * result semantics, but a subsequent join does not.
   */
  private boolean isTemporalJoinResult(RelNode relNode) {
    if (relNode instanceof LogicalCorrelate correlate) {
      return containsSnapshot(correlate.getRight());
    }

    if (relNode instanceof SingleRel singleRel) {
      return isTemporalJoinResult(singleRel.getInput());
    }

    return false;
  }

  private boolean containsSnapshot(RelNode relNode) {
    if (relNode instanceof LogicalSnapshot) {
      return true;
    }

    return relNode.getInputs().stream().anyMatch(this::containsSnapshot);
  }

  private PrimaryKeyMap intersectPrimaryKeys(List<RelNodeAnalysis> inputs) {
    var firstPk = inputs.get(0).primaryKey;
    if (firstPk.isUndefined() || firstPk.getLength() == 0) {
      return PrimaryKeyMap.UNDEFINED;
    }

    var pkLength = firstPk.getLength();
    if (inputs.stream().allMatch(in -> in.primaryKey.getLength() == pkLength)) {
      var pkBuilder = PrimaryKeyMap.build();
      // Compute the intersection of all column sets
      for (var i = 0; i < pkLength; i++) {
        var colSet = firstPk.get(i);
        for (var j = 1; j < inputs.size(); j++) {
          var otherColSet = inputs.get(j).primaryKey.get(i);
          colSet = colSet.intersect(otherColSet);

          if (colSet.isEmpty()) {
            return PrimaryKeyMap.UNDEFINED;
          }
        }
        pkBuilder.add(colSet);
      }
      return pkBuilder.build();
    }
    return PrimaryKeyMap.UNDEFINED;
  }

  public RelNode visitSetOperation(RelNode setOperation, boolean preservesStream) {
    var inputs = getInputAnalyses(setOperation);
    var resultType = TableType.STATE;
    if (inputs.stream().allMatch(in -> in.type == TableType.STATIC)) {
      resultType = TableType.STATIC;
    } else if (inputs.stream().anyMatch(in -> in.type == TableType.RELATION)) {
      resultType = TableType.RELATION;
    } else if (preservesStream && inputs.stream().allMatch(in -> in.type == STREAM)) {
      resultType = STREAM;
    }
    // Check if we have an intersection of primary keys
    var pk = intersectPrimaryKeys(inputs);

    var nowFilter = inputs.stream().anyMatch(in -> in.hasNowFilter);
    // Check if all stream roots are identical
    var streamRoot = inputs.get(0).streamRoot;
    for (var i = 1; i < inputs.size(); i++) {
      if (!identicalStreamRoots(streamRoot, inputs.get(i).streamRoot)) {
        streamRoot = Optional.empty();
      }
    }
    return setProcessResult(
        new RelNodeAnalysis(
            updateRelnode(
                setOperation,
                inputs.stream().map(RelNodeAnalysis::getRelNode).collect(Collectors.toList())),
            resultType,
            pk,
            streamRoot,
            nowFilter));
  }

  @Override
  public RelNode visit(LogicalUnion logicalUnion) {
    return visitSetOperation(logicalUnion, logicalUnion.all);
  }

  @Override
  public RelNode visit(LogicalIntersect logicalIntersect) {
    return visitSetOperation(logicalIntersect, false);
  }

  @Override
  public RelNode visit(LogicalMinus logicalMinus) {
    return visitSetOperation(logicalMinus, false);
  }

  @Override
  public RelNode visit(LogicalAggregate aggregate) {
    var input = getInputAnalysis(aggregate);
    capabilityAnalysis.analyzeAggregates(aggregate.getAggCallList());
    final var groupByIdx = aggregate.getGroupSet().asList();
    preservesBaseTable = false;

    /*
      Produces the pk and select mappings by taking into consideration that the group-by indexes of
      an aggregation are implicitly sorted because they get converted to a bitset in the RelBuilder.
    */
    List<Integer> finalGroupByIdx = groupByIdx.stream().sorted().collect(Collectors.toList());
    Preconditions.checkArgument(
        groupByIdx.stream().map(finalGroupByIdx::indexOf).allMatch(idx -> idx >= 0),
        "Invalid groupByIdx [%s] to [%s]",
        groupByIdx,
        finalGroupByIdx);
    var pk =
        PrimaryKeyMap.of(
            groupByIdx.stream().map(finalGroupByIdx::indexOf).collect(Collectors.toList()));

    Optional<TableAnalysis> streamRoot = Optional.empty();
    if (input.type == STREAM && input.streamRoot.isPresent()) {
      var rootTable = input.streamRoot.get();
      var numRootPks = rootTable.getPrimaryKey().getLength();
      // Check that all root primary keys are part of the groupBy
      if (IntStream.range(0, numRootPks)
          .allMatch(i -> rootTable.getPrimaryKey().get(i).containsAny(groupByIdx))) {
        streamRoot = Optional.of(rootTable);
        // TODO: check if this is doing a time-window aggregation, otherwise suggest one with 1ms
        // window
        // See SQRLLogicalPlanRewriter#handleNestedAggregationInStream for inspiration
      }
    }

    List<String> groupByFieldNames =
        groupByIdx.stream()
            .map(input::getFieldName)
            .map(String::toLowerCase)
            .collect(Collectors.toList());
    var resultType = TableType.STATE;
    // make stream if aggregation is on TVF with window start, end
    if (input.type == STREAM
        && groupByFieldNames.contains("window_start")
        && groupByFieldNames.contains("window_end")) {
      resultType = STREAM;
    }
    return setProcessResult(
        new RelNodeAnalysis(
            updateRelnode(aggregate, List.of(input.relNode)), resultType, pk, streamRoot, false));
  }

  @Override
  public RelNode visit(LogicalMatch logicalMatch) {
    // Check if this is an event time
    var input = getInputAnalysis(logicalMatch);
    if (input.type.isStream()) {
      var firstOrder = logicalMatch.getOrderKeys().getFieldCollations().stream().findFirst();
      if (firstOrder.isPresent()
          && CalciteUtil.isTimeIndicator(
              input.getField(firstOrder.get().getFieldIndex()).getType())) {
        return setProcessResult(
            RelNodeAnalysis.builder().type(STREAM).relNode(logicalMatch).build());
      } else {
        errors.notice(
            "For efficient pattern matching, add `ORDER BY %s`",
            CalciteUtil.findBestRowTimeIndex(input.relNode.getRowType())
                .map(input::getFieldName)
                .orElse("[propagate timestamp column]"));
      }
    } else {
      errors.notice("For efficient pattern matching, make sure the input data is a stream");
    }
    preservesBaseTable = false;
    return setProcessResult(
        RelNodeAnalysis.builder()
            .type(STATE)
            .relNode(updateRelnode(logicalMatch, List.of(input.relNode)))
            .build());
  }

  @Override
  public RelNode visit(LogicalSort logicalSort) {
    // TODO: add cost hint
    return visit((RelNode) logicalSort);
  }

  @Override
  public RelNode visit(LogicalExchange logicalExchange) {
    log.warn("LogicExchange not expected during initial processing");
    return visit((RelNode) logicalExchange);
  }
}
