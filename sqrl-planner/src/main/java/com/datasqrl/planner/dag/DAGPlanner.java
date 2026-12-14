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
package com.datasqrl.planner.dag;

import com.datasqrl.canonicalizer.NamePath;
import com.datasqrl.config.EngineType;
import com.datasqrl.datatype.DataTypeMapping;
import com.datasqrl.datatype.DataTypeMapping.Direction;
import com.datasqrl.engine.EngineFeature;
import com.datasqrl.engine.PhysicalPlan;
import com.datasqrl.engine.PhysicalPlan.PhysicalStagePlan;
import com.datasqrl.engine.database.DatabaseEngine;
import com.datasqrl.engine.database.EngineCreateTable;
import com.datasqrl.engine.export.ExportEngine;
import com.datasqrl.engine.pipeline.ExecutionPipeline;
import com.datasqrl.engine.pipeline.ExecutionStage;
import com.datasqrl.error.ErrorCollector;
import com.datasqrl.flinkrunner.stdlib.commons.hash_key;
import com.datasqrl.plan.global.StageAnalysis;
import com.datasqrl.plan.util.PrimaryKeyMap;
import com.datasqrl.planner.Sqrl2FlinkSQLTranslator;
import com.datasqrl.planner.analyzer.TableAnalysis;
import com.datasqrl.planner.dag.nodes.ExportNode;
import com.datasqrl.planner.dag.nodes.PipelineNode;
import com.datasqrl.planner.dag.nodes.PlannedNode;
import com.datasqrl.planner.dag.nodes.TableFunctionNode;
import com.datasqrl.planner.dag.nodes.TableNode;
import com.datasqrl.planner.dag.plan.MaterializationStagePlan;
import com.datasqrl.planner.dag.plan.MaterializationStagePlan.Query;
import com.datasqrl.planner.dag.plan.MutationTable;
import com.datasqrl.planner.dag.plan.ServerStagePlan;
import com.datasqrl.planner.hint.PartitionKeyHint;
import com.datasqrl.planner.parser.AccessModifier;
import com.datasqrl.planner.tables.AccessVisibility;
import com.datasqrl.planner.tables.FlinkTableBuilder;
import com.datasqrl.planner.tables.SqrlTableFunction;
import com.datasqrl.util.CalciteUtil;
import com.datasqrl.util.FlinkCompileException;
import com.google.common.base.Preconditions;
import com.google.common.collect.Iterables;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import lombok.AllArgsConstructor;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelShuttleImpl;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableFunctionScan;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.hint.RelHint;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalTableFunctionScan;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.sql.validate.SqlUserDefinedTableFunction;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.Pair;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.functions.FunctionDefinition;
import org.apache.flink.table.planner.calcite.FlinkRelBuilder;
import org.apache.flink.table.planner.hint.FlinkHints;
import org.apache.flink.table.planner.plan.schema.FlinkPreparingTableBase;
import org.apache.flink.table.planner.plan.schema.TableSourceTable;
import org.apache.flink.table.planner.plan.schema.TimeIndicatorRelDataType;
import org.springframework.context.annotation.Lazy;
import org.springframework.stereotype.Component;

/** Optimizes the DAG and produces the physical plan after DAG cutting */
@Component
@Lazy
@AllArgsConstructor
public class DAGPlanner {

  public static final String UNIQUE_TABLE_APPENDIX = "_"; // TODO: add $ to ensure uniqueness?
  public static final String HASHED_PK_NAME = "__pk_hash";

  private static final FunctionDefinition HASH_KEY = new hash_key();

  private final ExecutionPipeline pipeline;
  private final ErrorCollector errors;

  /**
   * Eliminates unreachable nodes from the DAG and determines all viable execution stages for each
   * node in the DAG. It then picks the most cost-efficient stage assignment using a greedy
   * heuristic.
   *
   * @param dag
   * @return
   */
  public PipelineDAG optimize(PipelineDAG dag) {
    dag = dag.trimToSinks();
    for (PipelineNode node : dag) {
      if (!node.hasViableStage()) {
        errors.fatal(
            "Could not find execution stage for [%s]. Stage analysis below.\n%s",
            node.getName(), node.toString());
      }
    }
    try {
      dag.eliminateInviableStages(pipeline);
    } catch (PipelineDAG.NoPlanException ex) {
      // Print error message that is easy to read
      errors.fatal(
          "Could not find execution stage for [%s]. Full DAG below.\n%s",
          ex.getNode().getName(), dag);
    }
    dag.forEach(node -> Preconditions.checkArgument(node.hasViableStage()));

    // Pick most cost-effective stage for each node and assign
    for (PipelineNode node : dag) {
      if (node.setCheapestStage()) {
        // If we eliminated stages, we make sure to eliminate all inviable stages
        dag.eliminateInviableStages(pipeline);
      }
      // Assign stage to table
      if (node instanceof TableNode) {
        var stage = node.getChosenStage();
        Preconditions.checkNotNull(stage);
        // table.assignStage(stage); //this stage on the config below
      }
    }
    dag.allNodesByClass(PipelineNode.class)
        .forEach(
            node ->
                errors.checkFatal(
                    node.getStageAnalysis().values().stream()
                            .filter(StageAnalysis::isSupported)
                            .count()
                        == 1,
                    "Node has more than one supported stage - something"
                        + "went wrong during DAG optimization: %s",
                    node));

    return dag;
  }

  /**
   * Produces the physical plans for all stages in the DAG. During the optimization stage, we
   * assigned stages to each node in the dag. This effectively "cuts" the DAG by stage and this
   * method produces the physical plan for each stage so that the data flows from one stage to the
   * next across those "cuts".
   *
   * @param dag
   * @param sqrlEnv
   * @return
   */
  public PhysicalPlan assemble(PipelineDAG dag, Sqrl2FlinkSQLTranslator sqrlEnv) {
    var streamStage = pipeline.getStageByType(EngineType.PROCESS).orElseThrow();
    var serverEngine = pipeline.getServerEngine();
    var serverPlan = ServerStagePlan.builder();
    var dataStoreStages =
        pipeline.stages().stream().filter(stage -> stage.engine().getType().isDataStore()).toList();

    var engineUtils = new MaterializationStagePlan.Utils(sqrlEnv.getRexUtil());
    var exportPlans =
        pipeline.stages().stream()
            .filter(stage -> stage.engine().getType().supportsExport())
            .collect(
                Collectors.toMap(
                    Function.identity(),
                    s -> MaterializationStagePlan.builder().utils(engineUtils).stage(s)));

    var planBuilder = PhysicalPlan.builder();

    // Collect all mutations from the DAG and add them to 1) physical plan, 2) stage plan and 3)
    // server plan if accessible
    var mutationTables =
        dag.allNodesByClass(PipelineNode.class)
            .flatMap(p -> p.getMutationTable().stream())
            .distinct()
            .collect(Collectors.toMap(MutationTable::getName, Function.identity()));
    planBuilder.mutationTables(mutationTables);
    mutationTables.entrySet().stream()
        .sorted(Map.Entry.comparingByKey())
        .forEach(
            entry -> {
              var mut = entry.getValue();
              var mutationPlanBld = exportPlans.get(mut.getStage());
              mutationPlanBld.mutation(mut.getCreateTable());
              if (mut.isGenerateAccess()) {
                serverPlan.mutation(mut);
              }
            });

    var streamTableMapping = new HashMap<InputTableKey, ObjectIdentifier>();
    var sourceHints = collectSourceHints(dag, streamStage);
    final var exportTableCounter = new AtomicInteger(0);
    Function<String, String> uniqueNameFct =
        name -> name + UNIQUE_TABLE_APPENDIX + exportTableCounter.incrementAndGet();
    var includedTables = new ArrayList<IncludedTable>();
    // The sources that queries read in place, by the name that the queries scan them under
    var inPlaceSources = new HashMap<String, ObjectIdentifier>();
    // The tables that Flink writes into another engine, for the error of a project without Flink
    var writtenTables = new ArrayList<String>();
    // move assembler logic here
    // ##1st: find all the cuts between flink and materialization (db+log) stages or sinks
    // generate a sink for each in the respective engine and insert into
    dag.allNodesByClassAndStage(TableNode.class, streamStage)
        .forEach(
            node -> {
              var downstreamStages = new HashSet<ExecutionStage>();
              // Sort downstream nodes for reproducible materialization names.
              for (var downstream : dag.getOutputs(node).stream().sorted().toList()) {
                if (!(downstream instanceof ExportNode)
                    && downstream.getChosenStage().equals(streamStage)) {
                  continue;
                }
                List<RelHint> readHints = List.of();
                // Create sink
                ExecutionStage exportStage;
                ObjectIdentifier targetTable;
                String originalTableName;
                if (downstream instanceof ExportNode exportNode) {
                  originalTableName = exportNode.getSinkPath().getLast().getDisplay();
                  if (exportNode.getSinkTo().isPresent()) {
                    exportStage = exportNode.getSinkTo().get();
                  } else {
                    // Special case, we sink directly to table
                    targetTable = exportNode.getCreatedSinkTable().get();
                    exportNode
                        .getOriginalInsert()
                        .ifPresentOrElse(
                            insert -> sqrlEnv.addRawInsert(insert, exportNode.getBatchIndex()),
                            () ->
                                sqrlEnv.addDirectInsert(
                                    sqrlEnv
                                        .getTableScan(node.getIdentifier().objectIdentifier())
                                        .build(),
                                    targetTable,
                                    exportNode.getBatchIndex()));
                    continue;
                  }
                } else { // We are sinking into another engine
                  exportStage = downstream.getChosenStage();
                  originalTableName = node.getTableAnalysis().getName();
                  var key =
                      new InputTableKey(exportStage, node.getTableAnalysis().getObjectIdentifier());
                  if (!node.isSource() && sourceHints.containsKey(key)) {
                    // The physical source materializes this table; its logical source view shares
                    // that materialization.
                    continue;
                  }
                  if (!downstreamStages.add(exportStage)) {
                    // A node can feed a stage through multiple DAG edges, but needs only one
                    // materialization there.
                    continue;
                  }
                  readHints = sourceHints.getOrDefault(key, List.of());
                  var inPlace =
                      readHints.isEmpty()
                          ? readSourceInPlace(node, exportStage, inPlaceSources, sqrlEnv)
                          : Optional.<EngineCreateTable>empty();
                  if (inPlace.isPresent()) {
                    // The queries of the stage read the source itself, so Flink copies nothing
                    exportPlans.get(exportStage).source(inPlace.get());
                    streamTableMapping.put(key, key.tableId());
                    continue;
                  }
                }
                assert exportStage != null;
                Preconditions.checkArgument(
                    exportStage.engine().getType().supportsExport(),
                    "Execution stage [%s] does not support exporting [%s]",
                    exportStage,
                    node);
                var exportEngine = (ExportEngine) exportStage.engine();
                TableAnalysis originalNodeTable = node.getTableAnalysis(),
                    sinkNodeTable = originalNodeTable;
                var hasStreamConsumer =
                    dag.getOutputs(node).stream()
                        .anyMatch(
                            output ->
                                output != downstream
                                    && (output instanceof ExportNode
                                        || output.getChosenStage().equals(streamStage)));
                // A most-recent-distinct node with no other stream consumers can be replaced by
                // materializing its input on the primary key in the datastore.
                var materializeOnKey =
                    exportEngine.supports(EngineFeature.MATERIALIZE_ON_KEY)
                        && node.getTableAnalysis().isMostRecentDistinct()
                        && !hasStreamConsumer;
                if (materializeOnKey) {
                  errors.checkFatal(
                      node.getTableAnalysis().getPrimaryKey().isDefined(),
                      "Expected primary key: %s",
                      node);
                  sinkNodeTable =
                      ((TableNode) Iterables.getOnlyElement(dag.getInputs(node)))
                          .getTableAnalysis();
                }
                var relBuilder =
                    sqrlEnv.getTableScan(sinkNodeTable.getObjectIdentifier(), readHints);
                var tblBuilder = new FlinkTableBuilder();
                tblBuilder.setName(uniqueNameFct.apply(originalTableName));
                // #1st: determine primary key and partition key (if present)
                var pk = determinePrimaryKey(originalNodeTable, relBuilder, sqrlEnv, exportStage);
                if (pk.isDefined()) {
                  var fields = relBuilder.peek().getRowType().getFieldList();
                  var pkColNames =
                      pk.asSimpleList().stream()
                          .map(fields::get)
                          .map(RelDataTypeField::getName)
                          .collect(Collectors.toList());
                  tblBuilder.setPrimaryKey(pkColNames);
                }
                if (exportEngine.supports(EngineFeature.PARTITIONING)) {
                  originalNodeTable
                      .getHints()
                      .getHint(PartitionKeyHint.class)
                      .ifPresent(
                          partitionKeyHint -> {
                            var partitionKey = partitionKeyHint.getColumnNames();
                            tblBuilder.setPartition(partitionKey);
                          });
                }

                // #2nd: apply type casting
                mapTypes(
                    relBuilder,
                    sqrlEnv,
                    originalNodeTable.hasRowType()
                        ? originalNodeTable.getRowTime().orElse(-1)
                        : CalciteUtil.findBestRowTimeIndex(relBuilder.peek().getRowType())
                            .orElse(-1),
                    exportEngine.getTypeMapping(),
                    Direction.TO_DATABASE);

                // #3rd: create table
                var datatype = relBuilder.peek().getRowType();
                tblBuilder.setColumns(datatype);
                // A standalone include that subscribes to the table writes it into the tables that
                // the deployments share, so this project only reads it there
                var includedBy =
                    downstream instanceof ExportNode
                        ? Optional.<String>empty()
                        : node.getSubscribingInclude()
                            .filter(
                                include ->
                                    exportStage.supportsFeature(
                                        EngineFeature.SHARED_WITH_STANDALONE_INCLUDES));

                EngineCreateTable createdTable;
                if (includedBy.isPresent()) {
                  createdTable =
                      exportEngine.createIncludedTable(
                          exportStage,
                          originalTableName,
                          tblBuilder,
                          datatype,
                          originalNodeTable,
                          includedBy.get());
                } else if (materializeOnKey) {
                  createdTable =
                      exportEngine.createMostRecentDistinctTable(
                          exportStage, originalTableName, tblBuilder, datatype, originalNodeTable);
                } else if (downstream instanceof ExportNode) {
                  createdTable =
                      exportEngine.createTableForExportStatement(
                          exportStage, originalTableName, tblBuilder, datatype, originalNodeTable);
                } else {
                  createdTable =
                      exportEngine.createTable(
                          exportStage, originalTableName, tblBuilder, datatype, originalNodeTable);
                }

                exportPlans.get(exportStage).table(createdTable);

                if (includedBy.isPresent()) {
                  // Only the queries of this project read the table, so it is not in the Flink plan
                  targetTable = sqrlEnv.createTableOutsidePlan(tblBuilder);
                  includedTables.add(new IncludedTable(originalTableName, includedBy.get()));
                } else {
                  writtenTables.add(
                      "'%s' in '%s'".formatted(originalTableName, exportStage.name()));
                  targetTable = sqrlEnv.createSinkTable(tblBuilder);
                  // Finally: add insert statement to sink into table
                  sqrlEnv.addInsert(
                      relBuilder.build(), targetTable, exportEngine.isUpsertSink(tblBuilder));
                }

                streamTableMapping.put(
                    new InputTableKey(exportStage, originalNodeTable.getObjectIdentifier()),
                    targetTable);
              }
            });

    errors.checkFatal(
        includedTables.isEmpty() || sqrlEnv.hasInserts(),
        "The Flink job of this project would write no table, since the deployments of standalone"
            + " includes write the tables that it subscribes to: %s. A project needs at least one"
            + " table that its own Flink job writes. Add one, or subscribe through the APIs of the"
            + " included projects' deployments instead.",
        includedTables.stream().map(IncludedTable::toString).collect(Collectors.joining(", ")));

    errors.checkFatal(
        streamStage.isDeployed() || !sqrlEnv.hasInserts(),
        "The project enables no stream engine, but one has to write the tables that the queries"
            + " cannot read where they are stored: %s. Add '%s' to 'enabled-engines'.",
        String.join(", ", writtenTables),
        streamStage.name());

    // When the queries read all their tables in place, Flink writes no table, so there is no
    // Flink job to deploy and the plan has none. A script without any sink is still an error,
    // which compiling the Flink plan reports
    if (sqrlEnv.hasInserts() || (inPlaceSources.isEmpty() && streamStage.isDeployed())) {
      try {
        planBuilder.stagePlan(new PhysicalStagePlan(streamStage, sqrlEnv.compileFlinkPlan()));

      } catch (FlinkCompileException e) {
        e.setDag(dag.toString());
        throw e;
      }
    }

    // 2nd: for each materialization stage, find all cuts to server or sinks generate queries for
    // those
    // This map keeps track of tables that are accessed by the server and hence mapped to
    // SqrlTableFunction
    Map<ObjectIdentifier, SqrlTableFunction> databaseTableMapping = new HashMap<>();
    for (ExecutionStage dataStoreStage : dataStoreStages) {
      var dbEngine = (DatabaseEngine) dataStoreStage.engine();
      var dbPlan = exportPlans.get(dataStoreStage);
      dag.allNodesByClassAndStage(PlannedNode.class, dataStoreStage)
          .forEach(
              node -> {
                SqrlTableFunction function = null;
                if (node instanceof TableFunctionNode functionNode) {
                  function = functionNode.getFunction();
                } else {
                  /*We also have to plan all TableNodes that have a downstream server consumer and convert
                   those to tablefunctions of the same name as the table, so they can be executed in the server
                  */
                  var tableNode = (TableNode) node;
                  var isQueriedByServer =
                      dag.getOutputs(tableNode).stream()
                          .anyMatch(
                              output -> output.getChosenStage().getType() == EngineType.SERVER);
                  if (isQueriedByServer) {
                    var tableid = tableNode.getIdentifier().objectIdentifier();
                    function =
                        SqrlTableFunction.builder()
                            .functionAnalysis(tableNode.getAnalysis())
                            .fullPath(NamePath.of(tableid.getObjectName()))
                            .visibility(
                                new AccessVisibility(AccessModifier.NONE, false, true, true))
                            .build();
                    databaseTableMapping.put(tableid, function);
                  }
                }
                if (function != null) {
                  var originalRelnode = function.getFunctionAnalysis().getRelNode();
                  RelNode plannedRelNode;
                  if (function.isPassthrough()) {
                    plannedRelNode = originalRelnode;
                  } else {
                    plannedRelNode =
                        originalRelnode.accept(
                            new QueryExpansionRelShuttle(
                                id -> streamTableMapping.get(new InputTableKey(dataStoreStage, id)),
                                sqrlEnv,
                                dbEngine.getTypeMapping(),
                                true));
                  }
                  dbPlan.query(
                      new Query(
                          function, plannedRelNode, function.getFunctionAnalysis().getErrors()));
                  if (function.getVisibility().isQueryable()) {
                    serverPlan.function(function);
                  }
                }
              });
      var dbPhysicalPlan = dbEngine.plan(dbPlan.build());
      planBuilder.stagePlan(new PhysicalStagePlan(dataStoreStage, dbPhysicalPlan));
    }

    // 3rd: build table functions for server stage
    if (serverEngine.isPresent()) {
      Preconditions.checkArgument(
          dag.allNodesByClass(PipelineNode.class)
              .noneMatch(stage -> stage.getChosenStage().getType() == EngineType.SERVER),
          "We do not yet support server side query execution");
      /*For now, we do not support execution on the server, hence we just pass the functions through
      since they must all be planned already. In the future, we could have SqrlTableFunctions that require
      server-side execution. Those may directly follow the stream stage, so we have to create a SqrlTableFunction as indicated by the comment above.
      Need to update SqlScriptPlanner availableStages for server to be included.
       */
      serverPlan.serverEngine(serverEngine.get());
      serverPlan.execFnFactory(sqrlEnv.getExecFnFactory());
      var serverPhysicalPlan = serverEngine.get().plan(serverPlan.build());
      planBuilder.stagePlan(
          new PhysicalStagePlan(
              pipeline.getStagesByType(EngineType.SERVER).stream().findFirst().get(),
              serverPhysicalPlan));
    }

    return planBuilder.build();
  }

  /**
   * Determines the primary key for a table that is written to a data system. The primary key is
   * important because it determines when two records are considered identical.
   *
   * <p>Some data systems, like databases, require a primary key for data to be accessed and
   * managed.
   *
   * @param table
   * @param relBuilder
   * @param sqrlEnv
   * @param stage
   * @return
   */
  private PrimaryKeyMap determinePrimaryKey(
      TableAnalysis table,
      FlinkRelBuilder relBuilder,
      Sqrl2FlinkSQLTranslator sqrlEnv,
      ExecutionStage stage) {
    var rowType = relBuilder.peek().getRowType();
    var pk = table.getPrimaryKey().makeSimple(rowType);
    var numCols = rowType.getFieldCount();
    List<Integer> addHashColumn = null;
    if (pk.isDefined() && pk.getLength() == 0) {
      // need to add a constant at the end so we have an actual pk column which is required by most
      // databases
      addHashColumn = List.of();
    } else if (pk.isUndefined()) {
      // Databases requires a primary key, see if we can create one
      if (stage.supportsFeature(EngineFeature.REQUIRES_PK_FOR_EXPORT)) {
        table
            .getErrors()
            .checkFatal(
                table.getType().isStream(),
                "Could not determine primary key for table [%s]. Please add a primary key with the /*+primary_key(...) */ hint.",
                table.getIdentifier().toString());
        // For stream tables, we hash all columns as primary key if none is explicitly defined or
        // inferred
        addHashColumn = IntStream.range(0, numCols).boxed().collect(Collectors.toList());
      } else {
        return pk; // We don't have and don't need a pk
      }
    } else {
      var hasNullPk =
          pk.asSimpleList().stream()
              .map(rowType.getFieldList()::get)
              .map(RelDataTypeField::getType)
              .anyMatch(RelDataType::isNullable);
      // we hash all the pk columns if it is required that they are not null
      if (hasNullPk && stage.supportsFeature(EngineFeature.REQUIRES_NOT_NULL_PRIMARY_KEY)) {
        addHashColumn = pk.asSimpleList();
      }
    }
    if (addHashColumn != null) {
      // add hash column
      if (!addHashColumn.isEmpty()) {
        CalciteUtil.addColumn(
            relBuilder,
            relBuilder
                .getRexBuilder()
                .makeCall(
                    sqrlEnv.lookupUserDefinedFunction(HASH_KEY),
                    CalciteUtil.getSelectRex(relBuilder, addHashColumn)),
            HASHED_PK_NAME);
      } else {
        // add constant as pk
        CalciteUtil.addColumn(relBuilder, relBuilder.literal(1), HASHED_PK_NAME);
      }

      var partitionKey = List.<Integer>of();
      if (stage.supportsFeature(EngineFeature.PARTITIONING)) {
        partitionKey =
            table
                .getHints()
                .getHint(PartitionKeyHint.class)
                .map(PartitionKeyHint::getColumnIndexes)
                .orElse(List.of());
      }

      if (partitionKey.isEmpty()) {
        return PrimaryKeyMap.of(List.of(numCols));
      }

      var primaryKey = new ArrayList<>(partitionKey);
      primaryKey.add(numCols);

      return PrimaryKeyMap.of(primaryKey);

    } else {
      return pk;
    }
  }

  /**
   * Maps the field types based on the provided data mapper so they can be written to the engine
   * sink.
   *
   * <p>TODO: Need to cast all but the first rowtime to avoid Flink exception
   *
   * @param relBuilder
   * @param sqrlEnv
   * @param timestampIndex Index of the rowtime or -1 if none
   * @param typeMapper
   * @param mapDirection
   */
  private void mapTypes(
      RelBuilder relBuilder,
      Sqrl2FlinkSQLTranslator sqrlEnv,
      int timestampIndex,
      DataTypeMapping typeMapper,
      DataTypeMapping.Direction mapDirection) {
    var sourceType = relBuilder.peek().getRowType();
    var hasChanged = false;
    var sourceFields = sourceType.getFieldList();
    List<RexNode> fields = new ArrayList<>();
    List<String> fieldNames = new ArrayList<>();
    Preconditions.checkArgument(sourceType.getFieldCount() == sourceFields.size());
    for (var i = 0; i < sourceFields.size(); i++) {
      var field = sourceFields.get(i);
      if (mapDirection == Direction.FROM_DATABASE
          && field.getName().equalsIgnoreCase(HASHED_PK_NAME)) {
        // We ignore the appendex pk_hash field in order to preserve the original table schema
        hasChanged = true;
        continue;
      }
      fieldNames.add(field.getName());
      Optional<FunctionDefinition> castFct =
          typeMapper
              .getMapper(field.getType())
              .flatMap(mapper -> mapper.getEngineMapping(mapDirection));
      if (castFct.isPresent()) {
        // We need to cast the datatype
        var castFunction = castFct.get();
        hasChanged = true;
        fields.add(
            relBuilder
                .getRexBuilder()
                .makeCall(
                    sqrlEnv.lookupUserDefinedFunction(castFunction),
                    List.of(relBuilder.field(field.getIndex()))));
      } else if (mapDirection == Direction.TO_DATABASE
          && CalciteUtil.isTimeIndicator(field.getType())
          && i != timestampIndex) {
        // We need to cast all other rowtime fields to their underlying type or Flink will complain
        var rowtimeType = (TimeIndicatorRelDataType) field.getType();
        var timestampType = rowtimeType.originalType();
        hasChanged = true;
        fields.add(
            relBuilder.getRexBuilder().makeCast(timestampType, relBuilder.field(field.getIndex())));
      } else {
        // Just select the field
        fields.add(relBuilder.field(i));
      }
    }

    if (hasChanged) {
      relBuilder.project(fields, fieldNames);
    }
  }

  public record InputTableKey(ExecutionStage stage, ObjectIdentifier tableId) {}

  /** A table that the deployment of a standalone include writes, so this project only reads it. */
  private record IncludedTable(String name, String standaloneInclude) {
    @Override
    public String toString() {
      return "'%s' of '%s'".formatted(name, standaloneInclude);
    }
  }

  /**
   * Returns the table that the queries of a data store stage read a source table from, if they can
   * read the source where it is stored. Flink then does not copy the source into another table of
   * the stage, and the queries see the source as it is when they run.
   *
   * <p>That holds for a node that only scans a source table, i.e. the source or the view that
   * covers it, when
   *
   * <ul>
   *   <li>the engine of the stage reads the table in place, see {@link
   *       ExportEngine#readSourceTable}, e.g. an Iceberg table for the Iceberg engine,
   *   <li>all columns of the table are physical: a computed or metadata column only exists in
   *       Flink, and
   *   <li>the source has no {@code partition_key} hint, which asks for a copy that is laid out
   *       differently.
   * </ul>
   *
   * @param inPlaceSources the sources that are read in place so far, by the name that queries scan
   *     them under, which has to be unique
   */
  private Optional<EngineCreateTable> readSourceInPlace(
      TableNode node,
      ExecutionStage stage,
      Map<String, ObjectIdentifier> inPlaceSources,
      Sqrl2FlinkSQLTranslator sqrlEnv) {
    var sourceId = node.getTableAnalysis().getObjectIdentifier();
    // The view that covers a source table has the identifier of the table
    var source = sqrlEnv.getTableLookup().lookupSourceTable(sourceId);
    if (source == null || !(stage.engine() instanceof ExportEngine exportEngine)) {
      return Optional.empty();
    }
    // The view has the hints and statistics of the source
    var scanned = Optional.ofNullable(sqrlEnv.getTableLookup().lookupView(sourceId)).orElse(source);
    var columns = source.getSourceSinkTable().orElseThrow().schema().getColumns();
    if (scanned.getHints().getHint(PartitionKeyHint.class).isPresent()
        || !columns.stream().allMatch(Column::isPhysical)) {
      return Optional.empty();
    }
    var datatype = sqrlEnv.getTableScan(sourceId).peek().getRowType();
    var sourceTable = exportEngine.readSourceTable(stage, source, scanned, datatype);
    if (sourceTable.isEmpty()) {
      return Optional.empty();
    }
    var sameName = inPlaceSources.putIfAbsent(sourceId.getObjectName(), sourceId);
    if (sameName != null && !sameName.equals(sourceId)) {
      // Queries scan a table by its name without the database, so only one of them is read in
      // place and the other is copied
      return Optional.empty();
    }
    return sourceTable;
  }

  private Map<InputTableKey, List<RelHint>> collectSourceHints(
      PipelineDAG dag, ExecutionStage streamStage) {
    var hintsByTable = new HashMap<InputTableKey, List<RelHint>>();
    for (var source : dag.allNodesByClassAndStage(TableNode.class, streamStage).toList()) {
      if (!source.isSource()) {
        continue;
      }
      for (var downstream : dag.getOutputs(source)) {
        if (downstream instanceof ExportNode) {
          continue;
        }
        var stage = downstream.getChosenStage();
        if (stage.equals(streamStage)) {
          continue;
        }
        var key = new InputTableKey(stage, source.getTableAnalysis().getObjectIdentifier());
        var hints = sourceReadHints(source, downstream);
        var existing = hintsByTable.putIfAbsent(key, hints);
        errors.checkFatal(
            existing == null || existing.equals(hints),
            "Conflicting Flink source hints for [%s] in stage [%s]: one materialized table cannot use different source reads",
            key.tableId(),
            stage.name());
      }
    }
    return hintsByTable;
  }

  /** Finds the source hints that must survive the cut to a downstream materialization stage. */
  private List<RelHint> sourceReadHints(TableNode source, PipelineNode downstream) {
    if (!source.isSource() || !(downstream instanceof PlannedNode plannedNode)) {
      return List.of();
    }
    var relNode = plannedNode.getAnalysis().getRelNode();
    if (relNode == null) {
      return List.of();
    }

    var tableId = source.getTableAnalysis().getObjectIdentifier();
    var reads = new ArrayList<TableScan>();
    relNode.accept(
        new RelShuttleImpl() {
          @Override
          public RelNode visit(TableScan scan) {
            if (scan.getTable() instanceof TableSourceTable sourceTable
                && sourceTable.contextResolvedTable().getIdentifier().equals(tableId)) {
              reads.add(scan);
            }
            return scan;
          }
        });
    var hints = reads.isEmpty() ? List.<RelHint>of() : sourceReadHints(reads.get(0));
    errors.checkFatal(
        reads.stream().allMatch(scan -> sourceReadHints(scan).equals(hints)),
        "Conflicting Flink source hints for [%s] in [%s]: one materialized table cannot use different source reads",
        source.getIdentifier(),
        downstream.getId());
    return hints;
  }

  private static List<RelHint> sourceReadHints(TableScan scan) {
    return scan.getHints().stream().filter(hint -> !FlinkHints.isAliasHint(hint.hintName)).toList();
  }

  /** Expands the views in a query that are executed in the same execution stage. */
  @AllArgsConstructor
  private class QueryExpansionRelShuttle extends RelShuttleImpl {

    Function<ObjectIdentifier, ObjectIdentifier> inputTableMapping;
    Sqrl2FlinkSQLTranslator sqrlEnv;
    DataTypeMapping typeMapping;
    boolean addSort;

    @Override
    public RelNode visit(TableScan scan) {
      var table = scan.getTable();
      ObjectIdentifier tablePath;
      if (table instanceof TableSourceTable sourceTable) {
        tablePath = sourceTable.contextResolvedTable().getIdentifier();
      } else if (table instanceof FlinkPreparingTableBase preparingTable) {
        var names = preparingTable.getNames();
        tablePath = ObjectIdentifier.of(names.get(0), names.get(1), names.get(2));
      } else {
        throw new UnsupportedOperationException("Unexpected table: " + table.getClass());
      }
      var tableAnalysis = sqrlEnv.getTableLookup().lookupView(tablePath);
      errors.checkFatal(tableAnalysis != null, "Could not find table: %s", tablePath);

      var inputTableId = inputTableMapping.apply(tablePath);
      RelNode result;
      if (tablePath.equals(inputTableId)) {
        // A source that the stage reads in place, see #readSourceInPlace: the engine reads the
        // columns that the source declares, so there is no type or key column to map back
        result = sqrlEnv.getTableScan(inputTableId).build();
      } else if (inputTableId != null) {
        var relBuilder = sqrlEnv.getTableScan(inputTableId);
        mapTypes(relBuilder, sqrlEnv, -1, typeMapping, Direction.FROM_DATABASE);
        result = relBuilder.build();
      } else {
        result = tableAnalysis.getCollapsedRelnode().accept(this);
      }
      if (addSort && tableAnalysis.getTopLevelSort().isPresent()) {
        Sort sort = tableAnalysis.getTopLevelSort().get();
        result = sort.copy(sort.getTraitSet(), List.of(result));
      }
      return result;
    }

    @Override
    public RelNode visit(TableFunctionScan scan) {
      var call = (RexCall) scan.getCall();
      if (call.getOperator() instanceof SqlUserDefinedTableFunction) {
        var tableFunction = ((SqlUserDefinedTableFunction) call.getOperator()).getFunction();
        if (tableFunction instanceof SqrlTableFunction sqrlFct) {
          var operands = ((RexCall) scan.getCall()).getOperands();
          var rewrittenNode = CalciteUtil.replaceParameters(sqrlFct.getRelNode(), operands);
          return rewrittenNode.accept(this);
        }
      }
      return super.visit(scan);
    }

    @Override
    public RelNode visit(RelNode other) {
      if (other instanceof LogicalTableFunctionScan scan) {
        return visit(scan);
      }
      return super.visit(other);
    }

    @Override
    public RelNode visit(LogicalProject project) {
      var input = project.getInput().accept(this);
      RexShuttle typeAdjustingShuttle = new ReplaceRowtimeRexShuttle(input.getRowType());

      List<Pair<RexNode, String>> newProjects =
          project.getNamedProjects().stream()
              .map(pair -> Pair.of(pair.left.accept(typeAdjustingShuttle), pair.right))
              .toList();
      var typeBuilder = CalciteUtil.getRelTypeBuilder(sqrlEnv.getTypeFactory());
      newProjects.forEach(pair -> typeBuilder.add(pair.right, pair.left.getType()));
      return project.copy(
          project.getTraitSet(),
          input,
          newProjects.stream().map(Pair::getKey).collect(Collectors.toList()),
          typeBuilder.build());
    }

    @Override
    public RelNode visit(LogicalFilter filter) {
      var input = filter.getInput().accept(this);
      RexShuttle typeAdjustingShuttle = new ReplaceRowtimeRexShuttle(input.getRowType());
      return filter.copy(
          filter.getTraitSet(), input, filter.getCondition().accept(typeAdjustingShuttle));
    }

    @Override
    public RelNode visit(LogicalJoin join) {
      RelNode left = join.getLeft().accept(this), right = join.getRight().accept(this);
      RexShuttle typeAdjustingShuttle = new ReplaceRowtimeRexShuttle(null);
      return join.copy(
          join.getTraitSet(),
          join.getCondition().accept(typeAdjustingShuttle),
          left,
          right,
          join.getJoinType(),
          join.isSemiJoinDone());
    }

    @Override
    public RelNode visit(LogicalAggregate aggregate) {
      var input = aggregate.getInput().accept(this);
      return aggregate.copy(
          aggregate.getTraitSet(),
          input,
          aggregate.getGroupSet(),
          aggregate.groupSets,
          aggregate.getAggCallList().stream()
              .map(
                  agg ->
                      agg.adaptTo(
                          input,
                          agg.getArgList(),
                          agg.filterArg,
                          aggregate.getGroupCount(),
                          aggregate.getGroupCount()))
              .collect(Collectors.toList()));
    }

    /**
     * When producing the query RelNodes for database and server stages, we need to replace the
     * special ROWTIME datatype that is unique to Flink with a normal timestamp. This is implemented
     * in this RexShuttle.
     */
    @AllArgsConstructor
    private class ReplaceRowtimeRexShuttle extends RexShuttle {

      private final RelDataType newRowType;

      private RelDataType getNormalTimestampType(RelDataType type) {
        var timeIndicator = (TimeIndicatorRelDataType) type;
        return sqrlEnv
            .getTypeFactory()
            .createTypeWithNullability(timeIndicator.originalType(), type.isNullable());
      }

      @Override
      public RexNode visitInputRef(RexInputRef inputRef) {
        var type = inputRef.getType();
        if (CalciteUtil.isTimeIndicator(type)) {
          return new RexInputRef(inputRef.getIndex(), getNormalTimestampType(type));
        } else if (newRowType != null) {
          var index = inputRef.getIndex();
          var newType = newRowType.getFieldList().get(index).getType();
          if (!inputRef.getType().equals(newType)) {
            return new RexInputRef(index, newType);
          }
        }
        return super.visitInputRef(inputRef);
      }

      @Override
      public RexNode visitCall(RexCall call) {
        if (CalciteUtil.isTimeIndicator(call.getType())) {
          var update = new boolean[] {false};
          var clonedOperands = this.visitList(call.operands, update);
          return call.clone(getNormalTimestampType(call.getType()), clonedOperands);
        } else {
          return super.visitCall(call);
        }
      }

      @Override
      public RexNode visitSubQuery(RexSubQuery subQuery) {
        var rewritten = subQuery.rel.accept(QueryExpansionRelShuttle.this);
        return subQuery.clone(rewritten);
      }
    }
  }
}
