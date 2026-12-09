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
package com.datasqrl.planner;

import com.datasqrl.engine.stream.flink.FlinkSqlNodes;
import com.datasqrl.engine.stream.flink.sql.RelToFlinkSql;
import com.datasqrl.planner.FlinkPhysicalPlan.Builder;
import com.datasqrl.util.FlinkCompileException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import org.apache.calcite.sql.SqlNode;
import org.apache.flink.sql.parser.dml.RichSqlInsert;
import org.apache.flink.sql.parser.dml.SqlInsertConflictBehavior;
import org.apache.flink.sql.parser.dml.SqlStatementSet;
import org.apache.flink.table.api.TableException;
import org.apache.flink.table.api.bridge.java.internal.StreamTableEnvironmentImpl;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.operations.ModifyOperation;
import org.apache.flink.table.planner.calcite.FlinkPlannerImpl;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.operations.SqlNodeToOperationConversion;
import org.apache.flink.table.planner.plan.ExecNodeGraphInternalPlan;

/**
 * Resolves generated Flink {@code ON CONFLICT} clauses while the statement set is compiled: the
 * {@link FlinkInsertConflictProgram} installed in the stream optimizer derives each clause from the
 * optimized sink plan, and the generated inserts are rewritten with the resolved clauses
 * afterwards.
 *
 * <p>A generated insert that needs a clause gets {@code DO DEDUPLICATE}, whatever the type of its
 * table:
 *
 * <ul>
 *   <li>It stores the latest row of each key, which is what a state or static table holds.
 *   <li>The rows of a stream are unique on its primary key (a hash of all columns if it has none),
 *       so a conflict is a replay of the same row and the first and the latest row are the same.
 *   <li>{@code DO NOTHING} and {@code DO ERROR} need a watermark on every source table and add the
 *       sink materializer also for insert-only inputs, which keeps state for every key and holds
 *       rows back until a later watermark arrives.
 * </ul>
 */
@RequiredArgsConstructor(access = AccessLevel.PACKAGE)
final class FlinkInsertConflictPlanner {

  private final List<PendingInsert> pendingInserts = new ArrayList<>();

  private final StreamTableEnvironmentImpl tEnv;
  private final Builder planBuilder;

  @Getter
  private final FlinkInsertConflictProgram conflictProgram = new FlinkInsertConflictProgram();

  /**
   * Adds a generated insert. An upsert-capable sink is registered, so that its conflict clause is
   * resolved from the optimized plan.
   */
  void addInsert(SqlNode selectQuery, ObjectIdentifier sinkTableId, boolean isUpsertSink) {
    var batchIdx = planBuilder.currentBatch();
    var insertIdx = planBuilder.addInsert(FlinkSqlNodes.createInsert(selectQuery, sinkTableId));
    if (isUpsertSink) {
      pendingInserts.add(new PendingInsert(selectQuery, sinkTableId, batchIdx, insertIdx));
    }
  }

  /** Adds the conflict clause to the pending inserts of a plan that is not compiled by Flink. */
  void resolve() {
    pendingInserts.forEach(
        pendingInsert -> replaceInsert(pendingInsert, FlinkInsertConflictProgram.DEDUPLICATE));
  }

  boolean hasPendingInserts() {
    return !pendingInserts.isEmpty();
  }

  /**
   * Compiles the generated statement set once and rewrites the pending inserts with the conflict
   * clauses resolved during that optimization. The fork's upsert-key validation is disabled for the
   * pass since the pending inserts carry no clause yet; the program re-validates the other sinks.
   */
  ExecNodeGraphInternalPlan compilePlan() {
    var execute = planBuilder.getExecuteStatements();
    var inserts = ((SqlStatementSet) execute.get(0).getStatement()).getInserts();
    var operations = toModifyOperations(inserts);

    var config = tEnv.getConfig();
    var requireOnConflict = config.get(ExecutionConfigOptions.TABLE_EXEC_SINK_REQUIRE_ON_CONFLICT);
    config.set(ExecutionConfigOptions.TABLE_EXEC_SINK_REQUIRE_ON_CONFLICT, false);
    conflictProgram.setRequireOnConflict(requireOnConflict);
    pendingInserts.forEach(
        pendingInsert -> conflictProgram.registerSink(pendingInsert.targetTableId()));

    try {
      var compiledPlan = (ExecNodeGraphInternalPlan) getPlannerBase().compilePlan(operations);
      pendingInserts.forEach(
          pendingInsert ->
              replaceInsert(
                  pendingInsert, conflictProgram.resolvedBehavior(pendingInsert.targetTableId())));
      return compiledPlan;

    } catch (Exception e) {
      throw new FlinkCompileException(withStatements(RelToFlinkSql.convertToSqlString(execute)), e);

    } finally {
      config.set(ExecutionConfigOptions.TABLE_EXEC_SINK_REQUIRE_ON_CONFLICT, requireOnConflict);
    }
  }

  private List<ModifyOperation> toModifyOperations(List<RichSqlInsert> inserts) {
    var flinkPlanner = getPlannerBase().createFlinkPlanner();

    return inserts.stream()
        .map(FlinkSqlNodes::copyInsert)
        .map(insert -> toModifyOperation(flinkPlanner, insert))
        .toList();
  }

  private ModifyOperation toModifyOperation(FlinkPlannerImpl flinkPlanner, RichSqlInsert insert) {
    return (ModifyOperation)
        SqlNodeToOperationConversion.convert(flinkPlanner, tEnv.getCatalogManager(), insert)
            .orElseThrow(() -> new TableException("Unsupported query: " + insert));
  }

  private PlannerBase getPlannerBase() {
    return (PlannerBase) tEnv.getPlanner();
  }

  private void replaceInsert(
      PendingInsert pendingInsert, Optional<SqlInsertConflictBehavior> conflictBehavior) {

    planBuilder.replaceInsert(
        pendingInsert.batchIdx(),
        pendingInsert.insertIdx(),
        FlinkSqlNodes.createInsert(
            pendingInsert.selectQuery(), pendingInsert.targetTableId(), conflictBehavior));
  }

  private List<String> withStatements(List<String> statements) {
    var flinkSql = new ArrayList<>(planBuilder.getFlinkSql());
    flinkSql.addAll(statements);
    return flinkSql;
  }

  private record PendingInsert(
      SqlNode selectQuery, ObjectIdentifier targetTableId, int batchIdx, int insertIdx) {}
}
