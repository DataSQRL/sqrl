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

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.calcite.rel.RelNode;
import org.apache.flink.sql.parser.dml.SqlInsertConflictBehavior;
import org.apache.flink.table.api.InsertConflictStrategy;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.api.config.ExecutionConfigOptions.UpsertMaterialize;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalRel;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalSink;
import org.apache.flink.table.planner.plan.optimize.program.FlinkOptimizeProgram;
import org.apache.flink.table.planner.plan.optimize.program.StreamOptimizeContext;
import org.apache.flink.table.planner.plan.trait.ModifyKindSetTraitDef;
import org.apache.flink.table.planner.plan.utils.ChangelogPlanUtils;
import org.apache.flink.types.RowKind;

/**
 * Runs right after the forked Flink planner's changelog mode inference and decides from the
 * inferred sink plan whether a registered sink gets {@code ON CONFLICT DO DEDUPLICATE}, so that the
 * statement set is optimized only once. It applies the fork's clause validation to that sink and
 * re-validates the sinks the fork could not check while the pending sinks were planned without a
 * clause.
 */
final class FlinkInsertConflictProgram implements FlinkOptimizeProgram<StreamOptimizeContext> {

  static final Optional<SqlInsertConflictBehavior> DEDUPLICATE =
      Optional.of(SqlInsertConflictBehavior.DEDUPLICATE);

  private final Set<ObjectIdentifier> registeredSinks = new HashSet<>();

  private final Map<ObjectIdentifier, Optional<SqlInsertConflictBehavior>> resolved =
      new HashMap<>();

  private boolean requireOnConflict =
      ExecutionConfigOptions.TABLE_EXEC_SINK_REQUIRE_ON_CONFLICT.defaultValue();

  void registerSink(ObjectIdentifier sinkTableId) {
    registeredSinks.add(sinkTableId);
  }

  void setRequireOnConflict(boolean requireOnConflict) {
    this.requireOnConflict = requireOnConflict;
  }

  Optional<SqlInsertConflictBehavior> resolvedBehavior(ObjectIdentifier sinkTableId) {
    var behavior = resolved.get(sinkTableId);
    if (behavior == null) {
      throw new IllegalStateException("Missing optimized plan for INSERT INTO " + sinkTableId);
    }

    return behavior;
  }

  @Override
  public RelNode optimize(RelNode root, StreamOptimizeContext context) {
    if (!(root instanceof StreamPhysicalSink sink)) {
      return root;
    }

    var sinkTableId = sink.contextResolvedTable().getIdentifier();
    if (!registeredSinks.contains(sinkTableId)) {
      requireConflictClause(sink, context);
      return root;
    }

    var behavior = resolveConflictBehavior(sink);
    resolved.put(sinkTableId, behavior);
    if (behavior.isEmpty()) {
      return root;
    }

    validateUpsertSink(sink);

    // The fork plans a sink without a clause like DO DEDUPLICATE, so its upsert-materialize flag
    // already is the one of the resolved clause.
    return new StreamPhysicalSink(
        sink.getCluster(),
        sink.getTraitSet(),
        sink.getInput(),
        sink.hints(),
        sink.contextResolvedTable(),
        sink.tableSink(),
        sink.targetColumns(),
        sink.abilitySpecs(),
        sink.upsertMaterialize(),
        InsertConflictStrategy.deduplicate());
  }

  /**
   * Derives the clause from the optimized sink plan: append and retract sinks reject the clause,
   * upsert sinks whose primary key does not contain the upsert key require one, and insert-only
   * inputs need none.
   */
  static Optional<SqlInsertConflictBehavior> resolveConflictBehavior(StreamPhysicalSink sink) {
    var inputMode = inputChangelogMode(sink).orElse(ChangelogMode.all());
    var sinkMode = sink.tableSink().getChangelogMode(inputMode);
    if (sinkMode.containsOnly(RowKind.INSERT)) {
      return Optional.empty();
    }

    if (!sink.primaryKeysContainsUpsertKey()) {
      return DEDUPLICATE;
    }

    if (sinkMode.contains(RowKind.UPDATE_BEFORE)) {
      return Optional.empty();
    }

    return inputMode.containsOnly(RowKind.INSERT) ? Optional.empty() : DEDUPLICATE;
  }

  private void requireConflictClause(StreamPhysicalSink sink, StreamOptimizeContext context) {
    if (!requireOnConflict
        || sink.conflictStrategy() != null
        || materializeMode(context) != UpsertMaterialize.AUTO
        || sink.contextResolvedTable().getResolvedSchema().getPrimaryKeyIndexes().length == 0) {
      return;
    }

    var sinkMode = sink.tableSink().getChangelogMode(inferredInputMode(sink));
    if (sinkMode.containsOnly(RowKind.INSERT)
        || sinkMode.contains(RowKind.UPDATE_BEFORE)
        || sink.primaryKeysContainsUpsertKey()) {
      return;
    }

    throw new ValidationException(
        "The query has an upsert key that differs from the primary key of the sink table '"
            + sink.contextResolvedTable().getIdentifier().asSummaryString()
            + "'. Primary key: "
            + sink.getPrimaryKeyNames()
            + ", upsert key: "
            + sink.getUpsertKeyNames()
            + ". This can lead to non-deterministic results when multiple records with different "
            + "upsert keys map to the same primary key. "
            + "Please specify an ON CONFLICT clause to define how conflicts should be handled: "
            + "ON CONFLICT DO DEDUPLICATE (update to the latest record, state intensive, since we"
            + " need to keep the entire history), or "
            + "ON CONFLICT DO ERROR (fail on conflict), or "
            + "ON CONFLICT DO NOTHING (keep first record).");
  }

  private static void validateUpsertSink(StreamPhysicalSink sink) {
    var sinkMode = sink.tableSink().getChangelogMode(inferredInputMode(sink));
    String reason;
    if (sinkMode.containsOnly(RowKind.INSERT)) {
      reason = "it only accepts INSERT (append-only) changes";
    } else if (sinkMode.contains(RowKind.UPDATE_BEFORE)) {
      reason = "it requires UPDATE_BEFORE (retract mode)";
    } else {
      return;
    }

    throw new ValidationException(
        "ON CONFLICT clause is only allowed for upsert sinks. The sink '"
            + sink.contextResolvedTable().getIdentifier().asSummaryString()
            + "' is not an upsert sink because "
            + reason
            + ".");
  }

  private static ChangelogMode inferredInputMode(StreamPhysicalSink sink) {
    return sink.getInput()
        .getTraitSet()
        .getTrait(ModifyKindSetTraitDef.INSTANCE())
        .modifyKindSet()
        .toChangelogModeBuilder()
        .build();
  }

  private static UpsertMaterialize materializeMode(StreamOptimizeContext context) {
    return context.getTableConfig().get(ExecutionConfigOptions.TABLE_EXEC_SINK_UPSERT_MATERIALIZE);
  }

  private static Optional<ChangelogMode> inputChangelogMode(StreamPhysicalSink sink) {
    if (sink.getInput() instanceof StreamPhysicalRel input) {
      var changelogMode = ChangelogPlanUtils.getChangelogMode(input);
      if (changelogMode.isDefined()) {
        return Optional.of(changelogMode.get());
      }
    }

    return Optional.empty();
  }
}
