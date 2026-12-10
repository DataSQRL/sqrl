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
package com.datasqrl.engine.log;

import com.datasqrl.engine.ExecutionEngine;
import com.datasqrl.engine.database.EngineCreateTable;
import com.datasqrl.engine.pipeline.ExecutionStage;
import com.datasqrl.planner.hint.MaintenanceHint;
import com.datasqrl.planner.tables.FlinkTableBuilder;
import com.datasqrl.planner.tags.TableTags;
import com.datasqrl.server.MutationInsertType;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import org.apache.calcite.rel.type.RelDataType;

public interface MutationEngine extends ExecutionEngine {

  /**
   * Create a new mutation table in the project
   *
   * @param stage
   * @param originalTableName
   * @param tableBuilder
   * @param relDataType
   * @param settings
   * @return
   */
  default MutationCreateTable createMutation(
      ExecutionStage stage,
      String originalTableName,
      FlinkTableBuilder tableBuilder,
      RelDataType relDataType,
      MutationSettings settings) {
    throw new UnsupportedOperationException("Does not support mutations");
  }

  interface MutationCreateTable extends EngineCreateTable {

    MutationCreateTable withValueType(RelDataType inputValueType);

    /**
     * The table with the tags that its {@code CREATE TABLE} statement declares, which are only
     * known once the schema of the table is resolved, after the mutation table is created
     */
    MutationCreateTable withTags(TableTags tags);

    Map<String, String> getConfig();
  }

  /**
   * The settings of a mutation table that the planner derives from the script.
   *
   * @param ttl how long records are retained, or empty if not limited
   * @param maintenance the {@code maintenance} hint of the table, or empty if it has none
   * @param standaloneInclude the namespace of the standalone included project that defines the
   *     table and owns it, or empty if the project owns the table
   */
  record MutationSettings(
      MutationInsertType insertType,
      Optional<Duration> ttl,
      Optional<MaintenanceHint> maintenance,
      Optional<String> standaloneInclude) {}
}
