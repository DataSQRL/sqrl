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
package com.datasqrl.engine.database;

import com.datasqrl.engine.EnginePhysicalPlan;
import com.datasqrl.engine.ExecutionEngine;
import com.datasqrl.planner.dag.plan.MaterializationStagePlan;
import java.util.Map;
import java.util.Optional;

/**
 * A {@link QueryEngine} executes queries against a {@link DatabaseEngine} that supports the query
 * engine. A query engine does not persist data but only processes data stored elsewhere to produce
 * query results.
 */
public interface QueryEngine extends ExecutionEngine {

  EnginePhysicalPlan plan(MaterializationStagePlan stagePlan);

  Optional<String> serverConfigName();

  /**
   * Whether the engine can read a source table of the database's format where it is stored. Such a
   * table can be in another database, and an external one in another catalog, than the tables that
   * the pipeline materializes. By default the engine cannot, so the stream engine copies the table.
   *
   * @param connectorOptions the connector options of the table, which say where it is stored
   * @param engineManaged whether the database engine manages the table, i.e. it is one of its
   *     mutation tables. Otherwise the table is external: the pipeline does not create it
   */
  default boolean readsSourceTable(Map<String, String> connectorOptions, boolean engineManaged) {
    return false;
  }

  /**
   * Keys the engine derives at compile time for its server config. They are added to the engine
   * config of the package under {@link #serverConfigName()} and replace keys of the same name.
   */
  default Map<String, Object> derivedServerConfig() {
    return Map.of();
  }
}
