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
package com.datasqrl.engine.export;

import com.datasqrl.datatype.DataTypeMapping;
import com.datasqrl.engine.EngineFeature;
import com.datasqrl.engine.ExecutionEngine;
import com.datasqrl.engine.database.EngineCreateTable;
import com.datasqrl.engine.pipeline.ExecutionStage;
import com.datasqrl.planner.analyzer.TableAnalysis;
import com.datasqrl.planner.tables.FlinkTableBuilder;
import java.util.Optional;
import org.apache.calcite.rel.type.RelDataType;

public interface ExportEngine extends ExecutionEngine {

  /**
   * Creates a table in the engine for the given execution stage. Assume that the schema/columns
   * have already been defined in the FlinkTableBuilder as well as the primary & partition key. The
   * engine should add connector options and watermarks.
   *
   * @param stage The execution stage for the engine
   * @param originalTableName The original name of the table. The actual table name might be
   *     different to make it unique.
   * @param tableBuilder The table builder
   * @param relDataType The datatype for the columns in the table.
   * @param tableAnalysis The table analysis for the table
   * @return
   */
  EngineCreateTable createTable(
      ExecutionStage stage,
      String originalTableName,
      FlinkTableBuilder tableBuilder,
      RelDataType relDataType,
      TableAnalysis tableAnalysis);

  /**
   * Creates the sink table of an {@code EXPORT} statement, whose name the user chose. The
   * parameters are the same as for {@link #createTable}. Engines that treat such a table like any
   * other sink table keep this default.
   */
  default EngineCreateTable createTableForExportStatement(
      ExecutionStage stage,
      String originalTableName,
      FlinkTableBuilder tableBuilder,
      RelDataType relDataType,
      TableAnalysis tableAnalysis) {
    return createTable(stage, originalTableName, tableBuilder, relDataType, tableAnalysis);
  }

  /**
   * Creates the sink table of a most recent {@code DISTINCT} that the engine computes instead of
   * Flink: Flink writes the rows of the {@code DISTINCT}'s input, and the engine deduplicates them
   * on the primary key. The parameters are the same as for {@link #createTable}, with the analysis
   * of the {@code DISTINCT}. Only called for engines that support {@link
   * EngineFeature#MATERIALIZE_ON_KEY}. By default it creates the table like {@link #createTable},
   * so the last written row of each key is stored; an engine overrides it to keep the row with the
   * latest row time instead.
   */
  default EngineCreateTable createMostRecentDistinctTable(
      ExecutionStage stage,
      String originalTableName,
      FlinkTableBuilder tableBuilder,
      RelDataType relDataType,
      TableAnalysis tableAnalysis) {

    return createTable(stage, originalTableName, tableBuilder, relDataType, tableAnalysis);
  }

  /**
   * Creates the table of a computed table that the deployment of a standalone included project
   * writes, so that the current project only reads it. The parameters are the same as for {@link
   * #createTable}. Only called for engines that support {@link
   * EngineFeature#SHARED_WITH_STANDALONE_INCLUDES}.
   *
   * @param standaloneInclude the namespace of the standalone include that writes the table
   */
  default EngineCreateTable createIncludedTable(
      ExecutionStage stage,
      String originalTableName,
      FlinkTableBuilder tableBuilder,
      RelDataType relDataType,
      TableAnalysis tableAnalysis,
      String standaloneInclude) {

    throw new UnsupportedOperationException(
        "Does not share tables with standalone includes: " + getName());
  }

  /**
   * Returns the table that the queries of the engine read a source table from, if they can read the
   * source where it is stored: a table that the engine manages itself, or an external table in a
   * format that the engine reads. The stream engine then does not copy the source into another
   * table of the engine. By default, an engine reads no source in place.
   *
   * @param stage the execution stage of the engine
   * @param sourceTable the analysis of the source table, i.e. of its {@code CREATE TABLE}
   * @param scannedTable the analysis of the table that queries scan the source through, i.e. of the
   *     view that covers it, which has the hints and statistics of the source
   * @param relDataType the columns of the source table
   * @return the table to read, or empty if the source has to be copied into the engine
   */
  default Optional<EngineCreateTable> readSourceTable(
      ExecutionStage stage,
      TableAnalysis sourceTable,
      TableAnalysis scannedTable,
      RelDataType relDataType) {
    return Optional.empty();
  }

  /**
   * Returns whether the generated Flink sink accepts {@code ON CONFLICT} clauses.
   *
   * <p>This is distinct from whether the target system can merge records by primary key. Flink must
   * expose the sink as upsert-capable before an {@code ON CONFLICT} clause can be used.
   *
   * @param tableBuilder definition of the generated Flink sink table
   * @return whether the Flink sink accepts {@code ON CONFLICT} clauses
   */
  default boolean isUpsertSink(FlinkTableBuilder tableBuilder) {
    return false;
  }

  DataTypeMapping getTypeMapping();
}
