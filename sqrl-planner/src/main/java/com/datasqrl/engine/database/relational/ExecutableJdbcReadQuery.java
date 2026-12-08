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

import com.datasqrl.engine.ExecutableQuery;
import com.datasqrl.engine.pipeline.ExecutionStage;
import com.datasqrl.server.jdbc.DatabaseType;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import lombok.Builder;
import lombok.Value;

/**
 * Represents a read query that can be executed via JDBC against a database. It has a SQL string for
 * the query which contains parameter references to the parameters of the associated {@link
 * com.datasqrl.planner.tables.SqrlTableFunction}.
 *
 * <p>The SQL can bind a function parameter to more than one positional parameter (see {@link
 * com.datasqrl.calcite.convert.SqlConverters#convertQuery}). Then the parameter map lists the index
 * of the function parameter that each positional parameter binds.
 */
@Value
@Builder
public class ExecutableJdbcReadQuery implements ExecutableQuery {

  ExecutionStage stage;
  DatabaseType database;
  String sql;
  Duration cacheDuration;
  @Builder.Default Optional<List<Integer>> parameterMap = Optional.empty();
}
