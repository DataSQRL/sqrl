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

import com.datasqrl.calcite.Dialect;
import com.datasqrl.calcite.dialect.ExtendedPostgresSqlDialect;
import com.datasqrl.config.PackageJson.EngineConfig;
import com.datasqrl.deployment.model.JdbcStatementModel.PartitionType;
import com.datasqrl.deployment.model.JdbcStatementModel.Type;
import com.datasqrl.engine.database.relational.ddl.CreateIndexDDL;
import com.datasqrl.engine.database.relational.ddl.InsertStatement;
import com.datasqrl.engine.database.relational.ddl.PostgresCreateTableDdlFactory;
import com.datasqrl.engine.database.relational.ddl.notify.CreateNotifyTriggerDDL;
import com.datasqrl.function.CalciteFunctionUtil;
import com.datasqrl.plan.index.IndexDefinition;
import com.datasqrl.planner.dag.plan.MaterializationStagePlan.Query;
import com.datasqrl.planner.hint.DataTypeHint;
import com.datasqrl.planner.hint.VectorDimensionHint;
import com.datasqrl.sql.DatabaseTableExtension;
import com.datasqrl.sql.DatabaseTypeExtension;
import com.datasqrl.util.CalciteUtil;
import com.datasqrl.util.ServiceLoaderDiscovery;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.SqlAlienSystemTypeNameSpec;
import org.apache.calcite.sql.SqlDataTypeSpec;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.parser.SqlParserPos;

public class PostgresStatementFactory extends AbstractJdbcStatementFactory {

  public static final String PARTITION_TTL_DIVISOR_KEY = "partition-ttl-divisor";

  private final int partitionTtlDivisor;
  private final EngineConfig engineConfig;

  /**
   * Calcite quotes the name of a Flink built-in function unless it is a SQL standard function name,
   * and Postgres resolves a quoted name case-sensitively, so it never finds its own lower-case
   * function for such a call.
   */
  @Override
  protected boolean supportsUntranslatedBuiltInFunction(SqlOperator operator) {
    return CalciteFunctionUtil.isNameWrittenUnquoted(operator);
  }

  public PostgresStatementFactory(EngineConfig engineConfig) {
    super(Dialect.POSTGRES, new PostgresCreateTableDdlFactory(true));
    this.engineConfig = engineConfig;
    partitionTtlDivisor = engineConfig.getPropertyAs(PARTITION_TTL_DIVISOR_KEY, Integer.class);
    checkArgument(
        partitionTtlDivisor > 0, "%s must be a positive number", PARTITION_TTL_DIVISOR_KEY);
  }

  @Override
  protected SqlDataTypeSpec getSqlType(RelDataType type, Optional<DataTypeHint> hint) {
    SqlDataTypeSpec spec = ExtendedPostgresSqlDialect.DEFAULT.getCastSpec(type);
    Optional<VectorDimensionHint> vecDimOpt =
        hint.filter(VectorDimensionHint.class::isInstance).map(VectorDimensionHint.class::cast);
    if (vecDimOpt.isPresent()) {
      spec =
          new SqlDataTypeSpec(
              new SqlAlienSystemTypeNameSpec(
                  "VECTOR(" + vecDimOpt.get().getDimensions() + ")",
                  type.getSqlTypeName(),
                  SqlParserPos.ZERO),
              SqlParserPos.ZERO);
    }
    return spec;
  }

  @Override
  protected PartitionType getPartitionType(
      JdbcEngineCreateTable createTable, List<String> partitionKey) {
    if (partitionKey.isEmpty()) {
      return PartitionType.NONE;
    }

    checkArgument(
        partitionKey.size() == 1,
        "Postgres only supports partitions for a single column on table %s. Combine these columns into one: %s",
        createTable.tableName(),
        partitionKey);

    String partitionCol = partitionKey.get(0);
    // The partition key hint resolved the column, so its name is exact
    var colType = createTable.tableAnalysis().getRowType().getField(partitionCol, true, false);

    // Look up field reldatatype to determine partition type
    return CalciteUtil.isTimestamp(colType.getType()) ? PartitionType.RANGE : PartitionType.HASH;
  }

  @Override
  protected Optional<String> derivePartitionInterval(
      PartitionType partitionType, Duration ttl, ChronoUnit ttlUnit) {
    if (partitionType != PartitionType.RANGE || ttl == null || ttl.isZero() || ttlUnit == null) {
      return Optional.empty();
    }
    return Optional.of(PostgresPartitionInterval.asString(ttl, ttlUnit, partitionTtlDivisor));
  }

  @Override
  public List<JdbcStatement> applyTableExtensions(Collection<CreateTableJdbcStatement> tables) {
    var res = new ArrayList<JdbcStatement>();

    var tableExtensions = ServiceLoaderDiscovery.getAll(DatabaseTableExtension.class);
    for (var ext : tableExtensions) {
      var ddl = ext.getDdl(tables, Optional.of(engineConfig));

      if (ddl != null && !ddl.isBlank()) {
        res.add(new GenericJdbcStatement(ext.getName(), Type.EXTENSION, ddl));
      }
    }

    return List.copyOf(res);
  }

  @Override
  public List<JdbcStatement> extractTypeExtensions(List<Query> queries) {
    var typeExtensions = ServiceLoaderDiscovery.getAll(DatabaseTypeExtension.class);

    return extractTypeExtensions(queries.stream().map(Query::relNode), typeExtensions).stream()
        .map(
            ext ->
                new GenericJdbcStatement(
                    ext.getClass().getSimpleName(), Type.EXTENSION, ext.getDdl()))
        .collect(Collectors.toList());
  }

  @Override
  public JdbcStatement addIndex(IndexDefinition index) {
    var ddl =
        new CreateIndexDDL(
            index.getName(),
            index.getTableName(),
            index.getColumnNames(),
            index.getDirections(),
            index.getType(),
            ExtendedPostgresSqlDialect.DEFAULT);

    return new CreateIndexJdbcStatement(index, ddl.getSql());
  }

  /*
  The following methods are for the Postgres Log engine - we'll keep those around for now
  */

  public CreateNotifyTriggerDDL createNotify(String name, List<String> primaryKeys) {
    return new CreateNotifyTriggerDDL(name, primaryKeys);
  }

  public InsertStatement createInsertHelperDMLs(String tableName, RelDataType tableSchema) {
    return new InsertStatement(tableName, tableSchema);
  }
}
