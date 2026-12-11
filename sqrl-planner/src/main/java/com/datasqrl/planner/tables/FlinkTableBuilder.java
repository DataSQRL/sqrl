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
package com.datasqrl.planner.tables;

import com.datasqrl.canonicalizer.Name;
import com.datasqrl.engine.stream.flink.FlinkSqlNodes;
import com.datasqrl.planner.parser.NoLocationStatementParserException;
import com.datasqrl.server.ResolvedMetadata;
import com.datasqrl.util.StreamUtil;
import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.flink.sql.parser.ddl.SqlTableColumn;
import org.apache.flink.sql.parser.ddl.SqlTableColumn.SqlRegularColumn;
import org.apache.flink.sql.parser.ddl.SqlWatermark;
import org.apache.flink.sql.parser.ddl.constraint.SqlTableConstraint;
import org.apache.flink.sql.parser.ddl.table.SqlCreateTable;
import org.apache.flink.sql.parser.ddl.table.SqlCreateTableLike;
import org.apache.flink.sql.parser.ddl.table.SqlTableLike;

/**
 * A builder for tables in Flink that is used as the central table builder in DataSQRL. It's a light
 * wrapper around the SqlNode relying heavily on {@link FlinkSqlNodes} for translation.
 */
@Data
@AllArgsConstructor
@NoArgsConstructor
public class FlinkTableBuilder {

  private SqlIdentifier tableName = null; // required, no default

  private SqlNodeList columnList = null; // required, no default

  private SqlNodeList propertyList = SqlNodeList.EMPTY;

  private List<SqlTableConstraint> tableConstraints = List.of();

  private SqlNodeList partitionKeyList = SqlNodeList.EMPTY;

  private SqlWatermark watermark = null;

  private SqlTableLike tableLike = null;

  /** A copy of this builder: setting a part of the copy does not change this builder. */
  public FlinkTableBuilder copy() {
    return new FlinkTableBuilder(
        tableName,
        columnList,
        propertyList,
        tableConstraints,
        partitionKeyList,
        watermark,
        tableLike);
  }

  public FlinkTableBuilder setName(Name name) {
    setName(name.getDisplay());
    return this;
  }

  public FlinkTableBuilder setName(String name) {
    setTableName(FlinkSqlNodes.identifier(name));
    return this;
  }

  public String getTableName() {
    return tableName.getSimple();
  }

  public FlinkTableBuilder setColumns(RelDataType relDataType) {
    setColumnList(FlinkSqlNodes.createColumns(relDataType));
    return this;
  }

  public FlinkTableBuilder addColumns(RelDataType relDataType) {
    SqlNodeList addCols = FlinkSqlNodes.createColumns(relDataType);
    List<SqlNode> nodes = new ArrayList<>(addCols.getList());
    if (columnList != null) {
      nodes.addAll(columnList.getList());
    }
    setColumnList(new SqlNodeList(nodes, SqlParserPos.ZERO));
    return this;
  }

  /** Without a FROM clause, Flink uses the column name as the metadata key. */
  public static String metadataKey(SqlTableColumn.SqlMetadataColumn metadataColumn) {
    return metadataColumn.getMetadataAlias().orElse(metadataColumn.getName().getSimple());
  }

  public Map<String, ResolvedMetadata> extractMetadataColumns(MetadataExtractor extractor) {
    Preconditions.checkArgument(columnList != null, "Need to initialize columns first");
    Map<String, ResolvedMetadata> convertedColumns = new HashMap<>();
    List<String> unknownMetadataColumns = new ArrayList<>();
    for (var i = 0; i < columnList.size(); i++) {
      var column = columnList.get(i);
      if (column instanceof SqlTableColumn.SqlMetadataColumn columnMetadata) {
        var columnName = columnMetadata.getName().getSimple();
        var metadataAlias = metadataKey(columnMetadata);
        var resolvedMetadata =
            extractor.extract(metadataAlias, columnMetadata.getType().getNullable());
        if (resolvedMetadata.isEmpty()) {
          var missingFromClauseNote =
              columnMetadata.getMetadataAlias().isEmpty()
                  ? " (the column has no FROM clause, so its name is the metadata key)"
                  : "";
          // Collect all unknown aliases of the table, so a single error reports all of them
          unknownMetadataColumns.add(
              "'%s' on column '%s'%s".formatted(metadataAlias, columnName, missingFromClauseNote));
          continue;
        }
        convertedColumns.put(columnName, resolvedMetadata.get());

        // Remove metadata if extractor says so
        if (extractor.removeMetadata(metadataAlias)) {
          var regularColumn =
              new SqlRegularColumn(
                  columnMetadata.getParserPosition(),
                  columnMetadata.getName(),
                  FlinkSqlNodes.createStringLiteral(columnMetadata.getComment()),
                  columnMetadata.getType(),
                  null);
          columnList.set(i, regularColumn);
        }
      }
    }
    if (!unknownMetadataColumns.isEmpty()) {
      throw new NoLocationStatementParserException(
          "Unknown metadata %s on table '%s': %s. Use %s."
              .formatted(
                  unknownMetadataColumns.size() == 1 ? "key" : "keys",
                  getTableName(),
                  String.join(", ", unknownMetadataColumns),
                  extractor.supportedAliases()));
    }
    return convertedColumns;
  }

  public FlinkTableBuilder setConnectorOptions(Map<String, String> options) {
    setPropertyList(FlinkSqlNodes.createProperties(options));
    return this;
  }

  public Map<String, String> getConnectorOptions() {
    return FlinkSqlNodes.resolveProperties(getPropertyList());
  }

  public FlinkTableBuilder setWatermarkMillis(String timestampColumnName, long watermarkMillis) {
    setWatermark(FlinkSqlNodes.createWatermark(timestampColumnName, watermarkMillis));
    return this;
  }

  public FlinkTableBuilder setSourceWatermark(String timestampColumnName) {
    setWatermark(FlinkSqlNodes.createSourceWatermark(timestampColumnName));
    return this;
  }

  public boolean hasWatermark() {
    return watermark != null;
  }

  public FlinkTableBuilder setPartition(List<String> partitionColumns) {
    if (partitionColumns.isEmpty()) {
      setPartitionKeyList(SqlNodeList.EMPTY);
    }
    setPartitionKeyList(FlinkSqlNodes.createPartitionKeys(partitionColumns));
    return this;
  }

  public FlinkTableBuilder removePartition() {
    setPartitionKeyList(SqlNodeList.EMPTY);
    return this;
  }

  public boolean hasPartition() {
    return !getPartitionKeyList().isEmpty();
  }

  public List<String> getPartition() {
    return StreamUtil.filterByClass(getPartitionKeyList().getList(), SqlIdentifier.class)
        .map(SqlIdentifier::getSimple)
        .collect(Collectors.toList());
  }

  public FlinkTableBuilder setPrimaryKey(List<String> pkColumns) {
    if (pkColumns.isEmpty()) {
      setTableConstraints(List.of());
    }
    var pkConstraint = FlinkSqlNodes.createPrimaryKeyConstraint(pkColumns);
    setTableConstraints(Collections.singletonList(pkConstraint));
    return this;
  }

  public FlinkTableBuilder removePrimaryKey() {
    setTableConstraints(Collections.emptyList());
    return this;
  }

  public Optional<List<String>> getPrimaryKey() {
    if (tableConstraints.isEmpty()) {
      return Optional.empty();
    }
    Preconditions.checkArgument(tableConstraints.size() == 1, "Expected a single table constraint");
    var pkConstraint = tableConstraints.get(0);
    Preconditions.checkArgument(pkConstraint.isPrimaryKey(), "Expected a primary key constraint");
    return Optional.of(Arrays.asList(pkConstraint.getColumnNames()));
  }

  public boolean hasPrimaryKey() {
    return getPrimaryKey().isPresent();
  }

  public boolean hasLike() {
    return tableLike != null;
  }

  public SqlCreateTable buildSql(boolean isTemporary) {
    if (tableLike != null) {
      return new SqlCreateTableLike(
          SqlParserPos.ZERO,
          tableName,
          columnList,
          tableConstraints,
          propertyList,
          FlinkSqlNodes.NO_DISTRIBUTION,
          partitionKeyList,
          watermark,
          null,
          tableLike,
          isTemporary,
          false);
    }
    return new SqlCreateTable(
        SqlParserPos.ZERO,
        tableName,
        columnList,
        tableConstraints,
        propertyList,
        FlinkSqlNodes.NO_DISTRIBUTION,
        partitionKeyList,
        watermark,
        null,
        isTemporary,
        false);
  }

  public static FlinkTableBuilder toBuilder(SqlCreateTable table) {
    SqlTableLike likeClause = null;
    if (table instanceof SqlCreateTableLike likeTable) {
      likeClause = likeTable.getTableLike();
    }
    return new FlinkTableBuilder(
        table.getName(),
        table.getColumnList(),
        FlinkSqlNodes.createProperties(table.getProperties()),
        table.getTableConstraints(),
        FlinkSqlNodes.createPartitionKeys(table.getPartitionKeyList()),
        table.getWatermark().orElse(null),
        likeClause);
  }
}
