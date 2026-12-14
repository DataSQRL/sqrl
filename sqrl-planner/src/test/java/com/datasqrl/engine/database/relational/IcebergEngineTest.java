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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.datasqrl.calcite.type.TypeFactory;
import com.datasqrl.config.ConnectorConf;
import com.datasqrl.config.ConnectorFactoryFactory;
import com.datasqrl.config.PackageJson;
import com.datasqrl.engine.database.relational.JdbcEngineCreateTable.Role;
import com.datasqrl.engine.log.MutationEngine.MutationSettings;
import com.datasqrl.engine.pipeline.EngineStage;
import com.datasqrl.engine.pipeline.ExecutionStage;
import com.datasqrl.io.tables.TableType;
import com.datasqrl.plan.util.PrimaryKeyMap;
import com.datasqrl.planner.analyzer.TableAnalysis;
import com.datasqrl.planner.dag.plan.MutationTable;
import com.datasqrl.planner.hint.PlannerHints;
import com.datasqrl.planner.tables.FlinkConnectorConfigWrapper;
import com.datasqrl.planner.tables.FlinkTableBuilder;
import com.datasqrl.planner.tables.SourceSinkTableAnalysis;
import com.datasqrl.planner.tags.TableTags;
import com.datasqrl.server.MutationInsertType;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class IcebergEngineTest {

  private static final MutationSettings MUTATION_SETTINGS =
      new MutationSettings(
          MutationInsertType.SINGLE, Optional.empty(), Optional.empty(), Optional.empty());

  @Mock private PackageJson mockPackageJson;

  @Mock private ConnectorFactoryFactory mockConnectorFactory;

  @Mock private ConnectorConf mockConnectorConf;

  @Mock private ConnectorConf mockMutationConnectorConf;

  @Mock private TableAnalysis tableAnalysisStream;

  private IcebergEngine icebergEngine;

  @BeforeEach
  void setUp() {
    var mockEngines = mock(PackageJson.EnginesConfig.class);
    var mockEngineConfig = mock(PackageJson.EngineConfig.class);

    when(mockPackageJson.getEngines()).thenReturn(mockEngines);
    when(mockEngines.getEngineConfigOrEmpty("iceberg")).thenReturn(mockEngineConfig);
    when(mockConnectorFactory.getOptionalConfig("iceberg"))
        .thenReturn(Optional.of(mockConnectorConf));

    lenient().when(tableAnalysisStream.getType()).thenReturn(TableType.STREAM);
    lenient().when(tableAnalysisStream.getHints()).thenReturn(PlannerHints.EMPTY);

    icebergEngine = new IcebergEngine(mockPackageJson, mockConnectorFactory);
  }

  /** Creates an engine whose project also sets the {@code iceberg-mutation} connector. */
  private IcebergEngine engineWithMutationConnector() {
    // lenient: the engine looks up iceberg-maintenance first, which strict stubs would reject
    lenient()
        .when(mockConnectorFactory.getOptionalConfig("iceberg-mutation"))
        .thenReturn(Optional.of(mockMutationConnectorConf));
    return new IcebergEngine(mockPackageJson, mockConnectorFactory);
  }

  private void setupConnectorOptions(Map<String, String> options) {
    when(mockConnectorConf.toMapWithSubstitution(any(ConnectorConf.Context.class)))
        .thenReturn(new TreeMap<>(options));
  }

  @Test
  void givenNonGlueCatalog_whenGetConnectorOptions_thenReturnsOriginalOptions() {
    setupConnectorOptions(
        Map.of(
            "catalog-table", "my_test_table",
            "catalog-impl", "org.apache.iceberg.hive.HiveCatalog"));

    var result =
        icebergEngine.getConnectorOptions(
            ConnectorConf.Context.builder().tableName("test").tableId("test_id"),
            tableAnalysisStream,
            Role.MATERIALIZATION);

    assertThat(result.get("catalog-table")).isEqualTo("my_test_table");
  }

  @Test
  void givenNullCatalogImpl_whenGetConnectorOptions_thenReturnsOriginalOptions() {
    setupConnectorOptions(Map.of("catalog-table", "my_test_table"));

    var result =
        icebergEngine.getConnectorOptions(
            ConnectorConf.Context.builder().tableName("test").tableId("test_id"),
            tableAnalysisStream,
            Role.MATERIALIZATION);

    assertThat(result.get("catalog-table")).isEqualTo("my_test_table");
  }

  @Test
  void givenGlueCatalogWithValidLowercase_whenGetConnectorOptions_thenReturnsLowercaseName() {
    setupConnectorOptions(
        Map.of(
            "catalog-table", "valid_table_123",
            "catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog"));

    var result =
        icebergEngine.getConnectorOptions(
            ConnectorConf.Context.builder().tableName("test").tableId("test_id"),
            tableAnalysisStream,
            Role.MATERIALIZATION);

    assertThat(result.get("catalog-table")).isEqualTo("valid_table_123");
  }

  @Test
  void givenGlueCatalogWithValidMixedCase_whenGetConnectorOptions_thenReturnsLowercaseName() {
    setupConnectorOptions(
        Map.of(
            "catalog-table", "MyTable_123",
            "catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog"));

    var result =
        icebergEngine.getConnectorOptions(
            ConnectorConf.Context.builder().tableName("test").tableId("test_id"),
            tableAnalysisStream,
            Role.MATERIALIZATION);

    assertThat(result.get("catalog-table")).isEqualTo("mytable_123");
  }

  @Test
  void givenGlueCatalogWithHyphens_whenGetConnectorOptions_thenThrowsIllegalArgumentException() {
    setupConnectorOptions(
        Map.of(
            "catalog-table", "my-table-name",
            "catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog"));

    assertThatThrownBy(
            () ->
                icebergEngine.getConnectorOptions(
                    ConnectorConf.Context.builder().tableName("test").tableId("test_id"),
                    tableAnalysisStream,
                    Role.MATERIALIZATION))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid AWS Glue table name: 'my-table-name'")
        .hasMessageContaining("Name has to match: ^[a-z0-9_]{1,255}$");
  }

  @Test
  void
      givenGlueCatalogWithSpecialChars_whenGetConnectorOptions_thenThrowsIllegalArgumentException() {
    setupConnectorOptions(
        Map.of(
            "catalog-table", "table@name!",
            "catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog"));

    assertThatThrownBy(
            () ->
                icebergEngine.getConnectorOptions(
                    ConnectorConf.Context.builder().tableName("test").tableId("test_id"),
                    tableAnalysisStream,
                    Role.MATERIALIZATION))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid AWS Glue table name: 'table@name!'")
        .hasMessageContaining("Name has to match: ^[a-z0-9_]{1,255}$");
  }

  @Test
  void givenTableBuilder_whenGetConnectorTableName_thenReturnsTableNameFromOptions() {
    var tableBuilder = mock(FlinkTableBuilder.class);
    when(tableBuilder.getConnectorOptions()).thenReturn(Map.of("catalog-table", "simple_table"));

    var result = icebergEngine.getConnectorTableName(tableBuilder);

    assertThat(result).isEqualTo("simple_table");
  }

  @Test
  void givenNoMutationConnector_whenCreateMutation_thenUsesIcebergConnector() {
    setupConnectorOptions(
        Map.of(
            "catalog-table", "dev_Readings",
            "catalog-type", "hadoop",
            "warehouse", "s3://bucket/iceberg"));
    var tableBuilder = new FlinkTableBuilder().setName("Readings");

    var mutationTable =
        icebergEngine.createMutation(null, "Readings", tableBuilder, null, MUTATION_SETTINGS);

    assertThat(mutationTable.tableName()).isEqualTo("dev_Readings");
    assertThat(mutationTable.role()).isEqualTo(Role.MUTATION);
    assertThat(tableBuilder.getConnectorOptions())
        .containsOnly(
            entry("catalog-table", "dev_Readings"),
            entry("catalog-type", "hadoop"),
            entry("warehouse", "s3://bucket/iceberg"));
  }

  @Test
  void givenMutationConnector_whenCreateMutation_thenMergesItOverIcebergConnector() {
    var engine = engineWithMutationConnector();
    setupConnectorOptions(
        Map.of(
            "catalog-table", "subscriptionlike-Readings",
            "warehouse", "s3://bucket/iceberg",
            "write.distribution-mode", "hash"));
    setupMutationConnectorOptions(Map.of("catalog-table", "mutationLike-Readings"));
    var tableBuilder = new FlinkTableBuilder().setName("Readings");

    var mutationTable =
        engine.createMutation(null, "Readings", tableBuilder, null, MUTATION_SETTINGS);

    assertThat(mutationTable.tableName()).isEqualTo("mutationLike-Readings");
    assertThat(tableBuilder.getConnectorOptions())
        .containsOnly(
            entry("catalog-table", "mutationLike-Readings"),
            entry("warehouse", "s3://bucket/iceberg"),
            entry("write.distribution-mode", "hash"),
            entry("catalog-type", "hadoop"));
  }

  @Test
  void givenMutationConnector_whenCreateTable_thenMaterializationIgnoresIt() {
    var engine = engineWithMutationConnector();
    setupConnectorOptions(Map.of("catalog-table", "subscriptionlike-Readings"));

    var materializedTable =
        engine.createTable(
            null,
            "Readings",
            new FlinkTableBuilder().setName("Readings"),
            null,
            tableAnalysisStream);

    assertThat(materializedTable.tableName()).isEqualTo("subscriptionlike-Readings");
    assertThat(materializedTable.role()).isEqualTo(Role.MATERIALIZATION);
    verifyNoInteractions(mockMutationConnectorConf);
  }

  @Test
  void
      givenCatalogTableInTableAndMutationConnectorOptions_whenCreateMutation_thenUsesTableCatalogTable() {
    var engine = engineWithMutationConnector();
    setupConnectorOptions(Map.of("catalog-table", "subscriptionlike-Readings"));
    setupMutationConnectorOptions(Map.of("catalog-table", "mutationLike-Readings"));
    var tableBuilder =
        new FlinkTableBuilder()
            .setName("Readings")
            .setConnectorOptions(Map.of("catalog-table", "own_readings"));

    var mutationTable =
        engine.createMutation(null, "Readings", tableBuilder, null, MUTATION_SETTINGS);

    assertThat(mutationTable.tableName()).isEqualTo("own_readings");
  }

  @Test
  void
      givenGlueCatalogAndHyphenatedMutationTableName_whenCreateMutation_thenThrowsIllegalArgumentException() {
    var engine = engineWithMutationConnector();
    setupConnectorOptions(
        Map.of(
            "catalog-table", "readings",
            "catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog"));
    setupMutationConnectorOptions(Map.of("catalog-table", "mutation-readings"));
    var tableBuilder = new FlinkTableBuilder().setName("Readings");

    assertThatThrownBy(
            () -> engine.createMutation(null, "Readings", tableBuilder, null, MUTATION_SETTINGS))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid AWS Glue table name: 'mutation-readings'");
  }

  @Test
  void givenMutationTableOfTheEngine_whenReadSourceTable_thenReadsItWhereFlinkStoresIt() {
    setupConnectorOptions(
        Map.of(
            "connector", "iceberg",
            "catalog-table", "shared_Readings",
            "warehouse", "s3://bucket/iceberg"));
    var queryEngine = queryEngineReading(true);
    icebergEngine.addQueryEngine(queryEngine);
    var stage = new EngineStage("iceberg", icebergEngine);
    var mutationTable =
        icebergEngine.createMutation(
            stage,
            "Readings",
            new FlinkTableBuilder().setName("Readings"),
            null,
            MUTATION_SETTINGS);
    var source = sourceTable("capture", "Readings", Map.of(), mutation(stage, mutationTable));

    var table =
        (JdbcEngineCreateTable)
            icebergEngine
                .readSourceTable(stage, source, tableAnalysisStream, READINGS)
                .orElseThrow();

    assertThat(table.role()).isEqualTo(Role.MUTATION);
    assertThat(table.tableName()).isEqualTo("shared_Readings");
    assertThat(table.tableAnalysis()).isSameAs(tableAnalysisStream);
    // Without catalog-database, the connector stores the table in the database it has in Flink
    assertThat(table.table().getConnectorOptions())
        .containsEntry("catalog-database", "capture")
        .containsEntry("catalog-table", "shared_Readings")
        .containsEntry("warehouse", "s3://bucket/iceberg");
    assertThat(mutationTable.table().getConnectorOptions()).doesNotContainKey("catalog-database");
    verify(queryEngine).readsSourceTable(table.table().getConnectorOptions(), true);
  }

  @Test
  void givenMutationTableAQueryEngineCannotReadInPlace_whenReadSourceTable_thenEmpty() {
    setupConnectorOptions(Map.of("connector", "iceberg", "catalog-table", "shared_Readings"));
    icebergEngine.addQueryEngine(queryEngineReading(false));
    var stage = new EngineStage("iceberg", icebergEngine);
    var mutationTable =
        icebergEngine.createMutation(
            stage,
            "Readings",
            new FlinkTableBuilder().setName("Readings"),
            null,
            MUTATION_SETTINGS);
    var source = sourceTable("capture", "Readings", Map.of(), mutation(stage, mutationTable));

    assertThat(icebergEngine.readSourceTable(stage, source, tableAnalysisStream, READINGS))
        .isEmpty();
  }

  @Test
  void givenMutationTableOfAnotherStage_whenReadSourceTable_thenEmpty() {
    setupConnectorOptions(Map.of("connector", "iceberg", "catalog-table", "shared_Readings"));
    icebergEngine.addQueryEngine(queryEngineReading(true));
    var stage = new EngineStage("iceberg", icebergEngine);
    var mutationTable =
        icebergEngine.createMutation(
            stage,
            "Readings",
            new FlinkTableBuilder().setName("Readings"),
            null,
            MUTATION_SETTINGS);
    var otherStage = new EngineStage("other", icebergEngine);
    var source = sourceTable("capture", "Readings", Map.of(), mutation(otherStage, mutationTable));

    assertThat(icebergEngine.readSourceTable(stage, source, tableAnalysisStream, READINGS))
        .isEmpty();
  }

  @Test
  void givenExternalIcebergTable_whenReadSourceTable_thenReadsItUnderItsNamesInFlink() {
    var queryEngine = queryEngineReading(true);
    icebergEngine.addQueryEngine(queryEngine);
    var stage = new EngineStage("iceberg", icebergEngine);
    var options =
        Map.of("connector", "iceberg", "catalog-type", "hadoop", "warehouse", "s3://bucket/raw");
    var source = sourceTable("crm", "Readings", options, null);

    var table =
        (JdbcEngineCreateTable)
            icebergEngine
                .readSourceTable(stage, source, tableAnalysisStream, READINGS)
                .orElseThrow();

    assertThat(table.role()).isEqualTo(Role.SOURCE);
    assertThat(table.tableName()).isEqualTo("Readings");
    assertThat(table.logicalName()).isEqualTo("Readings");
    assertThat(table.tableAnalysis()).isSameAs(tableAnalysisStream);
    assertThat(table.table().getTableName()).isEqualTo("Readings");
    assertThat(table.table().getPrimaryKey()).contains(List.of("sensorid"));
    assertThat(table.table().getConnectorOptions())
        .containsEntry("catalog-database", "crm")
        .containsEntry("catalog-table", "Readings")
        .containsEntry("warehouse", "s3://bucket/raw");
    verify(queryEngine).readsSourceTable(table.table().getConnectorOptions(), false);
  }

  @Test
  void givenExternalIcebergTableWithCatalogNames_whenReadSourceTable_thenKeepsThem() {
    icebergEngine.addQueryEngine(queryEngineReading(true));
    var stage = new EngineStage("iceberg", icebergEngine);
    var options =
        Map.of(
            "connector", "iceberg",
            "catalog-database", "raw",
            "catalog-table", "sensor_readings");
    var source = sourceTable("crm", "Readings", options, null);

    var table =
        (JdbcEngineCreateTable)
            icebergEngine
                .readSourceTable(stage, source, tableAnalysisStream, READINGS)
                .orElseThrow();

    assertThat(table.tableName()).isEqualTo("sensor_readings");
    assertThat(table.table().getConnectorOptions())
        .containsEntry("catalog-database", "raw")
        .containsEntry("catalog-table", "sensor_readings");
  }

  @Test
  void givenExternalIcebergTableAQueryEngineCannotReach_whenReadSourceTable_thenEmpty() {
    icebergEngine.addQueryEngine(queryEngineReading(false));
    var stage = new EngineStage("iceberg", icebergEngine);
    var source = sourceTable("crm", "Readings", Map.of("connector", "iceberg"), null);

    assertThat(icebergEngine.readSourceTable(stage, source, tableAnalysisStream, READINGS))
        .isEmpty();
  }

  @Test
  void givenExternalIcebergTableAndNoQueryEngine_whenReadSourceTable_thenEmpty() {
    var stage = new EngineStage("iceberg", icebergEngine);
    var source = sourceTable("crm", "Readings", Map.of("connector", "iceberg"), null);

    assertThat(icebergEngine.readSourceTable(stage, source, tableAnalysisStream, READINGS))
        .isEmpty();
  }

  @Test
  void givenExternalTableOfAnotherConnector_whenReadSourceTable_thenEmpty() {
    var queryEngine = queryEngineReading(true);
    icebergEngine.addQueryEngine(queryEngine);
    var stage = new EngineStage("iceberg", icebergEngine);
    var source = sourceTable("crm", "Readings", Map.of("connector", "kafka"), null);

    assertThat(icebergEngine.readSourceTable(stage, source, tableAnalysisStream, READINGS))
        .isEmpty();
    verify(queryEngine, never()).readsSourceTable(any(), anyBoolean());
  }

  /** The columns of the Readings table, whose primary key is its first column. */
  private static final RelDataType READINGS =
      new TypeFactory()
          .builder()
          .add("sensorid", SqlTypeName.BIGINT)
          .add("temperature", SqlTypeName.DOUBLE)
          .build();

  /** The analysis of the {@code CREATE TABLE} of a source in the database of its script. */
  private static TableAnalysis sourceTable(
      String database, String name, Map<String, String> options, MutationTable mutation) {
    var schema =
        ResolvedSchema.of(
            Column.physical("sensorid", DataTypes.BIGINT().notNull()),
            Column.physical("temperature", DataTypes.DOUBLE()));
    return TableAnalysis.makeRootSourceTable(
        ObjectIdentifier.of("default_catalog", database, name),
        new SourceSinkTableAnalysis(
            new FlinkConnectorConfigWrapper(options, Optional.empty()), schema, mutation),
        TableType.STREAM,
        PrimaryKeyMap.of(List.of(0)),
        TableTags.EMPTY);
  }

  private static MutationTable mutation(ExecutionStage stage, JdbcEngineCreateTable table) {
    return MutationTable.builder().stage(stage).createTable(table).inputDataType(READINGS).build();
  }

  private static DuckDBEngine queryEngineReading(boolean readsSourceTables) {
    var queryEngine = mock(DuckDBEngine.class);
    when(queryEngine.getName()).thenReturn("duckdb");
    lenient().when(queryEngine.readsSourceTable(any(), anyBoolean())).thenReturn(readsSourceTables);
    return queryEngine;
  }

  private void setupMutationConnectorOptions(Map<String, String> options) {
    when(mockMutationConnectorConf.toMapWithSubstitution(any(ConnectorConf.Context.class)))
        .thenReturn(new TreeMap<>(options));
  }
}
