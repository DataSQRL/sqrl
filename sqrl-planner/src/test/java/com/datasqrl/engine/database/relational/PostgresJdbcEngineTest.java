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

import static com.datasqrl.flinkrunner.connector.postgresql.jdbc.SqrlPostgresOptions.SINK_ON_CONFLICT;
import static com.datasqrl.flinkrunner.connector.postgresql.jdbc.SqrlPostgresOptions.SINK_ON_CONFLICT_COLUMN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datasqrl.config.ConnectorConf;
import com.datasqrl.config.ConnectorFactoryFactory;
import com.datasqrl.config.PackageJson;
import com.datasqrl.io.tables.TableType;
import com.datasqrl.planner.analyzer.TableAnalysis;
import com.datasqrl.planner.tables.FlinkTableBuilder;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class PostgresJdbcEngineTest {

  private static final Map<String, String> CONNECTOR_OPTIONS =
      Map.of("connector", "jdbc-sqrl", "table-name", "Orders_1");

  @Mock private PackageJson packageJson;

  @Mock private ConnectorFactoryFactory connectorFactory;

  @Mock private ConnectorConf connectorConf;

  @Mock private TableAnalysis tableAnalysis;

  private PostgresJdbcEngine engine;

  @BeforeEach
  void setUp() {
    var engines = mock(PackageJson.EnginesConfig.class);
    when(packageJson.getEngines()).thenReturn(engines);
    when(engines.getEngineConfigOrEmpty("postgres"))
        .thenReturn(mock(PackageJson.EngineConfig.class));
    when(connectorFactory.getOptionalConfig("postgres")).thenReturn(Optional.of(connectorConf));

    engine = new PostgresJdbcEngine(packageJson, connectorFactory);
  }

  @ParameterizedTest
  @EnumSource(
      value = TableType.class,
      names = {"STREAM", "VERSIONED_STATE", "STATE"})
  void givenTableWithRowTime_whenCreateTable_thenSetsNoConflictAction(TableType type) {
    setConnectorOptions(CONNECTOR_OPTIONS);
    lenient().when(tableAnalysis.getType()).thenReturn(type);
    lenient().when(tableAnalysis.getRowTime()).thenReturn(Optional.of(2));

    var table = engine.createTable(null, "Orders", tableBuilder(), null, tableAnalysis);

    assertThat(table.table().getConnectorOptions())
        .containsAllEntriesOf(CONNECTOR_OPTIONS)
        .doesNotContainKeys(SINK_ON_CONFLICT.key(), SINK_ON_CONFLICT_COLUMN.key());
  }

  @Test
  void givenMostRecentDistinct_whenCreateMostRecentDistinctTable_thenGuardsOnRowTime() {
    setConnectorOptions(CONNECTOR_OPTIONS);
    setRowTime("updatedAt");

    var table =
        engine.createMostRecentDistinctTable(null, "Orders", tableBuilder(), null, tableAnalysis);

    assertThat(table.table().getConnectorOptions())
        .containsAllEntriesOf(CONNECTOR_OPTIONS)
        .containsEntry(SINK_ON_CONFLICT.key(), "TIMESTAMP")
        .containsEntry(SINK_ON_CONFLICT_COLUMN.key(), "updatedAt");
  }

  @Test
  void givenConfiguredConflictAction_whenCreateMostRecentDistinctTable_thenKeepsConfiguredAction() {
    var options = new TreeMap<>(CONNECTOR_OPTIONS);
    options.put(SINK_ON_CONFLICT.key(), "UPDATE");
    setConnectorOptions(options);
    setRowTime("updatedAt");

    var table =
        engine.createMostRecentDistinctTable(null, "Orders", tableBuilder(), null, tableAnalysis);

    assertThat(table.table().getConnectorOptions())
        .containsEntry(SINK_ON_CONFLICT.key(), "UPDATE")
        .doesNotContainKey(SINK_ON_CONFLICT_COLUMN.key());
  }

  @Test
  void givenNoRowTime_whenCreateMostRecentDistinctTable_thenSetsNoConflictAction() {
    setConnectorOptions(CONNECTOR_OPTIONS);
    when(tableAnalysis.getRowTime()).thenReturn(Optional.empty());

    var table =
        engine.createMostRecentDistinctTable(null, "Orders", tableBuilder(), null, tableAnalysis);

    assertThat(table.table().getConnectorOptions())
        .doesNotContainKeys(SINK_ON_CONFLICT.key(), SINK_ON_CONFLICT_COLUMN.key());
  }

  private void setConnectorOptions(Map<String, String> options) {
    when(connectorConf.toMapWithSubstitution(any(ConnectorConf.Context.class)))
        .thenReturn(new TreeMap<>(options));
  }

  private void setRowTime(String columnName) {
    var field = mock(RelDataTypeField.class);
    when(field.getName()).thenReturn(columnName);
    when(tableAnalysis.getRowTime()).thenReturn(Optional.of(2));
    when(tableAnalysis.getField(2)).thenReturn(field);
  }

  private static FlinkTableBuilder tableBuilder() {
    return new FlinkTableBuilder().setName("Orders_1").setPrimaryKey(List.of("id"));
  }
}
