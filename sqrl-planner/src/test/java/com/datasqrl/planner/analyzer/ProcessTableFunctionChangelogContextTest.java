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
package com.datasqrl.planner.analyzer;

import static org.assertj.core.api.Assertions.assertThat;

import com.datasqrl.io.tables.TableType;
import java.util.List;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.calcite.FlinkTypeSystem;
import org.apache.flink.table.planner.calcite.RexTableArgCall;
import org.apache.flink.table.planner.calcite.RexTableArgCall.SortOrder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.EnumSource.Mode;

class ProcessTableFunctionChangelogContextTest {

  private final FlinkTypeFactory typeFactory =
      new FlinkTypeFactory(getClass().getClassLoader(), FlinkTypeSystem.INSTANCE);
  private final RexBuilder rexBuilder = new RexBuilder(typeFactory);
  private final RelDataType rowType =
      typeFactory.builder().add("id", typeFactory.createSqlType(SqlTypeName.BIGINT)).build();

  @ParameterizedTest
  @EnumSource(
      value = TableType.class,
      names = {"STREAM", "STATIC"})
  void givenInsertOnlyInput_whenGetTableChangelogMode_thenInsertOnly(TableType inputType) {
    var changelogContext = contextWithOneTableArgument(inputType);

    assertThat(changelogContext.getTableChangelogMode(0)).isEqualTo(ChangelogMode.insertOnly());
  }

  @ParameterizedTest
  @EnumSource(
      value = TableType.class,
      mode = Mode.EXCLUDE,
      names = {"STREAM", "STATIC"})
  void givenChangingInput_whenGetTableChangelogMode_thenAllChanges(TableType inputType) {
    var changelogContext = contextWithOneTableArgument(inputType);

    assertThat(changelogContext.getTableChangelogMode(0)).isEqualTo(ChangelogMode.all());
  }

  @Test
  void givenTableArguments_whenGetTableChangelogMode_thenUsesInputOfEachArgument() {
    var changelogContext =
        new ProcessTableFunctionChangelogContext(
            List.of(scalarArgument(), tableArgument(1), tableArgument(0)),
            List.of(TableType.STATE, TableType.STREAM));

    assertThat(changelogContext.getTableChangelogMode(1)).isEqualTo(ChangelogMode.insertOnly());
    assertThat(changelogContext.getTableChangelogMode(2)).isEqualTo(ChangelogMode.all());
  }

  @Test
  void givenScalarArgument_whenGetTableChangelogMode_thenNull() {
    var changelogContext =
        new ProcessTableFunctionChangelogContext(
            List.of(tableArgument(0), scalarArgument()), List.of(TableType.STREAM));

    assertThat(changelogContext.getTableChangelogMode(1)).isNull();
  }

  @Test
  void givenPositionOutsideArguments_whenGetTableChangelogMode_thenNull() {
    var changelogContext = contextWithOneTableArgument(TableType.STREAM);

    assertThat(changelogContext.getTableChangelogMode(-1)).isNull();
    assertThat(changelogContext.getTableChangelogMode(1)).isNull();
  }

  @Test
  void givenAnyInput_whenGetRequiredChangelogMode_thenAllChanges() {
    var changelogContext = contextWithOneTableArgument(TableType.STREAM);

    assertThat(changelogContext.getRequiredChangelogMode()).isEqualTo(ChangelogMode.all());
  }

  private ProcessTableFunctionChangelogContext contextWithOneTableArgument(TableType inputType) {
    return new ProcessTableFunctionChangelogContext(List.of(tableArgument(0)), List.of(inputType));
  }

  private RexNode tableArgument(int inputIndex) {
    return new RexTableArgCall(rowType, inputIndex, new int[0], new int[0], new SortOrder[0]);
  }

  private RexNode scalarArgument() {
    return rexBuilder.makeLiteral("policy");
  }
}
