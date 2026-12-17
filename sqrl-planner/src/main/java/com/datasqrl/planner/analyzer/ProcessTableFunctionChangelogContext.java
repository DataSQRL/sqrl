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

import com.datasqrl.io.tables.TableType;
import java.util.List;
import org.apache.calcite.rex.RexNode;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.functions.ChangelogFunction.ChangelogContext;
import org.apache.flink.table.planner.calcite.RexTableArgCall;

/**
 * The {@link ChangelogContext} that the planner gives a process table function to infer its
 * changelog mode before Flink plans the query. Flink builds the same context from the changelog
 * modes of the physical plan. This context derives them from the table types of the inputs.
 *
 * @param operands the operands of the function call, one for each argument position
 * @param inputTypes the table types of the inputs of the function call, by input index
 */
record ProcessTableFunctionChangelogContext(List<RexNode> operands, List<TableType> inputTypes)
    implements ChangelogContext {

  /** Returns null when the argument at the position is not a table, as Flink does. */
  @Override
  public ChangelogMode getTableChangelogMode(int pos) {
    if (pos < 0
        || pos >= operands.size()
        || !(operands.get(pos) instanceof RexTableArgCall tableArgument)) {
      return null;
    }
    return changelogModeOf(inputTypes.get(tableArgument.getInputIndex()));
  }

  /**
   * Returns {@link ChangelogMode#all()}: the planner sets the table type of the function result
   * before it knows the operators that consume the result.
   */
  @Override
  public ChangelogMode getRequiredChangelogMode() {
    return ChangelogMode.all();
  }

  /** A stream and static data only insert rows. Any other table can update and delete rows. */
  static ChangelogMode changelogModeOf(TableType tableType) {
    return switch (tableType) {
      case STREAM, STATIC -> ChangelogMode.insertOnly();
      default -> ChangelogMode.all();
    };
  }
}
