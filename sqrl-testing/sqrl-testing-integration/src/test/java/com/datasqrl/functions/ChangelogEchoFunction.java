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
package com.datasqrl.functions;

import com.google.auto.service.AutoService;
import org.apache.flink.table.annotation.ArgumentHint;
import org.apache.flink.table.annotation.ArgumentTrait;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.functions.ChangelogFunction;
import org.apache.flink.table.functions.ProcessTableFunction;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;

/**
 * Process table function that emits the first column of each input row as a string, with the change
 * kind of the input row. It declares the changelog mode from its input: insert-only for an
 * insert-only input, else all changes. A row-semantic function must emit retractions, not upserts,
 * so it declares {@link ChangelogMode#all()} and not the changelog mode of the input.
 */
@AutoService(ProcessTableFunction.class)
@DataTypeHint("ROW<echo STRING>")
public class ChangelogEchoFunction extends ProcessTableFunction<Row> implements ChangelogFunction {

  public void eval(
      @ArgumentHint({
            ArgumentTrait.ROW_SEMANTIC_TABLE,
            ArgumentTrait.SUPPORT_UPDATES,
            ArgumentTrait.REQUIRE_UPDATE_BEFORE
          })
          Row input) {
    collect(Row.ofKind(input.getKind(), String.valueOf(input.getField(0))));
  }

  @Override
  public ChangelogMode getChangelogMode(ChangelogContext changelogContext) {
    return changelogContext.getTableChangelogMode(0).containsOnly(RowKind.INSERT)
        ? ChangelogMode.insertOnly()
        : ChangelogMode.all();
  }
}
