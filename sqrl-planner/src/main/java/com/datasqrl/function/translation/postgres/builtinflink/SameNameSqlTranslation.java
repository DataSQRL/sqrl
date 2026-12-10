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
package com.datasqrl.function.translation.postgres.builtinflink;

import com.datasqrl.function.CalciteFunctionUtil;
import com.datasqrl.function.translation.PostgresSqlTranslation;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlWriter;
import org.apache.flink.table.functions.FunctionDefinition;

/**
 * Writes a Flink function as the Postgres function of the same name, which behaves the same. The
 * translation marks the function as supported in Postgres.
 */
abstract class SameNameSqlTranslation extends PostgresSqlTranslation {

  private final String functionName;

  SameNameSqlTranslation(FunctionDefinition function, String functionName) {
    super(function);
    this.functionName = functionName;
  }

  @Override
  public void unparse(SqlCall call, SqlWriter writer, int leftPrec, int rightPrec) {
    CalciteFunctionUtil.writeFunction(functionName, writer, call);
  }
}
