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

import com.datasqrl.function.translation.PostgresSqlTranslation;
import com.datasqrl.function.translation.SqlTranslation;
import com.datasqrl.function.translation.postgres.builtinflink.PostgresArraySql.Filter;
import com.google.auto.service.AutoService;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlWriter;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;

/**
 * Writes Flink's {@code ARRAY_EXCEPT(array1, array2)}: the distinct elements of {@code array1} that
 * aren't in {@code array2}, in the order they first occur.
 */
@AutoService(SqlTranslation.class)
public class ArrayExceptSqlTranslation extends PostgresSqlTranslation {

  public ArrayExceptSqlTranslation() {
    super(BuiltInFunctionDefinitions.ARRAY_EXCEPT);
  }

  @Override
  public void unparse(SqlCall call, SqlWriter writer, int leftPrec, int rightPrec) {
    var arrays = call.getOperandList();
    PostgresArraySql.writeNullIfAnyNull(
        writer,
        arrays,
        () ->
            PostgresArraySql.writeDistinct(
                writer, arrays.get(0), Filter.NOT_IN_OTHER, arrays.get(1)));
  }
}
