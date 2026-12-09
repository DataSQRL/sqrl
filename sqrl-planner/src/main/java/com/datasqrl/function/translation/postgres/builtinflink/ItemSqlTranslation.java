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
import com.google.auto.service.AutoService;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;

/**
 * Writes the element access {@code container[index]} with the container in parentheses unless it's
 * a column: Postgres reads {@code ARRAY['a', 'b'][2]} or {@code f(x)[2]} as a syntax error.
 */
@AutoService(SqlTranslation.class)
public class ItemSqlTranslation extends PostgresSqlTranslation {

  public ItemSqlTranslation() {
    super(SqlStdOperatorTable.ITEM);
  }

  @Override
  public void unparse(SqlCall call, SqlWriter writer, int leftPrec, int rightPrec) {
    var container = call.operand(0);
    if (container instanceof SqlIdentifier) {
      container.unparse(writer, 0, 0);
    } else {
      var parentheses = writer.startList("(", ")");
      container.unparse(writer, 0, 0);
      writer.endList(parentheses);
    }

    var brackets = writer.startList("[", "]");
    call.operand(1).unparse(writer, 0, 0);
    writer.endList(brackets);
  }
}
