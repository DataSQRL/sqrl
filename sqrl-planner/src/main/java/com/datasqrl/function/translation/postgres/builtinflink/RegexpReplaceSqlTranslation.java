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

import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.call;
import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.string;

import com.datasqrl.function.CalciteFunctionUtil;
import com.datasqrl.function.translation.PostgresSqlTranslation;
import com.datasqrl.function.translation.SqlTranslation;
import com.google.auto.service.AutoService;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlCharStringLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlWriter;

/**
 * Writes Flink's {@code REGEXP_REPLACE(string, regex, replacement)} with the {@code g} flag, as
 * Flink replaces every match. Flink takes the replacement literally, so its backslashes are escaped
 * for Postgres, which reads {@code \1}, {@code \&} and {@code \\} in it.
 */
@AutoService(SqlTranslation.class)
public class RegexpReplaceSqlTranslation extends PostgresSqlTranslation {

  public RegexpReplaceSqlTranslation() {
    super(CalciteFunctionUtil.lightweightOp("REGEXP_REPLACE"));
  }

  @Override
  public void unparse(SqlCall call, SqlWriter writer, int leftPrec, int rightPrec) {
    CalciteFunctionUtil.writeFunction(
        "regexp_replace",
        writer,
        call.operand(0),
        call.operand(1),
        literalReplacement(call.operand(2)),
        string("g"));
  }

  private static SqlNode literalReplacement(SqlNode replacement) {
    if (replacement instanceof SqlCharStringLiteral literal) {
      return string(literal.toValue().replace("\\", "\\\\"));
    }

    return call("replace", replacement, string("\\"), string("\\\\"));
  }
}
