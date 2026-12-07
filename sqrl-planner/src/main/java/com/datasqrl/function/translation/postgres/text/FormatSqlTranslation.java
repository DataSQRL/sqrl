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
package com.datasqrl.function.translation.postgres.text;

import static com.datasqrl.function.CalciteFunctionUtil.lightweightOp;

import com.datasqrl.function.CalciteFunctionUtil;
import com.datasqrl.function.translation.PostgresSqlTranslation;
import com.datasqrl.function.translation.SqlTranslation;
import com.google.auto.service.AutoService;
import java.util.ArrayList;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;

/**
 * The stdlib function {@code format} and Postgres' {@code format} both fill the {@code %s}
 * placeholders of a template. The stdlib function writes a null argument as {@code null}, like
 * Java's {@code String.format}, and Postgres writes it as an empty string, so each argument gets a
 * {@code COALESCE(argument, 'null')}. It is written directly, since a call of an operator with this
 * name would be translated again.
 */
@AutoService(SqlTranslation.class)
public class FormatSqlTranslation extends PostgresSqlTranslation {

  public FormatSqlTranslation() {
    super(lightweightOp("format"));
  }

  @Override
  public void unparse(SqlCall call, SqlWriter writer, int leftPrec, int rightPrec) {
    var operands = call.getOperandList();
    var nullText = SqlLiteral.createCharString("null", SqlParserPos.ZERO);
    var written = new ArrayList<SqlNode>();
    written.add(operands.get(0));
    operands.stream()
        .skip(1)
        .map(
            argument ->
                SqlStdOperatorTable.COALESCE.createCall(SqlParserPos.ZERO, argument, nullText))
        .forEach(written::add);
    CalciteFunctionUtil.writeFunction("format", writer, written);
  }
}
