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
import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.intValue;
import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.number;
import static com.datasqrl.function.translation.postgres.builtinflink.PostgresSqlNodes.string;

import com.datasqrl.function.CalciteFunctionUtil;
import com.datasqrl.function.translation.PostgresSqlTranslation;
import com.datasqrl.function.translation.SqlTranslation;
import com.google.auto.service.AutoService;
import java.util.List;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;

/**
 * Writes Flink's {@code SHA2(string, hashLength)} as the hex-encoded pgcrypto digest of that
 * length: 224, 256, 384 or 512.
 */
@AutoService(SqlTranslation.class)
public class Sha2SqlTranslation extends PostgresSqlTranslation {

  private static final List<Integer> HASH_LENGTHS = List.of(224, 256, 384, 512);

  public Sha2SqlTranslation() {
    super(CalciteFunctionUtil.lightweightOp("SHA2"));
  }

  @Override
  public void unparse(SqlCall call, SqlWriter writer, int leftPrec, int rightPrec) {
    var string = call.operand(0);
    var hashLength = call.operand(1);
    var literalLength = intValue(hashLength);
    if (literalLength.isPresent()) {
      var length = literalLength.get();
      if (!HASH_LENGTHS.contains(length)) {
        throw new IllegalArgumentException(
            "SHA2 supports the hash lengths %s, not %d".formatted(HASH_LENGTHS, length));
      }
      sha(string, length).unparse(writer, leftPrec, rightPrec);
      return;
    }

    var whens = new SqlNodeList(SqlParserPos.ZERO);
    var thens = new SqlNodeList(SqlParserPos.ZERO);
    for (var length : HASH_LENGTHS) {
      whens.add(number(length));
      thens.add(sha(string, length));
    }
    SqlStdOperatorTable.CASE
        .createCall(
            null,
            SqlParserPos.ZERO,
            hashLength,
            whens,
            thens,
            SqlLiteral.createNull(SqlParserPos.ZERO))
        .unparse(writer, leftPrec, rightPrec);
  }

  /** {@code encode(digest(string, 'sha<length>'), 'hex')}. */
  private static SqlNode sha(SqlNode string, int length) {
    return call("encode", call("digest", string, string("sha" + length)), string("hex"));
  }
}
