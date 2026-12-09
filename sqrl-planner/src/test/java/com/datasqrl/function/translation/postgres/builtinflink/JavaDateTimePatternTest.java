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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class JavaDateTimePatternTest {

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      quoteCharacter = '`',
      value = {
        "yyyy-MM-dd HH:mm:ss | YYYY-MM-DD HH24:MI:SS",
        "yyyy-MM-dd'T'HH:mm:ss.SSS | YYYY-MM-DD\"T\"HH24:MI:SS.FF3",
        "yyMMdd | YYMMDD",
        "y-M-d H:m:s | FMYYYY-FMMM-FMDD FMHH24:FMMI:FMSS",
        "`EEEE, MMMM d, yyyy h:mm a` | `FMDay, FMMonth FMDD, YYYY FMHH12:MI AM`",
        "EEE dd MMM | Dy DD Mon",
        "D DDD Q | FMDDD DDD Q",
        "ss.SSSSSSSSS | SS.FF6000",
        "ddEEE | DD\"\"Dy",
        "`'o''clock' h` | `\"o'clock \"FMHH12`",
        "'' | '",
        "`'say \"hi\"'` | `\"say \\\"hi\\\"\"`",
      })
  void givenJavaPattern_whenToPostgres_thenReturnsToCharPattern(String pattern, String expected) {
    assertThat(JavaDateTimePattern.toPostgres(pattern)).isEqualTo(expected);
  }

  @ParameterizedTest
  @ValueSource(strings = {"YYYY", "w", "G", "VV", "z", "XXX", "n", "MMMMM", "dd[", "'open"})
  void givenPatternPostgresCantFormat_whenToPostgres_thenThrows(String pattern) {
    assertThatThrownBy(() -> JavaDateTimePattern.toPostgres(pattern))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(pattern);
  }
}
