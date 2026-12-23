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
package com.datasqrl.calcite.expand;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class RelationAliasExpanderTest {

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      quoteCharacter = '~',
      value = {
        "SELECT b.userId, u.+ FROM user u JOIN b|SELECT b.userId, u.`+` FROM user u JOIN b",
        "SELECT `order`.+ FROM o `order`|SELECT `order`.`+` FROM o `order`",
        "SELECT u.+, b.+ FROM u, b|SELECT u.`+`, b.`+` FROM u, b",
        "SELECT 1.+2, x + 1 FROM t|SELECT 1.+2, x + 1 FROM t",
        "SELECT 'u.+', \"u.+\" FROM t|SELECT 'u.+', \"u.+\" FROM t",
        "SELECT 'it''s u.+' FROM t|SELECT 'it''s u.+' FROM t",
        "SELECT a -- u.+|SELECT a -- u.+",
        "SELECT /* u.+ */ a|SELECT /* u.+ */ a",
        "SELECT `u.+` FROM t|SELECT `u.+` FROM t"
      })
  void givenSql_whenQuoteRemainingColumnsWildcards_thenOnlyAliasWildcardsAreQuoted(
      String sql, String expected) {
    assertThat(RelationAliasExpander.quoteRemainingColumnsWildcards(sql)).isEqualTo(expected);
  }
}
