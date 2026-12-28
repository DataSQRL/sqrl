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
package com.datasqrl.calcite.dialect;

import static org.assertj.core.api.Assertions.assertThat;

import com.datasqrl.calcite.type.TypeFactory;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class DuckDbSqlDialectTest {

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {"5 | 2", "19 | 7", "20 | 2", "38 | 7", "38 | 38"})
  void givenDecimal_whenGetCastSpec_thenKeepsPrecisionAndScale(int precision, int scale) {
    var decimal = TypeFactory.getTypeFactory().createSqlType(SqlTypeName.DECIMAL, precision, scale);

    var castSpec = DuckDbSqlDialect.DEFAULT.getCastSpec(decimal);

    assertThat(castSpec.toSqlString(DuckDbSqlDialect.DEFAULT).getSql())
        .isEqualTo("DECIMAL(%d, %d)".formatted(precision, scale));
  }
}
