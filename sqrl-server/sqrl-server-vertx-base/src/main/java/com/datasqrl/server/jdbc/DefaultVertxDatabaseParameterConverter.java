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
package com.datasqrl.server.jdbc;

import com.datasqrl.server.util.SqlTypeConverter;
import io.vertx.sqlclient.data.NullValue;
import java.util.Optional;

final class DefaultVertxDatabaseParameterConverter implements VertxDatabaseParameterConverter {

  @Override
  public Object convert(Object param, Optional<String> sqlType, Optional<String> elementSqlType) {
    if (param instanceof Object[]) {
      return param;
    }
    if (param == null && sqlType.isPresent()) {
      return NullValue.of(SqlTypeConverter.sqlTypeNameToJavaClass(sqlType.get()));
    }
    return sqlType.map(type -> SqlTypeConverter.convert(param, type)).orElse(param);
  }
}
