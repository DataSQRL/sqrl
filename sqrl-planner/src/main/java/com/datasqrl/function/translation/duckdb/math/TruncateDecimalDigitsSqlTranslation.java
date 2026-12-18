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
package com.datasqrl.function.translation.duckdb.math;

import com.datasqrl.calcite.function.OperatorRuleTransform;
import com.google.auto.service.AutoService;

/** Rewrites {@code TRUNCATE} of a {@code DECIMAL} to a number of digits that isn't a constant. */
@AutoService(OperatorRuleTransform.class)
public class TruncateDecimalDigitsSqlTranslation extends AbstractDecimalDigitsSqlTranslation {

  public TruncateDecimalDigitsSqlTranslation() {
    super("truncate");
  }
}
