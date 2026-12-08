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
package com.datasqrl.calcite.function;

import com.datasqrl.calcite.Dialect;
import com.datasqrl.calcite.convert.ExpressionTransform;
import com.datasqrl.function.translation.SqlTranslation;
import java.util.List;
import org.apache.calcite.sql.SqlOperator;

/**
 * Rewrites the calls of a function for a database dialect in the expressions of the plan. {@link
 * com.datasqrl.calcite.OperatorRuleTransformer} applies the transforms to every node of the plan
 * and of its subqueries. Make sure you annotate your implementation with @AutoService for it to be
 * discovered.
 *
 * <p>Simpler transformations that only require changing the function name and/or arguments should
 * be implemented via {@link SqlTranslation}.
 */
public interface OperatorRuleTransform {
  /**
   * Returns the transforms that rewrite the function in the dialect, applied in this order. The
   * operator may differ from the one this transform is registered for, since the function may be
   * delegated.
   */
  List<ExpressionTransform> transform(SqlOperator operator /* todo engine capabilities*/);

  Dialect getDialect();

  /**
   * @return The name of the operator that is being rewritten
   */
  String getRuleOperatorName();
}
