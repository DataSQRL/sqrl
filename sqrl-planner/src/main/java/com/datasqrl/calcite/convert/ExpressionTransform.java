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
package com.datasqrl.calcite.convert;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.tools.RelBuilder;

/**
 * Rewrites function calls in the expressions of a plan node for a database dialect, see {@link
 * com.datasqrl.calcite.OperatorRuleTransformer}.
 */
public interface ExpressionTransform {

  /** Returns the node with its expressions rewritten, or the same node if nothing changed. */
  RelNode apply(RelNode node, RelBuilder relBuilder);
}
