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
package com.datasqrl.planner;

import com.datasqrl.calcite.SqrlRexUtil;
import com.datasqrl.calcite.SqrlRexUtil.RexFinder;
import com.datasqrl.error.ErrorCode;
import com.datasqrl.error.ErrorCollector;
import java.util.Optional;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.sql.SqlOperator;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.abilities.SupportsSourceWatermark;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.planner.plan.nodes.calcite.WatermarkAssigner;
import org.apache.flink.table.planner.plan.schema.TableSourceTable;
import org.apache.flink.table.planner.utils.ShortcutUtils;

/**
 * Fails a table whose {@code SOURCE_WATERMARK()} declaration Flink does not hand to the connector.
 * The function has no runtime implementation, so Flink then fails the job on the first record that
 * it reads from the table.
 *
 * <p>Flink hands the declaration to the connector on the conditions of its {@code
 * PushWatermarkIntoTableSourceScanRuleBase}: the function is the whole watermark expression, and
 * the table source implements {@link SupportsSourceWatermark}.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
final class SourceWatermarkValidator {

  private static final RexFinder<?> SOURCE_WATERMARK_CALL =
      SqrlRexUtil.findFunction(SourceWatermarkValidator::isSourceWatermark);

  /**
   * Reports the error without ending the planning of the statement, so that the statements that
   * read the table are planned and report their own errors only.
   *
   * @param tablePlan the plan that reads the table. It has a watermark assigner only in streaming
   *     mode, since Flink ignores the watermark of a table in batch mode.
   * @param tableName the name of the table in its {@code CREATE TABLE} statement
   * @param connector the name of the connector of the table
   * @param errors the errors of that statement
   */
  static void validate(
      RelNode tablePlan, String tableName, String connector, ErrorCollector errors) {

    if (tablePlan instanceof WatermarkAssigner assigner
        && SOURCE_WATERMARK_CALL.foundIn(assigner.watermarkExpr())) {
      checkDeclaration(assigner, tableName, connector, errors.abortOnFatal(false));
    }

    tablePlan.getInputs().forEach(input -> validate(input, tableName, connector, errors));
  }

  private static void checkDeclaration(
      WatermarkAssigner assigner, String tableName, String connector, ErrorCollector errors) {

    var isWholeExpression =
        assigner.watermarkExpr() instanceof RexCall call && isSourceWatermark(call.getOperator());
    if (!isWholeExpression) {
      errors.fatal(
          ErrorCode.INVALID_SOURCE_WATERMARK,
          "Table '%s' uses SOURCE_WATERMARK() as a part of its watermark expression, but the"
              + " function must be the whole expression",
          tableName);
      return;
    }

    var supportsSourceWatermark =
        findTableSource(assigner).filter(SupportsSourceWatermark.class::isInstance).isPresent();
    if (!supportsSourceWatermark) {
      errors.fatal(
          ErrorCode.INVALID_SOURCE_WATERMARK,
          "Table '%s' declares its watermark as SOURCE_WATERMARK(), but the '%s' connector does"
              + " not generate source watermarks",
          tableName,
          connector);
    }
  }

  private static boolean isSourceWatermark(SqlOperator operator) {
    return ShortcutUtils.unwrapFunctionDefinition(operator)
        == BuiltInFunctionDefinitions.SOURCE_WATERMARK;
  }

  private static Optional<DynamicTableSource> findTableSource(RelNode plan) {
    if (plan instanceof TableScan scan) {
      return Optional.ofNullable(scan.getTable().unwrap(TableSourceTable.class))
          .map(TableSourceTable::tableSource);
    }

    return plan.getInputs().stream()
        .map(SourceWatermarkValidator::findTableSource)
        .flatMap(Optional::stream)
        .findFirst();
  }
}
