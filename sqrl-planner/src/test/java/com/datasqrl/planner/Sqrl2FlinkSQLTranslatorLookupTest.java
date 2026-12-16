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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datasqrl.config.PackageJson.CompilerConfig;
import com.datasqrl.config.WorkspacePaths;
import com.datasqrl.engine.stream.flink.FlinkStreamEngine;
import com.datasqrl.error.ErrorCollector;
import com.datasqrl.loaders.schema.SchemaLoader;
import com.datasqrl.planner.hint.HintsAndDoc;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import org.apache.calcite.sql.validate.SqlMoniker;
import org.apache.calcite.sql.validate.SqlMonikerType;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.functions.ScalarFunction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests the completion and function lookups of {@link Sqrl2FlinkSQLTranslator} for tools. */
class Sqrl2FlinkSQLTranslatorLookupTest {

  @TempDir Path workspace;

  private Sqrl2FlinkSQLTranslator translator;

  @BeforeEach
  void setUp() {
    var paths = new WorkspacePaths(workspace, workspace, workspace, workspace);
    var flink = mock(FlinkStreamEngine.class);
    when(flink.getExecutionMode()).thenReturn(RuntimeExecutionMode.STREAMING);
    when(flink.getBaseConfiguration()).thenReturn(new Configuration());
    when(flink.getStreamingSpecificConfig()).thenReturn(new Configuration());
    var config = mock(CompilerConfig.class);
    when(config.predicatePushdownRules()).thenReturn(PredicatePushdownRules.DEFAULT);
    translator = new Sqrl2FlinkSQLTranslator(paths, flink, config, ErrorCollector.root());
    translator.createTable(
        "CREATE TABLE Orders (id INT, amount DOUBLE) WITH ('connector'='datagen')",
        Optional.empty(),
        mock(SchemaLoader.class),
        HintsAndDoc.EMPTY,
        ErrorCollector.root());
    translator.addUserDefinedFunction("shout", Shout.class.getName(), false);
  }

  @AfterEach
  void tearDown() {
    translator.close();
  }

  @Test
  void givenPlannedTable_whenGetCompletionHintsInFromClause_thenSuggestsTable() {
    var replaced = new String[1];
    var sql = "SELECT * FROM ";

    var hints = translator.getCompletionHints(sql, sql.length(), replaced);

    assertThat(hints)
        .filteredOn(hint -> hint.getType() == SqlMonikerType.TABLE)
        .extracting(SqlMoniker::getFullyQualifiedNames)
        .containsExactly(List.of("default_catalog", "default_database", "Orders"));
    assertThat(replaced[0]).isEmpty();
  }

  @Test
  void givenPartialTableName_whenGetCompletionHints_thenSuggestsMatchingTableAndReplacedPrefix() {
    var replaced = new String[1];
    var sql = "SELECT * FROM Ord";

    var hints = translator.getCompletionHints(sql, sql.length(), replaced);

    assertThat(hints)
        .extracting(SqlMoniker::getType, SqlMoniker::getFullyQualifiedNames)
        .containsExactly(
            tuple(SqlMonikerType.TABLE, List.of("default_catalog", "default_database", "Orders")));
    assertThat(replaced[0]).isEqualTo("Ord");
  }

  @Test
  void givenSelectListOfPlannedTable_whenGetCompletionHints_thenSuggestsItsColumns() {
    var sql = "SELECT  FROM Orders";

    var hints = translator.getCompletionHints(sql, "SELECT ".length(), new String[1]);

    assertThat(hints)
        .filteredOn(hint -> hint.getType() == SqlMonikerType.COLUMN)
        .extracting(SqlMoniker::toString)
        .containsExactlyInAnyOrder("id", "amount");
  }

  @Test
  void givenBuiltInAndUserDefinedFunctions_whenListFunctions_thenListsNamesCallableInSql() {
    var functions = translator.listFunctions();

    assertThat(functions)
        .contains("UPPER", "LEFT", "COALESCE", "STDDEV_POP", "TUMBLE", "shout")
        // Table API names of built-in functions, which SQL calls by their SQL names
        .doesNotContain("ifThenElse", "IFTHENELSE", "isNull", "ISNULL", "stddevPop", "STDDEVPOP")
        .allSatisfy(name -> assertThat(name).matches("[A-Za-z][A-Za-z0-9_]*"))
        .noneSatisfy(name -> assertThat(name).startsWith("AGG_"))
        .doesNotHaveDuplicates()
        .isSortedAccordingTo(String.CASE_INSENSITIVE_ORDER);
  }

  @Test
  void givenBuiltInFunctionWithTypeInference_whenFunctionSignatures_thenDescribesEachSignature() {
    assertThat(translator.functionSignatures("LEFT"))
        .containsExactly(List.of("<CHARACTER_STRING>", "<INTEGER_NUMERIC>"));
    assertThat(translator.functionSignatures("substring"))
        .containsExactly(
            List.of("<CHARACTER_STRING>", "<INTEGER>"),
            List.of("<CHARACTER_STRING>", "<INTEGER>", "<INTEGER>"));
  }

  @Test
  void givenFunctionOnlyDefinedByCalcite_whenFunctionSignatures_thenSplitsItsAllowedSignature() {
    // The comma in the parentheses does not separate parameters
    assertThat(translator.functionSignatures("SESSION"))
        .containsExactly(
            List.of(
                "TABLE table_name [PARTITION BY (keycols, ...)]",
                "DESCRIPTOR(timecol)",
                "datetime interval"));
  }

  @Test
  void givenUserDefinedFunction_whenFunctionSignatures_thenNamesItsParametersAndTypes() {
    assertThat(translator.functionSignatures("shout")).containsExactly(List.of("text STRING"));
    assertThat(translator.functionSignatures("SHOUT")).containsExactly(List.of("text STRING"));
  }

  @Test
  void givenUnknownFunction_whenFunctionSignatures_thenReturnsNone() {
    assertThat(translator.functionSignatures("no_such_function")).isEmpty();
  }

  @Test
  void givenUserDefinedFunction_whenFunctionClass_thenReturnsItsClass() {
    assertThat(translator.functionClass("shout")).contains(Shout.class.getName());
    assertThat(translator.functionClass("SHOUT")).contains(Shout.class.getName());
  }

  @Test
  void givenBuiltInOrUnknownFunction_whenFunctionClass_thenReturnsNone() {
    assertThat(translator.functionClass("UPPER")).isEmpty();
    assertThat(translator.functionClass("no_such_function")).isEmpty();
  }

  /** A user-defined function for the tests. */
  public static class Shout extends ScalarFunction {
    public String eval(String text) {
      return text == null ? null : text.toUpperCase() + "!";
    }
  }
}
