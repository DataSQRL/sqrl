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
package com.datasqrl.compile;

import static org.assertj.core.api.Assertions.assertThat;

import com.datasqrl.compile.CompilerContexts.Directories;
import com.datasqrl.config.SqrlConstants;
import com.datasqrl.config.WorkspacePaths;
import com.datasqrl.engine.stream.flink.FlinkStreamEngine;
import com.datasqrl.error.ErrorCollector;
import com.datasqrl.packager.Packager;
import com.datasqrl.plan.MainScript;
import com.datasqrl.plan.validate.ExecutionGoal;
import com.datasqrl.planner.SqlScriptPlanner;
import com.datasqrl.planner.Sqrl2FlinkSQLTranslator;
import com.datasqrl.planner.coverage.CoverageCollector;
import com.datasqrl.planner.coverage.CoverageCondition;
import com.datasqrl.planner.coverage.CoverageCounters;
import com.datasqrl.planner.dag.nodes.TableFunctionNode;
import com.datasqrl.planner.tables.SqrlTableFunction;
import com.datasqrl.util.ConfigLoaderUtils;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CoverageCollectorTest {

  private static final String PACKAGE =
      """
      {
        "version": "1",
        "enabled-engines": ["flink"],
        "script": {"main": "main.sqrl"}
      }
      """;

  private static final String MAIN =
      """
      Orders := SELECT * FROM (VALUES (1, 5.0), (2, 50.0), (3, 500.0)) AS t (id, amount);
      Customers := SELECT * FROM (VALUES (1, 'a'), (7, 'b')) AS t (cid, name);

      Big := SELECT id, amount FROM Orders
        WHERE amount > 10 AND id < 100;
      Sized := SELECT id, CASE WHEN amount > 1000 THEN 'huge' ELSE 'small' END AS size
        FROM Orders;
      Matched := SELECT o.id, c.name FROM Orders o JOIN Customers c ON o.id = c.cid WHERE c.cid > 1;
      Totals := SELECT id, SUM(amount) AS total FROM Orders GROUP BY id HAVING SUM(amount) > 20;
      ById(minId INT NOT NULL) := SELECT * FROM Orders WHERE id >= :minId AND amount < 100;
      BigById(minId INT NOT NULL) := SELECT * FROM Big WHERE id >= :minId;

      EXPORT Big TO print.Big;
      """;

  @TempDir Path project;

  private final ErrorCollector errors = ErrorCollector.root();

  @BeforeEach
  void setUp() throws IOException {
    Files.writeString(project.resolve("package.json"), PACKAGE);
    Files.writeString(project.resolve("main.sqrl"), MAIN);
  }

  @Test
  void givenScript_whenInstrumented_thenCollectsTheAtomicConditionsOfTheDefinitions() {
    var conditions = compile().conditions();

    assertThat(conditions)
        .extracting(
            c ->
                "%s %s:%d %s [%s] %s %s"
                    .formatted(
                        c.id(),
                        c.file(),
                        c.line(),
                        c.definition(),
                        c.kind(),
                        c.condition(),
                        c.instrumented()))
        .containsExactly(
            "c1 main.sqrl:5 Big [WHERE] amount > 10 true",
            "c2 main.sqrl:5 Big [WHERE] id < 100 true",
            "c3 main.sqrl:6 Sized [CASE] amount > 1000 true",
            "c4 main.sqrl:8 Matched [JOIN] o.id = c.cid true",
            "c5 main.sqrl:8 Matched [WHERE] c.cid > 1 true",
            "c6 main.sqrl:9 Totals [HAVING] SUM(amount) > 20 true",
            "c7 main.sqrl:10 ById [WHERE] amount < 100 true");
  }

  @Test
  void givenTestsThatReadFunctions_whenAdded_thenFilterFalseBranchesNeedATestReadingTheInput() {
    var compiled = compile();
    var testReads =
        Map.of("bigById", compiled.functions("BigById"), "byId", compiled.functions("ById"));

    assertThat(compiled.collector().withTests(compiled.conditions(), testReads))
        .extracting(c -> c.id() + " " + c.trueTests() + " " + c.falseTests())
        .containsExactly(
            "c1 [bigById] [byId]",
            "c2 [bigById] [byId]",
            "c3 [] []",
            "c4 [] []",
            "c5 [] []",
            "c6 [] []",
            "c7 [byId] [bigById]");
  }

  @Test
  void givenInstrumentedJob_whenRun_thenCountsTheRowsOfEachBranch() throws Exception {
    var compiled = compile();

    CoverageCounters.reset();
    var tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
    var statements = compiled.flinkSql();
    for (var i = 0; i < statements.size() - 1; i++) {
      tEnv.executeSql(statements.get(i));
    }
    tEnv.executeSql(statements.get(statements.size() - 1)).await();

    assertThat(compiled.conditions())
        .extracting(
            c ->
                c.id()
                    + " "
                    + CoverageCounters.get(c.trueKey())
                    + "/"
                    + CoverageCounters.get(c.falseKey()))
        .containsExactly("c1 2/1", "c2 3/0", "c3 0/3", "c4 1/2", "c5 0/1", "c6 2/1", "c7 2/1");
  }

  private record Compiled(
      List<CoverageCondition> conditions,
      List<String> flinkSql,
      CoverageCollector collector,
      List<SqrlTableFunction> allFunctions) {

    List<SqrlTableFunction> functions(String name) {
      return allFunctions.stream()
          .filter(function -> function.getFullPath().getDisplay().equals(name))
          .toList();
    }
  }

  /** Plans the main script like {@link CompilationProcess} for a test with coverage. */
  private Compiled compile() {
    var config =
        ConfigLoaderUtils.loadUnresolvedConfig(errors, List.of(project.resolve("package.json")));
    var buildDir = project.resolve(SqrlConstants.BUILD_DIR_NAME);
    var dirs =
        new Directories(
            project, project, buildDir, buildDir, buildDir.resolve(SqrlConstants.DEPLOY_DIR_NAME));
    try (var context = CompilerContexts.create(errors, dirs, config, ExecutionGoal.TEST, false)) {
      context.getBean(Packager.class).preprocess(errors);
      var planner = context.getBean(SqlScriptPlanner.class);
      var collector = new CoverageCollector(buildDir);
      planner.setListener(collector);
      try (var translator =
          new Sqrl2FlinkSQLTranslator(
              context.getBean(WorkspacePaths.class),
              (FlinkStreamEngine) planner.getStreamStage().engine(),
              config.getCompilerConfig(),
              errors)) {
        planner.planMain(context.getBean(MainScript.class), Optional.empty(), translator);
        var conditions = collector.instrument(translator);
        var functions =
            planner
                .getDagBuilder()
                .getDag()
                .allNodesByClass(TableFunctionNode.class)
                .map(TableFunctionNode::getFunction)
                .toList();
        return new Compiled(
            conditions, translator.compileFlinkPlan().getFlinkSql(), collector, functions);
      }
    }
  }
}
