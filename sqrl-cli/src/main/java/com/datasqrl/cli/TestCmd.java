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
package com.datasqrl.cli;

import com.datasqrl.cli.output.TestOutputManager;
import com.datasqrl.config.ProjectPaths;
import com.datasqrl.config.SqrlConstants;
import com.datasqrl.env.GlobalEnvironmentStore;
import com.datasqrl.error.ErrorCollector;
import com.datasqrl.plan.validate.ExecutionGoal;
import com.datasqrl.util.ConfigLoaderUtils;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import org.apache.flink.configuration.ClusterOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MetricOptions;
import org.apache.flink.configuration.RestartStrategyOptions;
import picocli.CommandLine.Command;

@Command(
    name = "test",
    description = "Compiles, then tests a SQRL project.",
    mixinStandardHelpOptions = true,
    versionProvider = CliVersionProvider.class)
public class TestCmd extends AbstractCompileCmd {

  @Override
  protected void execute(ErrorCollector errors) throws Exception {
    // Skip execution in case we call the CMD from a test class, as it will be executed manually.
    if (cli.internalTestExec) {
      return;
    }

    var projectRoot = getProjectRoot();
    try (var outputMgr = new TestOutputManager(projectRoot)) {
      var formatter = getOutputFormatter();
      formatter.header("DataSQRL Test Execution");

      var targetDir = getTargetDir();
      var planDir = targetDir.resolve(SqrlConstants.PLAN_DIR);

      // Start services before testing
      formatter.sectionHeader("Initializing test environment");
      outputMgr.redirectStd();
      getOsProcessManager().startDependentServices(planDir);

      // Test
      var env = GlobalEnvironmentStore.getAll();
      var sqrlConfig = ConfigLoaderUtils.loadResolvedConfig(errors, getBuildDir());
      var flinkConfig = getFlinkConfig(planDir);

      var sqrlTest =
          new DatasqrlTest(
              new ProjectPaths(cli.workspaceDir, projectRoot),
              planDir,
              sqrlConfig,
              flinkConfig,
              env,
              outputMgr,
              formatter);
      var testExitCode = sqrlTest.run();
      exitCode.set(testExitCode);

      var success = testExitCode == 0;
      formatter.buildStatus(success, getElapsedTime(), LocalDateTime.now());

      if (!success) {
        formatter.helpLink("Help 1", "https://docs.datasqrl.com/docs/sqrl-language#testing");
        formatter.newline();
      }
    }
  }

  /**
   * Loads the Flink configuration and disables job restarting for test runs.
   *
   * @param planDir directory containing the compiled plan artifacts
   * @return Flink configuration for test execution
   */
  @Override
  protected Configuration getFlinkConfig(Path planDir) {
    var flinkConfig = super.getFlinkConfig(planDir);
    flinkConfig.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
    flinkConfig.set(
        ClusterOptions.UNCAUGHT_EXCEPTION_HANDLING,
        ClusterOptions.UncaughtExceptionHandleMode.FAIL);
    flinkConfig.set(MetricOptions.METRIC_FETCHER_UPDATE_INTERVAL, Duration.ofSeconds(1));

    return flinkConfig;
  }

  @Override
  public ExecutionGoal getGoal() {
    return ExecutionGoal.TEST;
  }
}
