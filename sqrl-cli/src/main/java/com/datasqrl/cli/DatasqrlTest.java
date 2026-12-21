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

import static com.datasqrl.env.EnvVariableNames.POSTGRES_JDBC_URL;
import static com.datasqrl.env.EnvVariableNames.POSTGRES_PASSWORD;
import static com.datasqrl.env.EnvVariableNames.POSTGRES_USERNAME;
import static org.awaitility.Awaitility.await;

import com.datasqrl.cli.output.OutputFormatter;
import com.datasqrl.cli.output.TestOutputManager;
import com.datasqrl.compile.TestPlan;
import com.datasqrl.config.PackageJson;
import com.datasqrl.config.ProjectPaths;
import com.datasqrl.config.SqrlConstants;
import com.datasqrl.engine.database.relational.JdbcStatement;
import com.datasqrl.planner.coverage.CoverageCondition;
import com.datasqrl.planner.coverage.CoverageCounters;
import com.datasqrl.server.graphql.ModelContainer;
import com.datasqrl.server.graphql.RootGraphQLModel.ArgumentLookupQueryCoords;
import com.datasqrl.server.graphql.RootGraphQLModel.SqlQuery;
import com.datasqrl.server.jdbc.DatabaseType;
import com.datasqrl.util.CmdUtils;
import com.datasqrl.util.FlinkOperatorStatusChecker;
import com.datasqrl.util.JsonUtils;
import com.fasterxml.jackson.core.JsonProcessingException;
import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.configuration.MetricOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.types.Either;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.config.Configurator;

/**
 * The test runner executes the test against the running DataSQRL pipeline and snapshots the
 * results. Snapshotting means that the results of queries are written to files on the first run and
 * subsequently compared to prior snapshots. New snapshots are verified with a second pipeline run;
 * a test fails if that verification does not match or if an existing snapshot differs.
 *
 * <p>The test runner executes as follows: 1. Run the DataSQRL pipeline via {@link DatasqrlRun} 2.
 * Execute mutation queries against the API and snapshot results 3. Wait for the Flink job to finish
 * or the configured delay 4. Run the queries against the API and snapshot the results 5. Print the
 * test results on the command line
 */
@RequiredArgsConstructor
public class DatasqrlTest {

  private static final String GRAPHQL_ENDPOINT = "http://localhost:8888/%s/graphql";
  private static final String SNAPSHOT_EXT = ".snapshot";
  static final String COVERAGE_DIR = "coverage";
  static final String LCOV_FILE = "lcov.info";
  static final String COVERAGE_JSON_FILE = "coverage.json";
  private static final Duration SETTLE_MARGIN = Duration.ofSeconds(5);
  private static final Duration METRICS_REFRESH = Duration.ofSeconds(1);
  // The error codes on which the Vert.x client prepares a query again with the types of the bound
  // values (PgSocketConnection.isIndeterminatePreparedStatementError): indeterminate datatype,
  // datatype mismatch and ambiguous parameter
  private static final Set<String> PREPARED_AGAIN_WITH_TYPES = Set.of("42P18", "42804", "42P08");

  private static final String CHECKPOINT_FAILURE_MANAGER_LOGGER =
      "org.apache.flink.runtime.checkpoint.CheckpointFailureManager";

  private final ProjectPaths projectPaths;
  private final Path planDir;
  private final PackageJson sqrlConfig;
  private final Configuration flinkConfig;
  private final Map<String, String> env;
  private final TestOutputManager outputManager;
  private final OutputFormatter formatter;

  @SneakyThrows
  public int run() {
    return runInternal(true);
  }

  @SneakyThrows
  private int runInternal(boolean rerunForNewSnapshots) {
    // 1. Init DatasqrlRun
    flinkConfig.set(MetricOptions.METRIC_FETCHER_UPDATE_INTERVAL, METRICS_REFRESH);
    CoverageCounters.reset();
    var run = DatasqrlRun.nonBlocking(planDir, sqrlConfig, flinkConfig, env);

    var testConfig = sqrlConfig.getTestConfig();
    // Initialize snapshot directory
    var snapshotDir = testConfig.getSnapshotDir(projectPaths);
    var testDir = testConfig.getTestDir(projectPaths);
    // Check if the directory exists, create it if it doesn’t
    if (!Files.exists(snapshotDir)) {
      Files.createDirectories(snapshotDir);
    }
    // Collects all exceptions during the testing
    var testResults = new ArrayList<TestResult>();
    boolean testFailed = false;
    // Retrieve test plan
    TestPlan testPlan = null;
    // Read configuration
    var delaySec = testConfig.getDelaySec();
    var mutationWaitSec = testConfig.getMutationDelaySec();
    var requiredCheckpoints = testConfig.getRequiredCheckpoints();

    // It is possible that no test plan exists, such as no test queries.
    // We still run it for exports or other explicit tests the user created outside the test
    // framework
    var testJson = planDir.resolve("test.json").toFile();
    if (testJson.exists()) {
      testPlan = JsonUtils.MAPPER.readValue(testJson, TestPlan.class);
    }

    // 2. Run the DataSQRL pipeline
    var subscriptionClients = new ArrayList<SubscriptionClient>();
    try {
      formatter.sectionHeader(
          rerunForNewSnapshots
              ? "Starting stream processor"
              : "Starting stream processor (snapshot validation run)");
      var result = run.run();
      Thread.sleep(1000);

      formatter.sectionHeader(
          rerunForNewSnapshots ? "Running Tests" : "Running Tests (snapshot validation run)");
      outputManager.redirectStd();
      // 3. Execute subscription & mutation operations against the API and snapshot results
      if (testPlan != null) {
        // 1. add the graphql subscriptions to the test plan
        // 2. connect a websocket to the graphql server hosted in vertx
        // 3. run all the graphql subscriptions requests by sending them to the websocket
        // 4. collect the response data (from the websocket) that the pipeline has written to kafka.

        // Initialize subscriptions
        var subscriptionFutures = new ArrayList<CompletableFuture<Void>>();

        for (var subscription : testPlan.getSubscriptions()) {
          var client =
              new SubscriptionClient(
                  subscription.getVersion(),
                  subscription.getName(),
                  subscription.getQuery(),
                  subscription.getHeaders());
          subscriptionClients.add(client);
          var future = client.start();
          subscriptionFutures.add(future);
        }

        // Wait for all subscriptions to be connected
        CompletableFuture.allOf(subscriptionFutures.toArray(new CompletableFuture[0])).join();

        if (!subscriptionClients.isEmpty()) {
          // sqrl server takes a while to create the server side wiring that connects kafka to
          // websocket.  We don't have any mechanism to notify us when the server is ready
          // we should replace this with some sort of GET /status that list which subscriptions are
          // ready
          Thread.sleep(5_000);
        }

        var resList =
            executeAndSnapshotGraphqlQueries(testPlan.getMutations(), snapshotDir, mutationWaitSec);
        testResults.addAll(resList);
      }

      // 4. Wait for the Flink job to finish or the configured delay
      awaitJobTermination(result.getJobClient(), delaySec, requiredCheckpoints);

      try {
        result
            .getJobClient()
            .get()
            .getJobExecutionResult()
            .get(2, TimeUnit.SECONDS); // flink will hold if the minicluster is stopped
      } catch (ExecutionException e) {
        // The job reached a terminal failure state; surface its real root cause.
        var cause = e.getCause() != null ? e.getCause() : e;
        testResults.add(TestResult.Failure.flink(cause));
        testFailed = true;
      } catch (Exception ignored) {
        // Timed out or interrupted while the job is still running; nothing conclusive to report.
      }
    } catch (Exception e) {
      // The pipeline failed to start or run (e.g. a missing environment variable referenced by the
      // compiled Flink plan). Record it as a real failure with its root cause so the message is
      // printed and the exit code is non-zero, instead of being swallowed during cleanup.
      testResults.add(TestResult.Failure.pipeline(e));
      testFailed = true;
    } finally {
      drainAndCancelJob(run);
    }

    // 5. Validate JDBC views, run the API queries, finish subscriptions and snapshot the API
    // results
    try {
      if (!testFailed) {
        validateTestJobRun(testPlan, snapshotDir, subscriptionClients, testResults);
      }
    } finally {
      run.closeVertxAndShutdown();
      outputManager.restoreStd();
    }

    // 6. A new snapshot is only provisional: re-run the pipeline once to verify that it produces
    // the same data.
    if (rerunForNewSnapshots && requiresSnapshotValidation(testResults)) {
      formatter.sectionHeader("Validating newly created snapshots");
      formatter.info("Resetting the test environment.");
      resetTestEnvironment();
      formatter.info("Re-running the pipeline to verify the generated snapshots...");
      return runInternal(false);
    }

    // 7. Print the test results on the command line
    printTestResults(testResults, snapshotDir, testDir);
    if (!testFailed && testPlan != null && testPlan.getCoverage() != null) {
      reportCoverage(testPlan.getCoverage());
    }
    return testResults.stream().mapToInt(TestResult::exitCode).sum();
  }

  private void awaitJobTermination(
      Optional<JobClient> jobClient, int delaySec, int requiredCheckpoints) {
    if (delaySec == -1) {
      if (flinkConfig.get(ExecutionOptions.RUNTIME_MODE) == RuntimeExecutionMode.BATCH) {
        try {
          jobClient.get().getJobExecutionResult().get();
        } catch (Exception ignored) {
        }
        return;
      }
      var flinkOperatorStatusChecker =
          new FlinkOperatorStatusChecker(
              jobClient.get().getJobID().toString(), requiredCheckpoints, settleQuietPeriod());
      flinkOperatorStatusChecker.run();
    } else {
      try {
        await()
            .atMost(delaySec, TimeUnit.SECONDS)
            .pollInterval(1, TimeUnit.SECONDS)
            .until(
                () -> {
                  try {
                    var jobStatusCompletableFuture = jobClient.map(JobClient::getJobStatus).get();
                    var status = jobStatusCompletableFuture.get(1, TimeUnit.SECONDS);
                    // The real failure cause is fetched from getJobExecutionResult() below,
                    // so a terminal state is enough to stop polling here.
                    return status == JobStatus.FAILED
                        || status == JobStatus.FINISHED
                        || status == JobStatus.CANCELED;

                  } catch (Exception e) {
                    return true;
                  }
                });
      } catch (Exception ignored) {
      }
    }
  }

  private Duration settleQuietPeriod() {
    return flinkConfig
        .get(ExecutionConfigOptions.TABLE_EXEC_SOURCE_IDLE_TIMEOUT)
        .plus(flinkConfig.get(MetricOptions.METRIC_FETCHER_UPDATE_INTERVAL).multipliedBy(2))
        .plus(SETTLE_MARGIN);
  }

  @SneakyThrows
  private void validateTestJobRun(
      TestPlan testPlan,
      Path snapshotDir,
      ArrayList<SubscriptionClient> subscriptionClients,
      List<TestResult> testResults) {

    if (testPlan == null) {
      return;
    }

    var jdbcResList = validateJdbc(testPlan.getJdbcViews());
    testResults.addAll(jdbcResList);

    var gqlResList = executeAndSnapshotGraphqlQueries(testPlan.getQueries(), snapshotDir, 0);
    testResults.addAll(gqlResList);

    // Stop subscriptions
    for (var client : subscriptionClients) {
      client.close();
    }

    // Collect messages and write to snapshots
    for (var client : subscriptionClients) {
      var messages = client.getMessages();

      assert messages.size() < 1000 : "Too many messages: %d > 1000".formatted(messages.size());

      var data =
          messages.stream()
              // to guarantee that snapshots are stable, must sort the responses by json
              // contents
              .sorted()
              .collect(Collectors.joining(",", "[", "]"));

      snapshot(Either.Right(client.getName()), snapshotDir, data, testResults);
    }

    var expectedSnapshots =
        Stream.of(
                collectGraphqlQueryNames(testPlan.getQueries()).stream(),
                collectGraphqlQueryNames(testPlan.getMutations()).stream(),
                collectGraphqlQueryNames(testPlan.getSubscriptions()).stream())
            .flatMap(stream -> stream)
            .collect(Collectors.toSet());

    // Check all snapshots in the directory
    try (var directoryStream = Files.newDirectoryStream(snapshotDir, "*" + SNAPSHOT_EXT)) {
      for (var path : directoryStream) {
        var snapshotFileName = path.getFileName().toString();
        if (!expectedSnapshots.contains(snapshotFileName)) {
          // Snapshot exists on filesystem but missing in the test results
          testResults.add(new TestResult.SnapshotMissing(snapshotFileName));
        }
      }
    }
  }

  private void drainAndCancelJob(DatasqrlRun run) throws InterruptedException {
    var loggerContext = (LoggerContext) LogManager.getContext(false);
    var configuration = loggerContext.getConfiguration();
    var previousLoggerConfig = configuration.getLoggers().get(CHECKPOINT_FAILURE_MANAGER_LOGGER);
    var previousLevel = previousLoggerConfig == null ? null : previousLoggerConfig.getLevel();

    Configurator.setLevel(CHECKPOINT_FAILURE_MANAGER_LOGGER, Level.ERROR);
    try {
      run.drainAndCancel();
      Thread.sleep(1000); // keep suppression active for async shutdown logs
    } finally {
      if (previousLoggerConfig == null) {
        configuration.removeLogger(CHECKPOINT_FAILURE_MANAGER_LOGGER);
      } else {
        previousLoggerConfig.setLevel(previousLevel);
      }
      loggerContext.updateLoggers();
    }
  }

  private void printTestResults(
      List<TestResult> testResults, Path snapshotDir, Optional<Path> testDir) {
    for (var result : testResults) {
      formatter.testResult(result.getTestName(), result.isSuccess());
    }

    var totalTests = testResults.size();
    var failures = (int) testResults.stream().filter(r -> !r.isSuccess()).count();

    formatter.testSummary(totalTests, failures);

    if (failures > 0) {
      formatter.sectionHeader("Failures");
      for (var result : testResults) {
        if (!result.isSuccess()) {
          result.printDetails(formatter, testDir);
        }
      }

      formatter.sectionHeader("Test Reports");
      formatter.info("Test execution log: build/logs/test-execution.log");
      formatter.info("Snapshot folder:    " + formatter.relativizeFromCliRoot(snapshotDir));
      formatter.newline();
    }
  }

  @SneakyThrows
  private void reportCoverage(List<CoverageCondition> conditions) {
    var report = CoverageReport.of(conditions, CoverageCounters::get);
    var coverageDir =
        projectPaths.projectRoot().resolve(SqrlConstants.BUILD_DIR_NAME).resolve(COVERAGE_DIR);
    Files.createDirectories(coverageDir);
    var lcov = coverageDir.resolve(LCOV_FILE);
    Files.writeString(lcov, report.toLcov());
    JsonUtils.MAPPER
        .writerWithDefaultPrettyPrinter()
        .writeValue(coverageDir.resolve(COVERAGE_JSON_FILE).toFile(), report);

    formatter.sectionHeader("Coverage");
    report.summary().forEach(formatter::info);
    formatter.info("LCOV report: " + formatter.relativizeFromCliRoot(lcov));
    formatter.newline();
  }

  /**
   * Checks the Postgres views and prepares every Postgres query in vertx.json, so that a query
   * Postgres can't plan fails the test even if no test calls it.
   */
  private List<TestResult> validateJdbc(List<JdbcStatement> jdbcViews) {
    var queries = readPostgresQueries(planDir, env);
    if (jdbcViews.isEmpty() && queries.isEmpty()) {
      return List.of();
    }

    var results = new ArrayList<TestResult>();

    var url = getRequiredEnv(POSTGRES_JDBC_URL);
    var username = getRequiredEnv(POSTGRES_USERNAME);
    var password = getRequiredEnv(POSTGRES_PASSWORD);
    try (var conn = DriverManager.getConnection(url, username, password)) {

      for (var view : jdbcViews) {
        var viewName = view.getName();

        // Execute dummy select to make sure the view is created properly
        try (var stmt = conn.createStatement()) {
          stmt.executeQuery("SELECT * FROM \"%s\" LIMIT 10".formatted(viewName));

        } catch (Exception e) {
          results.add(TestResult.Failure.jdbc(e));
        }
      }

      queries.forEach((sql, field) -> prepareQuery(conn, sql, field).ifPresent(results::add));
    } catch (Exception e) {
      results.add(TestResult.Failure.jdbc(e));
    }

    return results;
  }

  /**
   * @return the SQL of every Postgres query in vertx.json, mapped to the API field that runs it
   */
  @SneakyThrows
  static Map<String, String> readPostgresQueries(Path planDir, Map<String, String> env) {
    var vertxJson = planDir.resolve("vertx.json");
    var queries = new LinkedHashMap<String, String>();
    if (!Files.exists(vertxJson)) {
      return queries;
    }

    var models =
        JsonUtils.getMapperWithEnvVarResolver(env)
            .readValue(vertxJson.toFile(), ModelContainer.class)
            .models;

    if (models == null) {
      return queries;
    }

    for (var model : models.values()) {
      for (var coords : model.getQueries()) {
        if (coords instanceof ArgumentLookupQueryCoords lookup
            && lookup.getExec().getQuery() instanceof SqlQuery query
            && query.getDatabase() == DatabaseType.POSTGRES) {

          var field = coords.getParentType() + "." + coords.getFieldName();
          Stream.of(
                  query.getSql(),
                  query.getEventTimesSql(),
                  query.getCountSql(),
                  query.getCountWithEventTimesSql())
              .filter(Objects::nonNull)
              .forEach(sql -> queries.putIfAbsent(sql, field));
        }
      }
    }

    return queries;
  }

  /**
   * Prepares the query without parameter types, like the server's Vert.x client. The errors on
   * which the client prepares again with the types of the bound values don't fail the test, since
   * only a call has these values.
   */
  private static Optional<TestResult> prepareQuery(Connection conn, String sql, String field) {
    try (var stmt = conn.createStatement()) {
      stmt.execute("PREPARE sqrl_test_query AS " + sql);
      stmt.execute("DEALLOCATE sqrl_test_query");

      return Optional.empty();

    } catch (SQLException e) {
      return PREPARED_AGAIN_WITH_TYPES.contains(e.getSQLState())
          ? Optional.empty()
          : Optional.of(TestResult.Failure.jdbcQuery(field, e));
    }
  }

  private String getRequiredEnv(String envVarName) {
    return Objects.requireNonNull(
        env.get(envVarName), "Missing environment variable: " + envVarName);
  }

  private void resetTestEnvironment() {
    CmdUtils.resetPostgres(planDir, env);
    CmdUtils.resetKafka(planDir, env);
  }

  static boolean requiresSnapshotValidation(List<TestResult> testResults) {
    return testResults.stream().anyMatch(TestResult.SnapshotCreate.class::isInstance)
        && testResults.stream()
            .allMatch(
                result ->
                    result instanceof TestResult.SnapshotOk
                        || result instanceof TestResult.SnapshotCreate);
  }

  @SneakyThrows
  private static List<TestResult> executeAndSnapshotGraphqlQueries(
      List<TestPlan.GraphqlQuery> queries, Path snapshotDir, int mutationWait) {
    var testResults = new ArrayList<TestResult>();

    for (var query : queries) {
      // Execute queries
      var data = executeQuery(query);

      // Snapshot result
      snapshot(Either.Left(query), snapshotDir, data, testResults);

      // Wait before next mutation
      if (mutationWait > 0) {
        Thread.sleep(mutationWait * 1000L);
      }
    }

    return testResults;
  }

  private static List<String> collectGraphqlQueryNames(List<TestPlan.GraphqlQuery> queries) {
    return queries.stream().map(f -> f.getName() + SNAPSHOT_EXT).toList();
  }

  @SneakyThrows
  private static String executeQuery(TestPlan.GraphqlQuery query) {
    var client = HttpClient.newHttpClient();

    var requestBuilder =
        HttpRequest.newBuilder()
            .uri(URI.create(GRAPHQL_ENDPOINT.formatted(query.getVersion())))
            .header("Content-Type", "application/graphql")
            .POST(HttpRequest.BodyPublishers.ofString(query.getQuery()));

    query.getHeaders().forEach(requestBuilder::header);
    // Make sure we use 'gzip' compression for tests
    requestBuilder.header("Accept-Encoding", "gzip");

    var response = client.send(requestBuilder.build(), HttpResponse.BodyHandlers.ofByteArray());

    return decodeResponseBody(response);
  }

  @SneakyThrows
  private static String decodeResponseBody(HttpResponse<byte[]> response) {
    var body = response.body();
    var encoding = response.headers().firstValue("Content-Encoding").orElse(null);

    if (!"gzip".equalsIgnoreCase(encoding)) {
      throw new IllegalStateException(
          "Test query responses are expected to be 'gzip' compressed. Received Content-Encoding: "
              + encoding);
    }

    try (var in = new GZIPInputStream(new ByteArrayInputStream(body))) {
      var bytes = in.readAllBytes();
      return new String(bytes, StandardCharsets.UTF_8);
    }
  }

  @SneakyThrows
  private static void snapshot(
      Either<TestPlan.GraphqlQuery, String> test,
      Path snapshotDir,
      String rawJson,
      List<TestResult> testResults) {

    var name = test.isLeft() ? test.left().getName() : test.right();
    var snapshot = !test.isLeft() || test.left().isSnapshot();

    var snapshotPath = snapshotDir.resolve(name + SNAPSHOT_EXT);
    var content = format(rawJson);

    if (!snapshot) {
      var res = getNoRowsResult(content, name);
      testResults.add(res);

      return;
    }

    // Existing snapshot logic
    if (Files.exists(snapshotPath)) {
      var existingSnapshot = Files.readString(snapshotPath);
      if (existingSnapshot.equals(content)) {
        testResults.add(new TestResult.SnapshotOk(name));
      } else if (format(existingSnapshot).equals(content)) {
        Files.writeString(snapshotPath, content);
        testResults.add(new TestResult.SnapshotOk(name));
      } else {
        testResults.add(new TestResult.SnapshotMismatch(name, existingSnapshot, content));
      }
    } else {
      Files.writeString(snapshotPath, content);
      testResults.add(new TestResult.SnapshotCreate(name));
    }
  }

  private static TestResult getNoRowsResult(String rawData, String name) {
    try {
      var root = JsonUtils.MAPPER.readTree(rawData);
      var data = root.get("data");
      if (data.hasNonNull(name) && data.get(name).isEmpty()) {
        return new TestResult.SnapshotOk(name);
      }
    } catch (JsonProcessingException ignored) {
    }

    return new TestResult.NoSnapshotExpected(name, rawData);
  }

  private static String format(String rawData) {
    try {
      var data = JsonUtils.MAPPER.readValue(rawData, Object.class);
      return JsonUtils.MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(data);
    } catch (JsonProcessingException e) {
      return rawData;
    }
  }
}
