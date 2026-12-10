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
package com.datasqrl;

import static com.datasqrl.SnapshotTestSupport.getResourcesDirectory;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;

/**
 * Compares the Flink results of the function-translation use case, which FullUseCaseIT snapshots,
 * with the Postgres and the DuckDB results. A column that differs, unless it's an accepted
 * difference, means the translation of a function doesn't compute what Flink does.
 */
class FunctionTranslationConsistencyTest {

  private static final Path USE_CASE = getResourcesDirectory("usecases/function-translation");
  private static final String SNAPSHOT_EXT = ".snapshot";

  /** The columns whose Postgres result differs from Flink's, with the reason. */
  private static final Map<String, String> ACCEPTED_DIFFERENCES =
      Map.of(
          "FunctionCallsTest.printf_float_bool_example",
          "The Postgres translation writes every argument with %s, so %f has no fixed precision"
              + " and %b writes t or f",
          "FunctionCallsTest.split_example",
          "The stdlib function split reads the delimiter as a Java regular expression, while"
              + " Postgres splits on the delimiter itself");

  /**
   * The tests whose aliases compute the same expression in the DuckDB script as in the Flink
   * script. In its other tests the DuckDB script calls the functions with other arguments.
   */
  private static final Set<String> DUCKDB_TESTS = Set.of("DecimalDigitsTest");

  private final ObjectMapper mapper = new ObjectMapper();

  @Test
  void givenFlinkAndPostgresSnapshots_whenComparedByColumn_thenOnlyAcceptedDifferencesRemain() {
    var flinkSnapshots = snapshots(USE_CASE.resolve("flink"));
    var postgresSnapshots = snapshots(USE_CASE.resolve("postgres"));

    var differences = differences(flinkSnapshots, postgresSnapshots, "Postgres");

    assertThat(differences)
        .as("Columns whose Postgres result differs from Flink's")
        .containsOnlyKeys(ACCEPTED_DIFFERENCES.keySet());
  }

  @Test
  void givenFlinkAndDuckDbSnapshots_whenComparedByColumn_thenNoDifferenceRemains() {
    var flinkSnapshots = snapshots(USE_CASE.resolve("flink"));
    var duckDbSnapshots = snapshots(USE_CASE.resolve("duckdb"));
    duckDbSnapshots.keySet().retainAll(DUCKDB_TESTS);
    assertThat(duckDbSnapshots).containsOnlyKeys(DUCKDB_TESTS);

    var differences = differences(flinkSnapshots, duckDbSnapshots, "DuckDB");

    assertThat(differences).as("Columns whose DuckDB result differs from Flink's").isEmpty();
  }

  /**
   * @return the columns that both engines have and whose values differ, by test and column name
   */
  private static Map<String, String> differences(
      Map<String, List<JsonNode>> flinkSnapshots,
      Map<String, List<JsonNode>> otherSnapshots,
      String otherEngine) {
    var differences = new TreeMap<String, String>();
    var comparedColumns = 0;
    for (var test : flinkSnapshots.keySet()) {
      if (!otherSnapshots.containsKey(test)) {
        continue;
      }
      var flinkRows = flinkSnapshots.get(test);
      var otherRows = otherSnapshots.get(test);
      assertThat(otherRows).as("Rows of %s", test).hasSameSizeAs(flinkRows);

      for (var i = 0; i < flinkRows.size(); i++) {
        var flinkRow = flinkRows.get(i);
        var otherRow = otherRows.get(i);
        for (var column : (Iterable<String>) flinkRow::fieldNames) {
          if (!otherRow.has(column)) {
            continue;
          }
          comparedColumns++;
          var flinkValue = flinkRow.get(column);
          var otherValue = otherRow.get(column);
          if (!flinkValue.equals(FunctionTranslationConsistencyTest::compareValues, otherValue)) {
            differences.put(
                test + "." + column,
                "Flink: " + flinkValue + ", " + otherEngine + ": " + otherValue);
          }
        }
      }
    }
    assertThat(comparedColumns).isPositive();

    return differences;
  }

  /** Compares numbers by value, so 3 equals 3.0. */
  private static int compareValues(JsonNode a, JsonNode b) {
    if (a.isNumber() && b.isNumber()) {
      return a.decimalValue().compareTo(b.decimalValue());
    }
    return a.equals(b) ? 0 : 1;
  }

  /**
   * @return the rows of each snapshot of the use case variant, by test name
   */
  @SneakyThrows
  private Map<String, List<JsonNode>> snapshots(Path variant) {
    try (var files = Files.list(variant.resolve("snapshots"))) {
      return files
          .filter(file -> file.getFileName().toString().endsWith(SNAPSHOT_EXT))
          .collect(
              Collectors.toMap(
                  file -> file.getFileName().toString().replace(SNAPSHOT_EXT, ""), this::rows));
    }
  }

  @SneakyThrows
  private List<JsonNode> rows(Path snapshot) {
    var data = mapper.readTree(snapshot.toFile()).get("data");
    var result = data.elements().next();
    var rows = new ArrayList<JsonNode>();
    if (result.isArray()) {
      result.forEach(rows::add);
    } else {
      rows.add(result);
    }
    return rows;
  }
}
