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
package com.datasqrl.planner.coverage;

import java.util.List;

/**
 * An atomic condition of a SQRL definition, whose true and false branches the test runner counts.
 *
 * @param file the script, relative to the project root
 * @param instrumented whether the Flink job counts its branches, which it can't if Flink can't
 *     evaluate the condition outside of its query
 * @param trueTests the tests whose snapshots read the rows of the true branch, also for falseTests
 */
public record CoverageCondition(
    String id,
    String file,
    int line,
    String definition,
    Kind kind,
    String condition,
    boolean instrumented,
    List<String> trueTests,
    List<String> falseTests) {

  public enum Kind {
    WHERE,
    JOIN,
    HAVING,
    CASE
  }

  public String trueKey() {
    return id + ":true";
  }

  public String falseKey() {
    return id + ":false";
  }

  CoverageCondition withInstrumented(boolean instrumented) {
    return new CoverageCondition(
        id, file, line, definition, kind, condition, instrumented, trueTests, falseTests);
  }

  CoverageCondition withTests(List<String> trueTests, List<String> falseTests) {
    return new CoverageCondition(
        id, file, line, definition, kind, condition, instrumented, trueTests, falseTests);
  }
}
