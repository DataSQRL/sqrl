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

import static org.assertj.core.api.Assertions.assertThat;

import com.datasqrl.planner.coverage.CoverageCondition;
import com.datasqrl.planner.coverage.CoverageCondition.Kind;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class CoverageReportTest {

  private static final List<String> READ = List.of("orders");
  private static final List<String> UNREAD = List.of();

  private static final List<CoverageCondition> CONDITIONS =
      List.of(
          new CoverageCondition(
              "c1", "main.sqrl", 3, "Big", Kind.WHERE, "amount > 10", true, READ, UNREAD),
          new CoverageCondition(
              "c2", "main.sqrl", 3, "Big", Kind.WHERE, "id < 100", true, READ, READ),
          new CoverageCondition(
              "c3", "main.sqrl", 5, "Huge", Kind.CASE, "amount > 1000", true, READ, READ),
          new CoverageCondition(
              "c4", "lib/other.sqrl", 2, "Gold", Kind.JOIN, "o.id = c.id", true, READ, READ),
          new CoverageCondition(
              "c5", "main.sqrl", 7, "Latest", Kind.JOIN, "o.id = r.id", false, READ, READ),
          new CoverageCondition(
              "c6", "main.sqrl", 9, "Unread", Kind.WHERE, "id > 1", true, UNREAD, UNREAD));

  private static final Map<String, Long> COUNTS =
      Map.of(
          "c1:true",
          2L,
          "c1:false",
          1L,
          "c2:true",
          3L,
          "c4:true",
          4L,
          "c4:false",
          1L,
          "c6:true",
          2L,
          "c6:false",
          1L);

  private final CoverageReport report =
      CoverageReport.of(CONDITIONS, key -> COUNTS.getOrDefault(key, 0L));

  @Test
  void givenBranchCounts_whenReported_thenCountsBranchesTakenAndReadByTests() {
    assertThat(report.branchCount()).isEqualTo(10);
    assertThat(report.coveredBranchCount()).isEqualTo(4);
    assertThat(report.lineCount()).isEqualTo(4);
    assertThat(report.coveredLineCount()).isEqualTo(1);
    assertThat(report.notAsserted())
        .extracting(branches -> branches.condition().id())
        .containsExactly("c1", "c6");
  }

  @Test
  void givenBranchCounts_whenSummarized_thenListsTheBranchesNotCoveredAndNotAsserted() {
    assertThat(report.summary())
        .containsExactly(
            "Lines:    1/4 (25%)",
            "Branches: 4/10 (40%)",
            "Not covered: main.sqrl:3 Big [WHERE] id < 100 (true: 3, false: 0)",
            "Not covered: main.sqrl:5 Huge [CASE] amount > 1000 (true: 0, false: 0)",
            "Not asserted: main.sqrl:3 Big [WHERE] amount > 10 (false: 1)",
            "Not asserted: main.sqrl:9 Unread [WHERE] id > 1 (true: 2, false: 1)",
            "Not measured: main.sqrl:7 Latest [JOIN] o.id = r.id");
  }

  @Test
  void givenBranchCounts_whenWrittenAsLcov_thenCountsOnlyTheBranchesThatTestsRead() {
    assertThat(report.toLcov())
        .isEqualTo(
            """
            TN:
            SF:lib/other.sqrl
            DA:2,1
            LF:1
            LH:1
            BRDA:2,0,0,4
            BRDA:2,0,1,1
            BRF:2
            BRH:2
            end_of_record
            TN:
            SF:main.sqrl
            DA:3,0
            DA:5,0
            DA:9,0
            LF:3
            LH:0
            BRDA:3,0,0,2
            BRDA:3,0,1,0
            BRDA:3,1,0,3
            BRDA:3,1,1,0
            BRDA:5,0,0,-
            BRDA:5,0,1,-
            BRDA:9,0,0,0
            BRDA:9,0,1,0
            BRF:8
            BRH:2
            end_of_record
            """);
  }
}
