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

import com.datasqrl.planner.coverage.CoverageCondition;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;

/**
 * The branch coverage of the conditions in the scripts. A branch is covered when at least one input
 * row took it and a test reads its rows, and a line is covered when all branches of its conditions
 * are. The branches that rows took but no test reads are not asserted.
 */
public record CoverageReport(
    List<Branches> branches, List<Branches> notAsserted, List<CoverageCondition> notInstrumented) {

  public record Branches(CoverageCondition condition, long trueCount, long falseCount) {

    int covered() {
      return (trueCovered() ? 1 : 0) + (falseCovered() ? 1 : 0);
    }

    boolean trueCovered() {
      return trueCount > 0 && !condition.trueTests().isEmpty();
    }

    boolean falseCovered() {
      return falseCount > 0 && !condition.falseTests().isEmpty();
    }

    long trueAsserted() {
      return trueCovered() ? trueCount : 0;
    }

    long falseAsserted() {
      return falseCovered() ? falseCount : 0;
    }

    boolean bothTaken() {
      return trueCount > 0 && falseCount > 0;
    }

    boolean notAsserted() {
      return (trueCount > 0 && !trueCovered()) || (falseCount > 0 && !falseCovered());
    }
  }

  public static CoverageReport of(
      List<CoverageCondition> conditions, ToLongFunction<String> counts) {
    var branches =
        conditions.stream()
            .filter(CoverageCondition::instrumented)
            .map(
                condition ->
                    new Branches(
                        condition,
                        counts.applyAsLong(condition.trueKey()),
                        counts.applyAsLong(condition.falseKey())))
            .toList();
    var notInstrumented = conditions.stream().filter(c -> !c.instrumented()).toList();

    return new CoverageReport(
        branches, branches.stream().filter(Branches::notAsserted).toList(), notInstrumented);
  }

  public int branchCount() {
    return branches.size() * 2;
  }

  public int coveredBranchCount() {
    return branches.stream().mapToInt(Branches::covered).sum();
  }

  public int lineCount() {
    return byLine().values().stream().mapToInt(Map::size).sum();
  }

  public int coveredLineCount() {
    return (int)
        byLine().values().stream()
            .flatMap(lines -> lines.values().stream())
            .filter(line -> line.stream().allMatch(b -> b.covered() == 2))
            .count();
  }

  /** The console summary, e.g. {@code Branches: 3/4 (75%)}, and the branches not covered. */
  public List<String> summary() {
    var lines = new ArrayList<String>();
    lines.add("Lines:    " + ratio(coveredLineCount(), lineCount()));
    lines.add("Branches: " + ratio(coveredBranchCount(), branchCount()));
    branches.stream()
        .filter(b -> !b.bothTaken())
        .forEach(
            b ->
                lines.add(
                    "Not covered: %s (true: %d, false: %d)"
                        .formatted(describe(b.condition()), b.trueCount(), b.falseCount())));
    notAsserted.forEach(
        b ->
            lines.add(
                "Not asserted: %s (%s)"
                    .formatted(describe(b.condition()), String.join(", ", unasserted(b)))));
    notInstrumented.forEach(c -> lines.add("Not measured: " + describe(c)));
    return lines;
  }

  private static List<String> unasserted(Branches b) {
    var unasserted = new ArrayList<String>();
    if (b.trueCount() > 0 && !b.trueCovered()) {
      unasserted.add("true: " + b.trueCount());
    }
    if (b.falseCount() > 0 && !b.falseCovered()) {
      unasserted.add("false: " + b.falseCount());
    }
    return unasserted;
  }

  /**
   * The report in the LCOV format. A branch that no row reached has a count of {@code -}, the count
   * of a branch that no test reads is 0, and the count of a line is the lowest count of its
   * branches.
   */
  public String toLcov() {
    var lcov = new StringBuilder();
    byLine()
        .forEach(
            (file, lines) -> {
              lcov.append("TN:\nSF:").append(file).append('\n');
              lines.forEach(
                  (line, onLine) ->
                      lcov.append("DA:%d,%d\n".formatted(line, minimumCount(onLine))));
              lcov.append("LF:").append(lines.size()).append('\n');
              lcov.append("LH:")
                  .append(lines.values().stream().filter(l -> minimumCount(l) > 0).count())
                  .append('\n');
              lines.forEach(
                  (line, onLine) -> {
                    for (var block = 0; block < onLine.size(); block++) {
                      var b = onLine.get(block);
                      var reached = b.trueCount() + b.falseCount() > 0;
                      lcov.append(brda(line, block, 0, reached, b.trueAsserted()));
                      lcov.append(brda(line, block, 1, reached, b.falseAsserted()));
                    }
                  });
              var fileBranches = lines.values().stream().flatMap(List::stream).toList();
              lcov.append("BRF:").append(fileBranches.size() * 2).append('\n');
              lcov.append("BRH:")
                  .append(fileBranches.stream().mapToInt(Branches::covered).sum())
                  .append('\n');
              lcov.append("end_of_record\n");
            });
    return lcov.toString();
  }

  private Map<String, TreeMap<Integer, List<Branches>>> byLine() {
    return branches.stream()
        .collect(
            Collectors.groupingBy(
                b -> b.condition().file(),
                TreeMap::new,
                Collectors.groupingBy(
                    b -> b.condition().line(), TreeMap::new, Collectors.toList())));
  }

  private static long minimumCount(List<Branches> onLine) {
    return onLine.stream()
        .mapToLong(b -> Math.min(b.trueAsserted(), b.falseAsserted()))
        .min()
        .orElse(0);
  }

  private static String brda(int line, int block, int branch, boolean reached, long count) {
    return "BRDA:%d,%d,%d,%s\n".formatted(line, block, branch, reached ? count : "-");
  }

  private static String describe(CoverageCondition c) {
    return "%s:%d %s [%s] %s"
        .formatted(c.file(), c.line(), c.definition(), c.kind(), c.condition());
  }

  private static String ratio(int covered, int total) {
    var percent = total == 0 ? 100 : covered * 100 / total;
    return "%d/%d (%d%%)".formatted(covered, total, percent);
  }
}
