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
package com.datasqrl.util;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class FlinkOperatorStatusCheckerTest {

  private static final long QUIET_MILLIS = 7_000;

  private final FlinkOperatorStatusChecker checker =
      new FlinkOperatorStatusChecker("job", 0, Duration.ofMillis(QUIET_MILLIS));

  private static String job(int vertices, long records, String status) {
    return IntStream.range(0, vertices)
        .mapToObj(
            i ->
                """
                {"id":"v%d","status":"%s","metrics":{"read-records":%d,"write-records":%d}}"""
                    .formatted(i, status, records, records))
        .collect(Collectors.joining(",", "{\"vertices\":[", "]}"));
  }

  @Test
  void settledJobIsReportedOnceQuietPeriodPassesWhateverTheVertexCount() {
    var settled = job(500, 42, "RUNNING");

    assertThat(checker.hasSettled(settled, 0)).isFalse();
    assertThat(checker.hasSettled(settled, QUIET_MILLIS - 1)).isFalse();
    assertThat(checker.hasSettled(settled, QUIET_MILLIS)).isTrue();
  }

  @Test
  void movingCounterRestartsQuietPeriod() {
    checker.hasSettled(job(5, 1, "RUNNING"), 0);
    assertThat(checker.hasSettled(job(5, 2, "RUNNING"), 5_000)).isFalse();

    assertThat(checker.hasSettled(job(5, 2, "RUNNING"), QUIET_MILLIS)).isFalse();
    assertThat(checker.hasSettled(job(5, 2, "RUNNING"), 5_000 + QUIET_MILLIS)).isTrue();
  }

  @Test
  void frozenCountersAreNotSettledBeforeQuietPeriod() {
    var paused = job(5, 9, "RUNNING");

    checker.hasSettled(paused, 0);
    assertThat(checker.hasSettled(paused, 1_000)).isFalse();
    assertThat(checker.hasSettled(paused, 2_000)).isFalse();
  }

  @Test
  void vertexNotYetRunningKeepsJobUnsettled() {
    var deploying = job(5, 0, "DEPLOYING");

    checker.hasSettled(deploying, 0);
    assertThat(checker.hasSettled(deploying, 10 * QUIET_MILLIS)).isFalse();
  }

  @Test
  void finishedVerticesCountAsSettled() {
    var finished = job(5, 3, "FINISHED");

    checker.hasSettled(finished, 0);
    assertThat(checker.hasSettled(finished, QUIET_MILLIS)).isTrue();
  }
}
