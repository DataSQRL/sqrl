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

import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class FlinkOperatorStatusCheckerTest {

  private static String jobWithVertices(String prefix, int count, long records) {
    return IntStream.range(0, count)
        .mapToObj(
            i ->
                """
                {"id":"%s-%d","name":"op%d","metrics":{"read-records":%d,"write-records":%d}}"""
                    .formatted(prefix, i, i, records, records))
        .collect(Collectors.joining(",", "{\"vertices\":[", "]}"));
  }

  @Test
  void settledJobIsIdleOnSecondPollWhateverTheVertexCount() {
    var job = jobWithVertices(UUID.randomUUID().toString(), 200, 42);

    assertThat(FlinkOperatorStatusChecker.areAllVerticesIdle(job)).isFalse();
    assertThat(FlinkOperatorStatusChecker.areAllVerticesIdle(job)).isTrue();
  }

  @Test
  void vertexThatMovedKeepsJobBusyUntilItStops() {
    var prefix = UUID.randomUUID().toString();

    FlinkOperatorStatusChecker.areAllVerticesIdle(jobWithVertices(prefix, 5, 1));
    assertThat(FlinkOperatorStatusChecker.areAllVerticesIdle(jobWithVertices(prefix, 5, 2)))
        .isFalse();
    assertThat(FlinkOperatorStatusChecker.areAllVerticesIdle(jobWithVertices(prefix, 5, 2)))
        .isTrue();
  }
}
