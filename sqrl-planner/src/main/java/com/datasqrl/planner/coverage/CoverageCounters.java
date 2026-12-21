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

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;

/**
 * The branch counts of the running test job. The test runner runs the Flink job in its own JVM, so
 * the sink of {@link CoverageSinkFactory} and the runner share these counts.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class CoverageCounters {

  private static final Map<String, LongAdder> COUNTS = new ConcurrentHashMap<>();

  static void add(String key, long rows) {
    COUNTS.computeIfAbsent(key, k -> new LongAdder()).add(rows);
  }

  public static void reset() {
    COUNTS.clear();
  }

  public static long get(String key) {
    var count = COUNTS.get(key);
    return count == null ? 0 : count.sum();
  }
}
