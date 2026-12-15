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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;

/**
 * Waits until a Flink job has settled: it reached a terminal state, or every vertex is past
 * deployment and no vertex read or wrote a record for {@code quietPeriod}. The quiet period must
 * outlast both the REST metrics refresh interval, during which counters look frozen while records
 * flow, and the source idle timeout, during which records stop until the watermark advances.
 *
 * <p>A two-phase sink's writer hands a committable downstream on every checkpoint, data or not, so
 * only the rows a writer reads count, and nothing downstream of a writer counts at all.
 */
@RequiredArgsConstructor
public class FlinkOperatorStatusChecker {

  private static final String FLINK_REST_URL = "http://localhost:8081";
  private static final long POLLING_INTERVAL_MS = 1000;
  private static final Set<String> TERMINAL_STATES = Set.of("FINISHED", "FAILED", "CANCELED");
  private static final Set<String> SETTLED_VERTEX_STATES =
      Set.of("RUNNING", "FINISHED", "FAILED", "CANCELING", "CANCELED");
  private static final String SINK_WRITER_SUFFIX = ": Writer";
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private final String jobId;
  private final int requiredSuccessfulCheckpoints;
  private final Duration quietPeriod;

  private final Map<String, OperatorMetrics> previousMetrics = new HashMap<>();
  private long lastChangeMillis = -1;

  public void run() {
    try {
      var conditionsMet = checkIfOperatorsStoppedAndCheckpointsCompleted();
      if (conditionsMet) {
        System.out.println(
            "Operators have stopped propagating data and required checkpoints have been completed.");
      } else {
        System.out.println(
            "Operators are still processing data or required checkpoints not completed yet.");
      }
    } catch (Exception e) {
      // Can throw if job finishes early (bounded jobs)
    }
  }

  public boolean checkIfOperatorsStoppedAndCheckpointsCompleted() throws Exception {
    while (true) {
      var jobDetails = getResponseFromUrl(FLINK_REST_URL + "/jobs/" + jobId);
      if (hasSettled(jobDetails, System.currentTimeMillis())
          && checkIfRequiredCheckpointsCompleted()) {
        return true;
      }
      Thread.sleep(POLLING_INTERVAL_MS);
    }
  }

  @SneakyThrows
  boolean hasSettled(String jobDetails, long nowMillis) {
    var job = MAPPER.readTree(jobDetails);
    if (TERMINAL_STATES.contains(job.path("state").asText())) {
      return true;
    }
    var commitPath = downstreamOfSinkWriters(job);
    var changed = false;
    for (var vertex : job.get("vertices")) {
      if (!SETTLED_VERTEX_STATES.contains(vertex.get("status").asText())) {
        changed = true;
      }
      var id = vertex.get("id").asText();
      if (commitPath.contains(id)) {
        continue;
      }
      var metrics = vertex.get("metrics");
      var writes =
          vertex.path("name").asText().endsWith(SINK_WRITER_SUFFIX)
              ? 0
              : metrics.get("write-records").longValue();
      var current = new OperatorMetrics(metrics.get("read-records").longValue(), writes);
      if (!current.equals(previousMetrics.put(id, current))) {
        changed = true;
      }
    }

    if (changed || lastChangeMillis < 0) {
      lastChangeMillis = nowMillis;
      return false;
    }
    return nowMillis - lastChangeMillis >= quietPeriod.toMillis();
  }

  private static Set<String> downstreamOfSinkWriters(JsonNode job) {
    Map<String, Set<String>> consumers = new HashMap<>();
    for (var node : job.path("plan").path("nodes")) {
      for (var input : node.path("inputs")) {
        consumers
            .computeIfAbsent(input.get("id").asText(), k -> new HashSet<>())
            .add(node.get("id").asText());
      }
    }
    var pending = new ArrayDeque<String>();
    for (var vertex : job.get("vertices")) {
      if (vertex.path("name").asText().endsWith(SINK_WRITER_SUFFIX)) {
        pending.add(vertex.get("id").asText());
      }
    }
    Set<String> downstream = new HashSet<>();
    while (!pending.isEmpty()) {
      for (var consumer : consumers.getOrDefault(pending.poll(), Set.of())) {
        if (downstream.add(consumer)) {
          pending.add(consumer);
        }
      }
    }
    return downstream;
  }

  private record OperatorMetrics(long readRecords, long writeRecords) {}

  public String getResponseFromUrl(String urlString) throws Exception {
    var url = new URL(urlString);
    var con = (HttpURLConnection) url.openConnection();
    con.setRequestMethod("GET");
    var status = con.getResponseCode();

    if (status == 200) {
      var in = new BufferedReader(new InputStreamReader(con.getInputStream()));
      String inputLine;
      var content = new StringBuilder();
      while ((inputLine = in.readLine()) != null) {
        content.append(inputLine);
      }
      in.close();
      con.disconnect();
      return content.toString();
    } else {
      throw new RuntimeException("Failed to get metrics, HTTP response code: " + status);
    }
  }

  public boolean checkIfRequiredCheckpointsCompleted() throws Exception {
    var jsonResponse = getResponseFromUrl(FLINK_REST_URL + "/jobs/" + jobId + "/checkpoints");
    var completedCheckpoints = getCompletedCheckpointsCount(jsonResponse);
    System.out.println("Completed checkpoints: " + completedCheckpoints);
    return completedCheckpoints >= requiredSuccessfulCheckpoints;
  }

  public int getCompletedCheckpointsCount(String jsonResponse) throws Exception {
    return MAPPER.readTree(jsonResponse).get("counts").get("completed").asInt();
  }
}
