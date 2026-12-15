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

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;

/**
 * Waits until a running Flink job has settled: every vertex is running or finished and no vertex
 * read or wrote a record for {@code quietPeriod}. The quiet period must outlast both the REST
 * metrics refresh interval, during which counters look frozen while records flow, and the source
 * idle timeout, during which records stop until the watermark advances.
 */
@RequiredArgsConstructor
public class FlinkOperatorStatusChecker {

  private static final String FLINK_REST_URL = "http://localhost:8081";
  private static final long POLLING_INTERVAL_MS = 1000;
  private static final Set<String> SETTLED_VERTEX_STATES = Set.of("RUNNING", "FINISHED");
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
    var changed = false;
    for (var vertex : MAPPER.readTree(jobDetails).get("vertices")) {
      if (!SETTLED_VERTEX_STATES.contains(vertex.get("status").asText())) {
        changed = true;
      }
      var metrics = vertex.get("metrics");
      var current =
          new OperatorMetrics(
              metrics.get("read-records").longValue(), metrics.get("write-records").longValue());
      if (!current.equals(previousMetrics.put(vertex.get("id").asText(), current))) {
        changed = true;
      }
    }

    if (changed || lastChangeMillis < 0) {
      lastChangeMillis = nowMillis;
      return false;
    }
    return nowMillis - lastChangeMillis >= quietPeriod.toMillis();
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
