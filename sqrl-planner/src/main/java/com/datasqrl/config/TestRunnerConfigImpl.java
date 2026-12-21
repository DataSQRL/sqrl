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
package com.datasqrl.config;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import lombok.AllArgsConstructor;

@AllArgsConstructor
public class TestRunnerConfigImpl implements TestRunnerConfiguration {

  SqrlConfig sqrlConfig;

  @Override
  public Path getSnapshotDir(ProjectPaths projectPaths) {
    return resolveFolder(projectPaths, "snapshot-folder");
  }

  @Override
  public Optional<Path> getTestDir(ProjectPaths projectPaths) {
    var testDir = resolveFolder(projectPaths, "test-folder");

    return Files.isDirectory(testDir) ? Optional.of(testDir) : Optional.empty();
  }

  /** Resolves a folder, which the test runner uses where it is, not as a copy in the build. */
  private Path resolveFolder(ProjectPaths projectPaths, String key) {
    var folder = sqrlConfig.asString(key).get();

    return projectPaths.resolve("test-runner." + key, folder, sqrlConfig.getErrorCollector());
  }

  @Override
  public boolean useInferredSchema() {
    return sqrlConfig.asBool("use-inferred-schema").get();
  }

  @Override
  public int getDelaySec() {
    return sqrlConfig.asInt("delay-sec").get();
  }

  @Override
  public int getMutationDelaySec() {
    return sqrlConfig.asInt("mutation-delay-sec").get();
  }

  @Override
  public int getRequiredCheckpoints() {
    return sqrlConfig.asInt("required-checkpoints").get();
  }

  @Override
  public boolean isCoverage() {
    return sqrlConfig.asBool("coverage").get();
  }

  @Override
  public Map<String, String> getHeaders() {
    return sqrlConfig.asMap("headers", String.class).getOptional().orElse(Map.of());
  }

  @Override
  public List<String> getCreateTopics() {
    return sqrlConfig.asList("create-topics", String.class).get();
  }
}
