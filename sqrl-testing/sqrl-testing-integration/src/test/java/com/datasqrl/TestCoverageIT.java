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

import static org.assertj.core.api.Assertions.assertThat;

import com.datasqrl.engines.FullPipelineContainerExtension;
import com.datasqrl.engines.TestContainersForTestGoal.TestContainerHook;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/** Runs {@code sqrl test} with coverage on a project whose conditions take some branches only. */
@ExtendWith(FullPipelineContainerExtension.class)
class TestCoverageIT {

  private static final Path PROJECT = Path.of("src/test/resources/coverage/orders");

  @Test
  void givenProjectWithCoverage_whenTested_thenWritesTheBranchCountsAsLcov(TestContainerHook hook)
      throws IOException {
    FullUseCaseRunner.run(new UseCaseParam(PROJECT.resolve("package.json")), hook);

    assertThat(Files.readString(PROJECT.resolve("build/coverage/lcov.info")))
        .isEqualTo(
            """
            TN:
            SF:coverage.sqrl
            DA:10,1
            DA:13,0
            DA:14,0
            DA:16,0
            LF:4
            LH:1
            BRDA:10,0,0,2
            BRDA:10,0,1,1
            BRDA:13,0,0,0
            BRDA:13,0,1,0
            BRDA:14,0,0,0
            BRDA:14,0,1,0
            BRDA:16,0,0,0
            BRDA:16,0,1,0
            BRF:8
            BRH:2
            end_of_record
            """);
    var coverage =
        new ObjectMapper().readTree(PROJECT.resolve("build/coverage/coverage.json").toFile());
    assertThat(coverage.get("branches"))
        .extracting(TestCoverageIT::describe)
        .containsExactly(
            "10 BigOrders WHERE 2/1 [\"bigOrders\"]/[\"OrderCountTest\"]",
            "13 GoldOrders JOIN 2/1 []/[]",
            "14 GoldOrders WHERE 2/0 []/[]",
            "16 HugeOrders WHERE 0/3 []/[]");
    assertThat(coverage.get("notAsserted"))
        .extracting(TestCoverageIT::describe)
        .containsExactly(
            "13 GoldOrders JOIN 2/1 []/[]",
            "14 GoldOrders WHERE 2/0 []/[]",
            "16 HugeOrders WHERE 0/3 []/[]");
  }

  private static String describe(JsonNode branches) {
    var condition = branches.get("condition");
    return "%s %s %s %s/%s %s/%s"
        .formatted(
            condition.get("line").asInt(),
            condition.get("definition").asText(),
            condition.get("kind").asText(),
            branches.get("trueCount").asLong(),
            branches.get("falseCount").asLong(),
            condition.get("trueTests"),
            condition.get("falseTests"));
  }
}
