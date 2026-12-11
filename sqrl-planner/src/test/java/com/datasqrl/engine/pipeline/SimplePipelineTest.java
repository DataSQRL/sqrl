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
package com.datasqrl.engine.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datasqrl.config.EngineType;
import com.datasqrl.engine.ExecutionEngine;
import com.datasqrl.error.CollectedException;
import com.datasqrl.error.ErrorCollector;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/** The stream stage of a pipeline, which plans the script even when no stream engine is enabled. */
class SimplePipelineTest {

  @Test
  void givenEnabledStreamEngine_whenOf_thenItsStageIsDeployed() {
    var flink = engine("flink", EngineType.PROCESS);
    var planningEngine = engine("flink", EngineType.PROCESS);

    var pipeline =
        SimplePipeline.of(
            Map.of("flink", flink, "iceberg", engine("iceberg", EngineType.DATABASE)),
            Optional.of(planningEngine),
            ErrorCollector.root());

    var streamStage = pipeline.getStageByType(EngineType.PROCESS).orElseThrow();
    assertThat(streamStage.engine()).isSameAs(flink);
    assertThat(streamStage.isDeployed()).isTrue();
  }

  @Test
  void givenNoEnabledStreamEngine_whenOf_thenPlanningEngineGetsAStageThatIsNotDeployed() {
    var planningEngine = engine("flink", EngineType.PROCESS);
    var iceberg = engine("iceberg", EngineType.DATABASE);

    var pipeline =
        SimplePipeline.of(
            Map.of("iceberg", iceberg), Optional.of(planningEngine), ErrorCollector.root());

    var streamStage = pipeline.getStageByType(EngineType.PROCESS).orElseThrow();
    var databaseStage = pipeline.getStageByType(EngineType.DATABASE).orElseThrow();
    assertThat(streamStage.name()).isEqualTo("flink");
    assertThat(streamStage.engine()).isSameAs(planningEngine);
    assertThat(streamStage.isDeployed()).isFalse();
    assertThat(databaseStage.isDeployed()).isTrue();
    // The sources are still planned in the stream stage, upstream of the database
    assertThat(pipeline.getDownStreamFrom(streamStage)).contains(databaseStage);
    assertThat(pipeline.getUpStreamFrom(databaseStage)).contains(streamStage);
  }

  @Test
  void givenNoStreamEngineAtAll_whenOf_thenFails() {
    assertThatThrownBy(
            () ->
                SimplePipeline.of(
                    Map.of("iceberg", engine("iceberg", EngineType.DATABASE)),
                    ErrorCollector.root()))
        .isInstanceOf(CollectedException.class)
        .hasMessageContaining("Need to configure an enabled stream engine");
  }

  private static ExecutionEngine engine(String name, EngineType type) {
    var engine = mock(ExecutionEngine.class);
    when(engine.getName()).thenReturn(name);
    when(engine.getType()).thenReturn(type);
    return engine;
  }
}
