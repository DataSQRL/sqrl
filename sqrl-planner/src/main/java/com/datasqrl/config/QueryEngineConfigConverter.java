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

import com.datasqrl.engine.database.QueryEngine;
import com.datasqrl.util.JsonUtils;
import com.fasterxml.jackson.databind.node.ObjectNode;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class QueryEngineConfigConverter implements ServerConfigConverter {

  private final ExecutionEnginesHolder enginesHolder;
  private final PackageJson packageJson;

  public void convert(ObjectNode serverConfig) {
    var enabledQueryEngines = enginesHolder.getEngines(QueryEngine.class).values();

    for (var engine : enabledQueryEngines) {
      var queryEngine = (QueryEngine) engine;
      var engineConf = packageJson.getEngines().getEngineConfig(queryEngine.getName());
      if (engineConf.isEmpty()) {
        continue;
      }

      if (engineConf.get() instanceof EngineConfigImpl impl) {
        var engineConfigMap = impl.sqrlConfig.toMap();

        ObjectNode configNode = JsonUtils.MAPPER.valueToTree(engineConfigMap);
        queryEngine
            .derivedServerConfig()
            .forEach((key, value) -> configNode.set(key, JsonUtils.MAPPER.valueToTree(value)));
        queryEngine
            .serverConfigName()
            .ifPresent(engineConfigName -> serverConfig.set(engineConfigName, configNode));
      }
    }
  }
}
