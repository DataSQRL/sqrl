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

import com.datasqrl.config.PackageJson.ScriptApiConfig;
import java.util.List;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import org.apache.commons.lang3.StringUtils;

@RequiredArgsConstructor
public class ScriptApiConfigImpl implements ScriptApiConfig {

  public static final String MCP_APPS_KEY = "mcp-apps";
  public static final String NAME_KEY = "name";
  public static final String DESCRIPTION_KEY = "description";

  private final SqrlConfig sqrlConfig;

  @Override
  public String getVersion() {
    return sqrlConfig.getSelfKey();
  }

  @Override
  public Optional<String> getSchema() {
    return sqrlConfig.asString("schema").getOptional();
  }

  @Override
  public List<String> getOperations() {
    return sqrlConfig.asList("operations", String.class).get();
  }

  @Override
  public Optional<String> getOpenApi() {
    return sqrlConfig.asString("openapi").getOptional();
  }

  @Override
  public Optional<String> getMcpApps() {
    return sqrlConfig.asString(MCP_APPS_KEY).getOptional();
  }

  @Override
  public Optional<String> getName() {
    return sqrlConfig.asString(NAME_KEY).getOptional().filter(StringUtils::isNotBlank);
  }

  /** Keeps the text as written, so that the line breaks of the description are kept. */
  @Override
  public Optional<String> getDescription() {
    return sqrlConfig
        .asStringOrLines(DESCRIPTION_KEY)
        .getOptional()
        .filter(StringUtils::isNotBlank);
  }
}
