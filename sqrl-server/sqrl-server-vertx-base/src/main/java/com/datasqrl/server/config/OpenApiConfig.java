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
package com.datasqrl.server.config;

import static com.datasqrl.server.config.ServerConfigUtil.getVersionedEndpoint;

import com.datasqrl.util.ProjectConstants;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class OpenApiConfig {

  private boolean enabled = true;
  private String endpoint = "/openapi";
  private String uiEndpoint = "/swagger-ui";

  /** The OpenAPI title, unless the API version has a name in {@code script.api}. */
  private String title = "DataSQRL REST API";

  /** The OpenAPI description, unless the API version has a description. */
  private String description = "Auto-generated REST API documentation for DataSQRL endpoints";

  /**
   * Not used: the OpenAPI version is the name of the API version, such as {@code v1}.
   *
   * @deprecated the name of the API version is always the OpenAPI version
   */
  @Deprecated private String version = ProjectConstants.SQRL_VERSION;

  private String contact = "DataSQRL";
  private String contactUrl = "https://datasqrl.com";
  private String contactEmail = "contact@datasqrl.com";
  private String license = "Apache License 2.0";
  private String licenseUrl = "https://www.apache.org/licenses/LICENSE-2.0";

  public String getEndpoint(String version) {
    return getVersionedEndpoint(version, endpoint);
  }

  public String getUiEndpoint(String version) {
    return getVersionedEndpoint(version, uiEndpoint);
  }
}
