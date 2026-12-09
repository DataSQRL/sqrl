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
package com.datasqrl.server.openapi;

import static org.assertj.core.api.Assertions.assertThat;

import com.datasqrl.server.config.OpenApiConfig;
import com.datasqrl.server.graphql.RootGraphQLModel;
import com.datasqrl.util.JsonUtils;
import com.fasterxml.jackson.databind.JsonNode;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;

class OpenApiServiceTest {

  @Test
  void givenModelWithNameAndDescription_whenGenerateOpenApi_thenTheyTakePrecedenceOverConfig() {
    var config = new OpenApiConfig();
    config.setTitle("Configured title");
    config.setDescription("Configured description");
    var model =
        RootGraphQLModel.builder().name("bookings").description("Bookings API.\nUTC.").build();

    var info = generateInfo(config, model);

    assertThat(info.path("title").asText()).isEqualTo("bookings");
    assertThat(info.path("description").asText()).isEqualTo("Bookings API.\nUTC.");
  }

  @Test
  void givenModelWithoutNameAndDescription_whenGenerateOpenApi_thenUsesDefaultConfig() {
    var info = generateInfo(new OpenApiConfig(), RootGraphQLModel.builder().build());

    assertThat(info.path("title").asText()).isEqualTo("DataSQRL REST API");
    assertThat(info.path("description").asText())
        .isEqualTo("Auto-generated REST API documentation for DataSQRL endpoints");
  }

  @Test
  void givenModelWithoutNameAndDescription_whenGenerateOpenApi_thenUsesConfiguredValues() {
    var config = new OpenApiConfig();
    config.setTitle("Configured title");
    config.setDescription("Configured description");

    var info = generateInfo(config, RootGraphQLModel.builder().build());

    assertThat(info.path("title").asText()).isEqualTo("Configured title");
    assertThat(info.path("description").asText()).isEqualTo("Configured description");
  }

  @Test
  @SuppressWarnings("deprecation")
  void givenConfiguredVersion_whenGenerateOpenApi_thenUsesApiVersion() {
    var config = new OpenApiConfig();
    config.setVersion("1.2.3");

    var info = generateInfo(config, RootGraphQLModel.builder().build());

    assertThat(info.path("version").asText()).isEqualTo("v2");
  }

  @Test
  void givenModelWithName_whenGenerateSwaggerUi_thenUsesNameAsPageTitle() {
    var service =
        new OpenApiService(
            new OpenApiConfig(),
            RootGraphQLModel.builder().name("bookings").build(),
            "v2",
            "/v2/rest");

    assertThat(service.generateSwaggerUi()).contains("<title>bookings</title>");
  }

  @Test
  @SneakyThrows
  @SuppressWarnings("deprecation")
  void givenServerConfigWithTitleDescriptionAndVersion_whenDeserialize_thenLoads() {
    var config =
        JsonUtils.MAPPER.readValue(
            """
            {"title": "Configured title", "description": "Configured description",
             "version": "1.2.3"}
            """,
            OpenApiConfig.class);

    assertThat(config.getTitle()).isEqualTo("Configured title");
    assertThat(config.getDescription()).isEqualTo("Configured description");
    assertThat(config.getVersion()).isEqualTo("1.2.3");
  }

  @SneakyThrows
  private static JsonNode generateInfo(OpenApiConfig config, RootGraphQLModel model) {
    var openApi = new OpenApiService(config, model, "v2", "/v2/rest").generateOpenApiJson();
    return JsonUtils.MAPPER.readTree(openApi).path("info");
  }
}
