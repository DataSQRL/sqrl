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

import static com.datasqrl.SnapshotTestSupport.getResourcesDirectory;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Compiles the API versions of the {@code api-description-compile-warn} use case, whose names and
 * descriptions come from {@code package.json} or the schema file, and checks the OpenAPI artifacts,
 * which the use-case snapshot does not have.
 */
class ApiDescriptionUseCaseTest {

  private static final Path USE_CASE_DIR =
      getResourcesDirectory("usecases/api-description-compile-warn");
  private static final ObjectMapper MAPPER = new ObjectMapper();

  @RegisterExtension final CliCompileTestExtension compileExtension = new CliCompileTestExtension();

  @Test
  void givenApiVersionsWithNamesAndDescriptions_whenCompile_thenOpenApiInfoHasThem()
      throws IOException {
    var status = compileExtension.execute(USE_CASE_DIR, List.of("compile", "package.json"));

    // v1 also checks compatibility against a baseline with other info, which must still pass
    assertThat(status.isSuccess()).isTrue();

    var v1 = openApiInfo("v1");
    assertThat(v1.path("title").asText()).isEqualTo("orders");
    assertThat(v1.path("description").asText())
        .isEqualTo("Orders API. An Order is one purchase of a product.\nAmounts are in USD.");
    assertThat(v1.path("version").asText()).isEqualTo("v1");

    // The schema file is the source of the description, not package.json
    var v2 = openApiInfo("v2");
    assertThat(v2.path("title").asText()).isEqualTo("orders-v2");
    assertThat(v2.path("description").asText())
        .isEqualTo("Orders API, version 2. Look up an Order by its id.");
    assertThat(v2.path("version").asText()).isEqualTo("v2");

    // Without a name and description, the defaults of the server config apply
    var v3 = openApiInfo("v3");
    assertThat(v3.path("title").asText()).isEqualTo("DataSQRL REST API");
    assertThat(v3.path("description").asText())
        .isEqualTo("Auto-generated REST API documentation for DataSQRL endpoints");
    assertThat(v3.path("version").asText()).isEqualTo("v3");
  }

  @Test
  void givenSchemaAndPackageDescription_whenCompile_thenWarnsToMoveDescriptionIntoSchema() {
    var status = compileExtension.execute(USE_CASE_DIR, List.of("compile", "package.json"));

    assertThat(status.isSuccess()).isTrue();
    assertThat(status.getMessages())
        .contains(
            "script.api.v2.description is not used, because script.api.v2.schema is configured:"
                + " move the description into the schema block of schema.v2.graphqls")
        // The description of the MISPLACED_API_DESCRIPTION error code, with the example
        .contains("The API version configures a GraphQL `schema` file and a `description`")
        .doesNotContain("script.api.v1.description is not used")
        .doesNotContain("script.api.v3.description is not used");
  }

  private JsonNode openApiInfo(String version) throws IOException {
    var artifact =
        compileExtension.getPlanDir().resolve("vertx-%s-openapi.json".formatted(version));
    return MAPPER.readTree(Files.readString(artifact)).path("info");
  }
}
