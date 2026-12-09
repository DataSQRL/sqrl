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

import static org.assertj.core.api.Assertions.assertThat;

import com.datasqrl.error.ErrorCollector;
import com.datasqrl.util.ConfigLoaderUtils;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import lombok.SneakyThrows;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ScriptApiConfigImplTest {

  private SqrlConfig config;

  @BeforeEach
  void setUp() {
    config = SqrlConfig.createCurrentVersion();
  }

  @Test
  void schemaOnly() {
    var v1 = config.getSubConfig("v1");
    v1.setProperty("schema", "my-schema");

    var scriptApiConfig = new ScriptApiConfigImpl(v1);

    assertThat(scriptApiConfig.getVersion()).isEqualTo("v1");
    assertThat(scriptApiConfig.getSchema()).contains("my-schema");
    assertThat(scriptApiConfig.getOperations()).isEmpty();
  }

  @Test
  void schemaAndOneOperation() {
    var v1 = config.getSubConfig("v1");
    v1.setProperty("schema", "my-schema");
    v1.setProperty("operations", List.of("op"));

    var scriptApiConfig = new ScriptApiConfigImpl(v1);

    assertThat(scriptApiConfig.getSchema()).contains("my-schema");
    assertThat(scriptApiConfig.getOperations()).containsExactly("op");
  }

  @Test
  void schemaAndMultipleOperations() {
    var v1 = config.getSubConfig("v1");
    v1.setProperty("schema", "my-schema");
    v1.setProperty("operations", List.of("op1", "op2"));

    var scriptApiConfig = new ScriptApiConfigImpl(v1);

    assertThat(scriptApiConfig.getSchema()).contains("my-schema");
    assertThat(scriptApiConfig.getOperations()).containsExactly("op1", "op2");
  }

  @Test
  void givenOpenApiSpec_whenGetOpenApi_thenReturnsSpecPath() {
    var v1 = config.getSubConfig("v1");
    v1.setProperty("schema", "my-schema");
    v1.setProperty("openapi", "openapi.json");

    var scriptApiConfig = new ScriptApiConfigImpl(v1);

    assertThat(scriptApiConfig.getOpenApi()).contains("openapi.json");
  }

  @Test
  void givenOpenApiSpecWithoutSchema_whenGetSchema_thenReturnsEmpty() {
    var v1 = config.getSubConfig("v1");
    v1.setProperty("openapi", "openapi.json");

    var scriptApiConfig = new ScriptApiConfigImpl(v1);

    assertThat(scriptApiConfig.getSchema()).isEmpty();
    assertThat(scriptApiConfig.getOpenApi()).contains("openapi.json");
  }

  @Test
  void givenNameAndStringDescription_whenGetNameAndDescription_thenReturnsThem() {
    var v1 = config.getSubConfig("v1");
    v1.setProperty("name", "bookings");
    v1.setProperty("description", "Bookings API.");

    var scriptApiConfig = new ScriptApiConfigImpl(v1);

    assertThat(scriptApiConfig.getName()).contains("bookings");
    assertThat(scriptApiConfig.getDescription()).contains("Bookings API.");
  }

  @Test
  void givenArrayDescription_whenGetDescription_thenJoinsLinesWithNewlines() {
    var v1 = config.getSubConfig("v1");
    v1.setProperty("description", List.of("Bookings API.", "All times are UTC."));

    var scriptApiConfig = new ScriptApiConfigImpl(v1);

    assertThat(scriptApiConfig.getDescription()).contains("Bookings API.\nAll times are UTC.");
  }

  @Test
  void givenNoNameOrDescription_whenGetNameAndDescription_thenReturnsEmpty() {
    var v1 = config.getSubConfig("v1");
    v1.setProperty("schema", "my-schema");

    var scriptApiConfig = new ScriptApiConfigImpl(v1);

    assertThat(scriptApiConfig.getName()).isEmpty();
    assertThat(scriptApiConfig.getDescription()).isEmpty();
  }

  @Test
  void givenBlankNameAndDescription_whenGetNameAndDescription_thenReturnsEmpty() {
    var v1 = config.getSubConfig("v1");
    v1.setProperty("name", " ");
    v1.setProperty("description", List.of(" ", ""));

    var scriptApiConfig = new ScriptApiConfigImpl(v1);

    assertThat(scriptApiConfig.getName()).isEmpty();
    assertThat(scriptApiConfig.getDescription()).isEmpty();
  }

  @Test
  @SneakyThrows
  void givenOverlayPackageFile_whenGetDescription_thenOverlayReplacesWholeArray(@TempDir Path dir) {
    var base = dir.resolve("package.json");
    Files.writeString(
        base,
        """
        {"version": "1", "script": {"main": "main.sqrl",
          "api": {"v1": {"description": ["First line.", "Second line.", "Third line."]}}}}
        """);
    var overlay = dir.resolve("package-overlay.json");
    Files.writeString(
        overlay,
        """
        {"version": "1", "script": {"api": {"v1": {"description": ["Replaced."]}}}}
        """);

    var packageJson =
        ConfigLoaderUtils.loadUnresolvedConfig(ErrorCollector.root(), List.of(base, overlay));

    assertThat(packageJson.getScriptConfig().getScriptApiConfigs())
        .singleElement()
        .satisfies(api -> assertThat(api.getDescription()).contains("Replaced."));
  }
}
