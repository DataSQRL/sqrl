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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.datasqrl.config.PackageJson.ScriptApiConfig;
import com.datasqrl.engine.server.ServerPhysicalPlan;
import com.datasqrl.error.CollectedException;
import com.datasqrl.error.ErrorCode;
import com.datasqrl.error.ErrorCollector;
import com.datasqrl.error.ErrorMessage;
import com.datasqrl.plan.validate.ExecutionGoal;
import com.datasqrl.server.ApiSource;
import com.datasqrl.server.GraphqlSchemaHandler;
import com.datasqrl.server.GraphqlSchemaHandler.InferredSchema;
import com.datasqrl.server.ScriptFiles;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class GraphqlSourceLoaderTest {

  @TempDir Path tempDir;

  @Mock ScriptFiles scriptFiles;
  @Mock GraphqlSchemaHandler graphqlSchemaHandler;
  @Mock ServerPhysicalPlan serverPlan;

  private final PackageJson config = createConfig(true);

  private static PackageJson createConfig(boolean useInferredSchema) {
    var sqrlConfig = SqrlConfig.createCurrentVersion();
    sqrlConfig.setProperty("test-runner.use-inferred-schema", useInferredSchema);
    return new PackageJsonImpl(sqrlConfig);
  }

  @Test
  void givenExplicitSchemaAndOperations_whenLoad_thenValidatesAndReturnsExplicitVersions()
      throws IOException {
    writeFile("schema.graphqls", "type Query { foo: String }");
    writeFile("op.graphql", "query Foo { foo }");
    when(scriptFiles.getApiConfigs()).thenReturn(List.of());
    when(scriptFiles.getGraphql()).thenReturn(Optional.of("schema.graphqls"));
    when(scriptFiles.getOperations()).thenReturn(List.of("op.graphql"));

    var loader =
        new GraphqlSourceLoader(
            scriptFiles,
            workspacePaths(),
            graphqlSchemaHandler,
            config,
            ExecutionGoal.COMPILE,
            ErrorCollector.root());
    var result = loader.load(serverPlan);

    assertThat(result.apiVersions()).hasSize(1);
    assertThat(result.apiVersions().get(0).schema().getDefinition())
        .isEqualTo("type Query { foo: String }");
    assertThat(result.apiVersions().get(0).operations())
        .extracting(ApiSource::getDefinition)
        .containsExactly("query Foo { foo }");
    assertThat(result.inferredSchema()).isEmpty();
    verify(graphqlSchemaHandler).validateSchema(result.apiVersions().get(0), serverPlan);
    verify(graphqlSchemaHandler, never()).inferGraphQLSchema(any());
  }

  @Test
  void givenApiConfigs_whenLoad_thenValidatesConfiguredVersions() throws IOException {
    writeFile("v1-schema.graphqls", "type Query { foo: String }");
    when(scriptFiles.getApiConfigs())
        .thenReturn(
            List.of(
                new ScriptApiConfig() {
                  @Override
                  public String getVersion() {
                    return "v1";
                  }

                  @Override
                  public Optional<String> getSchema() {
                    return Optional.of("v1-schema.graphqls");
                  }
                }));

    var loader =
        new GraphqlSourceLoader(
            scriptFiles,
            workspacePaths(),
            graphqlSchemaHandler,
            config,
            ExecutionGoal.COMPILE,
            ErrorCollector.root());
    var result = loader.load(serverPlan);

    assertThat(result.apiVersions()).hasSize(1);
    assertThat(result.apiVersions().get(0).version()).isEqualTo("v1");
    assertThat(result.inferredSchema()).isEmpty();
    verify(graphqlSchemaHandler).validateSchema(result.apiVersions().get(0), serverPlan);
  }

  @Test
  void givenVersionedOpenApiWithoutSchema_whenLoad_thenInfersVersionedSchema() throws IOException {
    writeFile("op.graphql", "query Foo { foo }");
    when(scriptFiles.getApiConfigs())
        .thenReturn(
            List.of(
                new ScriptApiConfig() {
                  @Override
                  public String getVersion() {
                    return "v2";
                  }

                  @Override
                  public List<String> getOperations() {
                    return List.of("op.graphql");
                  }

                  @Override
                  public Optional<String> getOpenApi() {
                    return Optional.of("openapi.json");
                  }
                }));
    when(graphqlSchemaHandler.inferGraphQLSchema(serverPlan))
        .thenReturn(inferred("type Query { foo: String }"));

    var loader =
        new GraphqlSourceLoader(
            scriptFiles,
            workspacePaths(),
            graphqlSchemaHandler,
            config,
            ExecutionGoal.COMPILE,
            ErrorCollector.root());
    var result = loader.load(serverPlan);

    assertThat(result.inferredSchema()).contains("type Query { foo: String }");
    assertThat(result.apiVersions())
        .singleElement()
        .satisfies(
            api -> {
              assertThat(api.version()).isEqualTo("v2");
              assertThat(api.schema().getDefinition()).isEqualTo("type Query { foo: String }");
              assertThat(api.schema().getPath()).isEmpty();
              assertThat(api.operations())
                  .extracting(ApiSource::getDefinition)
                  .containsExactly("query Foo { foo }");
            });
    verify(graphqlSchemaHandler, never()).validateSchema(any(), any());
  }

  @Test
  void givenVersionedOperationsWithoutSchema_whenLoad_thenInfersVersionedSchema()
      throws IOException {
    writeFile("op.graphql", "query Foo { foo }");
    when(scriptFiles.getApiConfigs())
        .thenReturn(
            List.of(
                new ScriptApiConfig() {
                  @Override
                  public String getVersion() {
                    return "v2";
                  }

                  @Override
                  public List<String> getOperations() {
                    return List.of("op.graphql");
                  }
                }));
    when(graphqlSchemaHandler.inferGraphQLSchema(serverPlan))
        .thenReturn(inferred("type Query { foo: String }"));

    var loader =
        new GraphqlSourceLoader(
            scriptFiles,
            workspacePaths(),
            graphqlSchemaHandler,
            config,
            ExecutionGoal.COMPILE,
            ErrorCollector.root());
    var result = loader.load(serverPlan);

    assertThat(result.inferredSchema()).contains("type Query { foo: String }");
    assertThat(result.apiVersions())
        .singleElement()
        .satisfies(
            api -> {
              assertThat(api.version()).isEqualTo("v2");
              assertThat(api.schema().getDefinition()).isEqualTo("type Query { foo: String }");
              assertThat(api.operations())
                  .extracting(ApiSource::getDefinition)
                  .containsExactly("query Foo { foo }");
            });
    verify(graphqlSchemaHandler, never()).validateSchema(any(), any());
  }

  @Test
  void givenNoSchemaWithOperations_whenLoad_thenInfersSchemaAndIncludesOperations()
      throws IOException {
    writeFile("op.graphql", "query Foo { foo }");
    when(scriptFiles.getApiConfigs()).thenReturn(List.of());
    when(scriptFiles.getGraphql()).thenReturn(Optional.empty());
    when(scriptFiles.getOperations()).thenReturn(List.of("op.graphql"));
    when(graphqlSchemaHandler.inferGraphQLSchema(serverPlan))
        .thenReturn(inferred("type Query { foo: String }"));

    var loader =
        new GraphqlSourceLoader(
            scriptFiles,
            workspacePaths(),
            graphqlSchemaHandler,
            config,
            ExecutionGoal.COMPILE,
            ErrorCollector.root());
    var result = loader.load(serverPlan);

    assertThat(result.inferredSchema()).contains("type Query { foo: String }");
    assertThat(result.apiVersions()).hasSize(1);
    assertThat(result.apiVersions().get(0).operations())
        .extracting(ApiSource::getDefinition)
        .containsExactly("query Foo { foo }");
    verify(graphqlSchemaHandler, never()).validateSchema(any(), any());
  }

  @Test
  void givenNoSchemaNoOperations_whenLoad_thenInfersSchemaWithEmptyOperations() {
    when(scriptFiles.getApiConfigs()).thenReturn(List.of());
    when(scriptFiles.getGraphql()).thenReturn(Optional.empty());
    when(scriptFiles.getOperations()).thenReturn(List.of());
    when(graphqlSchemaHandler.inferGraphQLSchema(serverPlan))
        .thenReturn(inferred("type Query { foo: String }"));

    var loader =
        new GraphqlSourceLoader(
            scriptFiles,
            workspacePaths(),
            graphqlSchemaHandler,
            config,
            ExecutionGoal.COMPILE,
            ErrorCollector.root());
    var result = loader.load(serverPlan);

    assertThat(result.inferredSchema()).contains("type Query { foo: String }");
    assertThat(result.apiVersions()).hasSize(1);
    assertThat(result.apiVersions().get(0).operations()).isEmpty();
  }

  @Test
  void givenExplicitSchemaInTestMode_whenUseInferredSchema_thenOverridesWithInferred()
      throws IOException {
    writeFile("schema.graphqls", "type Query { foo: String }");
    writeFile("op.graphql", "query Foo { foo }");
    when(scriptFiles.getApiConfigs()).thenReturn(List.of());
    when(scriptFiles.getGraphql()).thenReturn(Optional.of("schema.graphqls"));
    when(scriptFiles.getOperations()).thenReturn(List.of("op.graphql"));
    when(graphqlSchemaHandler.inferGraphQLSchema(serverPlan))
        .thenReturn(inferred("type Query { bar: String }"));

    var loader =
        new GraphqlSourceLoader(
            scriptFiles,
            workspacePaths(),
            graphqlSchemaHandler,
            config,
            ExecutionGoal.TEST,
            ErrorCollector.root());
    var result = loader.load(serverPlan);

    assertThat(result.inferredSchema()).contains("type Query { bar: String }");
    assertThat(result.apiVersions()).hasSize(1);
    assertThat(result.apiVersions().get(0).schema().getDefinition())
        .isEqualTo("type Query { bar: String }");
    assertThat(result.apiVersions().get(0).operations())
        .extracting(ApiSource::getDefinition)
        .containsExactly("query Foo { foo }");
    verify(graphqlSchemaHandler, never()).validateSchema(any(), any());
  }

  @Test
  void givenMissingVersionedSchemaInTestMode_whenLoad_thenThrowsIllegalArgument() {
    when(scriptFiles.getApiConfigs())
        .thenReturn(
            List.of(
                new ScriptApiConfig() {
                  @Override
                  public String getVersion() {
                    return "v1";
                  }

                  @Override
                  public Optional<String> getSchema() {
                    return Optional.of("does-not-exist.graphqls");
                  }
                }));

    var loader =
        new GraphqlSourceLoader(
            scriptFiles,
            workspacePaths(),
            graphqlSchemaHandler,
            config,
            ExecutionGoal.TEST,
            ErrorCollector.root());

    assertThatThrownBy(() -> loader.load(serverPlan))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("does-not-exist.graphqls");
  }

  @Test
  void givenMissingFile_whenLoad_thenThrowsIllegalArgument() {
    when(scriptFiles.getApiConfigs()).thenReturn(List.of());
    when(scriptFiles.getGraphql()).thenReturn(Optional.empty());
    when(scriptFiles.getOperations()).thenReturn(List.of("does-not-exist.graphql"));

    var loader =
        new GraphqlSourceLoader(
            scriptFiles,
            workspacePaths(),
            graphqlSchemaHandler,
            config,
            ExecutionGoal.COMPILE,
            ErrorCollector.root());

    assertThatThrownBy(() -> loader.load(serverPlan))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("does-not-exist.graphql");
  }

  @Test
  void givenSchemaOfSiblingProjectInWorkspace_whenLoad_thenReadsItWhereItIs() throws IOException {
    var projectDir = Files.createDirectories(tempDir.resolve("project"));
    writeFile("shared/schema.graphqls", "type Query { shared: String }");
    when(scriptFiles.getApiConfigs()).thenReturn(List.of(apiConfig("../shared/schema.graphqls")));

    var loader =
        new GraphqlSourceLoader(
            scriptFiles,
            new WorkspacePaths(tempDir, projectDir.resolve("build"), tempDir, projectDir),
            graphqlSchemaHandler,
            config,
            ExecutionGoal.COMPILE,
            ErrorCollector.root());
    var result = loader.load(serverPlan);

    assertThat(result.apiVersions().get(0).schema().getDefinition())
        .isEqualTo("type Query { shared: String }");
  }

  @Test
  void givenSchemaAndOperationInProject_whenLoad_thenTheirErrorsNameTheBuildCopiesThatWereRead()
      throws IOException {
    var projectDir = Files.createDirectories(tempDir.resolve("project"));
    var schema = writeFile("project/build/api/schema.graphqls", "type Query { foo: String }");
    var operation = writeFile("project/build/api/op.graphql", "query Foo { foo }");
    when(scriptFiles.getApiConfigs()).thenReturn(List.of());
    when(scriptFiles.getGraphql()).thenReturn(Optional.of("api/schema.graphqls"));
    when(scriptFiles.getOperations()).thenReturn(List.of("api/op.graphql"));

    var loader =
        new GraphqlSourceLoader(
            scriptFiles,
            new WorkspacePaths(tempDir, projectDir.resolve("build"), tempDir, projectDir),
            graphqlSchemaHandler,
            config,
            ExecutionGoal.COMPILE,
            ErrorCollector.root());
    var api = loader.load(serverPlan).apiVersions().get(0);

    assertThat(errorSourcePath(api.schema())).contains(schema.toString());
    assertThat(api.operations())
        .extracting(GraphqlSourceLoaderTest::errorSourcePath)
        .containsExactly(Optional.of(operation.toString()));
  }

  @Test
  void givenSchemaOutsideWorkspace_whenLoad_thenFailsNamingKeyAndValue() {
    when(scriptFiles.getApiConfigs()).thenReturn(List.of(apiConfig("../outside.graphqls")));

    var loader =
        new GraphqlSourceLoader(
            scriptFiles,
            workspacePaths(),
            graphqlSchemaHandler,
            config,
            ExecutionGoal.COMPILE,
            ErrorCollector.root());

    assertThatThrownBy(() -> loader.load(serverPlan))
        .isInstanceOf(CollectedException.class)
        .hasMessage(
            "Value [../outside.graphqls] for key [script.api.v1.schema] is not valid. "
                + ProjectPaths.RULE);
  }

  @Test
  void givenInferredSchemaWithDescription_whenLoad_thenSchemaAndSourcesHaveIt() {
    when(scriptFiles.getApiConfigs())
        .thenReturn(List.of(apiConfig("v1", null, "bookings", "Bookings API.")));
    when(graphqlSchemaHandler.inferGraphQLSchema(serverPlan)).thenReturn(inferred(INFERRED));

    var errors = ErrorCollector.root();
    var result = loader(ExecutionGoal.COMPILE, errors).load(serverPlan);

    assertThat(result.apiVersions())
        .singleElement()
        .satisfies(
            api -> {
              assertThat(api.schema().getDefinition()).isEqualTo(described("Bookings API."));
              assertThat(api.name()).contains("bookings");
              assertThat(api.description()).contains("Bookings API.");
            });
    assertThat(result.inferredSchema()).contains(INFERRED);
    assertThat(misplacedDescriptionWarnings(errors)).isEmpty();
  }

  @Test
  void givenInferredSchemaWithoutDescription_whenLoad_thenSchemaHasNoDescription() {
    when(scriptFiles.getApiConfigs()).thenReturn(List.of(apiConfig("v1", null, null, null)));
    when(graphqlSchemaHandler.inferGraphQLSchema(serverPlan)).thenReturn(inferred(INFERRED));

    var result = loader(ExecutionGoal.COMPILE, ErrorCollector.root()).load(serverPlan);

    assertThat(result.apiVersions())
        .singleElement()
        .satisfies(
            api -> {
              assertThat(api.schema().getDefinition()).isEqualTo(INFERRED);
              assertThat(api.name()).isEmpty();
              assertThat(api.description()).isEmpty();
            });
  }

  @Test
  void givenConfiguredSchemaWithDescription_whenLoad_thenServesFileUnchangedWithItsDescription()
      throws IOException {
    var schema = "\"\"\"\nOrders API.\n\"\"\"\nschema { query: Query }\ntype Query { a: Int }";
    writeFile("schema.graphqls", schema);
    when(scriptFiles.getApiConfigs())
        .thenReturn(List.of(apiConfig("v1", "schema.graphqls", "orders", null)));

    var errors = ErrorCollector.root();
    var result = loader(ExecutionGoal.COMPILE, errors).load(serverPlan);

    assertThat(result.apiVersions())
        .singleElement()
        .satisfies(
            api -> {
              assertThat(api.schema().getDefinition()).isEqualTo(schema);
              assertThat(api.name()).contains("orders");
              assertThat(api.description()).contains("Orders API.");
            });
    assertThat(misplacedDescriptionWarnings(errors)).isEmpty();
  }

  @Test
  void givenConfiguredSchemaWithDescriptionAndPackageDescription_whenLoad_thenFileWinsAndWarns()
      throws IOException {
    writeFile("schema.graphqls", "\"Orders API.\"\nschema { query: Query }\ntype Query { a: Int }");
    when(scriptFiles.getApiConfigs())
        .thenReturn(List.of(apiConfig("v1", "schema.graphqls", null, "Package description.")));

    var errors = ErrorCollector.root();
    var result = loader(ExecutionGoal.COMPILE, errors).load(serverPlan);

    assertThat(result.apiVersions().get(0).description()).contains("Orders API.");
    assertThat(misplacedDescriptionWarnings(errors))
        .singleElement()
        .satisfies(
            warning ->
                assertThat(warning.getMessage())
                    .isEqualTo(
                        "script.api.v1.description is not used, because script.api.v1.schema is"
                            + " configured: move the description into the schema block of"
                            + " schema.graphqls"));
  }

  @Test
  void givenConfiguredSchemaWithoutDescriptionAndPackageDescription_whenLoad_thenNoneAndWarns()
      throws IOException {
    writeFile("schema.graphqls", "type Query { a: Int }");
    when(scriptFiles.getApiConfigs())
        .thenReturn(List.of(apiConfig("v1", "schema.graphqls", null, "Package description.")));

    var errors = ErrorCollector.root();
    var result = loader(ExecutionGoal.COMPILE, errors).load(serverPlan);

    assertThat(result.apiVersions().get(0).description()).isEmpty();
    assertThat(result.apiVersions().get(0).schema().getDefinition())
        .isEqualTo("type Query { a: Int }");
    assertThat(misplacedDescriptionWarnings(errors)).hasSize(1);
  }

  @Test
  void
      givenConfiguredSchemaWithDescriptionInTestMode_whenLoad_thenInferredSchemaHasFileDescription()
          throws IOException {
    writeFile("schema.graphqls", "\"Orders API.\"\nschema { query: Query }\ntype Query { a: Int }");
    when(scriptFiles.getApiConfigs())
        .thenReturn(List.of(apiConfig("v1", "schema.graphqls", null, "Package description.")));
    when(graphqlSchemaHandler.inferGraphQLSchema(serverPlan)).thenReturn(inferred(INFERRED));

    var errors = ErrorCollector.root();
    var result = loader(ExecutionGoal.TEST, errors).load(serverPlan);

    assertThat(result.apiVersions())
        .singleElement()
        .satisfies(
            api -> {
              assertThat(api.schema().getDefinition()).isEqualTo(described("Orders API."));
              assertThat(api.description()).contains("Orders API.");
            });
    assertThat(result.inferredSchema()).contains(INFERRED);
    assertThat(misplacedDescriptionWarnings(errors)).hasSize(1);
  }

  @Test
  void givenTopLevelSchemaWithDescription_whenLoad_thenServesFileUnchangedWithItsDescription()
      throws IOException {
    var schema = "\"Orders API.\"\nschema { query: Query }\ntype Query { a: Int }";
    writeFile("schema.graphqls", schema);
    when(scriptFiles.getApiConfigs()).thenReturn(List.of());
    when(scriptFiles.getGraphql()).thenReturn(Optional.of("schema.graphqls"));
    when(scriptFiles.getOperations()).thenReturn(List.of());

    var result = loader(ExecutionGoal.COMPILE, ErrorCollector.root()).load(serverPlan);

    assertThat(result.apiVersions())
        .singleElement()
        .satisfies(
            api -> {
              assertThat(api.schema().getDefinition()).isEqualTo(schema);
              assertThat(api.name()).isEmpty();
              assertThat(api.description()).contains("Orders API.");
            });
  }

  @Test
  void givenTopLevelSchemaWithDescriptionInTestMode_whenLoad_thenInferredSchemaHasFileDescription()
      throws IOException {
    writeFile("schema.graphqls", "\"Orders API.\"\nschema { query: Query }\ntype Query { a: Int }");
    when(scriptFiles.getApiConfigs()).thenReturn(List.of());
    when(scriptFiles.getGraphql()).thenReturn(Optional.of("schema.graphqls"));
    when(scriptFiles.getOperations()).thenReturn(List.of());
    when(graphqlSchemaHandler.inferGraphQLSchema(serverPlan)).thenReturn(inferred(INFERRED));

    var result = loader(ExecutionGoal.TEST, ErrorCollector.root()).load(serverPlan);

    assertThat(result.apiVersions())
        .singleElement()
        .satisfies(
            api -> {
              assertThat(api.schema().getDefinition()).isEqualTo(described("Orders API."));
              assertThat(api.description()).contains("Orders API.");
            });
    assertThat(result.inferredSchema()).contains(INFERRED);
  }

  @Test
  void givenTwoInferredVersionsWithDescriptions_whenLoad_thenEachHasItsOwnAndSharedFileHasNone() {
    when(scriptFiles.getApiConfigs())
        .thenReturn(
            List.of(
                apiConfig("v1", null, null, "First API."),
                apiConfig("v2", null, null, "Second API.")));
    when(graphqlSchemaHandler.inferGraphQLSchema(serverPlan)).thenReturn(inferred(INFERRED));

    var result = loader(ExecutionGoal.COMPILE, ErrorCollector.root()).load(serverPlan);

    assertThat(result.apiVersions())
        .extracting(api -> api.schema().getDefinition())
        .containsExactly(described("First API."), described("Second API."));
    assertThat(result.inferredSchema()).contains(INFERRED);
  }

  @Test
  void givenSchemaWithInvalidSyntax_whenGetSchemaDescription_thenReturnsEmpty() {
    assertThat(GraphqlSourceLoader.getSchemaDescription("schema {")).isEmpty();
  }

  @Test
  void givenSchemaExtensionOnly_whenGetSchemaDescription_thenReturnsEmpty() {
    assertThat(
            GraphqlSourceLoader.getSchemaDescription(
                "type Query { a: Int }\nextend schema @deprecated"))
        .isEmpty();
  }

  private static final String INFERRED = "type Query { foo: String }";

  /** An inferred schema that prints a description the way the tests can recognize. */
  private static InferredSchema inferred(String schema) {
    return description -> description.map(text -> described(text, schema)).orElse(schema);
  }

  private static String described(String description) {
    return described(description, INFERRED);
  }

  private static String described(String description, String schema) {
    return "\"" + description + "\"\nschema { query: Query }\n" + schema;
  }

  private GraphqlSourceLoader loader(ExecutionGoal goal, ErrorCollector errors) {
    return new GraphqlSourceLoader(
        scriptFiles, workspacePaths(), graphqlSchemaHandler, config, goal, errors);
  }

  /** The source path of an error in the file, as the schema handler and validator record it. */
  private static Optional<String> errorSourcePath(ApiSource source) {
    return ErrorCollector.root()
        .withScript(source.getPath(), source.getDefinition())
        .getLocation()
        .getSourcePath();
  }

  private static List<ErrorMessage> misplacedDescriptionWarnings(ErrorCollector errors) {
    return errors.getErrors().stream()
        .filter(ErrorMessage::isWarning)
        .filter(message -> message.getErrorLabel() == ErrorCode.MISPLACED_API_DESCRIPTION)
        .toList();
  }

  private static ScriptApiConfig apiConfig(
      String version, String schema, String name, String description) {
    return new ScriptApiConfig() {
      @Override
      public String getVersion() {
        return version;
      }

      @Override
      public Optional<String> getSchema() {
        return Optional.ofNullable(schema);
      }

      @Override
      public Optional<String> getName() {
        return Optional.ofNullable(name);
      }

      @Override
      public Optional<String> getDescription() {
        return Optional.ofNullable(description);
      }
    };
  }

  private static ScriptApiConfig apiConfig(String schema) {
    return new ScriptApiConfig() {
      @Override
      public String getVersion() {
        return "v1";
      }

      @Override
      public Optional<String> getSchema() {
        return Optional.of(schema);
      }
    };
  }

  /** The temporary directory is the workspace, the project root and the build directory. */
  private WorkspacePaths workspacePaths() {
    return new WorkspacePaths(tempDir, tempDir, tempDir.resolve("deploy"), tempDir);
  }

  private Path writeFile(String name, String content) throws IOException {
    var path = tempDir.resolve(name);
    Files.createDirectories(path.getParent());
    Files.writeString(path, content);
    return path;
  }
}
