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

import static com.datasqrl.server.ApiSources.DEFAULT_API_VERSION;

import com.datasqrl.engine.server.ServerPhysicalPlan;
import com.datasqrl.error.ErrorCode;
import com.datasqrl.error.ErrorCollector;
import com.datasqrl.plan.validate.ExecutionGoal;
import com.datasqrl.server.ApiSource;
import com.datasqrl.server.ApiSources;
import com.datasqrl.server.GraphqlSchemaHandler;
import com.datasqrl.server.GraphqlSchemaHandler.InferredSchema;
import com.datasqrl.server.ScriptFiles;
import graphql.language.Description;
import graphql.language.SchemaDefinition;
import graphql.schema.idl.SchemaParser;
import graphql.schema.idl.errors.SchemaProblem;
import jakarta.annotation.Nullable;
import java.nio.file.Files;
import java.util.List;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import org.apache.commons.lang3.StringUtils;
import org.springframework.context.annotation.Lazy;
import org.springframework.stereotype.Component;

@Component
@Lazy
@RequiredArgsConstructor
public class GraphqlSourceLoader {

  private final ScriptFiles scriptFiles;
  private final WorkspacePaths workspacePaths;
  private final GraphqlSchemaHandler graphqlSchemaHandler;
  private final PackageJson config;
  private final ExecutionGoal executionGoal;
  private final ErrorCollector errors;

  public record LoadResult(List<ApiSources> apiVersions, Optional<String> inferredSchema) {}

  /**
   * Loads the GraphQL schema and operation sources for every configured API version.
   *
   * <p>Uses an explicitly configured schema when present. Otherwise, generates a schema from the
   * server plan when no GraphQL schema is configured, a versioned API omits its schema, or tests
   * request the inferred schema. Inferred schemas retain the configured API version and operations.
   *
   * @param serverPlan the physical plan from which an inferred schema is generated
   * @return the sources for each API version and, when generated, the inferred schema
   */
  public LoadResult load(ServerPhysicalPlan serverPlan) {
    if (!scriptFiles.getApiConfigs().isEmpty()) {
      return loadVersionedApis(serverPlan);
    }

    var apiVersions =
        scriptFiles
            .getGraphql()
            .map(
                schema ->
                    List.of(
                        createApiSources(
                            DEFAULT_API_VERSION,
                            "script.graphql",
                            schema,
                            "script.operations",
                            scriptFiles.getOperations())))
            .orElse(List.of());

    if (!shouldUseInferredSchema(apiVersions)) {
      apiVersions.forEach(
          apiVersion -> graphqlSchemaHandler.validateSchema(apiVersion, serverPlan));
      return new LoadResult(apiVersions, Optional.empty());
    }

    var operations =
        apiVersions.isEmpty()
            ? resolveOperations("script.operations", scriptFiles.getOperations())
            : apiVersions.stream().flatMap(a -> a.operations().stream()).toList();
    // When tests force the inferred schema, the configured schema file still has the description
    var description = apiVersions.stream().findFirst().flatMap(ApiSources::description);
    var inferredSchema = graphqlSchemaHandler.inferGraphQLSchema(serverPlan);
    apiVersions =
        List.of(
            new ApiSources(
                DEFAULT_API_VERSION,
                new ApiSource(inferredSchema.print(description)),
                operations,
                Optional.empty(),
                description));

    return new LoadResult(apiVersions, Optional.of(inferredSchema.print()));
  }

  private LoadResult loadVersionedApis(ServerPhysicalPlan serverPlan) {
    var apiConfigs = scriptFiles.getApiConfigs();
    var inferForTests =
        executionGoal == ExecutionGoal.TEST && config.getTestConfig().useInferredSchema();
    var inferForMissingSchema =
        apiConfigs.stream().anyMatch(apiConfig -> apiConfig.getSchema().isEmpty());

    if (!inferForTests && !inferForMissingSchema) {
      var apiVersions =
          apiConfigs.stream()
              .map(apiConfig -> createVersionedApiSources(apiConfig, null, false))
              .toList();

      apiVersions.forEach(
          apiVersion -> graphqlSchemaHandler.validateSchema(apiVersion, serverPlan));

      return new LoadResult(apiVersions, Optional.empty());
    }

    var inferredSchema = graphqlSchemaHandler.inferGraphQLSchema(serverPlan);
    var apiVersions =
        apiConfigs.stream()
            .map(apiConfig -> createVersionedApiSources(apiConfig, inferredSchema, inferForTests))
            .toList();

    if (!inferForTests) {
      apiVersions.stream()
          .filter(apiVersion -> apiVersion.schema().getPath().isPresent())
          .forEach(apiVersion -> graphqlSchemaHandler.validateSchema(apiVersion, serverPlan));
    }
    // The inferred schema file is shared by all API versions, so it has no schema description
    return new LoadResult(apiVersions, Optional.of(inferredSchema.print()));
  }

  /**
   * Creates the sources of a versioned API: its configured schema, or the inferred schema when it
   * configures none or tests force the inferred schema, with its effective description.
   *
   * @param inferredSchema the inferred schema, or null if no API version uses it
   */
  private ApiSources createVersionedApiSources(
      PackageJson.ScriptApiConfig apiConfig,
      @Nullable InferredSchema inferredSchema,
      boolean forceInferredSchema) {
    var configuredSchema =
        apiConfig.getSchema().map(schema -> resolvePath(apiKey(apiConfig, "schema"), schema));
    var operations = resolveOperations(apiKey(apiConfig, "operations"), apiConfig.getOperations());
    var description = getEffectiveDescription(apiConfig, configuredSchema);
    var schema =
        forceInferredSchema || configuredSchema.isEmpty()
            ? new ApiSource(inferredSchema.print(description))
            : configuredSchema.get();
    return new ApiSources(
        apiConfig.getVersion(), schema, operations, apiConfig.getName(), description);
  }

  /**
   * Returns the description of an API version. A configured schema file is the only source of the
   * description, even when tests force the inferred schema, so that tests see the description of
   * production: the description of its {@code schema} block. The description in {@code
   * package.json} is only used for an inferred schema, and the compiler warns when a configured
   * schema makes it unused.
   */
  private Optional<String> getEffectiveDescription(
      PackageJson.ScriptApiConfig apiConfig, Optional<ApiSource> configuredSchema) {
    if (configuredSchema.isEmpty()) {
      return apiConfig.getDescription();
    }
    if (apiConfig.getDescription().isPresent()) {
      errors.warn(
          ErrorCode.MISPLACED_API_DESCRIPTION,
          "%s is not used, because %s is configured: move the description into the schema block"
              + " of %s",
          apiKey(apiConfig, "description"),
          apiKey(apiConfig, "schema"),
          apiConfig.getSchema().orElseThrow());
    }
    return getSchemaDescription(configuredSchema.get().getDefinition());
  }

  /**
   * Returns the description of the {@code schema} block of a GraphQL schema, or empty if it has no
   * {@code schema} block, no description, or invalid syntax, which the validation of the schema
   * reports.
   */
  static Optional<String> getSchemaDescription(String schema) {
    try {
      // The schema parser has the token limits of schemas, which are larger than those of queries
      return new SchemaParser()
          .parse(schema)
          .schemaDefinition()
          .map(SchemaDefinition::getDescription)
          .map(Description::getContent)
          .filter(StringUtils::isNotBlank);
    } catch (SchemaProblem e) {
      return Optional.empty();
    }
  }

  private boolean shouldUseInferredSchema(List<ApiSources> apiVersions) {
    return apiVersions.isEmpty()
        || (executionGoal == ExecutionGoal.TEST && config.getTestConfig().useInferredSchema());
  }

  /**
   * Creates the sources of the top-level schema. It has no name, and its description is the one of
   * the {@code schema} block of the schema file.
   */
  private ApiSources createApiSources(
      String version,
      String schemaKey,
      String schema,
      String operationsKey,
      List<String> operations) {

    var schemaSrc = resolvePath(schemaKey, schema);
    var opSrc = resolveOperations(operationsKey, operations);

    return new ApiSources(
        version,
        schemaSrc,
        opSrc,
        Optional.empty(),
        getSchemaDescription(schemaSrc.getDefinition()));
  }

  /** Returns the full key of a path of an API version, for error messages. */
  private static String apiKey(PackageJson.ScriptApiConfig apiConfig, String key) {
    return "script.api.%s.%s".formatted(apiConfig.getVersion(), key);
  }

  private List<ApiSource> resolveOperations(String key, List<String> operations) {
    return operations.stream().map(file -> resolvePath(key, file)).toList();
  }

  @SneakyThrows
  private ApiSource resolvePath(String key, String file) {
    var path = workspacePaths.resolveConfiguredPath(key, file, errors);
    if (!Files.exists(path)) {
      throw new IllegalArgumentException("Failed to find file: " + file);
    }

    // The path that was read, as for scripts, so that errors in the file can name it
    return new ApiSource(path, Files.readString(path));
  }
}
