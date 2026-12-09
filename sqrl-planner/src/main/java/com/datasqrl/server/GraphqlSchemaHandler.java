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
package com.datasqrl.server;

import static com.datasqrl.server.GraphqlSchemaFactory.API_DIRECTIVE_NAME;

import com.datasqrl.config.PackageJson.CompilerConfig;
import com.datasqrl.engine.server.ServerPhysicalPlan;
import com.datasqrl.error.ErrorCollector;
import graphql.schema.GraphQLSchema;
import graphql.schema.GraphqlTypeComparatorRegistry;
import graphql.schema.idl.SchemaPrinter;
import java.util.Optional;
import lombok.AllArgsConstructor;
import lombok.SneakyThrows;
import org.springframework.stereotype.Component;

/** Handles GrapQL schema inference and validation. */
@Component
@AllArgsConstructor
public class GraphqlSchemaHandler {

  private final ErrorCollector errorCollector;
  private final GraphqlSchemaFactory graphqlSchemaFactory;
  private final CompilerConfig compilerConfig;

  /**
   * The GraphQL schema that is inferred from the server plan. It is generated once and printed for
   * each API version, with the schema description of that version.
   */
  @FunctionalInterface
  public interface InferredSchema {

    /**
     * Prints the schema. With a description, it also prints the {@code schema} block with the
     * description in front of it; without one, it prints no {@code schema} block.
     */
    String print(Optional<String> description);

    /** Prints the schema without a schema description. */
    default String print() {
      return print(Optional.empty());
    }
  }

  @SneakyThrows
  public InferredSchema inferGraphQLSchema(ServerPhysicalPlan serverPlan) {
    GraphQLSchema gqlSchema = graphqlSchemaFactory.generate(serverPlan);
    return description -> printSchema(gqlSchema, description);
  }

  /**
   * Prints the schema with the directives of the API. A description becomes the description of the
   * {@code schema} block, which the printer only prints when it is asked to.
   */
  static String printSchema(GraphQLSchema schema, Optional<String> description) {
    SchemaPrinter.Options opts =
        SchemaPrinter.Options.defaultOptions()
            .setComparators(GraphqlTypeComparatorRegistry.AS_IS_REGISTRY)
            .includeDirectives(directiveName -> directiveName.equalsIgnoreCase(API_DIRECTIVE_NAME))
            .includeSchemaDefinition(description.isPresent());
    var printed =
        description
            .map(text -> schema.transform(builder -> builder.description(text)))
            .orElse(schema);
    return new SchemaPrinter(opts).print(printed);
  }

  public void validateSchema(ApiSources api, ServerPhysicalPlan serverPlan) {
    var schemaValidator =
        new GraphqlSchemaValidator(
            serverPlan.getFunctions(),
            serverPlan.getMutations(),
            errorCollector.withScript(api.schema().getPath(), api.schema().getDefinition()),
            compilerConfig.isExtendedScalarTypes());

    schemaValidator.validate(api);
  }
}
