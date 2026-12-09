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

import static org.assertj.core.api.Assertions.assertThat;

import graphql.GraphQL;
import graphql.schema.GraphQLSchema;
import graphql.schema.idl.RuntimeWiring;
import graphql.schema.idl.SchemaGenerator;
import graphql.schema.idl.SchemaParser;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class GraphqlSchemaHandlerTest {

  private static final String QUERY_ONLY = "type Query { orders: [Order] }\ntype Order { id: Int }";

  private static final String ALL_ROOT_TYPES =
      QUERY_ONLY
          + "\ntype Mutation { addOrder(id: Int): Order }"
          + "\ntype Subscription { newOrder: Order }";

  @Test
  void givenNoDescription_whenPrintSchema_thenPrintsNoSchemaBlock() {
    var printed = GraphqlSchemaHandler.printSchema(build(ALL_ROOT_TYPES), Optional.empty());

    assertThat(printed).doesNotContain("schema {").contains("type Query");
  }

  @Test
  void givenDescriptionAndQueryOnly_whenPrintSchema_thenSchemaBlockListsOnlyQuery() {
    var printed = GraphqlSchemaHandler.printSchema(build(QUERY_ONLY), Optional.of("Orders API."));

    assertThat(printed).startsWith("\"Orders API.\"\nschema {\n  query: Query\n}\n");
  }

  @Test
  void givenDescriptionAndAllRootTypes_whenPrintSchema_thenSchemaBlockListsAllRootTypes() {
    var printed =
        GraphqlSchemaHandler.printSchema(build(ALL_ROOT_TYPES), Optional.of("Orders API."));

    assertThat(printed)
        .contains(
            "schema {\n  query: Query\n  mutation: Mutation\n  subscription: Subscription\n}");
  }

  @Test
  void givenMultiLineDescription_whenPrintSchema_thenPrintsBlockString() {
    var description = "Orders API.\nAll times are UTC.";

    var printed = GraphqlSchemaHandler.printSchema(build(QUERY_ONLY), Optional.of(description));

    assertThat(printed).startsWith("\"\"\"\nOrders API.\nAll times are UTC.\n\"\"\"\nschema {");
    assertThat(descriptionOf(printed)).isEqualTo(description);
  }

  @Test
  void givenDescriptionWithTripleQuotes_whenPrintSchema_thenParsesBackToSameDescription() {
    var description = "Orders API.\nQuote: \"\"\"verbatim\"\"\" and \"single\".";

    var printed = GraphqlSchemaHandler.printSchema(build(QUERY_ONLY), Optional.of(description));

    assertThat(descriptionOf(printed)).isEqualTo(description);
  }

  @Test
  void givenDescription_whenIntrospectingPrintedSchema_thenReturnsDescription() {
    var printed = GraphqlSchemaHandler.printSchema(build(QUERY_ONLY), Optional.of("Orders API."));

    var result = GraphQL.newGraphQL(build(printed)).build().execute("{ __schema { description } }");

    assertThat(result.getErrors()).isEmpty();
    assertThat((Map<String, Object>) result.getData())
        .isEqualTo(Map.of("__schema", Map.of("description", "Orders API.")));
  }

  private static String descriptionOf(String schema) {
    return build(schema).getDescription();
  }

  private static GraphQLSchema build(String schema) {
    return new SchemaGenerator()
        .makeExecutableSchema(
            new SchemaParser().parse(schema), RuntimeWiring.newRuntimeWiring().build());
  }
}
