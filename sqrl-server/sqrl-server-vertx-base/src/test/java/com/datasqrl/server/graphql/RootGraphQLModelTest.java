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
package com.datasqrl.server.graphql;

import static org.assertj.core.api.Assertions.assertThat;

import com.datasqrl.server.graphql.RootGraphQLModel.StringSchema;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;

class RootGraphQLModelTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Test
  @SneakyThrows
  void givenNameAndDescription_whenJsonRoundTrip_thenKeepsThem() {
    var model =
        RootGraphQLModel.builder()
            .schema(StringSchema.builder().schema("type Query { a: Int }").build())
            .name("bookings")
            .description("Bookings API.\nAll times are UTC.")
            .build();

    var json = MAPPER.writeValueAsString(model);
    var read = MAPPER.readValue(json, RootGraphQLModel.class);

    assertThat(read.getName()).isEqualTo("bookings");
    assertThat(read.getDescription()).isEqualTo("Bookings API.\nAll times are UTC.");
  }

  @Test
  @SneakyThrows
  void givenNoNameOrDescription_whenSerialize_thenLeavesThemOut() {
    var model =
        RootGraphQLModel.builder()
            .schema(StringSchema.builder().schema("type Query { a: Int }").build())
            .build();

    var json = MAPPER.readTree(MAPPER.writeValueAsString(model));

    assertThat(json.has("name")).isFalse();
    assertThat(json.has("description")).isFalse();
    assertThat(MAPPER.readValue(json.toString(), RootGraphQLModel.class).getName()).isNull();
  }
}
