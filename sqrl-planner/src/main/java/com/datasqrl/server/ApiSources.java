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

import java.util.List;
import java.util.Optional;

/**
 * The sources of an API version: its GraphQL schema and operations, and its name and description.
 *
 * <p>The description is the effective one: the description of the {@code schema} block of a
 * configured schema file, or else the description that {@code package.json} configures for an
 * inferred schema.
 */
public record ApiSources(
    String version,
    ApiSource schema,
    List<ApiSource> operations,
    Optional<String> name,
    Optional<String> description)
    implements Comparable<ApiSources> {

  public static final String DEFAULT_API_VERSION = "v1";

  public ApiSources(String version, ApiSource schema, List<ApiSource> operations) {
    this(version, schema, operations, Optional.empty(), Optional.empty());
  }

  public ApiSources(String inferredSchema, List<ApiSource> operations) {
    this(DEFAULT_API_VERSION, new ApiSource(inferredSchema), operations);
  }

  @Override
  public int compareTo(ApiSources other) {
    return version.compareTo(other.version);
  }
}
