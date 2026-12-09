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

import com.datasqrl.error.ErrorCollector;
import com.datasqrl.planner.PredicatePushdownRules;
import com.datasqrl.planner.analyzer.cost.CostModel;
import com.datasqrl.server.operation.ApiProtocol;
import java.nio.file.Path;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import lombok.AllArgsConstructor;
import lombok.Getter;

public interface PackageJson {

  List<String> getEnabledEngines();

  void setEnabledEngines(List<String> enabledEngines);

  void removeDisabledEngineConfigurations(ErrorCollector errors);

  EnginesConfig getEngines();

  ConnectorsConfig getConnectors();

  DiscoveryConfig getDiscovery();

  void toFile(Path path, boolean pretty);

  ScriptConfig getScriptConfig();

  CompilerConfig getCompilerConfig();

  int getVersion();

  TestRunnerConfiguration getTestConfig();

  interface CompilerConfig {

    boolean compileFlinkPlan();

    PredicatePushdownRules predicatePushdownRules();

    CostModel getCostModel();

    ExplainConfig getExplain();

    CompilerApiConfig getApiConfig();

    String getLogger();

    boolean isExtendedScalarTypes();

    /**
     * The tag definitions under {@code compiler.tags}, keyed by tag name. Empty when not
     * configured, which disables tag processing.
     */
    Optional<Map<String, TagConfig>> getTags();
  }

  interface TagConfig {

    /** Allowed values ordered from lowest to highest; empty for boolean tags */
    List<String> getValues();

    /** The type of each column that every table carrying the tag must have, keyed by column */
    Map<String, String> getRequiredColumns();
  }

  interface CompilerApiConfig {

    EnumSet<ApiProtocol> getProtocols();

    boolean isGraphQLProtocolOnly();

    boolean generateOperations();

    boolean isOperationsOnly();

    boolean isAddOperationsPrefix();

    int getMaxResultDepth();

    int getDefaultLimit();

    boolean generatePaginatedResults();
  }

  interface ExplainConfig {

    boolean isSql();

    boolean isLogical();

    boolean isPhysical();

    boolean isSorted();
  }

  interface ScriptConfig {

    String getMainScript();

    List<IncludeConfig> getIncludeConfigs();

    default List<String> getStandaloneIncludes() {
      return getIncludeConfigs().stream()
          .filter(IncludeConfig::isStandalone)
          .map(IncludeConfig::getNamespace)
          .toList();
    }

    List<ScriptApiConfig> getScriptApiConfigs();

    Optional<String> getGraphql();

    List<String> getOperations();

    Map<String, Object> getConfig();

    Optional<String> getDatabase();

    void setMainScript(String script);

    void setGraphql(String graphql);
  }

  interface IncludeConfig {

    String getNamespace();

    String getPackage();

    Map<String, Object> getConfig();

    boolean isStandalone();
  }

  interface ScriptApiConfig {

    String getVersion();

    default Optional<String> getSchema() {
      return Optional.empty();
    }

    default List<String> getOperations() {
      return List.of();
    }

    default Optional<String> getOpenApi() {
      return Optional.empty();
    }

    /** The directory with the MCP apps of this API version, if it has MCP Apps support. */
    default Optional<String> getMcpApps() {
      return Optional.empty();
    }

    /** The name of this API version, for the OpenAPI title and the MCP server name. */
    default Optional<String> getName() {
      return Optional.empty();
    }

    /**
     * The description of this API version, with the parts of an array joined by newlines. It is
     * only used when the schema of the API version is inferred.
     */
    default Optional<String> getDescription() {
      return Optional.empty();
    }
  }

  interface EnginesConfig {

    Optional<EngineConfig> getEngineConfig(String engineId);

    EngineConfig getEngineConfigOrErr(String engineId);

    EngineConfig getEngineConfigOrEmpty(String engineId);
  }

  interface EngineConfig {

    String getEngineName();

    default String getProperty(String key) {
      return getProperty(key, Optional.empty());
    }

    default <T> T getPropertyAs(String key, Class<T> valueClass) {
      return getPropertyAs(key, valueClass, Optional.empty());
    }

    String getProperty(String key, Optional<String> defaultValue);

    <T> T getPropertyAs(String key, Class<T> valueClass, Optional<T> defaultValue);

    Optional<String> getPropertyOptional(String key);

    <T> Optional<T> getPropertyAsOptional(String key, Class<T> valueClass);

    Map<String, Object> getConfig();

    /** The {@code index-selection} settings of a database engine that selects indexes. */
    IndexSelectionConfig getIndexSelection();

    boolean isEmpty();
  }

  /** How a database engine selects the indexes for the queries it serves. */
  interface IndexSelectionConfig {

    /** The most indexes to create for one table. */
    int getMaxIndexes();

    /** The most columns of one index. */
    int getMaxIndexColumns();

    /**
     * The most distinct filter patterns on one table before the compiler creates a single-column
     * index for each filtered column instead of composite indexes.
     */
    int getMaxFilterPatterns();

    /**
     * The fraction by which an index must at least cut the cost of the queries it serves, for
     * example {@code 0.05} for 5%.
     */
    double getMinCostReduction();

    /** A table that holds at most this many rows gets no automatic index. */
    int getSmallTableRowLimit();

    /**
     * A filtered column with fewer distinct values than this gets no place in an automatic index.
     */
    int getMinDistinctCount();
  }

  @AllArgsConstructor
  @Getter
  class EmptyEngineConfig implements EngineConfig {
    String engineName;

    @Override
    public String getProperty(String key, Optional<String> defaultValue) {
      return getPropertyAs(key, String.class);
    }

    @Override
    public <T> T getPropertyAs(String key, Class<T> valueClass, Optional<T> defaultValue) {
      return defaultValue.orElseThrow(
          () ->
              new IllegalArgumentException(
                  "Engine " + engineName + " does not have configuration options"));
    }

    @Override
    public Optional<String> getPropertyOptional(String key) {
      return Optional.empty();
    }

    @Override
    public <T> Optional<T> getPropertyAsOptional(String key, Class<T> valueClass) {
      return Optional.empty();
    }

    @Override
    public Map<String, Object> getConfig() {
      return Map.of();
    }

    @Override
    public IndexSelectionConfig getIndexSelection() {
      throw new IllegalArgumentException(
          "Engine " + engineName + " does not have configuration options");
    }

    @Override
    public boolean isEmpty() {
      return true;
    }
  }

  interface DiscoveryConfig {

    DataDiscoveryConfig getDataDiscoveryConfig();
  }

  interface DataDiscoveryConfig {

    TablePattern getTablePattern(String defaultTablePattern);

    ErrorCollector getErrors();
  }
}
