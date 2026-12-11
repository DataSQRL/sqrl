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
package com.datasqrl.util;

import static org.apache.flink.table.api.config.ExecutionConfigOptions.TABLE_EXEC_SOURCE_IDLE_TIMEOUT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.datasqrl.config.PackageJson;
import com.datasqrl.config.PackageJsonImpl;
import com.datasqrl.config.SqrlConfig;
import com.datasqrl.config.SqrlConfigTest;
import com.datasqrl.deployment.model.JdbcStatementModel;
import com.datasqrl.deployment.model.KafkaNewTopicModel;
import com.datasqrl.error.CollectedException;
import com.datasqrl.error.ErrorCollector;
import com.datasqrl.server.config.AuthConfig;
import com.datasqrl.server.config.ServerConfigUtil;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import lombok.SneakyThrows;
import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ConfigLoaderUtilsTest {

  private ErrorCollector errors;
  private SqrlConfig config;

  @TempDir private Path tempDir;

  @BeforeEach
  void setup() {
    errors = ErrorCollector.root();
    config = SqrlConfig.createCurrentVersion();
  }

  @Test
  void givenJsonConfigFile_whenLoadViaCommons_thenParsesCorrectly() {
    var res =
        ConfigLoaderUtils.loadResolvedConfigFromFile(
            errors, Path.of("src/test/resources/config/config1.json"), null);
    var config1 = getSqrlConfig(res);
    testConfig1(config1);
    testSubConf(config1.getSubConfig("sub-conf"));
  }

  @Test
  void givenLoadedConfig_whenWriteToFile_thenLoadsIdentically() {
    var res =
        ConfigLoaderUtils.loadResolvedConfigFromFile(
            errors, Path.of("src/test/resources/config/config1.json"), null);
    var loadedConfig = getSqrlConfig(res);
    var tempFile2 = createTempFile();
    loadedConfig.toFile(tempFile2);

    res = ConfigLoaderUtils.loadResolvedConfigFromFile(errors, tempFile2, null);
    var reloadedConfig = getSqrlConfig(res);
    testConfig1(reloadedConfig);
    testSubConf(reloadedConfig.getSubConfig("sub-conf"));
  }

  @Test
  void givenNewConfig_whenSetPropertiesAndObjects_thenPersistsCorrectly() {
    var newConf = SqrlConfig.createCurrentVersion();
    newConf.setProperty("test", true);
    var tc = new SqrlConfigTest.TestClass(9, "boat", List.of("x", "y", "z"));
    newConf.getSubConfig("clazz").setProperties(tc);
    assertThat(newConf.asBool("test").get()).isTrue();
    assertThat(newConf.getSubConfig("clazz").allAs(SqrlConfigTest.TestClass.class).get().field3)
        .isEqualTo(tc.field3);
    var tempFile2 = createTempFile();
    newConf.toFile(tempFile2, true);
    var config2 =
        ((PackageJsonImpl) ConfigLoaderUtils.loadResolvedConfigFromFile(errors, tempFile2, null))
            .getSqrlConfig();
    assertThat(config2.asBool("test").get()).isTrue();
    var tc2 = config2.getSubConfig("clazz").allAs(SqrlConfigTest.TestClass.class).get();
    assertThat(tc2.field1).isEqualTo(tc.field1);
    assertThat(tc2.field2).isEqualTo(tc.field2);
    assertThat(tc2.field3).isEqualTo(tc.field3);
  }

  @Test
  @SneakyThrows
  void givenConfigWithData_whenToFile_thenWritesAndLoadsCorrectly() {
    config.setProperty("key1", "value1");
    config.setProperty("key2", 42);
    config.getSubConfig("nested").setProperty("key", "nestedValue");

    var tempFile = createTempFile();
    config.toFile(tempFile);

    assertThat(tempFile).exists();

    SqrlConfig loadedConfig =
        ((PackageJsonImpl) ConfigLoaderUtils.loadResolvedConfigFromFile(errors, tempFile, null))
            .getSqrlConfig();
    assertThat(loadedConfig.asString("key1").get()).isEqualTo("value1");
    assertThat(loadedConfig.asInt("key2").get()).isEqualTo(42);
    assertThat(loadedConfig.getSubConfig("nested").asString("key").get()).isEqualTo("nestedValue");
  }

  @Test
  void givenNoPaths_loadDefaultConfig_thenReturnsDefaults() {
    var underTest = ConfigLoaderUtils.loadDefaultConfig(errors);
    underTest.removeDisabledEngineConfigurations(errors);

    assertThat(underTest).isNotNull();
    assertThat(underTest.getVersion()).isEqualTo(1);
    assertThat(underTest.getEnabledEngines()).contains("vertx", "postgres", "kafka", "flink");
    assertThat(underTest.getTestConfig()).isNotNull();
    assertThat(underTest.getEngines().getEngineConfig("flink")).isPresent();
    assertThat(underTest.getEngines().getEngineConfig("duckdb")).isNotPresent();
    assertThat(errors).isEmpty();
    assertThat(underTest.getScriptConfig().getGraphql()).isEmpty();
  }

  @Test
  void givenNoPaths_whenLoadingUnresolvedConfig_thenReturnsDefaults() {
    var underTest = ConfigLoaderUtils.loadUnresolvedConfig(errors, List.of());
    underTest.removeDisabledEngineConfigurations(errors);

    assertThat(underTest).isNotNull();
    assertThat(underTest.getVersion()).isEqualTo(1);
    assertThat(underTest.getEnabledEngines()).contains("vertx", "postgres", "kafka", "flink");
    assertThat(underTest.getTestConfig()).isNotNull();
    assertThat(underTest.getEngines().getEngineConfig("flink")).isPresent();
    assertThat(underTest.getEngines().getEngineConfig("duckdb")).isNotPresent();
    assertThat(errors).isEmpty();
    assertThat(underTest.getScriptConfig().getGraphql()).isEmpty();
  }

  @Test
  void givenNoIdleTimeout_whenLoadingUnresolvedTestConfig_thenSourceIdlenessIsDisabled() {
    var underTest = ConfigLoaderUtils.loadUnresolvedTestConfig(errors, List.of());

    assertThat(underTest.getEngines().getEngineConfigOrEmpty("flink").getConfig())
        .containsEntry(TABLE_EXEC_SOURCE_IDLE_TIMEOUT.key(), "0 s");
    assertThat(errors).isEmpty();
  }

  @Test
  @SneakyThrows
  void givenUserIdleTimeout_whenLoadingUnresolvedTestConfig_thenUserValueOverridesTestDefault() {
    var packageFile = tempDir.resolve("package.json");
    Files.writeString(
        packageFile,
        "{\"engines\":{\"flink\":{\"config\":{\"table.exec.source.idle-timeout\":\"1 s\"}}}}");

    var underTest = ConfigLoaderUtils.loadUnresolvedTestConfig(errors, List.of(packageFile));

    assertThat(underTest.getEngines().getEngineConfigOrEmpty("flink").getConfig())
        .containsEntry(TABLE_EXEC_SOURCE_IDLE_TIMEOUT.key(), "1 s");
    assertThat(errors).isEmpty();
  }

  @Test
  @SneakyThrows
  void givenDisabledEngineConfigurationInSeparatePackageFile_whenMerged_thenRemovesItWithWarning() {
    var enabledEngines = tempDir.resolve("enabled-engines.json");
    var engineConfiguration = tempDir.resolve("engine-configuration.json");
    Files.writeString(enabledEngines, "{\"enabled-engines\":[\"flink\"]}");
    Files.writeString(
        engineConfiguration, "{\"engines\":{\"postgres\":{\"partition-premake\":4}}}");

    var underTest =
        ConfigLoaderUtils.loadUnresolvedConfig(
            errors, List.of(enabledEngines, engineConfiguration), List.of());
    underTest.removeDisabledEngineConfigurations(errors);

    assertThat(underTest.getEngines().getEngineConfig("postgres")).isNotPresent();
    assertThat(errors).hasSize(1);
    assertThat(errors.toString())
        .contains("Removed configurations for engines not listed in 'enabled-engines': [postgres]");
  }

  @Test
  void givenSinglePath_whenLoadingUnresolvedConfig_thenOverridesDefaults() {
    var underTest =
        ConfigLoaderUtils.loadUnresolvedConfig(
            errors, List.of(Path.of("src/test/resources/config/test-package.json")));
    underTest.removeDisabledEngineConfigurations(errors);

    assertThat(underTest).isNotNull();
    assertThat(underTest.getVersion()).isEqualTo(1);

    assertThat(underTest.getEnabledEngines()).containsExactly("iceberg");

    assertThat(underTest.getTestConfig()).isNotNull();
    assertThat(underTest.getEngines().getEngineConfig("flink")).isNotPresent();
    assertThat(errors).isEmpty();
    assertThat(underTest.getScriptConfig().getGraphql()).isEmpty();
  }

  @Test
  void givenTestEngineAddedBeforeCleanup_thenRetainsItsDefaultConfiguration() {
    var underTest =
        ConfigLoaderUtils.loadUnresolvedConfig(
            errors, List.of(Path.of("src/test/resources/config/test-package.json")));

    underTest.setEnabledEngines(List.of("iceberg", "postgres"));
    underTest.removeDisabledEngineConfigurations(errors);

    assertThat(underTest.getEngines().getEngineConfig("postgres")).isPresent();
    assertThat(errors).isEmpty();
  }

  @Test
  void loadResolvedConfig_shouldThrow_whenDeployDirDoesNotExist() {
    Path invalidDir = tempDir.resolve("nonexistent");

    assertThatThrownBy(() -> ConfigLoaderUtils.loadResolvedConfig(null, invalidDir))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("nonexistent' does not exist");
  }

  @Test
  void givenPlanDirWithFlinkSql_whenHasFlinkJob_thenTrue() throws IOException {
    var planDir = Files.createDirectories(tempDir.resolve("plan"));
    Files.writeString(planDir.resolve("flink-sql.sql"), "EXECUTE STATEMENT SET BEGIN END");

    assertThat(ConfigLoaderUtils.hasFlinkJob(planDir)).isTrue();
  }

  @Test
  void givenPlanDirWithoutFlinkSql_whenHasFlinkJob_thenFalse() throws IOException {
    var planDir = Files.createDirectories(tempDir.resolve("plan"));
    Files.writeString(planDir.resolve("iceberg.json"), "{}");

    assertThat(ConfigLoaderUtils.hasFlinkJob(planDir)).isFalse();
    assertThat(ConfigLoaderUtils.hasFlinkJob(tempDir.resolve("missing"))).isFalse();
  }

  @Test
  void loadFlinkConfig_shouldLoadSuccessfully_whenConfigExists() throws IOException {
    // Arrange
    Path planDir = tempDir.resolve("plan");
    planDir.toFile().mkdirs();

    Path flinkConfig = planDir.resolve("flink-config.yaml");
    String yamlContent = "jobmanager.rpc.address: localhost";

    Files.writeString(flinkConfig, yamlContent);

    // Act
    Configuration conf = ConfigLoaderUtils.loadFlinkConfig(planDir);

    // Assert
    assertThat(conf).isNotNull();
    assertThat(conf.getString("jobmanager.rpc.address", null)).isEqualTo("localhost");
  }

  @Test
  void loadFlinkConfig_shouldThrow_whenPlanDirDoesNotExist() {
    Path invalidDir = tempDir.resolve("doesNotExist");

    assertThatThrownBy(() -> ConfigLoaderUtils.loadFlinkConfig(invalidDir))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("plan dir does not exist");
  }

  @Test
  void loadFlinkConfig_shouldThrow_whenFlinkConfigYamlMissing() {
    Path planDir = tempDir.resolve("planWithoutYaml");
    planDir.toFile().mkdirs();

    assertThatThrownBy(() -> ConfigLoaderUtils.loadFlinkConfig(planDir))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'flink-config.yaml' does not found");
  }

  private SqrlConfig getSqrlConfig(PackageJson packageJson) {
    return ((PackageJsonImpl) packageJson).getSqrlConfig();
  }

  private void testConfig1(SqrlConfig config) {
    assertThat(config.asInt("key2").get()).isEqualTo(5);
    assertThat(config.asLong("key2").get()).isEqualTo(5L);
    assertThat(config.asString("key1").get()).isEqualTo("value1");
    assertThat(config.asBool("key3").get()).isTrue();
    assertThat(config.asList("list", String.class).get()).isEqualTo(List.of("a", "b", "c"));
    var map = config.asMap("map", SqrlConfigTest.TestClass.class).get();
    assertThat(map).hasSize(3);
    assertThat(map.get("e2").field1).isEqualTo(7);
    assertThat(map.get("e3").field2).isEqualTo("flip");
    assertThat(map.get("e1").field3).isEqualTo(List.of("a", "b", "c"));
    assertThat(config.getVersion()).isEqualTo(1);

    var x1 = config.as("x1", SqrlConfigTest.ConstraintClass.class).get();
    assertThat(x1.integer).isEqualTo(2);
    assertThat(x1.flag).isFalse();
    assertThat(x1.string).isEqualTo("hello world");

    var x2 = config.as("x2", SqrlConfigTest.ConstraintClass.class).get();
    assertThat(x2.integer).isEqualTo(33);

    assertThatThrownBy(() -> config.as("xf1", SqrlConfigTest.ConstraintClass.class).get())
        .isInstanceOf(CollectedException.class)
        .hasMessageContaining("is not valid");

    assertThatThrownBy(() -> config.as("xf2", SqrlConfigTest.ConstraintClass.class).get())
        .isInstanceOf(CollectedException.class)
        .hasMessageContaining("Could not find key");

    var nested = config.as("nested", SqrlConfigTest.NestedClass.class).get();
    assertThat(nested.counter).isEqualTo(5);
    assertThat(nested.obj.integer).isEqualTo(33);
    assertThat(nested.obj.flag).isTrue();
  }

  private void testSubConf(SqrlConfig config) {
    assertThat(config.asString("delimited.config.option").get()).isEqualTo("that");
    assertThat(config.asInt("one").get()).isEqualTo(1);
    assertThat(config.asString("token").get()).isEqualTo("piff");
  }

  @Test
  void givenCompiledPlan_whenLoadFlinkCompiledPlan_thenReturnsPlan() throws IOException {
    var planDir = flinkPlanDir("{\"flinkVersion\": \"2.3\", \"nodes\": []}");

    var compiledPlan = ConfigLoaderUtils.loadFlinkCompiledPlan(planDir, ErrorCollector.root());

    assertThat(compiledPlan)
        .hasValueSatisfying(
            plan -> assertThat(plan.path("flinkVersion").asText()).isEqualTo("2.3"));
  }

  @Test
  void givenPlanDirWithoutCompiledPlan_whenLoadFlinkCompiledPlan_thenReturnsEmpty()
      throws IOException {
    var planDir = Files.createDirectories(tempDir.resolve("plan"));

    assertThat(ConfigLoaderUtils.loadFlinkCompiledPlan(planDir, ErrorCollector.root())).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "{\"flinkVersion\": \"2.3\"}"})
  void givenCompiledPlanWithoutNodes_whenLoadFlinkCompiledPlan_thenFatalNotACompiledPlan(
      String compiledPlanContent) throws IOException {
    var planDir = flinkPlanDir(compiledPlanContent);

    assertThatThrownBy(
            () -> ConfigLoaderUtils.loadFlinkCompiledPlan(planDir, ErrorCollector.root()))
        .isInstanceOf(CollectedException.class)
        .hasMessageContaining("is not a compiled Flink plan");
  }

  @Test
  void givenInvalidJson_whenLoadFlinkCompiledPlan_thenFatalWithFilePath() throws IOException {
    var planDir = flinkPlanDir("{\"nodes\": [");

    assertThatThrownBy(
            () -> ConfigLoaderUtils.loadFlinkCompiledPlan(planDir, ErrorCollector.root()))
        .isInstanceOf(CollectedException.class)
        .hasMessageContaining("Cannot read " + planDir.resolve("flink-compiled-plan.json"));
  }

  /** Writes a plan folder with a {@code flink-compiled-plan.json} of the given content. */
  private Path flinkPlanDir(String compiledPlanContent) throws IOException {
    var planDir = Files.createDirectories(tempDir.resolve("plan"));
    Files.writeString(planDir.resolve("flink-compiled-plan.json"), compiledPlanContent);
    return planDir;
  }

  @Test
  void givenNonExistentPlanDir_whenLoadKafkaPhysicalPlan_thenThrowsIllegalArgumentException() {
    // Given
    Path nonExistentDir = tempDir.resolve("nonexistent");

    // When & Then
    assertThatThrownBy(() -> ConfigLoaderUtils.loadKafkaPhysicalPlan(nonExistentDir))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("plan dir does not exist");
  }

  @Test
  void givenPlanDirWithoutKafkaJson_whenLoadKafkaPhysicalPlan_thenReturnsEmpty()
      throws IOException {
    // Given
    Path planDir = tempDir.resolve("plan");
    Files.createDirectories(planDir);

    // When
    var result = ConfigLoaderUtils.loadKafkaPhysicalPlan(planDir);

    // Then
    assertThat(result).isEmpty();
  }

  @Test
  void givenPlanDirWithValidKafkaJson_whenLoadKafkaPhysicalPlan_thenReturnsPopulatedPlan()
      throws IOException {
    // Given
    Path planDir = tempDir.resolve("plan");
    Files.createDirectories(planDir);

    String kafkaJsonContent =
        """
        {
          "topics": [
            {
              "topicName": "orders",
              "numPartitions": 3,
              "replicationFactor": 1
            },
            {
              "topicName": "customers",
              "numPartitions": 1,
              "replicationFactor": 1
            }
          ],
          "testRunnerTopics": [
            {
              "topicName": "test-topic-1",
              "numPartitions": 1,
              "replicationFactor": 1
            },
            {
              "topicName": "test-topic-2",
              "numPartitions": 1,
              "replicationFactor": 1
            }
          ]
        }
        """;

    Path kafkaJsonFile = planDir.resolve("kafka.json");
    Files.writeString(kafkaJsonFile, kafkaJsonContent);

    // When
    var result = ConfigLoaderUtils.loadKafkaPhysicalPlan(planDir);

    // Then
    assertThat(result).isPresent();
    var kafkaPlan = result.get();
    assertThat(kafkaPlan.topics()).hasSize(2);
    assertThat(kafkaPlan.topics().get(0).topicName()).isEqualTo("orders");
    assertThat(kafkaPlan.topics().get(0).numPartitions()).isEqualTo(3);
    assertThat(kafkaPlan.topics().get(1).topicName()).isEqualTo("customers");
    assertThat(kafkaPlan.topics().get(1).numPartitions()).isEqualTo(1);

    assertThat(kafkaPlan.testRunnerTopics().stream().map(KafkaNewTopicModel::topicName))
        .containsExactlyInAnyOrder("test-topic-1", "test-topic-2");
    assertThat(kafkaPlan.isEmpty()).isFalse();
  }

  @Test
  void
      givenPlanDirWithMalformedKafkaJson_whenLoadKafkaPhysicalPlan_thenThrowsIllegalStateException()
          throws IOException {
    // Given
    Path planDir = tempDir.resolve("plan");
    Files.createDirectories(planDir);

    String malformedKafkaJson = "{ invalid json }";
    Path kafkaJsonFile = planDir.resolve("kafka.json");
    Files.writeString(kafkaJsonFile, malformedKafkaJson);

    // When & Then
    assertThatThrownBy(() -> ConfigLoaderUtils.loadKafkaPhysicalPlan(planDir))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Failed to load");
  }

  @Test
  void givenNonExistentPlanDir_whenLoadPostgresPhysicalPlan_thenThrowsIllegalArgumentException() {
    // Given
    Path nonExistentDir = tempDir.resolve("nonexistent");

    // When & Then
    assertThatThrownBy(() -> ConfigLoaderUtils.loadPostgresPhysicalPlan(nonExistentDir))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("plan dir does not exist");
  }

  @Test
  void givenPlanDirWithoutPostgresJson_whenLoadPostgresPhysicalPlan_thenReturnsEmpty()
      throws IOException {
    // Given
    Path planDir = tempDir.resolve("plan");
    Files.createDirectories(planDir);

    // When
    var result = ConfigLoaderUtils.loadPostgresPhysicalPlan(planDir);

    // Then
    assertThat(result).isEmpty();
  }

  @Test
  void givenPlanDirWithValidPostgresJson_whenLoadPostgresPhysicalPlan_thenReturnsJdbcPlanModel()
      throws IOException {
    // Given
    Path planDir = tempDir.resolve("plan");
    Files.createDirectories(planDir);

    String postgresJsonContent =
        """
        {
          "statements": [
            {
               "name": "create_users_table",
               "type": "TABLE",
               "sql": "CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(100))",
               "ttl": 30.0
            },
            {
              "name": "create_orders_table",
              "type": "TABLE",
              "sql": "CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, amount DECIMAL(10,2))"
            },
            {
              "name": "create_index",
              "type": "INDEX",
              "sql": "CREATE INDEX idx_user_id ON orders(user_id)"
            }
          ]
        }
        """;

    Path postgresJsonFile = planDir.resolve("postgres.json");
    Files.writeString(postgresJsonFile, postgresJsonContent);

    // When
    var result = ConfigLoaderUtils.loadPostgresPhysicalPlan(planDir);

    // Then
    assertThat(result).isPresent();
    var jdbcPlan = result.get();
    assertThat(jdbcPlan.statements()).hasSize(3);

    var statements = jdbcPlan.statements();
    assertThat(statements.get(0).name()).isEqualTo("create_users_table");
    assertThat(statements.get(0).type()).isEqualTo(JdbcStatementModel.Type.TABLE);
    assertThat(statements.get(0).sql()).contains("CREATE TABLE users");
    assertThat(statements.get(0).ttl()).isEqualTo(Duration.ofSeconds(30));

    assertThat(statements.get(1).name()).isEqualTo("create_orders_table");
    assertThat(statements.get(1).type()).isEqualTo(JdbcStatementModel.Type.TABLE);
    assertThat(statements.get(1).sql()).contains("CREATE TABLE orders");

    assertThat(statements.get(2).name()).isEqualTo("create_index");
    assertThat(statements.get(2).type()).isEqualTo(JdbcStatementModel.Type.INDEX);
    assertThat(statements.get(2).sql()).contains("CREATE INDEX");
  }

  @Test
  void
      givenPlanDirWithMalformedPostgresJson_whenLoadPostgresPhysicalPlan_thenThrowsIllegalStateException()
          throws IOException {
    // Given
    Path planDir = tempDir.resolve("plan");
    Files.createDirectories(planDir);

    String malformedPostgresJson = "{ invalid json }";
    Path postgresJsonFile = planDir.resolve("postgres.json");
    Files.writeString(postgresJsonFile, malformedPostgresJson);

    // When & Then
    assertThatThrownBy(() -> ConfigLoaderUtils.loadPostgresPhysicalPlan(planDir))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Failed to load");
  }

  @Test
  void givenPlanDirWithEmptyPostgresStatements_whenLoadPostgresPhysicalPlan_thenReturnsEmptyPlan()
      throws IOException {
    // Given
    Path planDir = tempDir.resolve("plan");
    Files.createDirectories(planDir);

    String emptyPostgresJson =
        """
        {
          "statements": []
        }
        """;

    Path postgresJsonFile = planDir.resolve("postgres.json");
    Files.writeString(postgresJsonFile, emptyPostgresJson);

    // When
    var result = ConfigLoaderUtils.loadPostgresPhysicalPlan(planDir);

    // Then
    assertThat(result).isPresent();
    assertThat(result.get().statements()).isEmpty();
  }

  @Test
  void givenLaterLayerWithIssuers_whenMerged_thenIssuersArrayIsReplacedWhole() {
    var authConfig =
        mergedAuthConfig(
            "{\"leeway\":30,\"issuers\":["
                + issuer("https://a/")
                + ","
                + issuer("https://b/")
                + "]}",
            "{\"issuers\":[" + issuer("https://c/") + "]}");

    assertThat(authConfig.authorizationServers()).containsExactly("https://c/");
    assertThat(authConfig.issuers().get(0).leeway()).isEqualTo(30);
  }

  @Test
  void givenLaterLayerWithOnlyLeeway_whenMerged_thenIssuersKeptAndLeewayAppliesWithoutOverride() {
    var authConfig =
        mergedAuthConfig(
            "{\"issuers\":["
                + issuer("https://a/")
                + ",{\"issuer\":\"https://b/\",\"audiences\":[\"y\"],\"leeway\":5}]}",
            "{\"leeway\":90}");

    assertThat(authConfig.authorizationServers()).containsExactly("https://a/", "https://b/");
    assertThat(authConfig.issuers()).extracting(AuthConfig.Issuer::leeway).containsExactly(90, 5);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "{\"oauthConfig\":{\"oauth2Options\":{\"site\":\"https://other-idp.example.com\"}}}",
        "{\"jwtAuth\":{\"pubSecKeys\":[{\"algorithm\":\"HS256\",\"buffer\":\"dGVzdA==\"}]}}"
      })
  void givenEarlierDeprecatedAuthLayer_whenLaterLayerSetsAuth_thenMixingIsRejected(
      String earlierLayer) {
    var vertxConfig =
        mergedVertxConfig(earlierLayer, "{\"auth\":{\"issuers\":[" + issuer("https://a/") + "]}}");

    assertThatThrownBy(() -> ServerConfigUtil.fromConfigMap(vertxConfig))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith(
            "'auth' cannot be combined with the deprecated 'jwtAuth' or 'oauthConfig'");
  }

  @Test
  void givenEarlierOauthConfigLayer_whenLaterLayerSetsAuthAndNullsOauthConfig_thenAuthIsUsed() {
    var vertxConfig =
        mergedVertxConfig(
            "{\"oauthConfig\":{\"oauth2Options\":{\"site\":\"https://other-idp.example.com\"}}}",
            "{\"oauthConfig\":null,\"auth\":{\"issuers\":[" + issuer("https://a/") + "]}}");

    var serverConfig = ServerConfigUtil.fromConfigMap(vertxConfig);

    assertThat(serverConfig.getOauthConfig()).isNull();
    assertThat(serverConfig.getAuthConfig().authorizationServers()).containsExactly("https://a/");
  }

  private AuthConfig mergedAuthConfig(String baseAuth, String overlayAuth) {
    var vertxConfig =
        mergedVertxConfig("{\"auth\":" + baseAuth + "}", "{\"auth\":" + overlayAuth + "}");
    return ServerConfigUtil.fromConfigMap(vertxConfig).getAuthConfig();
  }

  @SneakyThrows
  private Map<String, Object> mergedVertxConfig(String baseConfig, String overlayConfig) {
    var base = tempDir.resolve("package.json");
    var overlay = tempDir.resolve("package-deploy.json");
    Files.writeString(base, "{\"engines\":{\"vertx\":{\"config\":" + baseConfig + "}}}");
    Files.writeString(overlay, "{\"engines\":{\"vertx\":{\"config\":" + overlayConfig + "}}}");

    var merged = ConfigLoaderUtils.loadUnresolvedConfig(errors, List.of(base, overlay), List.of());

    assertThat(errors).isEmpty();
    return merged.getEngines().getEngineConfigOrEmpty("vertx").getConfig();
  }

  private static String issuer(String issuer) {
    return "{\"issuer\":\"" + issuer + "\",\"audiences\":[\"x\"]}";
  }

  @SneakyThrows
  private Path createTempFile() {
    return Files.createTempFile("configuration", ".json");
  }
}
