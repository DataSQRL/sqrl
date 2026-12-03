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
package com.datasqrl.server.config;

import static com.datasqrl.util.JsonUtils.MAPPER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import com.datasqrl.util.JsonUtils;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class ServerConfigTest {

  @Test
  void given_emptyJson_when_constructorCalled_then_createsConfigWithDefaults() {
    var json = MAPPER.createObjectNode();

    var serverConfig = ServerConfigUtil.fromConfigMap(MAPPER.convertValue(json, Map.class));

    assertThat(serverConfig.getServletConfig()).isNotNull();
    assertThat(serverConfig.getGraphQLHandlerOptions()).isNotNull();
    assertThat(serverConfig.getGraphiQLHandlerOptions()).isNull();
    assertThat(serverConfig.getGracefulShutdownTimeoutSeconds()).isEqualTo(15);
    assertThat(serverConfig.getHttpServerOptions()).isNotNull();
    assertThat(serverConfig.getPgConnectOptions()).isNotNull();
    assertThat(serverConfig.getPoolOptions()).isNotNull();
    assertThat(serverConfig.getCorsHandlerOptions()).isNotNull();
    assertThat(serverConfig.getJwtAuth()).isNull();
    assertThat(serverConfig.getOpenApiConfig()).isNotNull();
    assertThat(serverConfig.getGraphQLTailSampleTracingConfig()).isNotNull();
    assertThat(serverConfig.getGraphQLTailSampleTracingConfig().isEnabled()).isFalse();
    assertThat(serverConfig.getGraphQLParserConfig()).isNotNull();
    assertThat(serverConfig.getGraphQLParserConfig().getMaxTokens()).isNull();
    assertThat(serverConfig.getKafkaMutationConfig()).isNull();
    assertThat(serverConfig.getKafkaSubscriptionConfig()).isNull();
    assertThat(serverConfig.isLogForwardedClientAddress()).isTrue();
  }

  @Test
  void given_jsonWithAllFields_when_constructorCalled_then_createsConfigWithAllValues() {
    var json = MAPPER.createObjectNode();
    json.set("servletConfig", MAPPER.createObjectNode().put("graphQLEndpoint", "/custom-graphql"));
    json.set("graphQLHandlerOptions", MAPPER.createObjectNode());
    json.set("graphiQLHandlerOptions", MAPPER.createObjectNode());
    json.put("gracefulShutdownTimeoutSeconds", 45);
    json.set("httpServerOptions", MAPPER.createObjectNode().put("port", 9999));
    json.set(
        "pgConnectOptions",
        MAPPER.createObjectNode().put("host", "custom-host").put("port", "1234"));
    json.set("poolOptions", MAPPER.createObjectNode().put("maxSize", 20));
    json.set("corsHandlerOptions", MAPPER.createObjectNode().put("allowCredentials", true));
    json.set(
        "jwtAuth",
        MAPPER
            .createObjectNode()
            .set(
                "pubSecKeys",
                MAPPER
                    .createArrayNode()
                    .add(
                        MAPPER
                            .createObjectNode()
                            .put("algorithm", "HS256")
                            .put("buffer", "dGVzdA=="))));
    json.put("logForwardedClientAddress", false);
    json.set("openApiConfig", MAPPER.createObjectNode().put("enabled", true));
    json.set(
        "graphQLTailSampleTracingConfig",
        MAPPER
            .createObjectNode()
            .put("enabled", true)
            .put("defaultThresholdMs", 750)
            .put("maxLoggedTracesPerMinute", 10)
            .set("thresholds", MAPPER.createObjectNode().put("Query.HighTempAlert", 250)));
    json.set(
        "graphQLParserConfig",
        MAPPER
            .createObjectNode()
            .put("maxCharacters", 2_000_000)
            .put("maxTokens", 45_000)
            .put("maxWhitespaceTokens", 400_000)
            .put("maxRuleDepth", 700)
            .put("captureIgnoredChars", true)
            .put("captureSourceLocation", false)
            .put("captureLineComments", true)
            .put("readerTrackData", false)
            .put("redactTokenParserErrorMessages", true));
    json.set(
        "jdbcStatementLogConfig",
        MAPPER
            .createObjectNode()
            .set(
                "largeResults",
                MAPPER.createObjectNode().put("enabled", true).put("rowCountThreshold", 5000)));

    var kafkaMutationConfig = MAPPER.createObjectNode();
    kafkaMutationConfig.put("bootstrap.servers", "localhost:9092");
    kafkaMutationConfig.put("topic", "mutations");
    json.set("kafkaMutationConfig", kafkaMutationConfig);

    var kafkaSubscriptionConfig = MAPPER.createObjectNode();
    kafkaSubscriptionConfig.put("bootstrap.servers", "localhost:9092");
    kafkaSubscriptionConfig.put("groupId", "test-group");
    json.set("kafkaSubscriptionConfig", kafkaSubscriptionConfig);

    var serverConfig = ServerConfigUtil.fromConfigMap(MAPPER.convertValue(json, Map.class));

    assertThat(serverConfig.getServletConfig()).isNotNull();
    assertThat(serverConfig.getGraphQLHandlerOptions()).isNotNull();
    assertThat(serverConfig.getGraphiQLHandlerOptions()).isNotNull();
    assertThat(serverConfig.getGracefulShutdownTimeoutSeconds()).isEqualTo(45);
    assertThat(serverConfig.getHttpServerOptions()).isNotNull();
    assertThat(serverConfig.getPgConnectOptions()).isNotNull();
    assertThat(serverConfig.getPoolOptions()).isNotNull();
    assertThat(serverConfig.getCorsHandlerOptions()).isNotNull();
    assertThat(serverConfig.getJwtAuth()).isNotNull();
    assertThat(serverConfig.getOpenApiConfig()).isNotNull();
    assertThat(serverConfig.getGraphQLTailSampleTracingConfig().isEnabled()).isTrue();
    assertThat(serverConfig.getGraphQLTailSampleTracingConfig().getDefaultThresholdMs())
        .isEqualTo(750);
    assertThat(serverConfig.getGraphQLTailSampleTracingConfig().getMaxLoggedTracesPerMinute())
        .isEqualTo(10);
    assertThat(serverConfig.getGraphQLTailSampleTracingConfig().getThresholds())
        .containsEntry("Query.HighTempAlert", 250L);
    assertThat(serverConfig.getGraphQLParserConfig().getMaxCharacters()).isEqualTo(2_000_000);
    assertThat(serverConfig.getGraphQLParserConfig().getMaxTokens()).isEqualTo(45_000);
    assertThat(serverConfig.getGraphQLParserConfig().getMaxWhitespaceTokens()).isEqualTo(400_000);
    assertThat(serverConfig.getGraphQLParserConfig().getMaxRuleDepth()).isEqualTo(700);
    assertThat(serverConfig.getGraphQLParserConfig().getCaptureIgnoredChars()).isTrue();
    assertThat(serverConfig.getGraphQLParserConfig().getCaptureSourceLocation()).isFalse();
    assertThat(serverConfig.getGraphQLParserConfig().getCaptureLineComments()).isTrue();
    assertThat(serverConfig.getGraphQLParserConfig().getReaderTrackData()).isFalse();
    assertThat(serverConfig.getGraphQLParserConfig().getRedactTokenParserErrorMessages()).isTrue();
    assertThat(serverConfig.getJdbcStatementLogConfig().getLargeResults().isEnabled()).isTrue();
    assertThat(serverConfig.getJdbcStatementLogConfig().getLargeResults().getRowCountThreshold())
        .isEqualTo(5000);
    assertThat(serverConfig.getKafkaMutationConfig()).isNotNull();
    assertThat(serverConfig.getKafkaSubscriptionConfig()).isNotNull();
    assertThat(serverConfig.isLogForwardedClientAddress()).isFalse();
  }

  @Test
  void given_jsonWithNullFields_when_constructorCalled_then_handlesNullsCorrectly() {
    var json = MAPPER.createObjectNode();
    json.putNull("servletConfig");
    json.putNull("graphQLHandlerOptions");
    json.putNull("httpServerOptions");
    json.putNull("pgConnectOptions");
    json.putNull("poolOptions");
    json.putNull("corsHandlerOptions");
    json.putNull("jwtAuth");
    json.putNull("openApiConfig");
    json.putNull("graphQLTailSampleTracingConfig");
    json.putNull("graphQLParserConfig");
    json.putNull("jdbcStatementLogConfig");
    json.putNull("kafkaMutationConfig");
    json.putNull("kafkaSubscriptionConfig");

    var serverConfig = ServerConfigUtil.fromConfigMap(MAPPER.convertValue(json, Map.class));

    // Fields with empty defaults should still be created
    assertThat(serverConfig.getServletConfig()).isNotNull();
    assertThat(serverConfig.getGraphQLHandlerOptions()).isNotNull();
    assertThat(serverConfig.getHttpServerOptions()).isNotNull();
    assertThat(serverConfig.getPoolOptions()).isNotNull();
    assertThat(serverConfig.getCorsHandlerOptions()).isNotNull();
    assertThat(serverConfig.getOpenApiConfig()).isNotNull();
    assertThat(serverConfig.getGraphQLTailSampleTracingConfig()).isNotNull();
    assertThat(serverConfig.getGraphQLParserConfig()).isNotNull();
    assertThat(serverConfig.getJdbcStatementLogConfig().getLargeResults().isEnabled()).isFalse();
    assertThat(serverConfig.getJdbcStatementLogConfig().getLargeResults().getRowCountThreshold())
        .isEqualTo(10000);

    // PgConnectOptions uses empty default when null
    assertThat(serverConfig.getPgConnectOptions()).isNotNull();

    // Null default mappings - these should be null when explicitly null or invalid
    assertThat(serverConfig.getJwtAuth()).isNull();
    assertThat(serverConfig.getKafkaMutationConfig()).isNull();
    assertThat(serverConfig.getKafkaSubscriptionConfig()).isNull();
  }

  @Test
  void givenStatementLogEntryNullOrPartial_whenParsed_thenMissingSettingsKeepTheirDefaults() {
    var nullEntry = MAPPER.createObjectNode();
    nullEntry.set("jdbcStatementLogConfig", MAPPER.createObjectNode().putNull("largeResults"));
    var partialEntry = MAPPER.createObjectNode();
    partialEntry.set(
        "jdbcStatementLogConfig",
        MAPPER
            .createObjectNode()
            .set("largeResults", MAPPER.createObjectNode().put("enabled", true)));

    var fromNull = ServerConfigUtil.fromConfigMap(MAPPER.convertValue(nullEntry, Map.class));
    var fromPartial = ServerConfigUtil.fromConfigMap(MAPPER.convertValue(partialEntry, Map.class));

    assertThat(fromNull.getJdbcStatementLogConfig().getLargeResults().isEnabled()).isFalse();
    assertThat(fromNull.getJdbcStatementLogConfig().getLargeResults().getRowCountThreshold())
        .isEqualTo(10000);
    assertThat(fromPartial.getJdbcStatementLogConfig().getLargeResults().isEnabled()).isTrue();
    assertThat(fromPartial.getJdbcStatementLogConfig().getLargeResults().getRowCountThreshold())
        .isEqualTo(10000);
  }

  @Test
  void given_constructorWithJson_when_created_then_configurationIsApplied() {
    var json = MAPPER.createObjectNode();
    json.set("servletConfig", MAPPER.createObjectNode().put("graphQLEndpoint", "/test"));

    var serverConfig = ServerConfigUtil.fromConfigMap(MAPPER.convertValue(json, Map.class));

    assertThat(serverConfig.getServletConfig()).isNotNull();
    assertThat(serverConfig.getGraphQLHandlerOptions()).isNotNull();
  }

  @Test
  void given_corsHandlerOptionsWithWildcardHeaders_when_constructorCalled_then_allowsAllHeaders() {
    var json = MAPPER.createObjectNode();
    var corsOptions = MAPPER.createObjectNode();
    corsOptions.put("allowedOrigin", "*");
    corsOptions.set(
        "allowedMethods", MAPPER.createArrayNode().add("POST").add("GET").add("OPTIONS"));
    corsOptions.set("allowedHeaders", MAPPER.createArrayNode().add("*"));
    json.set("corsHandlerOptions", corsOptions);

    var serverConfig = ServerConfigUtil.fromConfigMap(MAPPER.convertValue(json, Map.class));

    assertThat(serverConfig.getCorsHandlerOptions()).isNotNull();
    assertThat(serverConfig.getCorsHandlerOptions().getAllowedOrigin()).isEqualTo("*");
    assertThat(serverConfig.getCorsHandlerOptions().getAllowedMethods())
        .containsExactlyInAnyOrder("POST", "GET", "OPTIONS");
    assertThat(serverConfig.getCorsHandlerOptions().getAllowedHeaders()).containsExactly("*");
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          no auth config      | {}                                                                                      | false | false | false
          auth                | {"auth": {"issuers": [{"issuer": "https://a/", "audiences": ["https://api/"]}]}}        | false | false | true
          jwtAuth             | {"jwtAuth": {"pubSecKeys": [{"algorithm": "HS256", "buffer": "dGVzdA=="}]}}             | true  | false | true
          oauthConfig         | {"oauthConfig": {"oauth2Options": {"site": "https://auth.example.com"}}}                | false | true  | true
          oauthConfig no site | {"oauthConfig": {"oauth2Options": {}}}                                                  | false | false | false
          """)
  void given_authConfig_when_authProvidersChecked_then_matchesTheProvidersOfTheServer(
      String caseName,
      String configJson,
      boolean expectedJwtAuthProvider,
      boolean expectedOAuthProvider,
      boolean expectedAuthProvider)
      throws Exception {
    var serverConfig = ServerConfigUtil.fromConfigMap(MAPPER.readValue(configJson, Map.class));

    assertThat(serverConfig.hasJwtAuthProvider()).isEqualTo(expectedJwtAuthProvider);
    assertThat(serverConfig.hasOAuthProvider()).isEqualTo(expectedOAuthProvider);
    assertThat(serverConfig.hasAuthProvider()).isEqualTo(expectedAuthProvider);
  }

  @Test
  void given_duckDbConfigWithoutSpillKeys_when_parsed_then_usesSpillDefaults() {
    var duckDbConfig = parseDuckDbConfig(Map.of("url", "jdbc:duckdb:"));

    assertThat(duckDbConfig.getTempDirectory()).isNull();
    assertThat(duckDbConfig.getMaxTempDirectorySize()).isEqualTo("4GB");
  }

  @Test
  void given_duckDbConfigWithSpillKeys_when_parsed_then_setsThem() {
    var duckDbConfig =
        parseDuckDbConfig(
            Map.of(
                "url",
                "jdbc:duckdb:",
                "temp-directory",
                "/data/spill",
                "max-temp-directory-size",
                "10GB"));

    assertThat(duckDbConfig.getTempDirectory()).isEqualTo("/data/spill");
    assertThat(duckDbConfig.getMaxTempDirectorySize()).isEqualTo("10GB");
  }

  @Test
  void given_duckDbConfigWithoutPoolSize_when_parsed_then_poolSizeIsOne() {
    var duckDbConfig = parseDuckDbConfig(Map.of("url", "jdbc:duckdb:"));

    assertThat(duckDbConfig.getPoolSize()).isEqualTo(1);
  }

  @Test
  void given_duckDbConfigWithPoolSize_when_parsed_then_setsIt() {
    var duckDbConfig = parseDuckDbConfig(Map.of("url", "jdbc:duckdb:", "pool-size", 8));

    assertThat(duckDbConfig.getPoolSize()).isEqualTo(8);
  }

  @Test
  void given_duckDbConfigWithCredentialChain_when_parsed_then_flagIsTrue() {
    assertThat(parseDuckDbConfig(Map.of("url", "jdbc:duckdb:")).isUseCredentialChain()).isFalse();

    var duckDbConfig =
        parseDuckDbConfig(Map.of("url", "jdbc:duckdb:", "use-credential-chain", true));

    assertThat(duckDbConfig.isUseCredentialChain()).isTrue();
  }

  @Test
  void given_duckDbConfigWithS3Endpoint_when_parsed_then_setsIt() {
    var duckDbConfig =
        parseDuckDbConfig(Map.of("url", "jdbc:duckdb:", "s3-endpoint", "http://s3mock:9090"));

    assertThat(duckDbConfig.getS3Endpoint()).isEqualTo("http://s3mock:9090");
  }

  @Test
  void given_duckDbConfigWithoutIcebergCatalogs_when_parsed_then_listIsEmpty() {
    var duckDbConfig = parseDuckDbConfig(Map.of("url", "jdbc:duckdb:"));

    assertThat(duckDbConfig.getIcebergCatalogs()).isEmpty();
    assertThat(duckDbConfig.getMaxTableStaleness()).isNull();
  }

  @Test
  void given_duckDbConfigWithIcebergCatalogs_when_readWithEnv_then_resolvesPlaceholders()
      throws Exception {
    var configJson =
        """
        {"duckDbConfig": {
          "url": "jdbc:duckdb:",
          "use-credential-chain": true,
          "max-table-staleness": "5 seconds",
          "iceberg-catalogs": [
            {"alias": "lake", "type": "glue", "account": ":", "region": "${GLUE_REGION}"},
            {"alias": "sqrl_rest", "type": "rest", "uri": "${REST_URI}", "warehouse": "s3://wh"}
          ]}}
        """;
    var env = Map.of("GLUE_REGION", "eu-west-1", "REST_URI", "http://rest:8181");

    // The server reads vertx-config.json this way
    Map<String, Object> configMap =
        JsonUtils.getMapperWithEnvVarResolver(env).readValue(configJson, Map.class);
    var duckDbConfig = ServerConfigUtil.fromConfigMap(configMap).getDuckDbConfig();

    assertThat(duckDbConfig.getMaxTableStaleness()).isEqualTo("5 seconds");
    assertThat(duckDbConfig.getIcebergCatalogs())
        .extracting(
            JdbcConfig.IcebergCatalogConfig::getAlias,
            JdbcConfig.IcebergCatalogConfig::getType,
            JdbcConfig.IcebergCatalogConfig::getAccount,
            JdbcConfig.IcebergCatalogConfig::getRegion,
            JdbcConfig.IcebergCatalogConfig::getUri,
            JdbcConfig.IcebergCatalogConfig::getWarehouse)
        .containsExactly(
            tuple("lake", "glue", ":", "eu-west-1", null, null),
            tuple("sqrl_rest", "rest", null, null, "http://rest:8181", "s3://wh"));
  }

  private static JdbcConfig.DuckDbConfig parseDuckDbConfig(Map<String, Object> duckDbConfig) {
    return ServerConfigUtil.fromConfigMap(Map.of("duckDbConfig", duckDbConfig)).getDuckDbConfig();
  }
}
