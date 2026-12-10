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
package com.datasqrl.engine.log.kafka;

import static com.datasqrl.flinkrunner.connector.kafka.KeyFieldsOptions.SCAN_KEY_FIELDS_READ_FROM_VALUE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datasqrl.config.ConnectorConf;
import com.datasqrl.config.ConnectorFactoryFactory;
import com.datasqrl.config.PackageJson;
import com.datasqrl.config.TestRunnerConfiguration;
import com.datasqrl.config.TestScriptConfig;
import com.datasqrl.deployment.model.KafkaIncludedTopicModel;
import com.datasqrl.deployment.model.KafkaNewTopicModel;
import com.datasqrl.engine.EngineFeature;
import com.datasqrl.engine.log.MutationEngine.MutationSettings;
import com.datasqrl.error.ErrorCollector;
import com.datasqrl.error.ErrorMessage;
import com.datasqrl.planner.analyzer.TableAnalysis;
import com.datasqrl.planner.dag.plan.MaterializationStagePlan;
import com.datasqrl.planner.tables.FlinkTableBuilder;
import com.datasqrl.planner.tags.TableTags;
import com.datasqrl.planner.tags.TagDefinition;
import com.datasqrl.planner.tags.TagValue;
import com.datasqrl.server.MutationInsertType;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class KafkaLogEngineTest {

  private static final String TIMESTAMP_FORMAT = "flexible-json.timestamp-format.standard";
  private static final String KEY_FIELDS_READ_FROM_VALUE_KEY =
      SCAN_KEY_FIELDS_READ_FROM_VALUE.key();

  private final ConnectorConf streamConnectorConf = mock(ConnectorConf.class);
  private final ConnectorConf mutationConnectorConf = mock(ConnectorConf.class);
  private final PackageJson packageJson = mock(PackageJson.class);
  private final ConnectorFactoryFactory connectorFactory = mock(ConnectorFactoryFactory.class);

  private ErrorCollector errors;
  private KafkaLogEngine engine;
  private FlinkTableBuilder createdTableBuilder;

  @BeforeEach
  void setUp() {
    var engineConfig = mock(PackageJson.EngineConfig.class);
    when(engineConfig.getPropertyOptional(KafkaLogEngine.DEFAULT_TTL_KEY))
        .thenReturn(Optional.empty());
    when(engineConfig.getProperty("use-source-watermark")).thenReturn("false");
    when(engineConfig.getProperty("use-transaction-source-watermark")).thenReturn("false");
    when(engineConfig.getProperty("watermark")).thenReturn("0 ms");
    when(engineConfig.getProperty("transaction-watermark")).thenReturn("0 ms");
    when(engineConfig.getProperty("num-partitions")).thenReturn("1");
    when(engineConfig.getProperty("replication-factor")).thenReturn("1");

    var engines = mock(PackageJson.EnginesConfig.class);
    when(engines.getEngineConfigOrEmpty(KafkaLogEngineFactory.ENGINE_NAME))
        .thenReturn(engineConfig);
    when(packageJson.getEngines()).thenReturn(engines);
    var testRunnerConfig = mock(TestRunnerConfiguration.class);
    when(testRunnerConfig.getCreateTopics()).thenReturn(List.of());
    when(packageJson.getTestConfig()).thenReturn(testRunnerConfig);

    when(streamConnectorConf.toMap()).thenReturn(Map.of("format", "flexible-json"));
    when(connectorFactory.getConfig(KafkaLogEngineFactory.ENGINE_NAME))
        .thenReturn(streamConnectorConf);
    when(connectorFactory.getConfig(KafkaLogEngineFactory.ENGINE_NAME + "-mutation"))
        .thenReturn(mutationConnectorConf);

    errors = ErrorCollector.root();
    engine = newEngine(Map.of());
  }

  @Test
  void givenKafkaSafeConnector_whenCreateKeyedMutation_thenReadsKeyFieldsFromValue() {
    var options = createKeyedMutation("kafka-safe", Map.of());

    assertThat(options)
        .containsEntry("key.fields", "sensorid")
        .containsEntry(KEY_FIELDS_READ_FROM_VALUE_KEY, "true");
    assertThat(warnings()).isEmpty();
  }

  @Test
  void givenKafkaConnector_whenCreateKeyedMutation_thenWarnsThatRecordsWithoutKeyAreDropped() {
    var options = createKeyedMutation("kafka", Map.of());

    assertThat(options)
        .containsEntry("key.fields", "sensorid")
        .doesNotContainKey(KEY_FIELDS_READ_FROM_VALUE_KEY);
    assertThat(warnings())
        .extracting(ErrorMessage::getMessage)
        .singleElement()
        .asString()
        .contains("Reading", "'kafka' connector", "drops records without a message key");
  }

  @Test
  void givenReadingFromValueDisabledInWith_whenCreateKeyedMutation_thenKeepsTheConfiguredValue() {
    var options =
        createKeyedMutation("kafka-safe", Map.of(KEY_FIELDS_READ_FROM_VALUE_KEY, "false"));

    assertThat(options).containsEntry(KEY_FIELDS_READ_FROM_VALUE_KEY, "false");
  }

  @Test
  void givenFormatOptionInWith_whenCreateKeyedMutation_thenAppliesItToKeyAndValueFormat() {
    var options = createKeyedMutation("kafka-safe", Map.of(TIMESTAMP_FORMAT, "SQL"));

    assertThat(options)
        .containsEntry("key." + TIMESTAMP_FORMAT, "SQL")
        .containsEntry("value." + TIMESTAMP_FORMAT, "SQL")
        .doesNotContainKey(TIMESTAMP_FORMAT);
  }

  @Test
  void givenValueFormatOptionInWith_whenCreateKeyedMutation_thenKeepsItOverTheDefault() {
    var options = createKeyedMutation("kafka-safe", Map.of("value." + TIMESTAMP_FORMAT, "SQL"));

    assertThat(options)
        .containsEntry("key." + TIMESTAMP_FORMAT, "ISO-8601")
        .containsEntry("value." + TIMESTAMP_FORMAT, "SQL");
  }

  @Test
  void givenTableOfStandaloneInclude_whenCreateMutation_thenTableKeepsItsStandaloneInclude() {
    var table = createMutation("kafka-safe", readingTable(Map.of()), Optional.of("core"));

    assertThat(table.standaloneInclude()).contains("core");
  }

  @Test
  void givenOwnAndStandaloneIncludeMutations_whenPlanned_thenOnlyTheOwnTopicHasSettings() {
    var plan =
        plan(
            engine,
            kafkaTable("Feedback", Optional.empty()),
            kafkaTable("Order", Optional.of("shared")));

    assertThat(plan.topics())
        .singleElement()
        .satisfies(
            topic -> {
              assertThat(topic.topic().topicName()).isEqualTo("Feedback");
              assertThat(topic.topic().numPartitions()).isOne();
              assertThat(topic.topic().type()).isEqualTo(KafkaNewTopicModel.Type.MUTATION);
            });
    assertThat(plan.includedTopics())
        .containsExactly(new KafkaIncludedTopicModel("Order", "Order_1", "Order", "shared"));
  }

  @Test
  void givenMutationWithTags_whenPlanned_thenItsTopicListsTheTags() {
    var pii = TagDefinition.of("pii", List.of("masked", "raw"), List.of());
    var mutation =
        (KafkaLogEngine.Table)
            kafkaTable("Feedback", Optional.empty())
                .withTags(TableTags.of(List.of(new TagValue(pii, 1))));

    var plan = plan(engine, mutation);

    assertThat(plan.topics())
        .singleElement()
        .satisfies(topic -> assertThat(topic.topic().tags()).containsExactly(entry("pii", "raw")));
  }

  @Test
  void givenStandaloneIncludeWithoutUsedTables_whenPlanned_thenNoticesThatItHasNoIncludedTopics() {
    var engine = newEngine(Map.of("shared", true, "unused", true, "catalog", false));

    plan(engine, kafkaTable("Order", Optional.of("shared")));

    assertThat(errors.getErrors())
        .filteredOn(ErrorMessage::isNotice)
        .extracting(ErrorMessage::getMessage)
        .singleElement()
        .asString()
        .contains("'unused'", "\"standalone\"", "includedTopics");
  }

  @Test
  void givenKafkaEngine_whenCheckFeatures_thenSharesItsTablesWithStandaloneIncludes() {
    assertThat(engine.supports(EngineFeature.SHARED_WITH_STANDALONE_INCLUDES)).isTrue();
  }

  @Test
  void givenStandaloneInclude_whenCreateIncludedTable_thenTableKeepsItsStandaloneInclude() {
    var table = createIncludedTable("${sqrl:table-name}", "BigOrders", "core");

    assertThat(table.topicName()).isEqualTo("BigOrders");
    assertThat(table.standaloneInclude()).contains("core");
  }

  @Test
  void givenMutationTopicOfSameInclude_whenCreateIncludedTableWithIt_thenUsesSubscriptionTopic() {
    createMutationWithTopic("Events", Optional.of("core"));

    var table = createIncludedTable("${sqrl:table-name}", "Events", "core");

    // The included project renames the topic in the same way
    assertThat(table.topicName()).isEqualTo("Events-subscription");
    assertThat(table.standaloneInclude()).contains("core");
  }

  @Test
  void givenMutationTopicOfThisProject_whenCreateIncludedTableWithIt_thenFailsWithError() {
    createMutationWithTopic("Events");

    // The included project does not know the mutation, so it writes into its topic
    assertThatThrownBy(() -> createIncludedTable("${sqrl:table-name}", "Events", "core"))
        .hasMessageContaining(
            "Kafka table 'Events' is written by the standalone include 'core' into the topic"
                + " 'Events', which is the topic of a mutation table that 'core' does not define");
  }

  @Test
  void givenTopicTemplateWithTableId_whenCreateIncludedTable_thenFailsWithError() {
    assertThatThrownBy(() -> createIncludedTable("acme-${sqrl:TABLE-ID}", "BigOrders", "core"))
        .hasMessageContaining("Kafka table 'BigOrders' is written by the standalone include 'core'")
        .hasMessageContaining("'${sqrl:table-id}'");
  }

  @Test
  void givenOwnAndIncludedComputedTables_whenPlanned_thenOnlyTheOwnTopicHasSettings() {
    var plan =
        plan(
            engine,
            List.of(
                kafkaTable("Alerts", Optional.empty()),
                kafkaTable("BigOrders", Optional.of("shared"))),
            List.of(kafkaTable("Order", Optional.of("shared"))));

    assertThat(plan.topics())
        .singleElement()
        .satisfies(
            topic -> {
              assertThat(topic.topic().topicName()).isEqualTo("Alerts");
              assertThat(topic.topic().type()).isEqualTo(KafkaNewTopicModel.Type.SUBSCRIPTION);
            });
    assertThat(plan.includedTopics())
        .containsExactly(
            new KafkaIncludedTopicModel("BigOrders", "BigOrders_1", "BigOrders", "shared"),
            new KafkaIncludedTopicModel("Order", "Order_1", "Order", "shared"));
  }

  @Test
  void givenStandaloneIncludeWithOnlyAnIncludedComputedTable_whenPlanned_thenDoesNotNotice() {
    var engine = newEngine(Map.of("shared", true));

    plan(engine, List.of(kafkaTable("BigOrders", Optional.of("shared"))), List.of());

    assertThat(errors.getErrors()).noneMatch(ErrorMessage::isNotice);
  }

  @Test
  void givenMutationTopic_whenPlannerCreatesTableWithThatTopic_thenUsesSubscriptionTopic() {
    createMutationWithTopic("Events");

    var table = createTable("${sqrl:table-name}", "Events", false);

    assertThat(table.topicName()).isEqualTo("Events-subscription");
    assertThat(createdTableBuilder.getConnectorOptions())
        .containsEntry(KafkaLogEngine.CONNECTOR_TOPIC_KEY, "Events-subscription");
  }

  @Test
  void givenTopicTemplateWithPrefix_whenPlannerCreatesTableWithMutationTopic_thenKeepsPrefix() {
    createMutationWithTopic("acme-Events");

    var table = createTable("acme-${sqrl:table-name}", "Events", false);

    assertThat(table.topicName()).isEqualTo("acme-Events-subscription");
  }

  @Test
  void givenTopicTemplateWithSuffix_whenPlannerCreatesTableWithMutationTopic_thenSubstitutesName() {
    createMutationWithTopic("Events-v1");

    var table = createTable("${sqrl:table-name}-v1", "Events", false);

    assertThat(table.topicName()).isEqualTo("Events-subscription-v1");
  }

  @Test
  void givenMutationTopic_whenExportStatementWritesIntoIt_thenFailsWithExportError() {
    createMutationWithTopic("Events");

    assertThatThrownBy(() -> createTable("${sqrl:table-name}", "Events", true))
        .hasMessageContaining(
            "Kafka table 'Events' of an EXPORT statement writes into the topic 'Events' of a"
                + " mutation table");
  }

  @Test
  void givenTopicOfNoMutation_whenTwoExportStatementsWriteIntoIt_thenBothKeepTheTopic() {
    createMutationWithTopic("Orders");

    var firstTable = createTable("${sqrl:table-name}", "Alerts", true);
    var secondTable = createTable("${sqrl:table-name}", "Alerts", true);

    assertThat(firstTable.topicName()).isEqualTo("Alerts");
    assertThat(secondTable.topicName()).isEqualTo("Alerts");
  }

  @Test
  void givenFixedTopicInTemplate_whenPlannerCreatesTableWithMutationTopic_thenFailsWithError() {
    createMutationWithTopic("Events");

    assertThatThrownBy(() -> createTable("Events", "Events", false))
        .hasMessageContaining("Kafka table 'Events' writes into the topic 'Events' of a mutation");
  }

  private KafkaLogEngine newEngine(Map<String, Boolean> standaloneByInclude) {
    when(packageJson.getScriptConfig())
        .thenReturn(TestScriptConfig.withIncludes(standaloneByInclude));
    return new KafkaLogEngine(packageJson, connectorFactory, errors);
  }

  private static KafkaPhysicalPlan plan(KafkaLogEngine engine, KafkaLogEngine.Table... mutations) {
    return plan(engine, List.of(), List.of(mutations));
  }

  private static KafkaPhysicalPlan plan(
      KafkaLogEngine engine,
      List<KafkaLogEngine.Table> tables,
      List<KafkaLogEngine.Table> mutations) {
    var stagePlan = MaterializationStagePlan.builder().tables(tables).mutations(mutations).build();
    return (KafkaPhysicalPlan) engine.plan(stagePlan);
  }

  private static KafkaLogEngine.Table kafkaTable(String name, Optional<String> standaloneInclude) {
    return new KafkaLogEngine.Table(
        name,
        name + "_1",
        name,
        "flexible-json",
        List.of(),
        null,
        Map.of(),
        standaloneInclude,
        TableTags.EMPTY);
  }

  private Map<String, String> createKeyedMutation(
      String connector, Map<String, String> withOptions) {
    var tableBuilder = readingTable(withOptions);
    createMutation(connector, tableBuilder, Optional.empty());
    return tableBuilder.getConnectorOptions();
  }

  private FlinkTableBuilder readingTable(Map<String, String> withOptions) {
    var tableBuilder = new FlinkTableBuilder().setName("Reading");
    tableBuilder.setColumnList(SqlNodeList.EMPTY);
    tableBuilder.setPartition(List.of("sensorid"));
    tableBuilder.setConnectorOptions(withOptions);
    return tableBuilder;
  }

  private KafkaLogEngine.Table createMutation(
      String connector, FlinkTableBuilder tableBuilder, Optional<String> standaloneInclude) {
    when(mutationConnectorConf.toMapWithSubstitution(any(ConnectorConf.Context.class)))
        .thenReturn(
            new HashMap<>(
                Map.of(
                    "connector",
                    connector,
                    "format",
                    "flexible-json",
                    TIMESTAMP_FORMAT,
                    "ISO-8601",
                    "topic",
                    "Reading")));

    return (KafkaLogEngine.Table)
        engine.createMutation(
            null,
            "Reading",
            tableBuilder,
            null,
            new MutationSettings(
                MutationInsertType.SINGLE, Optional.empty(), Optional.empty(), standaloneInclude));
  }

  private void createMutationWithTopic(String mutationTopicName) {
    createMutationWithTopic(mutationTopicName, Optional.empty());
  }

  private void createMutationWithTopic(
      String mutationTopicName, Optional<String> standaloneInclude) {
    when(mutationConnectorConf.toMapWithSubstitution(any(ConnectorConf.Context.class)))
        .thenReturn(
            new HashMap<>(
                Map.of(
                    "connector",
                    "kafka-safe",
                    "format",
                    "flexible-json",
                    TIMESTAMP_FORMAT,
                    "ISO-8601",
                    "topic",
                    mutationTopicName)));
    var tableBuilder = new FlinkTableBuilder().setName(mutationTopicName);
    tableBuilder.setColumnList(SqlNodeList.EMPTY);

    engine.createMutation(
        null,
        mutationTopicName,
        tableBuilder,
        null,
        new MutationSettings(
            MutationInsertType.SINGLE, Optional.empty(), Optional.empty(), standaloneInclude));
  }

  private KafkaLogEngine.Table createIncludedTable(
      String topicTemplate, String originalTableName, String standaloneInclude) {
    when(streamConnectorConf.toMap())
        .thenReturn(Map.of("format", "flexible-json", "topic", topicTemplate));
    mockStreamConnector(topicTemplate);
    createdTableBuilder = new FlinkTableBuilder().setName(originalTableName + "_2");
    createdTableBuilder.setColumnList(SqlNodeList.EMPTY);

    return (KafkaLogEngine.Table)
        engine.createIncludedTable(
            null,
            originalTableName,
            createdTableBuilder,
            null,
            tableAnalysis(originalTableName),
            standaloneInclude);
  }

  private KafkaLogEngine.Table createTable(
      String topicTemplate, String originalTableName, boolean isExportStatement) {
    mockStreamConnector(topicTemplate);
    createdTableBuilder = new FlinkTableBuilder().setName(originalTableName + "_2");
    createdTableBuilder.setColumnList(SqlNodeList.EMPTY);
    var tableAnalysis = tableAnalysis(originalTableName);

    return (KafkaLogEngine.Table)
        (isExportStatement
            ? engine.createTableForExportStatement(
                null, originalTableName, createdTableBuilder, null, tableAnalysis)
            : engine.createTable(
                null, originalTableName, createdTableBuilder, null, tableAnalysis));
  }

  private static TableAnalysis tableAnalysis(String originalTableName) {
    return TableAnalysis.builder()
        .objectIdentifier(
            ObjectIdentifier.of("default_catalog", "default_database", originalTableName))
        .build();
  }

  private void mockStreamConnector(String topicTemplate) {
    when(streamConnectorConf.toMapWithSubstitution(any(ConnectorConf.Context.class)))
        .thenAnswer(
            invocation -> {
              ConnectorConf.Context context = invocation.getArgument(0);
              return new HashMap<>(
                  Map.of(
                      "connector",
                      "kafka-safe",
                      "format",
                      "flexible-json",
                      TIMESTAMP_FORMAT,
                      "ISO-8601",
                      "topic",
                      topicTemplate.replace("${sqrl:table-name}", context.getTableName())));
            });
  }

  private List<ErrorMessage> warnings() {
    return errors.getErrors().stream().filter(ErrorMessage::isWarning).toList();
  }
}
