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

import static com.datasqrl.env.EnvVariableNames.KAFKA_BOOTSTRAP_SERVERS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.datasqrl.deployment.model.KafkaIncludedTopicModel;
import com.datasqrl.deployment.model.KafkaNewTopicModel;
import com.datasqrl.deployment.model.KafkaPlanModel;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DeleteTopicsResult;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.KafkaFuture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

class CmdUtilsTest {

  private static final Map<String, String> ENV = Map.of(KAFKA_BOOTSTRAP_SERVERS, "localhost:9092");

  @TempDir private Path planDir;

  private AdminClient adminClient;

  @BeforeEach
  void setup() {
    adminClient = mock(AdminClient.class);

    var createResult = mock(CreateTopicsResult.class);
    when(createResult.all()).thenReturn(KafkaFuture.completedFuture(null));
    when(adminClient.createTopics(anyCollection())).thenReturn(createResult);
  }

  @Test
  void givenMutationAndOtherTopics_whenInitializeKafka_thenOnlyMutationTopicUsesLogAppendTime()
      throws Exception {
    writeKafkaPlan(
        new KafkaPlanModel(
            List.of(
                topic("Orders", KafkaNewTopicModel.Type.MUTATION),
                topic("OrderTotals", KafkaNewTopicModel.Type.SUBSCRIPTION)),
            List.of(new KafkaNewTopicModel("test-input", "test-input")),
            List.of(new KafkaIncludedTopicModel("Customers", "Customers_1", "Customers", "crm"))));
    givenExistingTopics(Set.of());

    initializeKafka();

    var created = createdTopics();
    assertThat(created)
        .extracting(NewTopic::name)
        .containsExactlyInAnyOrder("Orders", "OrderTotals", "test-input", "Customers");
    assertThat(created)
        .allSatisfy(
            topic -> {
              assertThat(topic.numPartitions()).isEqualTo(1);
              assertThat(topic.replicationFactor()).isEqualTo((short) 1);
            });
    assertThat(created)
        .filteredOn(topic -> topic.name().equals("Orders"))
        .extracting(NewTopic::configs)
        .containsExactly(Map.of("message.timestamp.type", "LogAppendTime"));
    assertThat(created)
        .filteredOn(topic -> !topic.name().equals("Orders"))
        .extracting(NewTopic::configs)
        .containsOnlyNulls();
  }

  @Test
  void givenExistingMutationTopic_whenInitializeKafka_thenTopicIsLeftAsIs() throws Exception {
    writeKafkaPlan(
        new KafkaPlanModel(
            List.of(topic("Orders", KafkaNewTopicModel.Type.MUTATION)), List.of(), List.of()));
    givenExistingTopics(Set.of("Orders"));

    initializeKafka();

    verify(adminClient, never()).createTopics(anyCollection());
  }

  @Test
  void givenPlanTopics_whenResetKafka_thenDeletesOnlyTheExistingPlanTopics() throws Exception {
    writeKafkaPlan(
        new KafkaPlanModel(
            List.of(
                topic("Orders", KafkaNewTopicModel.Type.MUTATION),
                topic("OrderTotals", KafkaNewTopicModel.Type.SUBSCRIPTION)),
            List.of(),
            List.of()));
    givenExistingTopics(Set.of("Orders", "unrelated"));
    var deleteResult = mock(DeleteTopicsResult.class);
    when(deleteResult.all()).thenReturn(KafkaFuture.completedFuture(null));
    when(adminClient.deleteTopics(anyCollection())).thenReturn(deleteResult);

    withAdminClient(() -> CmdUtils.resetKafka(planDir, ENV));

    verify(adminClient).deleteTopics(Set.of("Orders"));
  }

  private void initializeKafka() {
    withAdminClient(() -> CmdUtils.initializeKafka(planDir, ENV));
  }

  private void withAdminClient(Runnable action) {
    try (MockedStatic<AdminClient> adminClientMocked = mockStatic(AdminClient.class)) {
      adminClientMocked
          .when(() -> AdminClient.create(any(Properties.class)))
          .thenReturn(adminClient);

      action.run();
    }
  }

  private void givenExistingTopics(Set<String> topicNames) {
    var listResult = mock(ListTopicsResult.class);
    when(listResult.names()).thenReturn(KafkaFuture.completedFuture(topicNames));
    when(adminClient.listTopics()).thenReturn(listResult);
  }

  @SuppressWarnings("unchecked")
  private List<NewTopic> createdTopics() {
    ArgumentCaptor<Collection<NewTopic>> captor = ArgumentCaptor.forClass(Collection.class);
    verify(adminClient, atLeastOnce()).createTopics(captor.capture());

    return captor.getAllValues().stream().flatMap(Collection::stream).toList();
  }

  private void writeKafkaPlan(KafkaPlanModel plan) throws Exception {
    SqrlObjectMapper.INSTANCE.writeValue(planDir.resolve("kafka.json").toFile(), plan);
  }

  private static KafkaNewTopicModel topic(String name, KafkaNewTopicModel.Type type) {
    return new KafkaNewTopicModel(
        name,
        name + "_1",
        name,
        "flexible-json",
        3,
        (short) 3,
        type,
        List.of(),
        "",
        Map.of(),
        null);
  }
}
