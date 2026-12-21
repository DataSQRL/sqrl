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

import static org.apache.kafka.clients.admin.AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_OFFSET_RESET_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datasqrl.server.config.KafkaConfig.KafkaSubscriptionConfig;
import com.datasqrl.server.config.ServerConfig;
import com.datasqrl.server.graphql.RootGraphQLModel.KafkaSubscriptionCoords;
import graphql.schema.DataFetchingEnvironmentImpl;
import io.vertx.core.Vertx;
import io.vertx.junit5.VertxExtension;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.reactivestreams.Publisher;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import reactor.core.publisher.Flux;

/**
 * Checks that the first client to subscribe after server start gets a record written right after it
 * subscribed. The broker keeps the Kafka default initial rebalance delay of 3 s, which
 * Testcontainers sets to 0, because that delay is what opened the gap.
 */
@ExtendWith(VertxExtension.class)
@Testcontainers
class SubscriptionConfigurationImplIT {

  private static final String TOPIC = "AlertMessages";

  @Container
  private final KafkaContainer kafkaContainer =
      new KafkaContainer(DockerImageName.parse("apache/kafka-native:3.9.1"))
          .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "3000");

  @Test
  void givenServerStarted_whenFirstClientSubscribesAndRecordFollowsAtOnce_thenClientGetsRecord(
      Vertx vertx) throws Exception {
    createTopic();
    var subscriptionConfiguration =
        new SubscriptionConfigurationImpl(vertx, serverConfigWithSubscriptionConsumer());
    var coords =
        KafkaSubscriptionCoords.builder()
            .fieldName(TOPIC)
            .topic(TOPIC)
            .equalityConditions(Map.of())
            .build();
    var dataFetcher =
        subscriptionConfiguration
            .createSubscriptionFetcherVisitor()
            .visit(coords, mock(ServerContext.class));

    // The server waits for this future before it accepts requests.
    subscriptionConfiguration
        .getAllSubscriptionsFuture()
        .toCompletionStage()
        .toCompletableFuture()
        .get(60, TimeUnit.SECONDS);

    List<Object> receivedRecords = new CopyOnWriteArrayList<>();
    @SuppressWarnings("unchecked")
    var publisher =
        (Publisher<Object>)
            dataFetcher.get(
                DataFetchingEnvironmentImpl.newDataFetchingEnvironment()
                    .arguments(Map.of())
                    .build());
    Flux.from(publisher).subscribe(receivedRecords::add);
    produceRecord("error #1 first after start");

    await()
        .atMost(Duration.ofSeconds(15))
        .untilAsserted(() -> assertThat(receivedRecords).contains("error #1 first after start"));
  }

  private ServerConfig serverConfigWithSubscriptionConsumer() {
    var serverConfig = mock(ServerConfig.class);
    when(serverConfig.getKafkaSubscriptionConfig())
        .thenReturn(
            new KafkaSubscriptionConfig(
                Map.of(
                    BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers(),
                    KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
                    VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
                    AUTO_OFFSET_RESET_CONFIG, "latest")));
    return serverConfig;
  }

  private void createTopic() throws Exception {
    var adminProperties = new Properties();
    adminProperties.put(BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
    try (var adminClient = AdminClient.create(adminProperties)) {
      adminClient.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1))).all().get();
    }
  }

  private void produceRecord(String value) throws Exception {
    var producerProperties = new Properties();
    producerProperties.put(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
    producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    try (var producer = new KafkaProducer<String, String>(producerProperties)) {
      producer.send(new ProducerRecord<>(TOPIC, value)).get();
    }
  }
}
