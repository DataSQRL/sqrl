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
package com.datasqrl.server.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.datasqrl.server.ServerContext;
import com.datasqrl.server.graphql.RootGraphQLModel.KafkaSubscriptionCoords;
import com.datasqrl.server.io.SinkConsumer;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironmentImpl;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import lombok.SneakyThrows;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Publisher;
import org.reactivestreams.Subscription;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Flux;

class KafkaDataFetcherFactoryTest {

  private RecordingSinkConsumer sinkConsumer;
  private DataFetcher<?> dataFetcher;

  @BeforeEach
  void createDataFetcher() {
    sinkConsumer = new RecordingSinkConsumer();
    var coords =
        KafkaSubscriptionCoords.builder()
            .fieldName("AlertMessages")
            .topic("AlertMessages")
            .equalityConditions(Map.of())
            .build();
    dataFetcher = KafkaDataFetcherFactory.create(sinkConsumer, coords, mock(ServerContext.class));
  }

  @Test
  void givenNewDataFetcher_whenNoClientSubscribed_thenConsumerAlreadyListens() {
    assertThat(sinkConsumer.listenCallCount).isEqualTo(1);
  }

  @Test
  void givenRecordBeforeSubscription_whenClientSubscribes_thenClientGetsOnlyLaterRecords() {
    sinkConsumer.recordListener.accept("before subscription");

    var receivedRecords = subscribeClient();
    sinkConsumer.recordListener.accept("after subscription");

    assertThat(receivedRecords).containsExactly("after subscription");
  }

  @Test
  void givenTwoClients_whenRecordArrives_thenBothClientsGetIt() {
    var firstClientRecords = subscribeClient();
    var secondClientRecords = subscribeClient();

    sinkConsumer.recordListener.accept("alert");

    assertThat(firstClientRecords).containsExactly("alert");
    assertThat(secondClientRecords).containsExactly("alert");
    assertThat(sinkConsumer.listenCallCount).isEqualTo(1);
  }

  @Test
  void givenClientWithDemandForOneRecord_whenThreeRecordsArrive_thenClientGetsAllThreeLater() {
    var receivedRecords = new ArrayList<Object>();
    var slowClient =
        new BaseSubscriber<Object>() {
          @Override
          protected void hookOnSubscribe(Subscription subscription) {
            request(1);
          }

          @Override
          protected void hookOnNext(Object record) {
            receivedRecords.add(record);
          }
        };
    Flux.from(fetchPublisher()).subscribe(slowClient);

    sinkConsumer.recordListener.accept("first");
    sinkConsumer.recordListener.accept("second");
    sinkConsumer.recordListener.accept("third");
    assertThat(receivedRecords).containsExactly("first");

    slowClient.request(2);

    assertThat(receivedRecords).containsExactly("first", "second", "third");
  }

  @Test
  void givenConsumerError_whenNewClientSubscribes_thenNewClientStillGetsRecords() {
    var failedClientErrors = new ArrayList<Throwable>();
    Flux.from(fetchPublisher()).subscribe(record -> {}, failedClientErrors::add);

    sinkConsumer.errorListener.accept(new IllegalStateException("poll failed"));
    var newClientRecords = subscribeClient();
    sinkConsumer.recordListener.accept("after error");

    assertThat(failedClientErrors).hasSize(1);
    assertThat(newClientRecords).containsExactly("after error");
  }

  private List<Object> subscribeClient() {
    var receivedRecords = new ArrayList<Object>();
    Flux.from(fetchPublisher()).subscribe(receivedRecords::add);
    return receivedRecords;
  }

  @SneakyThrows
  @SuppressWarnings("unchecked")
  private Publisher<Object> fetchPublisher() {
    var environment =
        DataFetchingEnvironmentImpl.newDataFetchingEnvironment().arguments(Map.of()).build();
    return (Publisher<Object>) dataFetcher.get(environment);
  }

  private static final class RecordingSinkConsumer implements SinkConsumer {

    private int listenCallCount;
    private Consumer<Object> recordListener;
    private Consumer<Throwable> errorListener;

    @Override
    public void listen(
        Consumer<Object> listener, Consumer<Throwable> errorHandler, Consumer<Void> endOfStream) {
      listenCallCount++;
      recordListener = listener;
      errorListener = errorHandler;
    }
  }
}
