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

import com.datasqrl.server.ServerContext;
import com.datasqrl.server.exec.StandardExecutionContext;
import com.datasqrl.server.graphql.RootGraphQLModel;
import com.datasqrl.server.graphql.RootGraphQLModel.KafkaSubscriptionCoords;
import com.datasqrl.server.io.SinkConsumer;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import io.vertx.core.json.JsonObject;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

public class KafkaDataFetcherFactory {

  /**
   * Creates the data fetcher for one subscription and starts listening to the consumer at once. The
   * consumer reads records before any client subscribes, so the first client does not wait for the
   * consumer to join its group and loses no record that arrives after it subscribed.
   */
  public static DataFetcher<?> create(
      SinkConsumer consumer, KafkaSubscriptionCoords coords, ServerContext context) {
    var subscriptionBroadcast = new SubscriptionBroadcast();
    consumer.listen(
        subscriptionBroadcast::emitNext,
        subscriptionBroadcast::emitError,
        endOfStream -> subscriptionBroadcast.emitComplete());

    return new DataFetcher<>() {
      @Override
      public Publisher<Object> get(DataFetchingEnvironment env) throws Exception {
        var execContext =
            new StandardExecutionContext(
                context,
                env,
                RootGraphQLModel.VariableArgument.convertArguments(env.getArguments()));
        Map<String, Object> fieldNameToValue =
            coords.getEqualityConditions().entrySet().stream()
                .collect(
                    Collectors.toMap(
                        Map.Entry::getKey,
                        entry -> entry.getValue().accept(execContext, execContext)));
        return subscriptionBroadcast
            .asFlux()
            .filter(entry -> filterSubscription(entry, fieldNameToValue));
      }

      private boolean filterSubscription(Object data, Map<String, Object> fieldNameToValue) {
        for (Map.Entry<String, Object> filter : fieldNameToValue.entrySet()) {
          var argValue = filter.getValue();
          if (argValue == null) {
            return false;
          }

          Map<String, Object> objectMap;
          if (data instanceof Map map) {
            objectMap = map;
          } else if (data instanceof JsonObject object) {
            objectMap = object.getMap();
          } else {
            objectMap = Map.of();
          }

          var retrievedData = objectMap.get(filter.getKey());
          if (!argValue.equals(retrievedData)) {
            return false;
          }
        }

        return true;
      }
    };
  }

  /**
   * Sends each record to the clients that are subscribed when the record arrives. A record that
   * arrives while no client is subscribed is dropped, so a new client gets no old records. An error
   * or the end of the stream ends the current subscriptions only: a client that subscribes later
   * gets a fresh sink, as it did when each first subscriber started the consumer again.
   */
  static final class SubscriptionBroadcast {

    private final AtomicReference<Sinks.Many<Object>> currentSink =
        new AtomicReference<>(createSink());

    private static Sinks.Many<Object> createSink() {
      return Sinks.many().multicast().directBestEffort();
    }

    Flux<Object> asFlux() {
      // Each client gets its own unbounded buffer, so a slow client never makes the sink drop a
      // record for it or for the other clients.
      return Flux.defer(() -> currentSink.get().asFlux()).onBackpressureBuffer();
    }

    void emitNext(Object record) {
      currentSink.get().tryEmitNext(record);
    }

    void emitError(Throwable error) {
      currentSink.getAndSet(createSink()).tryEmitError(error);
    }

    void emitComplete() {
      currentSink.getAndSet(createSink()).tryEmitComplete();
    }
  }
}
