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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.vertx.core.Promise;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.kafka.client.consumer.KafkaConsumer;
import java.util.Set;
import org.junit.jupiter.api.Test;

class SubscriptionConfigurationImplTest {

  @Test
  @SuppressWarnings("unchecked")
  void givenPositionNotResolved_whenResolveStartingOffsets_thenResultWaitsForPosition() {
    KafkaConsumer<String, String> consumer = mock(KafkaConsumer.class);
    var partition = new TopicPartition("AlertMessages", 0);
    Promise<Long> positionPromise = Promise.promise();
    when(consumer.position(partition)).thenReturn(positionPromise.future());

    var startingOffsetsResolved =
        SubscriptionConfigurationImpl.resolveStartingOffsets(consumer, Set.of(partition));
    assertThat(startingOffsetsResolved.isComplete()).isFalse();

    positionPromise.complete(0L);

    assertThat(startingOffsetsResolved.succeeded()).isTrue();
  }

  @Test
  @SuppressWarnings("unchecked")
  void givenNoAssignedPartitions_whenResolveStartingOffsets_thenResultSucceedsAtOnce() {
    KafkaConsumer<String, String> consumer = mock(KafkaConsumer.class);

    var startingOffsetsResolved =
        SubscriptionConfigurationImpl.resolveStartingOffsets(consumer, Set.of());

    assertThat(startingOffsetsResolved.succeeded()).isTrue();
  }
}
