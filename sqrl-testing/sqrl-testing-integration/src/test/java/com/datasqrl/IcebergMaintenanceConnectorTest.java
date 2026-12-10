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
package com.datasqrl;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.apache.flink.configuration.ConfigOption;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.flink.FlinkWriteOptions;
import org.apache.iceberg.flink.maintenance.api.ExpireSnapshotsConfig;
import org.junit.jupiter.api.Test;

/**
 * The {@code maintenance(regular)} hint copies the {@code iceberg-maintenance} connector onto a
 * table. Iceberg ignores an option it does not know, so a misspelled or renamed key turns the hint
 * off without an error: {@code compaction.enabled} did that until it was replaced.
 */
class IcebergMaintenanceConnectorTest {

  @Test
  void givenDefaultMaintenanceConnector_whenChecked_thenIcebergKnowsEveryKey() throws Exception {
    var known = new HashSet<String>();
    known.addAll(configOptionKeys(FlinkWriteOptions.class));
    known.addAll(configOptionKeys(ExpireSnapshotsConfig.class));
    known.addAll(tablePropertyKeys());

    assertThat(defaultMaintenanceConnector().keySet()).isNotEmpty().isSubsetOf(known);
  }

  @Test
  void givenDefaultMaintenanceConnector_whenChecked_thenCompactionAndSnapshotExpiryAreOn()
      throws Exception {
    assertThat(defaultMaintenanceConnector())
        .containsEntry(FlinkWriteOptions.COMPACTION_ENABLE.key(), "true")
        .containsEntry(FlinkWriteOptions.EXPIRE_SNAPSHOTS_ENABLE.key(), "true")
        .containsKey(ExpireSnapshotsConfig.MAX_SNAPSHOT_AGE_SECONDS);
  }

  private static Map<String, String> defaultMaintenanceConnector() throws Exception {
    try (var in =
        IcebergMaintenanceConnectorTest.class.getResourceAsStream("/default-package.json")) {
      var mapper = new ObjectMapper();
      return mapper.convertValue(
          mapper.readTree(in).at("/connectors/iceberg-maintenance"), new TypeReference<>() {});
    }
  }

  private static Set<String> configOptionKeys(Class<?> options) throws Exception {
    var keys = new HashSet<String>();
    for (var field : options.getFields()) {
      if (Modifier.isStatic(field.getModifiers()) && field.get(null) instanceof ConfigOption<?> o) {
        keys.add(o.key());
      }
    }
    return keys;
  }

  private static Set<String> tablePropertyKeys() {
    var keys = new HashSet<String>();
    Arrays.stream(TableProperties.class.getFields())
        .filter(field -> Modifier.isStatic(field.getModifiers()) && field.getType() == String.class)
        .forEach(
            field -> {
              try {
                keys.add((String) field.get(null));
              } catch (IllegalAccessException e) {
                throw new IllegalStateException(e);
              }
            });
    return keys;
  }
}
