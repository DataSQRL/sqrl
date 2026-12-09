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

import com.fasterxml.jackson.databind.ObjectMapper;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import org.apache.flink.configuration.ConfigOption;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.flink.FlinkWriteOptions;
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
    known.addAll(flinkWriteOptionKeys());
    known.addAll(tablePropertyKeys());

    assertThat(defaultMaintenanceConnector()).isNotEmpty().isSubsetOf(known);
  }

  @Test
  void givenDefaultMaintenanceConnector_whenChecked_thenCompactionAndSnapshotExpiryAreOn()
      throws Exception {
    assertThat(defaultMaintenanceConnector())
        .contains(
            FlinkWriteOptions.COMPACTION_ENABLE.key(),
            "flink-maintenance.expire-snapshots.enabled",
            TableProperties.MAX_SNAPSHOT_AGE_MS);
  }

  private static Set<String> defaultMaintenanceConnector() throws Exception {
    try (var in =
        IcebergMaintenanceConnectorTest.class.getResourceAsStream("/default-package.json")) {
      var connector = new ObjectMapper().readTree(in).at("/connectors/iceberg-maintenance");
      var keys = new HashSet<String>();
      connector.fieldNames().forEachRemaining(keys::add);
      return keys;
    }
  }

  private static Set<String> flinkWriteOptionKeys() throws Exception {
    var keys = new HashSet<String>();
    for (var field : FlinkWriteOptions.class.getFields()) {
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
