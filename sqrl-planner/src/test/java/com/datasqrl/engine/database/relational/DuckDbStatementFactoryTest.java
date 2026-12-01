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
package com.datasqrl.engine.database.relational;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.datasqrl.config.ConnectorFactoryFactory;
import com.datasqrl.engine.database.relational.JdbcEngineCreateTable.Role;
import com.datasqrl.error.ErrorCollector;
import com.datasqrl.planner.tables.FlinkTableBuilder;
import com.datasqrl.util.ConfigLoaderUtils;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.Nullable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The directory that {@code iceberg_scan} reads an Iceberg table from. */
class DuckDbStatementFactoryTest {

  private static final String GLUE_CATALOG_IMPL = "org.apache.iceberg.aws.glue.GlueCatalog";

  @TempDir private Path tempDir;

  @Test
  void givenHadoopCatalog_whenGetIcebergTablePath_thenReadsUnderWarehouseAndDatabase() {
    var factory = createFactory(null);

    var path =
        factory.getIcebergTablePath(
            icebergTable("orders", Map.of("warehouse", "sqrl_iceberg_data")));

    assertThat(path).isEqualTo("sqrl_iceberg_data/default_database/orders");
  }

  @Test
  void givenFileWarehouse_whenGetIcebergTablePath_thenStripsScheme() {
    var factory = createFactory(null);

    var path =
        factory.getIcebergTablePath(
            icebergTable(
                "orders", Map.of("warehouse", "file:///tmp/warehouse", "catalog-database", "db")));

    assertThat(path).isEqualTo("/tmp/warehouse/db/orders");
  }

  @Test
  void givenGlueCatalog_whenGetIcebergTablePath_thenAddsDbSuffixToDatabase() {
    var factory = createFactory(null);

    var path = factory.getIcebergTablePath(glueTable("orders"));

    assertThat(path).isEqualTo("s3://bucket/warehouse/sales.db/orders");
  }

  @Test
  void givenDatabaseLocation_whenGetIcebergTablePath_thenReadsUnderLocationIgnoringWarehouse() {
    var factory = createFactory("s3://bucket/key/tables/");

    var path = factory.getIcebergTablePath(glueTable("orders"));

    assertThat(path).isEqualTo("s3://bucket/key/tables/orders");
  }

  @Test
  void givenFileDatabaseLocation_whenGetIcebergTablePath_thenStripsScheme() {
    var factory = createFactory("file:///data/tables");

    var path = factory.getIcebergTablePath(glueTable("orders"));

    assertThat(path).isEqualTo("/data/tables/orders");
  }

  @Test
  void givenBlankDatabaseLocation_whenGetIcebergTablePath_thenReadsUnderWarehouse() {
    var factory = createFactory(" ");

    var path = factory.getIcebergTablePath(glueTable("orders"));

    assertThat(path).isEqualTo("s3://bucket/warehouse/sales.db/orders");
  }

  /** Loads a package with the duckdb engine as {@code sqrl compile} does. */
  @SneakyThrows
  private DuckDbStatementFactory createFactory(@Nullable String databaseLocation) {
    var duckDbConfig = new LinkedHashMap<String, Object>();
    duckDbConfig.put("url", "jdbc:duckdb:");
    duckDbConfig.put("scan-cte-cardinality-divisor", 1);
    if (databaseLocation != null) {
      duckDbConfig.put("iceberg-database-location", databaseLocation);
    }
    var packageFile = tempDir.resolve("package.json");
    Files.writeString(
        packageFile,
        new ObjectMapper()
            .writeValueAsString(Map.of("version", "1", "engines", Map.of("duckdb", duckDbConfig))));

    var errors = ErrorCollector.root();
    var packageJson = ConfigLoaderUtils.loadUnresolvedConfig(errors, List.of(packageFile));

    return (DuckDbStatementFactory)
        new DuckDBEngine(packageJson, mock(ConnectorFactoryFactory.class), errors)
            .getStatementFactory();
  }

  private static JdbcEngineCreateTable glueTable(String tableName) {
    return icebergTable(
        tableName,
        Map.of(
            "warehouse", "s3://bucket/warehouse",
            "catalog-impl", GLUE_CATALOG_IMPL,
            "catalog-database", "sales"));
  }

  private static JdbcEngineCreateTable icebergTable(
      String tableName, Map<String, String> connectorOptions) {
    var table = new FlinkTableBuilder().setName(tableName).setConnectorOptions(connectorOptions);

    return new JdbcEngineCreateTable(tableName, tableName, Role.MATERIALIZATION, table, null, null);
  }
}
