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
package com.datasqrl.container.testing;

import static org.assertj.core.api.Assertions.assertThat;

import com.amazonaws.services.s3.model.S3ObjectSummary;
import java.nio.file.Files;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Runs a pipeline whose Iceberg tables are in a REST catalog, with their files on S3Mock. Flink
 * writes the table through the catalog, and the server attaches the catalog to DuckDB and reads the
 * table as {@code <catalog>.<database>.<table>}, so the ATTACH of the init SQL runs against the
 * extensions in the image.
 */
public class DuckDbRestCatalogContainerIT {

  @RegisterExtension
  static SqrlContainerExtension sqrl = new SqrlContainerExtension("duckdb-rest-catalog");

  private static final String BUCKET_NAME = "warehouse";

  @RegisterExtension
  static S3MockContainerExtension s3Mock = new S3MockContainerExtension(sqrl, BUCKET_NAME);

  @RegisterExtension
  static IcebergRestCatalogContainerExtension restCatalog =
      new IcebergRestCatalogContainerExtension(sqrl, BUCKET_NAME);

  @Test
  void givenIcebergTableInRestCatalog_whenTestRuns_thenDuckDbReadsItThroughAttachedCatalog()
      throws Exception {
    var res =
        sqrl.sqrlCmd(
            cmd ->
                cmd.withNetwork(sqrl.getNetwork())
                    .withEnv("AWS_ACCESS_KEY_ID", S3MockContainerExtension.CREDENTIAL)
                    .withEnv("AWS_SECRET_ACCESS_KEY", S3MockContainerExtension.CREDENTIAL)
                    .withEnv("AWS_REGION", "us-east-1"),
            true,
            "test",
            "package.json");

    assertThat(res.logs()).contains("ApplicationsTest").contains("BUILD SUCCESS");

    var planDir = sqrl.getTestDir().resolve("build/deploy/plan");
    assertThat(Files.readString(planDir.resolve("vertx.json")))
        .contains("FROM \\\"sqrl_rest\\\".\\\"sqrl_db\\\".\\\"_Applications\\\"")
        .doesNotContain("iceberg_scan");
    assertThat(Files.readString(planDir.resolve("vertx-config.json")))
        .contains("\"iceberg-catalogs\"")
        .contains("\"" + IcebergRestCatalogContainerExtension.URI + "\"");

    // The catalog put the table under its warehouse, where no version-hint.text names the
    // metadata file: DuckDB found it by asking the catalog
    assertThat(s3Mock.getClient().listObjectsV2(BUCKET_NAME, "wh/").getObjectSummaries())
        .extracting(S3ObjectSummary::getKey)
        .anyMatch(key -> key.endsWith(".parquet"))
        .anyMatch(key -> key.endsWith(".metadata.json"))
        .noneMatch(key -> key.endsWith("version-hint.text"));
  }
}
