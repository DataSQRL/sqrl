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

import java.time.Duration;
import java.util.Objects;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

/**
 * Starts an Iceberg REST catalog on the network of a {@link SqrlContainerExtension} for each test.
 * Other containers reach it at {@link #URI}. The catalog keeps its tables in memory and their files
 * under {@code s3://<bucket>/wh} on the S3Mock of a {@link S3MockContainerExtension}, which it
 * calls only when a table is created or loaded, so the order of the extensions does not matter.
 */
public class IcebergRestCatalogContainerExtension implements BeforeEachCallback, AfterEachCallback {

  private static final String NETWORK_ALIAS = "iceberg-rest";
  private static final int PORT = 8181;

  /** URL of the catalog for containers on the network. */
  public static final String URI = "http://" + NETWORK_ALIAS + ":" + PORT;

  private static final String IMAGE = "apache/iceberg-rest-fixture:1.10.1";

  private final SqrlContainerExtension sqrl;
  private final String bucketName;

  private GenericContainer<?> catalog;

  public IcebergRestCatalogContainerExtension(SqrlContainerExtension sqrl, String bucketName) {
    this.sqrl = Objects.requireNonNull(sqrl);
    this.bucketName = Objects.requireNonNull(bucketName);
  }

  @Override
  public void beforeEach(ExtensionContext context) {
    catalog =
        new GenericContainer<>(DockerImageName.parse(IMAGE))
            .withNetwork(
                Objects.requireNonNull(
                    sqrl.getNetwork(), "SqrlContainerExtension must be registered on the class"))
            .withNetworkAliases(NETWORK_ALIAS)
            .withExposedPorts(PORT)
            .withEnv("CATALOG_WAREHOUSE", "s3://" + bucketName + "/wh")
            .withEnv("CATALOG_IO__IMPL", "org.apache.iceberg.aws.s3.S3FileIO")
            .withEnv("CATALOG_S3_ENDPOINT", S3MockContainerExtension.ENDPOINT)
            .withEnv("CATALOG_S3_PATH__STYLE__ACCESS", "true")
            .withEnv("AWS_ACCESS_KEY_ID", S3MockContainerExtension.CREDENTIAL)
            .withEnv("AWS_SECRET_ACCESS_KEY", S3MockContainerExtension.CREDENTIAL)
            .withEnv("AWS_REGION", "us-east-1")
            .waitingFor(
                Wait.forHttp("/v1/config")
                    .forPort(PORT)
                    .forStatusCode(200)
                    .withStartupTimeout(Duration.ofSeconds(60)));
    catalog.start();
  }

  @Override
  public void afterEach(ExtensionContext context) {
    if (catalog != null) {
      catalog.stop();
      catalog = null;
    }
  }
}
