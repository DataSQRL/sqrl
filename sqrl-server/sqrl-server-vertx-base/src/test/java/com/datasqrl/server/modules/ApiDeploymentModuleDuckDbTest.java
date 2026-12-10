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
package com.datasqrl.server.modules;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import com.datasqrl.server.FunctionExecutor;
import com.datasqrl.server.GraphQLServerVerticle;
import com.datasqrl.server.HttpServerVerticle;
import com.datasqrl.server.MetadataReader;
import com.datasqrl.server.MetadataType;
import com.datasqrl.server.SubscriptionConfigurationImpl;
import com.datasqrl.server.config.JdbcConfig;
import com.datasqrl.server.config.ServerConfig;
import com.datasqrl.server.graphql.RootGraphQLModel;
import com.datasqrl.server.graphql.RootGraphQLModel.StringSchema;
import com.datasqrl.server.jdbc.DatabaseType;
import graphql.GraphQL;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.ext.web.Router;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.SqlClient;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The server opens one DuckDB database and pool, and every API version reads through them. */
class ApiDeploymentModuleDuckDbTest {

  private Vertx vertx;
  private List<AutoCloseable> closeables;
  private Optional<SqlClient> duckDb;

  @BeforeEach
  void setUp() throws Exception {
    vertx = Vertx.vertx();
    closeables = new ArrayList<>();
    var ctx =
        new VertxServerModuleContext(
            vertx, mock(Router.class), duckDbConfig(), Map.of(), Path.of("."), closeables);
    duckDb = ApiDeploymentModule.createDuckDbClient(ctx);
  }

  @AfterEach
  void tearDown() throws Exception {
    for (var closeable : closeables) {
      closeable.close();
    }
    await(vertx.close());
  }

  @Test
  void givenDuckDbConfig_whenClientCreated_thenServerOwnsOneCloseable() {
    assertThat(duckDb).isPresent();
    assertThat(closeables).hasSize(1);
  }

  @Test
  void givenTwoVersions_whenOneHoldsTheOnlyConnection_thenTheOtherWaitsForIt() throws Exception {
    var v1 = new DuckDbVerticle("v1", false, duckDb);
    var v2 = new DuckDbVerticle("v2", false, duckDb);
    await(Future.all(vertx.deployVerticle(v1), vertx.deployVerticle(v2)));

    var held = await(v1.duckDb().getConnection());
    assertThatThrownBy(() -> await(v2.duckDb().getConnection())).hasMessageContaining("Timeout");

    await(held.close());
    await(v2.duckDb().query("SELECT 1").execute());
  }

  @Test
  void givenTwoVersions_whenOneStops_thenTheOtherStillQueriesTheDatabase() throws Exception {
    var v1 = new DuckDbVerticle("v1", false, duckDb);
    var v2 = new DuckDbVerticle("v2", false, duckDb);
    var id1 = await(vertx.deployVerticle(v1));
    await(vertx.deployVerticle(v2));
    await(v1.duckDb().query("CREATE TABLE t AS SELECT 42 AS v").execute());

    await(vertx.undeploy(id1));

    assertThat(queryV(v2)).isEqualTo(42);
  }

  @Test
  void givenVersionWhoseStartFails_whenTheOtherQueries_thenTheDatabaseIsStillOpen()
      throws Exception {
    var v2 = new DuckDbVerticle("v2", false, duckDb);
    await(vertx.deployVerticle(v2));
    await(v2.duckDb().query("CREATE TABLE t AS SELECT 42 AS v").execute());

    assertThatThrownBy(() -> await(vertx.deployVerticle(new DuckDbVerticle("v1", true, duckDb))))
        .hasMessageContaining("Simulated start failure");

    assertThat(queryV(v2)).isEqualTo(42);
  }

  @Test
  void givenAllVersionsStopped_whenServerClosesItsResources_thenTheDatabaseCloses()
      throws Exception {
    var v1 = new DuckDbVerticle("v1", false, duckDb);
    var id1 = await(vertx.deployVerticle(v1));
    await(v1.duckDb().query("CREATE TABLE t AS SELECT 42 AS v").execute());
    await(vertx.undeploy(id1));

    // The version is gone, the server still drains requests: the database is open
    var pool = (Pool) duckDb.get();
    assertThat(await(pool.query("SELECT v FROM t").execute()).iterator().next().getInteger("v"))
        .isEqualTo(42);

    for (var closeable : closeables) {
      closeable.close();
    }
    closeables.clear();

    assertThatThrownBy(() -> await(pool.query("SELECT 1").execute()));
  }

  @Test
  void givenRealServerWithTwoVersions_whenStartedAndStopped_thenDuckDbIsOpenedOnce()
      throws Exception {
    var models = new LinkedHashMap<String, RootGraphQLModel>();
    for (var version : List.of("v1", "v2")) {
      models.put(version, model());
    }
    var config = duckDbConfig();
    config.getHttpServerOptions().setPort(0);
    var server = new HttpServerVerticle(Path.of("."), config, models);

    var id = await(vertx.deployVerticle(server));
    var serverCloseables = closeablesOf(server);
    assertThat(serverCloseables).hasSize(1);

    await(vertx.undeploy(id));
  }

  @SuppressWarnings("unchecked")
  private static List<AutoCloseable> closeablesOf(HttpServerVerticle verticle)
      throws ReflectiveOperationException {
    var field = HttpServerVerticle.class.getDeclaredField("closeables");
    field.setAccessible(true);
    return (List<AutoCloseable>) field.get(verticle);
  }

  private static int queryV(DuckDbVerticle verticle) throws Exception {
    var rows = await(verticle.duckDb().query("SELECT v FROM t").execute());
    return rows.iterator().next().getInteger("v");
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(10, SECONDS);
  }

  private static RootGraphQLModel model() {
    return RootGraphQLModel.builder()
        .schema(StringSchema.builder().schema("type Query { greeting: String }").build())
        .build();
  }

  private static ServerConfig duckDbConfig() {
    var duckDb = new JdbcConfig.DuckDbConfig();
    duckDb.setUrl("jdbc:duckdb:");
    duckDb.setPoolSize(1);

    var config = new ServerConfig();
    config.setPublicGraphQLEndpointEnabled(false);
    config.setDuckDbConfig(duckDb);
    config.setPoolOptions(
        new PoolOptions().setConnectionTimeout(300).setConnectionTimeoutUnit(MILLISECONDS));
    return config;
  }

  /** An API version verticle that keeps its DuckDB client and stubs out the GraphQL engine. */
  private static class DuckDbVerticle extends GraphQLServerVerticle {

    private final boolean failStart;
    private volatile Pool duckDb;

    DuckDbVerticle(String version, boolean failStart, Optional<SqlClient> duckDbClient) {
      super(
          mock(Router.class),
          duckDbConfig(),
          version,
          model(),
          List.of(),
          Optional.empty(),
          duckDbClient);
      this.failStart = failStart;
    }

    Pool duckDb() {
      return duckDb;
    }

    @Override
    public GraphQL createGraphQL(
        Map<DatabaseType, SqlClient> clients,
        SubscriptionConfigurationImpl subscriptionConfig,
        Map<MetadataType, MetadataReader> metadataReaders,
        FunctionExecutor functionExecutor) {
      duckDb = (Pool) clients.get(DatabaseType.DUCKDB);
      if (failStart) {
        throw new IllegalStateException("Simulated start failure");
      }

      return mock(GraphQL.class);
    }
  }
}
