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
package com.datasqrl.server.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

class DuckDbDataSourceTest {

  private static final String ATTACH_CATALOG =
      "ATTACH IF NOT EXISTS ':memory:' AS \"default_catalog\"";

  private static final String COUNT_CATALOGS =
      "SELECT count(*) FROM duckdb_databases() WHERE database_name = 'default_catalog'";

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void givenEightThreads_whenOpeningConnectionsAtOnce_thenAllShareOneDatabase() throws Exception {
    try (var ds = new DuckDbDataSource("jdbc:duckdb:", "CREATE TABLE seen (thread INTEGER)")) {
      var start = new CountDownLatch(1);
      // All eight connections are open at once, so a pool of separate physical connections
      // could not hand the same one to every thread
      var allOpen = new CyclicBarrier(8);
      var executor = Executors.newFixedThreadPool(8);
      try {
        var inserts = new ArrayList<Future<?>>();
        for (var i = 0; i < 8; i++) {
          var index = i;
          inserts.add(
              executor.submit(
                  () -> {
                    start.await();
                    try (var conn = ds.getConnection();
                        var stmt = conn.createStatement()) {
                      allOpen.await();
                      stmt.execute("INSERT INTO seen VALUES (" + index + ")");
                    }
                    return null;
                  }));
        }
        start.countDown();
        for (var insert : inserts) {
          insert.get();
        }
      } finally {
        executor.shutdownNow();
      }

      assertThat(queryString(ds, "SELECT count(*) FROM seen")).isEqualTo("8");
    }
  }

  @Test
  void givenInitSqlSettingMemoryLimit_whenDuplicateOpened_thenDuplicateSeesIt() throws Exception {
    try (var ds = new DuckDbDataSource("jdbc:duckdb:", "SET GLOBAL memory_limit='123MB'")) {
      assertThat(queryString(ds, "SELECT current_setting('memory_limit')")).isEqualTo("117.3 MiB");
    }
  }

  @Test
  void givenFailingInitSql_whenCreated_thenThrowsSqlException() {
    assertThatThrownBy(() -> new DuckDbDataSource("jdbc:duckdb:", "SELECT * FROM missing"))
        .isInstanceOf(SQLException.class)
        .hasMessageContaining("missing");
  }

  @Test
  void givenFileUrl_whenSecondDataSourceRunsTheSameAttach_thenBothSeeTheCatalog(@TempDir Path tmp)
      throws Exception {
    // The server opens a data source per API version. With a file url they open one database, so
    // the init SQL runs on it again and its ATTACH must not fail on the alias the first run added
    var url = "jdbc:duckdb:" + tmp.resolve("sqrl.duckdb");

    try (var first = new DuckDbDataSource(url, ATTACH_CATALOG);
        var second = new DuckDbDataSource(url, ATTACH_CATALOG)) {
      assertThat(queryString(first, COUNT_CATALOGS)).isEqualTo("1");
      assertThat(queryString(second, COUNT_CATALOGS)).isEqualTo("1");
    }
  }

  @Test
  @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void givenFileUrl_whenEightDataSourcesRunTheSameAttachAtOnce_thenAllSeeTheCatalog(
      @TempDir Path tmp) throws Exception {
    // The server opens the data sources of its API versions at the same time, each on its own
    // thread. Two ATTACH IF NOT EXISTS that overlap on one database both find the alias missing,
    // and the second one fails. Eight unguarded threads overlap in about one round of three, hence
    // the rounds, each on a new database file
    var executor = Executors.newFixedThreadPool(8);
    try {
      for (var round = 0; round < 25; round++) {
        var url = "jdbc:duckdb:" + tmp.resolve("sqrl-" + round + ".duckdb");
        var allReady = new CyclicBarrier(8);
        var opened = Collections.synchronizedList(new ArrayList<DuckDbDataSource>());
        Callable<Void> open =
            () -> {
              allReady.await();
              opened.add(new DuckDbDataSource(url, ATTACH_CATALOG));
              return null;
            };
        try {
          for (var result : executor.invokeAll(Collections.nCopies(8, open))) {
            result.get();
          }
          for (var ds : opened) {
            assertThat(queryString(ds, COUNT_CATALOGS)).isEqualTo("1");
          }
        } finally {
          for (var ds : opened) {
            ds.close();
          }
        }
      }
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void givenCatalogAttachedByInitSql_whenEightDuplicatesQueryAtOnce_thenAllReadItsTable()
      throws Exception {
    // The init SQL attaches a catalog on the root connection only; queries run on its duplicates
    var initSql =
        "ATTACH ':memory:' AS \"lake\";"
            + "CREATE TABLE \"lake\".\"main\".\"orders\" AS SELECT 42 AS id";
    var query = "SELECT id FROM \"lake\".\"main\".\"orders\"";

    try (var ds = new DuckDbDataSource("jdbc:duckdb:", initSql)) {
      var start = new CountDownLatch(1);
      var allOpen = new CyclicBarrier(8);
      var executor = Executors.newFixedThreadPool(8);
      try {
        var reads = new ArrayList<Future<String>>();
        for (var i = 0; i < 8; i++) {
          reads.add(
              executor.submit(
                  () -> {
                    start.await();
                    try (var conn = ds.getConnection();
                        var stmt = conn.createStatement()) {
                      allOpen.await();
                      try (var rs = stmt.executeQuery(query)) {
                        assertThat(rs.next()).isTrue();
                        return rs.getString(1);
                      }
                    }
                  }));
        }
        start.countDown();
        for (var read : reads) {
          assertThat(read.get()).isEqualTo("42");
        }
      } finally {
        executor.shutdownNow();
      }
    }
  }

  @Test
  void givenClosedDataSource_whenGetConnection_thenThrowsSqlException() throws Exception {
    var ds = new DuckDbDataSource("jdbc:duckdb:", "SELECT 1");
    ds.getConnection().close();
    ds.close();

    assertThatThrownBy(ds::getConnection).isInstanceOf(SQLException.class);
  }

  private static String queryString(DuckDbDataSource ds, String sql) throws SQLException {
    try (var conn = ds.getConnection();
        var stmt = conn.createStatement();
        var rs = stmt.executeQuery(sql)) {
      assertThat(rs.next()).isTrue();
      return rs.getString(1);
    }
  }
}
