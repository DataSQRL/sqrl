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
package com.datasqrl.util;

import static com.datasqrl.env.EnvVariableNames.KAFKA_BOOTSTRAP_SERVERS;
import static com.datasqrl.env.EnvVariableNames.POSTGRES_JDBC_URL;
import static com.datasqrl.env.EnvVariableNames.POSTGRES_PASSWORD;
import static com.datasqrl.env.EnvVariableNames.POSTGRES_USERNAME;

import com.datasqrl.deployment.model.JdbcPlanModel;
import com.datasqrl.deployment.model.KafkaNewTopicModel;
import com.datasqrl.deployment.model.KafkaPlanModel;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.record.TimestampType;

@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class CmdUtils {

  private static final int TOPIC_CREATE_TIMEOUT_MS = 8000;

  /**
   * The broker sets the record timestamp of a mutation topic, like in DataSQRL Cloud. With the
   * broker default {@code CreateTime}, the writer sets it, so an {@code EXPORT} into a mutation
   * table copies the time of the row it reads, and the idle advance of a {@code kafka-safe} source
   * watermark pauses.
   */
  private static final Map<String, String> MUTATION_TOPIC_CONFIG =
      Map.of(TopicConfig.MESSAGE_TIMESTAMP_TYPE_CONFIG, TimestampType.LOG_APPEND_TIME.name);

  @SneakyThrows
  public static void initializePostgres(Path planDir, Map<String, String> env) {
    var postgresPlan = getPostgresPlan(planDir);
    if (postgresPlan.isEmpty()) {
      log.debug("The Postgres physical plan is empty, skip init");
      return;
    }

    try (var connection = postgresConnection(env)) {
      for (var jdbcStmt : postgresPlan.get().statements()) {
        log.info("Executing statement {} of type {}", jdbcStmt.name(), jdbcStmt.type());
        try (Statement stmt = connection.createStatement()) {
          stmt.execute(jdbcStmt.sql());
        } catch (Exception e) {
          e.printStackTrace();
          assert false : e.getMessage();
        }
      }
      // Extension statements manage the lifecycle of extension-backed tables (e.g. pg_partman
      // creates the partitions of ttl() tables); without them partitioned parents have no
      // partitions and every insert fails. Failures are non-fatal so plans still run against
      // a Postgres that lacks the extension.
      for (var jdbcStmt : postgresPlan.get().standaloneExtensionStatements()) {
        log.info(
            "Executing standalone extension statement {} of type {}",
            jdbcStmt.name(),
            jdbcStmt.type());
        try (Statement stmt = connection.createStatement()) {
          stmt.execute(jdbcStmt.sql());
        } catch (Exception e) {
          log.warn(
              "Failed to execute standalone extension statement '{}'. The required Postgres"
                  + " extension may not be installed; extension-managed features will be"
                  + " unavailable.",
              jdbcStmt.name(),
              e);
        }
      }
    }
  }

  @SneakyThrows
  public static void resetPostgres(Path planDir, Map<String, String> env) {
    if (getPostgresPlan(planDir).isEmpty()) {
      return;
    }

    try (var connection = postgresConnection(env);
        var statement = connection.createStatement()) {
      statement.execute(
          """
          DO $$
          DECLARE table_record RECORD;
          BEGIN
            FOR table_record IN
              (SELECT tablename FROM pg_tables WHERE schemaname = 'public')
            LOOP
              EXECUTE 'DROP TABLE IF EXISTS ' || quote_ident(table_record.tablename) || ' CASCADE';
            END LOOP;
          END $$;
          """);
    }
  }

  @SneakyThrows
  public static void initializeKafka(Path planDir, Map<String, String> env) {
    var kafkaPlan = getKafkaPlan(planDir);
    if (kafkaPlan.isEmpty()) {
      log.debug("The Kafka physical plan is empty, skip init");
      return;
    }

    var mutationTopics = getMutationTopics(kafkaPlan.get());

    try (var adminClient = kafkaAdminClient(env)) {
      Set<String> existingTopics = adminClient.listTopics().names().get();
      for (var topicName : getKafkaTopics(kafkaPlan.get())) {
        if (!existingTopics.contains(topicName)) {
          var newTopic = newTopic(topicName, mutationTopics.contains(topicName));
          adminClient.createTopics(List.of(newTopic)).all().get();
        }
      }
    } catch (Exception e) {
      log.warn(
          "Failed to create Kafka topic(s). One or more required topics for the SQRL pipeline might not exist."
              + " Please ensure all topics are pre-created, as automatic topic creation is only available for the internal Kafka instance.");
      log.debug("Topic creation error details:", e);
    }
  }

  @SneakyThrows
  public static void resetKafka(Path planDir, Map<String, String> env) {
    var kafkaPlan = getKafkaPlan(planDir);
    if (kafkaPlan.isEmpty()) {
      return;
    }

    try (var adminClient = kafkaAdminClient(env)) {
      var topics = getKafkaTopics(kafkaPlan.get());
      topics.retainAll(adminClient.listTopics().names().get());
      if (!topics.isEmpty()) {
        adminClient.deleteTopics(topics).all().get();
      }
    }
  }

  private static Optional<JdbcPlanModel> getPostgresPlan(Path planDir) {
    return ConfigLoaderUtils.loadPostgresPhysicalPlan(planDir)
        .filter(plan -> !plan.statements().isEmpty());
  }

  private static Optional<KafkaPlanModel> getKafkaPlan(Path planDir) {
    return ConfigLoaderUtils.loadKafkaPhysicalPlan(planDir).filter(plan -> !plan.isEmpty());
  }

  // All topics of the plan, also those of standalone included projects
  private static Set<String> getKafkaTopics(KafkaPlanModel kafkaPlan) {
    return new HashSet<>(kafkaPlan.allTopicNames());
  }

  // Only this project's mutation topics, not those of standalone included projects
  private static Set<String> getMutationTopics(KafkaPlanModel kafkaPlan) {
    return kafkaPlan.topics().stream()
        .filter(topic -> topic.type() == KafkaNewTopicModel.Type.MUTATION)
        .map(KafkaNewTopicModel::topicName)
        .collect(Collectors.toSet());
  }

  private static NewTopic newTopic(String topicName, boolean isMutation) {
    // We need to limit both partitions and replication factor to 1 here,
    // cause this will run on the Redpanda "cluster" inside the cmd image.
    var newTopic = new NewTopic(topicName, 1, (short) 1);
    if (isMutation) {
      newTopic.configs(MUTATION_TOPIC_CONFIG);
    }

    return newTopic;
  }

  private static Connection postgresConnection(Map<String, String> env) throws SQLException {
    return DriverManager.getConnection(
        getRequiredEnv(env, POSTGRES_JDBC_URL),
        getRequiredEnv(env, POSTGRES_USERNAME),
        getRequiredEnv(env, POSTGRES_PASSWORD));
  }

  private static AdminClient kafkaAdminClient(Map<String, String> env) {
    var bootstrapServers = env.get(KAFKA_BOOTSTRAP_SERVERS);
    if (bootstrapServers == null) {
      throw new IllegalStateException(
          "Failed to get Kafka 'bootstrap.servers', KAFKA_BOOTSTRAP_SERVERS is not set");
    }

    var properties = new Properties();
    properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    properties.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, TOPIC_CREATE_TIMEOUT_MS);
    return AdminClient.create(properties);
  }

  private static String getRequiredEnv(Map<String, String> env, String envVarName) {
    return Objects.requireNonNull(
        env.get(envVarName), "Missing environment variable: " + envVarName);
  }
}
