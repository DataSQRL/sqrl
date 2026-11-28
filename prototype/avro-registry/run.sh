#!/usr/bin/env bash
# Compiles and runs the Avro registry prototype. See README.md.
#   ./run.sh unit                 tests that need no containers
#   ./run.sh e2e  <name> <url>    end-to-end test against Kafka on localhost:29092 and a registry
#   ./run.sh vertx <url>          round trip through the Vert.x Kafka clients
set -euo pipefail

cd "$(dirname "$0")"
REPO=../..
M2="${M2_REPO:-$HOME/.m2/repository}"
OUT="${OUT_DIR:-$(mktemp -d)}"

CLI_JAR="$REPO/sqrl-cli/target/sqrl-cli.jar"
SERVER_JAR="$REPO/sqrl-server/sqrl-server-vertx/target/vertx-server.jar"
VERTX_CORE="$M2/io/vertx/vertx-core/5.2.3/vertx-core-5.2.3.jar"
KAFKA_CLIENTS="$M2/org/apache/kafka/kafka-clients/4.2.2/kafka-clients-4.2.2.jar"
AVRO="$M2/org/apache/avro/avro/1.12.2/avro-1.12.2.jar"
REGISTRY_CLIENT="$M2/io/confluent/kafka-schema-registry-client/7.5.3/kafka-schema-registry-client-7.5.3.jar"
OPENS=(--add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED
  --add-opens=java.base/java.nio=ALL-UNNAMED)

# kafka-clients first, so the version of HEAD wins over the one in the CLI jar
CP="$OUT/main:src:$KAFKA_CLIENTS:$CLI_JAR:$VERTX_CORE"

case "${1:-unit}" in
  unit)
    javac -nowarn -cp "$CP" -d "$OUT/main" src/*.java test/*.java
    for test in T C E R M O; do
      echo "== $test"
      java -cp "$CP" "$test"
    done
    ;;
  e2e)
    javac -nowarn -cp "$CP" -d "$OUT/main" src/*.java test/*.java
    for test in E2E D G; do
      echo "== $test"
      java "${OPENS[@]}" -cp "$CP" "$test" "$2" "$3"
    done
    ;;
  vertx)
    VCP="$OUT/vertx:$KAFKA_CLIENTS:$SERVER_JAR:$AVRO:$REGISTRY_CLIENT"
    javac -nowarn -cp "$VCP" -d "$OUT/vertx" \
      src/AvroMapCodec.java src/AvroSerializer.java src/AvroDeserializer.java vertx-test/VX.java
    java -cp "$VCP" VX "$2"
    ;;
  *)
    echo "Unknown command: $1" >&2
    exit 1
    ;;
esac
