#!/usr/bin/env bash
# Compiles and runs the protobuf prototype. See README.md.
#   ./run.sh test    correctness and schema evolution
#   ./run.sh bench   size and speed of JSON, Avro and protobuf
set -euo pipefail

cd "$(dirname "$0")"
REPO=../..
M2="${M2_REPO:-$HOME/.m2/repository}"
OUT="${OUT_DIR:-$(mktemp -d)}"

PROTOBUF="$M2/com/google/protobuf/protobuf-java/4.36.2/protobuf-java-4.36.2.jar"
CLI_JAR="$REPO/sqrl-cli/target/sqrl-cli.jar"
VERTX_CORE="$M2/io/vertx/vertx-core/5.2.3/vertx-core-5.2.3.jar"
# protobuf-java first, so the version of HEAD wins over the one in the CLI jar
CP="$OUT:$PROTOBUF:$CLI_JAR:$VERTX_CORE"

# the benchmark compares with the Avro prototype's server codec
javac -nowarn -cp "$CP" -d "$OUT" src/*.java test/*.java ../avro-registry/src/AvroMapCodec.java

case "${1:-test}" in
  test) java -cp "$CP" P ;;
  bench) java -Xmx2g -cp "$CP" B ;;
  *)
    echo "Unknown command: $1" >&2
    exit 1
    ;;
esac
