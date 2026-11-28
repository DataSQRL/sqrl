# Avro Registry Prototype

Throwaway prototype behind [`AVRO_KAFKA_PLAN.md`](../../AVRO_KAFKA_PLAN.md). It is not part of the Maven build and does not follow the repository's code style. The implementation in the plan replaces it.

## Contents

| Path | Becomes (plan step) |
|---|---|
| `src/AvroRegistryFormatFactory.java`, `src/META-INF/services/` | The `avro-registry` Flink format in `flink-sql-runner` (step 1) |
| `src/AvroMapCodec.java` | `com.datasqrl.server.kafka.AvroMapCodec` (step 6) |
| `src/AvroSerializer.java`, `src/AvroDeserializer.java` | The server's Kafka serializers (step 6) |
| `test/O.java` | Contains `RegistryAwareDeserializationSchema` (step 1). The format here does not use it yet; the plan's appendix shows the wiring. |
| `test/M.java` | Contains `sameLogicalTypes` and the compatibility table of step 7 |

The prototype format ignores the `schema` option, which the plan rejects.

## Tests

| Test | Needs | Shows |
|---|---|---|
| `T` | nothing | Codec bytes equal Flink's for every supported type, decimal overflow, primary key nullability, concurrency |
| `C` | nothing | 50,000 concurrent round trips on 8 threads |
| `E` | nothing | Why plain `avro` cannot evolve: appended column, writer schema known, single-object encoding |
| `R` | nothing | Registry path with Confluent's in-memory `MockSchemaRegistryClient`, evolution in both directions |
| `M` | nothing | The compile-time compatibility rule (step 7) |
| `O` | nothing | Registry failures separated from bad records (step 1), against a stub registry |
| `E2E` | Kafka, registry | Real Flink jobs on `kafka-safe` and `upsert-kafka-safe`: mutations, subscriptions, evolution, incompatible schema |
| `D` | Kafka, registry | Default compatibility of the registry, and `NONE` on a subject that does not exist yet |
| `G` | Kafka, registry | JSON key with Avro value, server and Flink against an unreachable registry |
| `vertx-test/VX` | Kafka, registry | Round trip through the Vert.x Kafka clients on `vertx-server.jar` |

## Running

Needs a built `sqrl-cli.jar` and `vertx-server.jar`, and the jars named in `run.sh` in the local Maven repository.

```bash
./run.sh unit
```

For the other tests, start Kafka on `localhost:29092` with a registry, for example Redpanda as shipped in the `datasqrl/cmd` image:

```bash
docker run -d --rm --name avro-test-redpanda -p 29092:29092 -p 28081:8086 --entrypoint sh datasqrl/cmd:local \
  -c 'mkdir -p /data/redpanda && exec rpk redpanda start --schema-registry-addr 0.0.0.0:8086 --overprovisioned --smp 1 --memory 1G --reserve-memory 0M --node-id 0 --check=false --kafka-addr PLAINTEXT://0.0.0.0:29092 --advertise-kafka-addr PLAINTEXT://localhost:29092'
./run.sh e2e redpanda http://localhost:28081
./run.sh vertx http://localhost:28081
```

To test Apicurio as the registry, keep Redpanda for Kafka and add:

```bash
docker run -d --rm --name avro-test-apicurio -p 28080:8080 apicurio/apicurio-registry:3.3.6
./run.sh e2e apicurio http://localhost:28080/apis/ccompat/v7
```

`G` and `VX` do not exit by themselves when a test fails. Stop them with Ctrl-C.
