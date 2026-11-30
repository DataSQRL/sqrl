# Protobuf Prototype

Throwaway prototype behind [`PROTOBUF_KAFKA_PLAN.md`](../../PROTOBUF_KAFKA_PLAN.md). It is not part of the Maven build and does not follow the repository's code style.

## Contents

| Path | Becomes |
|---|---|
| `src/ProtoSchema.java` | Derives the protobuf schema from a Flink row type, keeping field numbers across versions (step 1) |
| `src/ProtoDirectCodec.java` | The codec of the Flink format and the server: RowData to and from bytes with `CodedOutputStream` and `CodedInputStream` (step 1). Covers only the types of the benchmark. |
| `src/ProtoRowCodec.java` | The same conversion through `DynamicMessage`, for all supported types. Too slow for production; the reference that the direct codec is tested against. |
| `src/MapRowAdapter.java` | The server's conversion between GraphQL `Map`s and Flink rows (step 4) |

## Tests

| Test | Shows |
|---|---|
| `test/P.java` | Round trips for every supported type, null versus empty collections, column names that Avro rejects, schema evolution with field numbers from the previous version, and what goes wrong without them |
| `test/B.java` | Bytes per record (raw and `zstd`-compressed in batches of 1, 10, 100 and 1,000) and encode and decode times of JSON, Avro and protobuf, on the Flink side and the server side. Checks that the direct codec writes the same bytes as `DynamicMessage`. |

## Running

Needs a built `sqrl-cli.jar`, and `protobuf-java` 4.36.2 and `vertx-core` 5.2.3 in the local Maven repository.

```bash
./run.sh test
./run.sh bench
```

The benchmark is a plain loop with warm-up, not JMH. Expect run-to-run variation of up to a factor of two on single rows.
