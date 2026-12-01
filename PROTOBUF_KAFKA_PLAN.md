# Implementation Plan: Protobuf for Kafka Mutations and Subscriptions

## Goal

A user switches selected Kafka topics that DataSQRL manages from JSON to protobuf by setting `format` to `protobuf-sqrl` (name to be decided). No other option and **no schema registry** are needed. JSON stays the default.

The format is selected the same way as in the [Avro plan](AVRO_KAFKA_PLAN.md#where-the-format-is-set):

| Where | Applies to |
|---|---|
| `WITH ('format' = 'protobuf-sqrl')` of a `CREATE TABLE` | That mutation table only (the expected use) |
| `connectors.kafka-mutation.format` in `package.json` | All mutation tables |
| `connectors.kafka.format` in `package.json` | All subscriptions. There is no per-table setting for subscriptions. |

The prototype is in [`prototype/protobuf/`](prototype/protobuf/README.md).

## Summary

1. **`flink-sql-runner`:** a new format, `protobuf-sqrl`, with three parts: the schema derivation, a codec between Flink rows and protobuf bytes, and the format factory. All three are also used by the server.
2. **Compiler:** derives the protobuf schema from the table schema as Flink resolved it, with **field numbers kept from the previous version in the mutation database**. It passes the row type and the field numbers to Flink and to the server.
3. **Server:** converts the `Map`s of GraphQL to Flink rows and encodes them with the same codec as Flink, so both write the same bytes.
4. **Mutation database:** becomes an input to planning, since it holds the field numbers of the previous version. It also checks schema changes, the only guard without a registry. DataSQRL Cloud keeps one lineage of it across parallel deployments.

**No generated classes.** The schema is built at runtime as a protobuf descriptor, from the row type and the field numbers. Flink, the server and the compiler need no `protoc`, no generated Java code and no extra jar per project.

The estimate is about 1,500 lines of production code, three times the Avro plan, plus the lineage check in DataSQRL Cloud. The difference is the codec, which Avro gets from Flink. The server's part is about 250 lines.

## Findings

### Flink's protobuf format cannot be extended

Flink 2.3.0's `protobuf` format (`flink-protobuf`):

- **Needs a generated class.** Its only schema option is `protobuf.message-class-name`, which it loads with `Class.forName` (`PbFormatUtils.java:118`). It then generates and compiles code against that class's getters at runtime (Janino). Each project would have to run `protoc`, compile the classes and ship them to Flink and the server.
- **Maps no temporal or decimal types.** It supports primitives, strings, bytes, enums, messages, arrays and maps (`PbToRowTypeUtil`). A `google.protobuf.Timestamp` shows up as `ROW<seconds BIGINT, nanos INT>`. There is no `TIMESTAMP`, `TIMESTAMP_LTZ`, `DATE`, `TIME` or `DECIMAL`.
- **Writes defaults for nulls.** Null array elements and map values become `0`, `""` or empty messages.

So the plan does not extend it. It adds a format of our own, which takes the descriptor from the row type instead of from a class. Upstream, [FLINK-29731](https://issues.apache.org/jira/browse/FLINK-29731) (protobuf with Confluent's registry) has been in progress since 2022 without a PR.

### Type mapping follows Confluent

Confluent Cloud's Flink has solved the mapping. The plan follows [its documented mapping](https://docs.confluent.io/cloud/current/flink/reference/serialization.html), with wire-identical messages, so a consumer with the Confluent types reads the same bytes:

| Flink SQL | Protobuf |
|---|---|
| `BOOLEAN`, `INT`, `BIGINT`, `FLOAT`, `DOUBLE`, `STRING`, `BYTES` | `bool`, `int32`, `int64`, `float`, `double`, `string`, `bytes` |
| `TINYINT`, `SMALLINT` | `int32` |
| `DECIMAL(p, s)` | message `confluent.type.Decimal` (`bytes value`, `uint32 precision`, `int32 scale`) |
| `DATE` | message `google.type.Date` |
| `TIME` | message `google.type.TimeOfDay` |
| `TIMESTAMP`, `TIMESTAMP_LTZ` (any precision up to 9) | message `google.protobuf.Timestamp` |
| `ROW` | nested message |
| `ARRAY<T>` | `repeated T`. A nullable element is wrapped in a message with one field. |
| `MAP<K, V>`, `MULTISET<K>` | `repeated` entry message with `key = 1` and `value = 2` (wire-identical to a protobuf `map`, but any key type) |
| Nullable scalar | proto3 `optional` (explicit presence) |
| Nullable `ARRAY`, `MAP` or `MULTISET` | wrapper message with the repeated field, since a repeated field cannot tell null from empty |

The prototype found the last row the hard way: a null array came back as an empty one until collections were wrapped.

### Schema evolution without a registry works, given the field numbers

Protobuf records carry field numbers instead of a schema. A reader skips fields it does not know and treats missing ones as absent. So a reader with any schema version reads records of any other version, **as long as each column keeps its field number**. Measured with the prototype:

| Change | New reader, old records | Old reader, new records |
|---|---|---|
| Insert, append or drop a nullable column, also nested | correct | correct |
| `INT` to `BIGINT` | correct | **silently truncated**: 5,000,000,000 reads as 705,032,704 |
| `DECIMAL(10,2)` to `DECIMAL(12,4)` | correct (12.34 reads as 12.3400, since the scale travels with the value) | rounded: 1.2345 reads as 1.23 |
| `TIMESTAMP_LTZ(3)` to `(6)` | correct | truncated to milliseconds, like a `CAST` |

Without the field numbers of the previous version, the same changes corrupt data silently:

| Mistake | Result |
|---|---|
| Inserted column, numbers assigned by position | **The next column's values are read as the new column** |
| `FLOAT` to `DOUBLE` | The value is dropped as an unknown field and reads as `0.0` |
| `INT` to `STRING` | Reads as null |
| `TIMESTAMP_LTZ` to `TIMESTAMP` | Same bytes, different meaning |
| New `NOT NULL` column | Old records fail |

**So "no registry" means "the mutation database is the registry".** The field numbers must survive from one compile to the next, which DataSQRL already supports with `script.database`. That is a file in the project instead of a service. And no runtime component checks anything, so the compile-time check is the only guard.

Subscription topics belong to one deployment, so their numbers can follow column order.

### Size and speed

Measured with the prototype on an Apple M3 Pro, Java 17, 20,000 records per shape. Timings are a plain loop with warm-up, not JMH; expect variation of up to a factor of two between runs.

- **`orders`:** UUID, `BIGINT`, two strings, `DECIMAL(10,2)`, `TIMESTAMP_LTZ(3)`, an array of 1 to 4 rows, and a rare note.
- **`sensor`:** `INT`, two `DOUBLE` values, `TIMESTAMP_LTZ(3)`.

Bytes per record (Avro includes the 5-byte registry header):

| Record | Format | Raw | zstd, 1 per batch | 10 per batch | 100 per batch | 1,000 per batch |
|---|---|---|---|---|---|---|
| orders | JSON | 255 | 193 | 71 | 51 | 54 |
| orders | Avro | 99 | 105 | 60 | 46 | 44 |
| orders | protobuf | 118 | 120 | 67 | 52 | 49 |
| sensor | JSON | 116 | 111 | 36 | 26 | 24 |
| sensor | Avro | 28 | 37 | 24 | 20 | 19 |
| sensor | protobuf | 32 | 41 | 27 | 21 | 20 |

- **Uncompressed, the binary formats are 2 to 4 times smaller than JSON.** Protobuf is 15 to 20 percent larger than Avro: it writes a tag per field, and a timestamp or decimal is a nested message.
- **DataSQRL already compresses with `zstd`** (`compression.type` in the templates for Flink and the server). Kafka compresses per batch, so once batches hold 100 or more records, **the formats are within about 20 percent of each other**. JSON's field names compress away.
- **The size matters most at low throughput.** With one record per batch, which happens when records arrive slowly, JSON is 1.6 to 2.7 times larger. Every record also has a Kafka header of roughly 10 bytes plus its key in all formats.

Nanoseconds per record:

| Record | Side | JSON encode / decode | Avro encode / decode | Protobuf direct encode / decode | Protobuf `DynamicMessage` encode / decode |
|---|---|---|---|---|---|
| orders | Flink | 950 / 1,370 | 580 / 1,180 | 1,430 / 490 | 3,790 / 4,330 |
| orders | server | 680 / 620 | 470 / 1,200 | 2,580 / 1,720 | |
| sensor | Flink | 620 / 990 | 250 / 440 | 360 / 110 | 1,230 / 1,390 |
| sensor | server | 620 / 430 | 100 / 160 | 560 / 420 | |

- **The codec must not use `DynamicMessage`.** It is 3 to 10 times slower than writing the bytes directly.
- **The direct codec decodes fastest** of all formats. Its encoder is slower than Avro's because the prototype buffers each nested message. Computing sizes first, as generated protobuf code does, removes that.
- **The server's protobuf numbers include converting `Map`s to rows,** which the prototype adapter does without any caching.
- **At about 1 microsecond per record, a single core handles about a million records per second** in any of these formats. The format is unlikely to be the bottleneck of a DataSQRL pipeline.

## Implementation

### Step 1: The format (`flink-sql-runner`)

A new module next to `flexible-json-format`, also used by the compiler and the server:

| Class | Size | Content |
|---|---|---|
| `ProtoSchema` | ~250 lines | Row type and field numbers to descriptor: the mapping above, reserved numbers for removed fields, numbers for new fields |
| `ProtoRowEncoder`, `ProtoRowDecoder` | ~500 lines | Rows to and from bytes with `CodedOutputStream` and `CodedInputStream`: every supported type, packed repeated scalars, wrappers, map entries, unknown fields skipped. A plan per row type, computed once. |
| `ProtoSqrlFormatFactory` | ~80 lines | Format options, validation against the table schema |

Options of the format:

| Option | Content |
|---|---|
| `protobuf-sqrl.field-numbers` | The field number of each column path, as JSON. Columns without a number are numbered by position, which is only allowed for subscriptions. |

The row type comes from the table itself. A descriptor in the options is not needed, since `ProtoSchema` derives the same one in Flink, in the server and in the compiler.

**Field numbers are keyed by SQL column path** (`items[].sku`), not by generated message names. In the prototype, the key was the message name, which changes when a collection becomes nullable and gets a wrapper; that would renumber its nested fields.

**Testing.** The prototype's `DynamicMessage` codec serves as the reference: the direct codec must write identical bytes for every type.

### Step 2: Compiler

Steps 2 to 4 of the Avro plan carry over:
- the connector options, without registry URL and subject;
- the schema from the table as Flink resolved it, including primary keys made `NOT NULL`;
- `sinkConfig` to the server.

`sinkConfig` carries, for key and value separately:
- the serializer class names;
- the row type as `LogicalType.asSerializableString()`;
- the field numbers.

The key has its own message and its own numbering.

```json
"sinkConfig": {
  "key.serializer": "com.datasqrl.server.kafka.ProtoSerializer",
  "key.proto.row-type": "ROW<`customer_id` BIGINT NOT NULL> NOT NULL",
  "key.proto.field-numbers": "{\"customer_id\":1}",
  "value.serializer": "com.datasqrl.server.kafka.ProtoSerializer",
  "value.proto.row-type": "ROW<`order_id` VARCHAR(2147483647) NOT NULL, ...> NOT NULL",
  "value.proto.field-numbers": "{\"order_id\":1,\"customer_id\":2,\"items[].sku\":1,...}"
}
```

New:
- **The field numbers come from the previous mutation database while the tables are planned** (step 4).
- **Schema files for other consumers.** Write a `.proto` file per topic to the build output, so that services outside DataSQRL can generate code. This is about 80 lines, since protobuf-java does not print `.proto` syntax.

### Step 3: Server

Most of the work is the codec of step 1. The server uses it as a library, so its own part is small.

**Unchanged:** `KafkaSinkProducer`, `KafkaSinkConsumer`, `KafkaDataFetcherFactory` (including the subscription filters), the GraphQL wiring, and the transaction handling in `MutationConfigurationImpl`. They all work on `Map`s, and the format stays below them.

**Changed and new:**

| Change | Where | Size |
|---|---|---|
| Overlay `coords.getSinkConfig()` on the Kafka client config | `MutationConfigurationImpl.java:66`, `SubscriptionConfigurationImpl.java:53` | 2 lines each, as in the Avro plan |
| `ProtoSerializer implements Serializer<Map>` | `server/kafka/` | ~30 lines |
| `ProtoDeserializer implements Deserializer<Map>` | `server/kafka/` | ~30 lines |
| `MapRowAdapter` | `server/kafka/` | ~180 lines |
| The format module from `flink-sql-runner`, and `protobuf-java` | `sqrl-server-vertx-base/pom.xml` | The version property is already in the root `pom.xml` (4.36.2). The server jar has only Kafka's shaded copy of protobuf. |

**`ProtoSerializer` and `ProtoDeserializer`:**
- **`configure`** reads the row type and the field numbers from the client config. It rebuilds the row type with Flink's `LogicalTypeParser`, which is already in `vertx-server.jar`. The round trip of `asSerializableString()` and `LogicalTypeParser.parse` was tested, with nested rows, maps and multisets. It then builds the codec once per Kafka client. There are no network calls, so nothing blocks the event loop.
- **`serialize`** converts the `Map` to a row with `MapRowAdapter` and encodes it with the shared codec. The bytes equal Flink's, since it is the same code.
- **`deserialize`** decodes to a row and converts it to a `Map`. Fields of newer versions are skipped, and absent fields are null.

**`MapRowAdapter`** handles the same Java types as the Avro codec, but converts them to and from `RowData`:
- **From GraphQL:** a `Double` for a `DECIMAL`, `OffsetDateTime`, a `UUID` for computed columns, and `JsonArray` or `JsonObject` for JWT claims.
- **To GraphQL:** `OffsetDateTime`, `BigDecimal` and `LocalDate`.
- **In production,** it builds a conversion plan once per row type. That removes most of the prototype's server overhead.

**Tests:**
- a unit test that the server and the Flink format write identical bytes;
- a `WriteIT`-style integration test of a mutation round trip.

No registry calls, so no runtime dependency and no outage handling. No generated classes are shipped to the server.

### Step 4: Mutation database

Today the mutation database is only checked after planning (`CompilationProcess.java:157`). For protobuf, it is also an **input** to planning, since the field numbers of the previous version decide the encoding of the new one.

**Stored per protobuf mutation table, for key and value separately:**
- the format, so that a change of format is detected;
- **the field number of each SQL column path**, such as `items[].sku`. The map is append-only: a dropped column stays in it, marked removed, so that its number is never reused;
- the SQL type of each path. `definition.columns` already has the top-level ones, but nested fields need it too.

**Compiler changes:**
1. **Read the previous database before planning.** Inject `MainScript.getMutationDatabase()` into the Kafka engine, which already gets `PackageJson` the same way. When it creates a mutation table, existing paths keep their numbers, and new paths get the next free number of their message.
2. **Write the full map,** removed paths included, into `pipeline_mutation_database.json`. Cloud stores it for the next deployment.
3. **Check every change in `isBackwardsCompatible`:** each path of the previous version keeps its number, no number moves to another path, and the type rules below hold. They make sure that old and new deployments read each other's records:

| Change | Verdict |
|---|---|
| Add, drop or reorder nullable columns, also nested | allowed |
| Rename a column | allowed: a drop and an add, so old values read as null |
| `TIMESTAMP` or `TIMESTAMP_LTZ` precision | allowed: the old reader truncates like a `CAST` |
| `DECIMAL` scale or precision | rejected: the old reader rounds or overflows |
| `INT` to `BIGINT` and other integer changes | rejected: the old reader truncates silently |
| `FLOAT` to `DOUBLE`, any change of the protobuf wire type | rejected: the value reads as 0 or null |
| `TIMESTAMP_LTZ` to `TIMESTAMP` | rejected: same bytes, different meaning |
| `NOT NULL` to nullable, or the reverse | rejected: absent values read as 0 |
| Nullable collection to `NOT NULL`, or the reverse | rejected: a wrapper message and a repeated field differ on the wire |

**DataSQRL Cloud: one lineage for the mutation database.** Cloud already stores the database and adds the previous one to the next compile. That is not enough when deployments run in parallel: mutation topics are shared by all deployments of a project. If two deployments are compiled from the same previous database and each adds a column, both new columns get the same next number. Each deployment passes its own check, both write to the same topic, and each misreads the other's field silently. Avro avoids this because the registry knows every version and rejects the second schema.

| Addition in Cloud | Content |
|---|---|
| Database version | Each stored database gets a version number or hash. The compiled plan records the version it was compiled from. |
| Deploy check | A deployment is accepted only when it was compiled from the latest database that any deployment of the project has written. Otherwise it is compiled again against the latest one, which gives the second deployment's column the next free number. |
| Removed tables | A table that is dropped keeps its numbers in the database, marked removed. If a table with the same name comes back, its topic may still hold old records. |

The numbering itself is deterministic, so a version and an equality check at deployment are enough.

**Without Cloud:**
- **The first deployment** has no previous database, which is fine.
- **Locally,** the compiler warns about protobuf mutation tables when `script.database` is not set, since it cannot know whether a previous version exists.

Subscriptions are not in the database. Each subscription topic belongs to one deployment, so numbering by column order is safe.

### Step 5: Documentation

As in the Avro plan, plus the requirement to keep the mutation database and the `.proto` output.

## Type support

Compared with JSON and with the Avro plan:

| Type | JSON | Avro plan | Protobuf plan |
|---|---|---|---|
| Timestamps above precision 3, up to 9 | yes | **no** (Flink bug) | yes |
| `TIMESTAMP_LTZ` in `ARRAY`, `MAP` or `ROW` | yes | **no** (Flink bug) | yes |
| `TIME` above precision 3 | yes | **no** | Flink keeps `TIME` in milliseconds internally, so as in JSON |
| `MAP` or `MULTISET` with non-string keys | yes | **no** | yes |
| Column names like `EXPR$0` or `my-col` | yes | **no** | yes: the bytes carry numbers, not names |
| Null versus empty collection | yes | yes | yes, with wrappers |
| `INTERVAL` | yes | **no** | not prototyped; could be `int64` and `int32` |
| JSONB | yes | **no** | not prototyped; could be a `string`, parsed again by the server |

Protobuf covers nearly everything JSON does. The remaining two are a choice of encoding, not a limitation.

## Comparison with the Avro plan

| | Avro with a registry | Protobuf without a registry |
|---|---|---|
| **Infrastructure** | A schema registry in every environment, configured by the deployment | None |
| **Where the schema history lives** | The registry, and the mutation database for the compile check | The mutation database only, kept by Cloud with a lineage check |
| **Runtime protection** | The registry rejects incompatible schemas at deployment | None: a mistake corrupts data silently |
| **Allowed schema changes** | Add, drop and reorder nullable columns | The same, plus timestamp precision |
| **Type coverage** | Narrower than JSON | Close to JSON |
| **Raw size** | Smallest | About 15 to 20 percent larger than Avro |
| **Size after Kafka's zstd** (batches of 100 or more) | About 15 to 20 percent smaller than JSON | About 5 to 15 percent smaller than JSON |
| **CPU** | Fast, with Flink's own converters | Decoding fastest. Encoding depends on our codec. |
| **Code to write** | ~500 lines, most of it glue around Flink's converters | ~1,500 lines, two thirds of it the codec |
| **Code to maintain** | A thin Flink format on `@Internal` classes | A full codec and its mapping, in sync between Flink and the server |
| **Interoperability** | Any client with a Confluent-compatible registry discovers the schema | Consumers need the generated `.proto` files |
| **Upstream dependence** | Waits on Flink for `TIMESTAMP_LTZ` and precision fixes | None |

**Recommendation.** Protobuf fits the requirement better: no registry, near-JSON type coverage, and no wait on Flink fixes. What it costs is about three times the code, and the loss of runtime protection, which makes the mutation database mandatory and its check critical.

**The case for either binary format is weaker than it looks, because Kafka already compresses.** Once batches hold 100 or more records, both save only 5 to 20 percent over JSON. Before choosing, measure the batch sizes and the compression ratio on real topics. If the high-volume topics are already compressed well, `zstd` at a higher level, or larger batches (`linger.ms`), may save as much with no code at all.

## Risks

- **Silent corruption** when the mutation database is lost or not configured, when two deployments are compiled from the same version, or when the check misses a rule. Mitigation: Cloud's lineage check, a warning locally, and the check's rules tested against the codec.
- **Two places to keep in sync.** Flink and the server must use the same codec version. They share one module, but deploying different versions of it is possible.
- **Interop by convention.** Other services must use the generated `.proto` files and keep up with their changes.
- **Performance depends on the codec.** The direct codec in the prototype covers only the benchmark types. The full codec must be measured again.

## Open questions

| # | Question | Assumption |
|---|---|---|
| 1 | Should the compiler write `.proto` files for external consumers? | Yes, it is cheap. |
| 2 | What is the format called? | `protobuf-sqrl`, to be decided |
| 3 | Do we measure real topics before choosing a binary format? | Recommended, see the comparison |

## How the findings were verified

- **Flink's format:** the source of `flink-protobuf` 2.3.0, and JIRA.
- **Confluent's mapping:** the verbatim mapping tables in Confluent Cloud's documentation.
- **Prototype** (`prototype/protobuf/`, 13 of 13 checks): round trips of every type in the mapping, through both codecs and the server adapter; evolution in both directions; the failure cases above. The direct codec wrote the same bytes as the `DynamicMessage` codec for all 40,000 benchmark records.
- **Server row types:** `asSerializableString()` parsed back with `LogicalTypeParser` on `vertx-server.jar` gave an equal type, with nested rows, maps and multisets.
- **Not run:** a Flink job with the format, Kafka, the server, the planner changes, the mutation database check, `INTERVAL` and JSONB, and the direct codec for types outside the benchmark.
