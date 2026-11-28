# Implementation Plan: Avro with a Schema Registry for Kafka Mutations and Subscriptions

## Goal

A user switches selected Kafka topics that DataSQRL manages from JSON to Avro by setting `format` to `avro-registry`. No other option is needed. Deployments also set the environment variable `KAFKA_REGISTRY_URL`, next to `KAFKA_BOOTSTRAP_SERVERS`.

**JSON stays the default.** It covers more Flink types than Avro, including JSONB columns, intervals and timestamps above precision 3 (see [type support](#type-support)), and it allows more schema changes. Avro is meant for the tables where the volume of data makes the smaller records worth it.

### Where the format is set

**Per table, for mutation tables (the expected use).** The `WITH` clause of the `CREATE TABLE` statement sets the format for that table only:

```sql
/*+engine(kafka) */
CREATE TABLE ClickEvent (
    user_id BIGINT NOT NULL,
    url STRING NOT NULL,
    event_time TIMESTAMP_LTZ(3) NOT NULL METADATA FROM 'timestamp'
) WITH (
    'format' = 'avro-registry'
);
```

This works because the Kafka engine already merges the `WITH` options of an internal table into its connector options before it configures the formats (`KafkaLogEngine.java:334`). `key.format` and `value.format` can be set the same way.

**For the whole project.** The connector templates set the format for every table that DataSQRL generates:

```json
{
  "connectors": {
    "kafka-mutation": { "format": "avro-registry" },
    "kafka": { "format": "avro-registry" }
  }
}
```

`kafka-mutation` covers the mutation topics and `kafka` the subscription topics. Each can be switched on its own.

**Subscription topics follow the `kafka` template only.** The compiler generates their tables, so there is no `WITH` clause to set (`DAGPlanner.java:305`). This also applies when a subscription reads a mutation table directly: Flink copies the mutation into a `<name>-subscription` topic with the `kafka` template, so an Avro mutation table can feed a JSON subscription. Choosing the format per subscription would need a new mechanism, such as a hint on the `SUBSCRIBE` statement (open question 3).

Tables in different formats work side by side. The format is resolved for each table and each side (key and value), and everything downstream (schemas, `sinkConfig`, subjects, the mutation database) works per table.

## Decisions

| Decision | Reason |
|---|---|
| **A schema registry stores the writer schemas.** | Flink's plain `avro` format writes no schema and reads with the table schema as writer schema. Appending a nullable column makes a new reader fail with `EOFException` on every existing record. Mutation topics are project-wide and outlive deployments, so they need real schema evolution. |
| **The Confluent-compatible registry API**, with Confluent's 5-byte record header. | Flink's registry classes speak it. Apicurio, Redpanda and Confluent serve it, so the user chooses the registry. Tested with Apicurio 3.3.6, Redpanda 26.2.6 (shipped with local `run`) and Redpanda 23.1.2 (used by the repository's tests). |
| **One Avro path.** Subscriptions use the registry too. | One format to implement, test and document. |
| **JSON stays the default, and Avro is chosen per table.** | JSON has the wider type coverage. Avro pays off for high-volume tables. |
| **Our own thin Flink format `avro-registry`** in `flink-sql-runner`. | Flink's `avro-confluent` hardcodes the legacy timestamp mapping, which rejects `TIMESTAMP_LTZ`. See [upstream status](#upstream-status). |
| **A small codec in the server.** | `vertx-kafka-client` has no Avro support. Confluent's `KafkaAvroSerializer` takes Avro records, not the `Map`s of GraphQL, so it does not remove the conversion. |
| **Unsupported types fail the compile.** | The alternative is failures or wrong data at runtime. See [type support](#type-support). |

## Summary

1. **`flink-sql-runner`:** the format `avro-registry`, which is `avro-confluent` with the non-legacy timestamp mapping and safe handling of registry outages (about 110 lines).
2. **Compiler:** fills in the registry options, derives the Avro schemas from the table schema *as Flink resolved it*, and rejects types that Flink's Avro converters cannot carry.
3. **Plan:** passes schemas and registry settings to the server in `sinkConfig`, a field that both Kafka coordinates in `vertx.json` already have and that nothing uses today. `kafka.json` lists the registry subjects.
4. **Server:** merges `sinkConfig` into the Kafka client config. Kafka then instantiates an Avro serializer or deserializer, the same way it instantiates `JsonSerializer` today.
5. **Mutation database:** records formats and Avro schemas, and fails the compile on an incompatible change.

The prototype behind this plan is in [`prototype/avro-registry/`](prototype/avro-registry/README.md), with the tests that produced the findings below.

No new config options, no new coordinate types, and no changes to resolvers or data fetchers. The estimate is about 500 lines of production code across both repositories.

## Open questions

The plan is written with the assumption in the last column. None of them blocks steps 1 to 4.

| # | Question | Assumption |
|---|---|---|
| 1 | Can DataSQRL Cloud configure the registry subjects when it creates the topics (step 5)? | Yes. Otherwise Cloud runs on the registry's defaults (problem 10). The alternative is that the server and the Flink format do it at runtime, which needs more code and write access to the registry's settings. |
| 2 | What is the format called? | `avro-registry`. `flexible-avro` would match `flexible-json`, but hides the registry. Hard to change after the first release. |
| 3 | Should a single subscription be able to use Avro, for example with a hint on `SUBSCRIBE`? | Not in the first version. Subscriptions use the `kafka` template, and subscription topics belong to one deployment, so their size matters less than that of mutation topics. |

## Problems that the plan has to solve

| # | Problem | Evidence | Fixed in |
|---|---|---|---|
| 1 | `avro-confluent` rejects `TIMESTAMP_LTZ`, the standard event-time type in SQRL. Its `schema` option does not help. | `RegistryAvroFormatFactory` calls the converters without the legacy flag, so it defaults to `true`: `Unsupported to derive Schema for type: TIMESTAMP_LTZ(3)` | Step 1 |
| 2 | The default template's `flexible-json.timestamp-format.standard` stays in the merged options. | Compile: `Unsupported options found for 'kafka-safe'` | Step 2 |
| 3 | Flink fills in the registry subject only for its own format names. | `KafkaConnectorOptionsUtil.SCHEMA_REGISTRY_FORMATS` | Step 2 |
| 4 | `AvroToRelDataTypeConverter.convert2Avro` always uses the legacy mapping. | Compile fails on `TIMESTAMP_LTZ` in `KafkaLogEngine.createNewTopic` | Step 3 |
| 5 | `KafkaLogEngine.Table.valueType` of a mutation is the *API input* type. It leaves out server-computed columns (`uuid`, `auth.*`), which are in the record. | `Sqrl2FlinkSQLTranslator.java:1153-1170` | Step 3 |
| 6 | Flink makes primary key columns `NOT NULL` when it resolves a table, but the planner's type of a sink keeps them nullable. | `region` is nullable in the DDL and `NOT NULL` in the resolved table | Step 3 |
| 7 | Flink declares `timestamp-micros` for precision 4 to 6, but reads and writes **milliseconds**. | `RowDataToAvroConverters.java:197`. A server that follows the schema gets 1970 or the year 58878. | Step 3 |
| 8 | Flink drops the non-legacy flag for nested types. | `ARRAY<TIMESTAMP_LTZ>`, `MAP<.., TIMESTAMP_LTZ>` and `ROW<TIMESTAMP_LTZ>` fail | Step 3 |
| 9 | Compiling the Flink plan does not create the Avro encoder or decoder, so 7 and 8 would surface in the running job. | `compileFlinkPlan` passed with a type that the encoder rejects | Step 3 |
| 10 | **Registry defaults differ in both dangerous directions.** Apicurio defaults to `NONE`, which leaves mutation topics unprotected. Redpanda defaults to `BACKWARD`, so a changed subscription schema **fails the Flink job** of the new deployment. | Tested on Apicurio and both Redpanda versions | Step 5 |
| 11 | **Registries accept changes that corrupt data.** Both accepted `DECIMAL(10,2)` to `(12,4)`, milliseconds to microseconds, and `TIMESTAMP_LTZ` to `TIMESTAMP` under `FULL_TRANSITIVE`. 12.34 then reads as 0.1234. | Tested on Apicurio and both Redpanda versions | Step 7 |
| 12 | Local `run` sets `KAFKA_REGISTRY_URL` to `localhost:8081`. Redpanda's registry listens on 8086, 8081 is Flink's REST port, and the scheme is missing. | `OsProcessManager.java:58` and `:223`, `redpanda.yaml`. In the `datasqrl/cmd` image, the registry answers on 8086 and nothing on 8081. | Step 5 |
| 13 | **A registry outage can silently drop records.** `kafka-safe` hands every `IOException` to its failure handler, and Flink reports a failed registry request as one. With `scan.deser-failure.handler` = `log` or `kafka`, each record whose schema id is not cached is treated as faulty. The default handler (`none`) fails the job, which is safe. | Tested with `log`: the job finished with 0 of 2 rows and no error. `DeserFailureHandler` catches only `IOException`. | Step 1 |

## Current architecture

```
CREATE TABLE / SUBSCRIBE
  KafkaLogEngine.createInternal          connector options, KafkaLogEngine.Table
    KafkaFormatConfigurer.configure      key.format / value.format
  Flink resolves the table               physical columns = the Kafka record
  KafkaLogEngine.plan                    KafkaQuery (subscriptions), kafka.json
  GraphqlModelGenerator                  Kafka{Mutation,Subscription}Coords -> vertx.json
  MutationDatabase.from                  pipeline_mutation_database.json

Server
  MutationConfigurationImpl              one KafkaProducer per mutation
  SubscriptionConfigurationImpl          one KafkaConsumer per subscription
    vertx-config.json                    {key,value}.{serializer,deserializer} = Json*
```

Two properties keep the change small. The server already creates **one Kafka client per topic**, so a schema can be configured per client. And records are already plain `Map`s on both sides of the serializer, so nothing above it needs to know the format.

Message keys use a format as well (`key.format`), so a table with `PARTITIONED BY` or a primary key needs a key schema and a key subject too.

## Implementation

Paths in steps 2 to 4 and 7 are relative to `sqrl-planner/src/main/java/com/datasqrl/`.

### Step 1: The Flink format (`flink-sql-runner`)

A new module next to `flexible-json-format`, with one class that extends Flink's `RegistryAvroFormatFactory`. It overrides:

| Method | Change |
|---|---|
| `factoryIdentifier` | `avro-registry` |
| `createDecodingFormat` | `AvroSchemaConverter.convertToSchema(rowType, false)` and `AvroToRowDataConverters.createRowConverter(rowType, false)`, in a `RegistryAwareDeserializationSchema` (below) |
| `createEncodingFormat` | `AvroSchemaConverter.convertToSchema(rowType, false)` and `RowDataToAvroConverters.createConverter(rowType, false)` |
| `optionalOptions` | Without `schema`, which Flink validates with the legacy mapping. Not in the prototype, which ignores the option. |

**Registry outages (problem 13).** `RegistryAwareDeserializationSchema` extends `AvroRowDataDeserializationSchema` and rethrows a failed registry request as `UncheckedIOException`. That bypasses the failure handler, so the job fails and restarts from its checkpoint instead of skipping records.

| Failure | Result |
|---|---|
| Connection refused, unknown host, timeout, TLS error, HTTP status other than 404 | Unchecked: the job fails and restarts |
| Unknown schema id (404), truncated or empty record, wrong magic byte (for example a JSON record) | `IOException`: the failure handler decides, as today |

Everything else is inherited: the registry client and its cache, the record header, and the `url`, `subject`, `basic-auth.*`, `bearer-auth.*`, `ssl.*` and `properties` options. The [appendix](#appendix-tested-prototype) has the tested prototype.

In parallel, propose a `timestamp_mapping.legacy` option for `avro-confluent` upstream. Once it is released, `avro-registry` can become an alias.

### Step 2: Connector options

`engine/log/kafka/KafkaFormatConfigurer.java`

- **Drop unused JSON options (problem 2).** When `format` is not `flexible-json`, take the unprefixed `flexible-json.*` options out of the map, like `formatOptions` at line 88. Re-add them with the `key.` or `value.` prefix only for a side that uses `flexible-json`.
- **Fill in the registry URL.** For each side that uses `avro-registry`, `putIfAbsent` the option `url` = `${KAFKA_REGISTRY_URL}` under the key that fits the layout: `avro-registry.`, `key.avro-registry.` or `value.avro-registry.`.
- **Update the warning.** Rename `JSON_FORMATS` to `SERVER_FORMATS` and add `avro-registry`. Other formats, including `avro` and `avro-confluent`, keep the warning, reworded to "the server supports json, flexible-json and avro-registry".
- Return both formats instead of only the value format, since `Table` needs the key format.

`engine/log/kafka/KafkaLogEngine.java`: **fill in the subjects (problem 3)** just before `setConnectorOptions` (line 372), because the topic can still be renamed to `<name>-subscription` at line 360. `putIfAbsent` the option `subject` = `<topic>-key` or `<topic>-value`. The subject keeps any `${VAR}` of the topic, so it inherits whatever isolation the topic name has.

### Step 3: Derive and validate the schemas

**New hook**, so the engine sees the schema that Flink resolved (problems 5 and 6):

```java
// engine/database/EngineCreateTable.java
/** Called once Flink has resolved the table that this engine table backs. */
default EngineCreateTable withResolvedSchema(ResolvedSchema schema) { return this; }

// engine/log/MutationEngine.MutationCreateTable: covariant override
@Override default MutationCreateTable withResolvedSchema(ResolvedSchema schema) { return this; }
```

| Table | Where | Change |
|---|---|---|
| Mutation | `planner/Sqrl2FlinkSQLTranslator.java:1170` | `mutationBld.resolvedSchema(flinkSchema)`. `MutationTable.getCreateTable()` chains `.withResolvedSchema(resolvedSchema)`. |
| Subscription, export, included | `planner/dag/DAGPlanner.java:374-381` | Move `exportPlans.get(exportStage).table(createdTable)` below the table creation and pass `createdTable.withResolvedSchema(...)`, with the schema from `sqrlEnv.getCatalogManager().getTableOrError(targetTable).getResolvedSchema()`. |

**`KafkaLogEngine.Table`** gets one new component, `Map<String, RegistrySubject> subjects`, with the entries `key` and `value` for the sides that use `avro-registry`:

```java
record RegistrySubject(String subject, String schema, Map<String, String> clientConfig) {}
```

`clientConfig` holds `schema.registry.url` and the authentication settings. Flink's public `RegistryAvroFormatFactory.buildOptionalPropertiesMap` translates the format options into client properties, so there is no mapping of our own. `valueType` is removed: its only use was `messageSchema`, with the wrong columns.

**New `engine/log/kafka/KafkaAvroSchema.java`**, about 50 lines:

```java
static String derive(ResolvedSchema schema, List<String> fields, String tableName) {
  // physical columns only: metadata such as 'timestamp' is not part of the record
  var physical = (RowType) schema.toPhysicalRowDataType().getLogicalType();
  var rowType = project(physical, fields); // the key: the message key fields, stays NOT NULL
  validate(rowType, tableName);
  return AvroSchemaConverter.convertToSchema(rowType, false).toString();
}
```

- The value schema uses all physical columns, since the engine sets `value.fields-include = ALL`.
- The key schema uses `messageKeys` in that order, which is how Flink projects the key.
- `validate` rejects a timestamp precision above 3 at any depth (problem 7). It then calls `AvroSchemaConverter.convertToSchema`, `RowDataToAvroConverters.createConverter` and `AvroToRowDataConverters.createRowConverter`, all with `false`, and turns their exceptions into a compile error that names the table (problems 8 and 9). Asking Flink's own code means these checks relax by themselves when Flink fixes the limits. The precision check is the exception and needs a comment that names FLINK-41026.

**Cleanup in `KafkaLogEngine`:**

- `createNewTopic` (line 554) no longer derives a schema. Delete `AvroToRelDataTypeConverter.convert2Avro`, which has no other caller (problem 4).
- `getTypeMapping` (line 387) returns a new `AvroFlinkFormatTypeMapper` for `avro-registry`, replacing the commented-out code. It maps vectors to `ARRAY<DOUBLE>` (`VECTOR_TO_DOUBLE_ONLY`) and nothing else, so other unsupported types reach `validate`.

### Step 4: Pass the schemas to the server

Use the existing `sinkConfig` of `KafkaMutationCoords` and `KafkaSubscriptionCoords`. It stays `{}` for JSON, so **no existing `vertx.json` snapshot changes**. The server already resolves `${...}` when it reads `vertx.json`.

```json
"sinkConfig": {
  "schema.registry.url": "${KAFKA_REGISTRY_URL}",
  "key.serializer": "com.datasqrl.server.kafka.AvroSerializer",
  "key.avro.schema": "{\"type\":\"record\",...}",
  "key.avro.subject": "Orders-key",
  "value.serializer": "com.datasqrl.server.kafka.AvroSerializer",
  "value.avro.schema": "{\"type\":\"record\",...}",
  "value.avro.subject": "Orders-value"
}
```

- Add one helper on `KafkaLogEngine.Table`: `Map<String, String> serverConfig(boolean producer)`. It emits entries only for sides that use `avro-registry`, so a JSON key with an Avro value works (tested). The planner already depends on `sqrl-server-vertx-base`, so it refers to the classes with `AvroSerializer.class.getName()`.
- `server/GraphqlModelGenerator.java:121`: pass `mutationTopic.serverConfig(true)` instead of `Map.of()`.
- `engine/log/kafka/KafkaQuery.java`: add `Map<String, String> consumerConfig`. In `KafkaLogEngine.plan`, change `table2TopicMap` (line 401) to map to the `Table`, and pass `table.serverConfig(false)` at line 460.
- `server/GraphqlModelGenerator.java:105`: pass `kafkaQuery.getConsumerConfig()` instead of `Map.of()`.

The consumer needs the key deserializer too. Although the server ignores the key, Kafka deserializes it, and `JsonDeserializer` fails on Avro bytes.

### Step 5: Subjects and compatibility

Whoever creates the topics from `kafka.json` also configures the subjects, like it applies retention (problem 10).

`sqrl-deployment-model/.../KafkaNewTopicModel.java`: add `subjects`, omitted when empty, so no existing `kafka.json` snapshot changes:

```java
@JsonInclude(JsonInclude.Include.NON_EMPTY) List<SubjectModel> subjects

public record SubjectModel(String subject, String schema, String compatibility) {}
```

| Topic type | `compatibility` | Reason |
|---|---|---|
| `MUTATION` | `FULL_TRANSITIVE` | New deployments read old records. Old deployments keep reading and writing while a new one starts. The registry knows every version, while the mutation database knows only the previous one. |
| `SUBSCRIPTION` | `NONE` | The topic belongs to one deployment, and the next one may change it freely. The subject can outlive the topic. |

For each subject of an owned topic, the deployment sets the compatibility first and then registers the schema. Setting it on a subject that does not exist yet works on both registries. Registering at deployment time makes an incompatible mutation schema fail the deployment instead of the first request.

`sqrl-cli`:

- `CmdUtils.initializeKafka` (line 115): configure and register the subjects after creating the topics.
- `CmdUtils.resetKafka` (line 143): delete the subjects with the topics (soft, then hard delete). Otherwise a changed test schema is rejected against the previous run.
- `OsProcessManager.java:58` and `:223`: `KAFKA_REGISTRY_URL` = `http://localhost:8086` (problem 12). With an external Kafka, the user provides the variable. `run` and `test` should fail with a clear message if a plan has subjects and it is missing.

**DataSQRL Cloud and other deployment tooling need the same step.** Flink registers schemas on write regardless ([no way to disable it](https://issues.apache.org/jira/browse/FLINK-33045)), so without this step the pipeline runs with the registry's default level.

### Step 6: Server

Paths are relative to `sqrl-server/sqrl-server-vertx-base/`.

**`pom.xml`:** add `org.apache.avro:avro` (managed in the root `pom.xml`) and `io.confluent:kafka-schema-registry-client` (Apache 2.0). The client needs a new version property and the repository `https://packages.confluent.io/maven/` in the root `pom.xml`. On top of today's `vertx-server.jar`, these two jars were enough to run. Its other dependencies (`guava`, `snakeyaml`, `swagger-annotations`, Jackson) are already in the server, so exclude `kafka-clients` (the server sets the version) and `commons-compress`.

**`MutationConfigurationImpl.java:66` and `SubscriptionConfigurationImpl.java:53`:** overlay `coords.getSinkConfig()` (null-safe, for a `vertx.json` from an older compiler) on the client config:

```java
var kafkaConfig = new HashMap<>(config.getKafkaMutationConfig().asMap(coords.isTransactional()));
if (coords.getSinkConfig() != null) kafkaConfig.putAll(coords.getSinkConfig());
```

**New in `server/kafka/`:**

| Class | Size | Content |
|---|---|---|
| `AvroSerializer implements Serializer<Map>` | ~35 lines | Writes the header (`0`, then the 4-byte schema id) and the record. Gets the id from `registry.register(subject, schema)` on the first record and keeps it. |
| `AvroDeserializer implements Deserializer<Map>` | ~35 lines | Reads the id, fetches the writer schema (cached by the client), and lets Avro resolve it against the reader schema. Null stays null for tombstones. |
| `AvroMapCodec extends GenericData` | ~160 lines | See below. |

**No registry call may happen in `configure`.** Kafka calls it in the client constructor, which runs on the event loop. `serialize` runs on a Vert.x worker thread and `deserialize` on the consumer thread, where blocking is fine.

`AvroMapCodec` contains no encoding logic. It tells Avro's own reader and writer that a record is a `Map`, and converts between the Java types of the GraphQL scalars and Avro's logical types:

| Override | Reason |
|---|---|
| `newRecord`, `setField`, `getField` | A record is a `LinkedHashMap`, which is what the data fetchers and subscription filters expect. |
| `newArray` | Returns an `ArrayList`. Avro's `GenericData.Array.equals` throws `ClassCastException` for `Map` elements. |
| `resolveUnion` | Flink only derives `[null, T]`, so null decides the branch. |
| `getConversionByClass` | Picks the conversion by logical type, since a value arrives in several Java types (a `DECIMAL` is a `Double` from GraphQL). |
| `setFastReaderEnabled(false)` | The fast reader bypasses the overrides above. |
| writer: `writeString` | `toString()`, for the `UUID` of computed columns. |
| writer: `write` | Unwraps `JsonArray` and `JsonObject`, which JWT claims can be. |
| reader: `findStringClass` | `String` instead of `Utf8`. |

| Avro logical type | Java type | Note |
|---|---|---|
| `timestamp-millis`, `local-timestamp-millis` | `OffsetDateTime` (UTC when read) | What the `DateTime` scalar parses and serializes. |
| `date` | `LocalDate` | |
| `time-millis` | `LocalTime` | |
| `decimal` | `BigDecimal` | Rounds `HALF_UP` to the scale, then delegates to Avro's `DecimalConversion`, which checks the precision. Without the check, Flink reads an overflow as null, even in a `NOT NULL` column. |

### Step 7: Mutation database

The compile-time check stays necessary. It reports problems before a deployment, and it catches what registries accept (problem 11).

`sqrl-deployment-model/.../MutationDatabaseModel.java`: add a component to `Table`, omitted when null:

```java
MessageFormat messageFormat

public record MessageFormat(
    String keyFormat, String valueFormat, String keySchema, String valueSchema) {}
```

- Add `default MessageFormat getMessageFormat() { return null; }` to `MutationCreateTable`, implemented by `KafkaLogEngine.Table`. `MutationDatabase.from` passes it on. Iceberg mutation tables keep null.
- The file is not part of any use-case snapshot. The loader ignores unknown properties, so older compilers can read the new file.

`planner/dag/plan/MutationDatabase.java`: add a check after the partition key check (line 133), before the `hasUsableSchema` early exit:

1. **Old format.** Use `messageFormat`. If the file predates it, read `format`, `key.format` and `value.format` from the options of `createTableSql` through `parseToResolvedTable(...).getOptions()`, so existing databases are covered without regenerating them.
2. **Format change.** Compare key and value separately. `json` and `flexible-json` count as the same, because the server writes both alike. Anything else is incompatible:
   `Table 'Orders' value format changed from 'flexible-json' to 'avro-registry'. Existing records in the topic cannot be read with the new format.`
3. **Schema change.** If a side is `avro-registry` before and after, require all three:
   - the new schema reads the old one (`SchemaCompatibility.checkReaderWriterCompatibility`),
   - the old schema reads the new one,
   - fields in both have the same logical type (a recursion of about 15 lines, see the [appendix](#appendix-tested-prototype)).

The existing column checks stay and still give the column-level detail. Measured results of the rule:

| Change | New reads old | Old reads new | Same logical type | Verdict |
|---|---|---|---|---|
| Append, insert or drop a nullable column | yes | yes | yes | **allowed** |
| Reorder columns | yes | yes | yes | **allowed** |
| Add a nullable nested field | yes | yes | yes | **allowed** |
| `VARCHAR(10)` to `VARCHAR(20)`, `SMALLINT` to `INT` | yes | yes | yes | **allowed** |
| Rename a nullable column (a drop and an add) | yes | yes | yes | **allowed**, old values read as null |
| Add a `NOT NULL` column, nullable to `NOT NULL` | no | yes | yes | rejected |
| Drop a `NOT NULL` column, `NOT NULL` to nullable | yes | no | yes | rejected |
| `INT` to `BIGINT`, `FLOAT` to `DOUBLE` | yes | no | yes | rejected |
| `DECIMAL` precision or scale, also nested | yes | yes | no | rejected |
| `TIMESTAMP_LTZ` to `TIMESTAMP`, `BIGINT` to `TIMESTAMP_LTZ` | yes | yes | no | rejected |

This is stricter than JSON for type widening and for `NOT NULL` to nullable, because the old deployment has to read what the new one writes.

### Step 8: Documentation

- `documentation/docs/configuration-engine/kafka.md`, "Key and Value Formats": replace the "server writes mutations as JSON" bullet. Add the Avro switch, `KAFKA_REGISTRY_URL`, supported registries, the type limits and the allowed schema changes.
- `documentation/docs/compilation-output.md`: subjects in `kafka.json`, formats and Avro schemas in the mutation database.
- `documentation/docs/compiler.md:337`: list `KAFKA_REGISTRY_URL`.
- `agent/skills/configure-sqrl/connector-templates.md:71` gives the same JSON-only advice to agents.

## Type support

| Type | Avro | Note |
|---|---|---|
| `BOOLEAN`, integer types, `FLOAT`, `DOUBLE`, `DECIMAL`, `STRING`, `DATE` | yes | |
| `TIME` up to precision 3 | yes | Flink rejects a higher precision. |
| `TIMESTAMP` up to precision 3 | yes | Also nested. |
| `TIMESTAMP_LTZ` up to precision 3 | top level only | Flink limit (problem 8). |
| Timestamps above precision 3, including the default of 6 | **compile error** | Flink limit (problem 7). Cast to precision 3. |
| `ROW`, `ARRAY`, `MAP<STRING, ..>` | yes | JSON turns `ROW` into JSONB. Avro keeps it native. |
| `MAP` or `MULTISET` with a key or element type other than a string | **compile error** | Avro limit. `MULTISET<STRING>` works. |
| `INTERVAL` types | **compile error** | Flink derives no Avro schema for them. |
| Vector | subscriptions and exports | As `ARRAY<DOUBLE>`, like in JSON. |
| JSONB | **compile error** | Cast to `STRING`. Possible follow-up: mark the field in the server's schema and parse it in the codec. |
| Column names with `$`, `-`, spaces or a leading digit | **compile error** | Avro limit, for example `EXPR$0`. Add an alias. Underscores and non-ASCII letters are fine. |

## Tests

| Level | Test | Covers |
|---|---|---|
| Unit (`flink-sql-runner`) | `AvroRegistryFormatFactoryTest` | `TIMESTAMP_LTZ`, inherited options, rejected `schema` option, evolution in both directions with `MockSchemaRegistryClient`, every row of the failure table in step 1 |
| Integration (`flink-sql-runner`) | `kafka-safe` with the `log` handler and an unreachable registry | The job fails instead of skipping records |
| Unit | `KafkaFormatConfigurerTest` | Leftover JSON options, URL default per layout, updated warning |
| Unit | `KafkaAvroSchemaTest` (new) | Physical columns only, computed columns included, key order, `NOT NULL` primary key, each rejected type |
| Unit | `AvroSerdeFlinkCompatibilityTest` (new, in `sqrl-planner`) | **Byte equality with Flink** in both directions for every supported type. This guards against drift when Flink or Avro is upgraded. |
| Unit | `MutationDatabaseTest` (new) | Format change, `json` vs. `flexible-json`, every row of the table in step 7, database file without `messageFormat` |
| Snapshot | `kafka-avro-compile` use case | Keyed, unkeyed and upsert mutation tables. Avro set in the `WITH` clause of one table next to JSON tables, and in the templates. Mixed key and value formats, subscriptions, subjects after the `-subscription` rename. |
| End to end | `sensors-mutation` and `kafka-message-keys` with an additional `package-avro.json` | Mutation to Flink to subscription on Redpanda. **The expected API results must equal those of the JSON variant.** |
| End to end | Apicurio in Testcontainers | Subject configuration and the round trip on a second registry |

## Risks

- **New runtime dependency.** Flink and the server need the registry whenever they meet a schema that is not cached, which includes every start. Measured with an unreachable registry: a mutation fails immediately with a `SerializationException`, the server's consumer fails with a `RecordDeserializationException` after about 0.5 seconds, and the Flink job fails after about 2 seconds. How an open GraphQL subscription recovers afterwards is not tested.
- **Outdated client in Flink.** Flink 2.3.0 bundles registry client 7.5.3, whose support ended ([FLINK-39674](https://issues.apache.org/jira/browse/FLINK-39674)). All tests here used 7.5.3, also on the server. A newer client on the server is preferable but not tested, and the ticket reports OAuth problems with recent Kafka clients.
- **Owning a Flink format.** It depends on `@Internal` Flink classes, so a Flink upgrade can break it. It is small and covered by tests.
- **`TIMESTAMP` without time zone.** The codec writes the UTC instant of the GraphQL `DateTime`. Whether this matches what `flexible-json` yields for an input with a non-UTC offset is not verified. Add it to the end-to-end comparison.
- **JWT claims.** A claim whose type differs from its column, such as a string claim for a `BIGINT` column, fails the mutation. JSON leaves the coercion to Flink.
- **Malformed records.** As with JSON, a record that cannot be deserialized ends the subscription stream with an error.
- **Shared registries.** Subjects follow topic names. Projects that share a registry but not a Kafka cluster need distinct topic names.

## Order of work

1. **Step 1**, released in `flink-sql-runner`. Everything else depends on it.
2. **Steps 2 and 3**, with unit tests. Compiling with `avro-registry` works.
3. **Step 6**, with the byte-equality test. Independent of the planner.
4. **Steps 4 and 5**, with the snapshot and end-to-end tests. The feature works locally.
5. **Steps 7 and 8**, and the subject step in the deployment tooling. **Do not release without step 7 and the deployment step.** Together they are what protects mutation topics.

## Upstream status

As of 2026-11-28. Flink 2.3.0 is the latest release, 2.4 has branched, and master is 2.5-SNAPSHOT.

| Topic | Status |
|---|---|
| `TIMESTAMP_LTZ` in `avro-confluent` | Not in 2.3.0, and not in the 2.4 and 2.5 snapshots. No option in the [master docs](https://nightlies.apache.org/flink/flink-docs-master/docs/connectors/table/formats/avro-confluent/) and no JIRA ticket found. A [user asked in June 2025](https://go.mail-archive.com/user@flink.apache.org/msg54212.html), and the archived page shows no reply. |
| Nested `TIMESTAMP_LTZ` in a `ROW` | [FLINK-40264](https://issues.apache.org/jira/browse/FLINK-40264), fixed for 2.4.0. `ARRAY` and `MAP` still look broken. |
| Precision above 3 written as milliseconds | Open: [FLINK-41026](https://issues.apache.org/jira/browse/FLINK-41026), [FLINK-39036](https://issues.apache.org/jira/browse/FLINK-39036), [FLINK-23589](https://issues.apache.org/jira/browse/FLINK-23589) |
| Native Apicurio format (FLIP-454) | [FLINK-35311](https://issues.apache.org/jira/browse/FLINK-35311), open, targets 2.5.0. Not needed, since Apicurio serves the Confluent-compatible API. |

When FLINK-41026 is released, timestamps of precision 4 to 6 change from milliseconds to microseconds on the wire. The compile error in step 3 means no topic holds such values. Lift it only together with codec support for microseconds.

## How the findings were verified

All tests are in [`prototype/avro-registry/`](prototype/avro-registry/README.md) and can be rerun with its `run.sh`.


- **End to end, on Apicurio 3.3.6, Redpanda 26.2.6 and Redpanda 23.1.2 (10 of 10 checks on each):** the prototype format loaded through SPI, the prototype serializers as Kafka classes, and real Flink 2.3.0 jobs on `kafka-safe` and `upsert-kafka-safe`. Covers mutations with keys, append and upsert subscriptions, `TIMESTAMP_LTZ`, auto-registration, a second schema version (column inserted, column appended, nested field added) read by the new and the old job, an old writer after the new version, and the rejection of an incompatible schema. Run with kafka-clients 4.2.2 (the version at `HEAD`). Apicurio and Redpanda 23.1.2 also with 3.9.1.
- **Vert.x:** a round trip through real `KafkaProducer` and `KafkaConsumer` from `vertx-kafka-client`, with the JSON defaults overlaid by `sinkConfig`, on `vertx-server.jar` plus the two new jars.
- **Mixed formats:** a JSON key with an Avro value, from the server to Flink and back.
- **Registry outage:** server and Flink against an unreachable registry. The separation in step 1 was tested on the deserializer with 10 failure cases against a stub registry, but not yet in a running job.
- **Subject reset:** after deleting a subject, an incompatible schema is accepted again, on Apicurio and Redpanda 23.1.2.
- **Codec:** byte-identical to Flink's output, and 50,000 concurrent round trips on 8 threads showed no mismatch.
- **Compile failures (problems 2, 4, 6 and 9):** a scratch project compiled with the local `sqrl-cli.jar` of 2026-11-16, which is older than `HEAD`. Rerun these on `HEAD` when starting. All line numbers are from `HEAD` (291caa9fc).
- **Upstream status:** JIRA, the master docs, and the bytecode of the snapshot builds of 2026-11-28. The snapshots were inspected but not run.
- **Not run:** the planner changes, the full DataSQRL server, `${...}` placeholders in the registry URL and subject, rejecting the `schema` option (the prototype ignores it), registry authentication, Confluent's own registry, and a registry client newer than 7.5.3. The line estimates are approximate.

## Appendix: tested prototype

Condensed from [`prototype/avro-registry/`](prototype/avro-registry/README.md), where the codec and the serializers are as well.

The format (step 1), condensed:

```java
public class AvroRegistryFormatFactory extends RegistryAvroFormatFactory {

  @Override
  public String factoryIdentifier() {
    return "avro-registry";
  }

  @Override
  public DecodingFormat<DeserializationSchema<RowData>> createDecodingFormat(
      DynamicTableFactory.Context context, ReadableConfig options) {
    FactoryUtil.validateFactoryOptions(this, options);
    var url = options.get(AvroConfluentFormatOptions.URL);
    var properties = buildOptionalPropertiesMap(options);
    return new ProjectableDecodingFormat<>() {
      @Override
      public DeserializationSchema<RowData> createRuntimeDecoder(
          DynamicTableSource.Context ctx, DataType physicalType, int[][] projections) {
        var producedType = Projection.of(projections).project(physicalType);
        var rowType = (RowType) producedType.getLogicalType();
        return new RegistryAwareDeserializationSchema(
            ConfluentRegistryAvroDeserializationSchema.forGeneric(
                AvroSchemaConverter.convertToSchema(rowType, false), url, properties),
            AvroToRowDataConverters.createRowConverter(rowType, false),
            ctx.createTypeInformation(producedType));
      }

      @Override
      public ChangelogMode getChangelogMode() {
        return ChangelogMode.insertOnly();
      }
    };
  }

  @Override
  public EncodingFormat<SerializationSchema<RowData>> createEncodingFormat(
      DynamicTableFactory.Context context, ReadableConfig options) {
    FactoryUtil.validateFactoryOptions(this, options);
    var url = options.get(AvroConfluentFormatOptions.URL);
    var properties = buildOptionalPropertiesMap(options);
    var subject =
        options
            .getOptional(AvroConfluentFormatOptions.SUBJECT)
            .orElseThrow(() -> new ValidationException("Option 'subject' is required to write"));
    return new EncodingFormat<>() {
      @Override
      public SerializationSchema<RowData> createRuntimeEncoder(
          DynamicTableSink.Context ctx, DataType consumedType) {
        var rowType = (RowType) consumedType.getLogicalType();
        return new AvroRowDataSerializationSchema(
            rowType,
            ConfluentRegistryAvroSerializationSchema.forGeneric(
                subject, AvroSchemaConverter.convertToSchema(rowType, false), url, properties),
            RowDataToAvroConverters.createConverter(rowType, false));
      }

      @Override
      public ChangelogMode getChangelogMode() {
        return ChangelogMode.insertOnly();
      }
    };
  }
}
```

Registry outages (step 1):

```java
final class RegistryAwareDeserializationSchema extends AvroRowDataDeserializationSchema {

  RegistryAwareDeserializationSchema(
      DeserializationSchema<GenericRecord> nestedSchema,
      AvroToRowDataConverters.AvroToRowDataConverter converter,
      TypeInformation<RowData> typeInfo) {
    super(nestedSchema, converter, typeInfo);
  }

  @Override
  public RowData deserialize(byte[] message) throws IOException {
    try {
      return super.deserialize(message);
    } catch (IOException e) {
      if (isRegistryFailure(e)) {
        // not an IOException, so that 'kafka-safe' does not treat the record as faulty
        throw new UncheckedIOException("Schema registry request failed", e);
      }
      throw e;
    }
  }

  /** A failed request says nothing about the record. Only an unknown id (404) is its fault. */
  static boolean isRegistryFailure(Throwable e) {
    for (var t = e; t != null; t = t.getCause()) {
      if (t instanceof RestClientException rest) {
        return rest.getStatus() != 404;
      }
      if (t instanceof SocketException
          || t instanceof InterruptedIOException
          || t instanceof UnknownHostException
          || t instanceof SSLException) {
        return true;
      }
    }
    return false;
  }
}
```

The logical type rule (step 7):

```java
/** Avro resolves the physical type only, so a changed scale or time unit changes the value. */
static boolean sameLogicalTypes(Schema a, Schema b) {
  var left = nonNull(a); // the non-null branch of a nullable union
  var right = nonNull(b);
  if (!Objects.equals(left.getLogicalType(), right.getLogicalType())) {
    return false;
  }
  if (left.getType() != right.getType()) {
    return true; // left to the compatibility check
  }
  return switch (left.getType()) {
    case RECORD ->
        left.getFields().stream()
            .allMatch(
                field -> {
                  var other = right.getField(field.name());
                  return other == null || sameLogicalTypes(field.schema(), other.schema());
                });
    case ARRAY -> sameLogicalTypes(left.getElementType(), right.getElementType());
    case MAP -> sameLogicalTypes(left.getValueType(), right.getValueType());
    default -> true;
  };
}
```
