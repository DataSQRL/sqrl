---
title: "Kafka Engine Configuration"
description: "Configure Apache Kafka, the log engine in DataSQRL pipelines: topic retention, watermarks, transactions, and key and value formats."
---

# Kafka Engine Configuration

Apache Kafka is a streaming data platform that serves as the log engine in DataSQRL pipelines for handling data streams and event logs.

## Configuration Options

| Key                                | Type        | Default  | Description                                                             |
|------------------------------------|-------------|----------|-------------------------------------------------------------------------|
| `retention`                        | **string** or **null** | `null`   | Topic retention time (e.g., "7d", "24h"); `null` or `"-1"` retains data indefinitely |
| `watermark`                        | **string**  | `"0 ms"` | Watermark delay for event time processing                               |
| `transaction-watermark`            | **string**  | `"0 ms"` | Watermark delay for event time processing when transactions are enabled |
| `use-source-watermark`             | **boolean** | `false`  | Use Flink's `SOURCE_WATERMARK()` for non-transactional Kafka tables     |
| `use-transaction-source-watermark` | **boolean** | `false`  | Use Flink's `SOURCE_WATERMARK()` for transactional Kafka tables         |
| `num-partitions`                   | **integer** | `1`      | Number of partitions for generated Kafka topics                         |
| `replication-factor`               | **integer** | `3`      | Replication factor for generated Kafka topics                           |

## Example Configuration

```json
{
  "engines": {
    "kafka": {
      "retention": "14d",
      "watermark": "2 sec",
      "transaction-watermark": "10 sec",
      "use-source-watermark": true,
      "use-transaction-source-watermark": true,
      "num-partitions": 4,
      "replication-factor": 3
    }
  }
}
```

## Usage Notes

- Kafka topics are automatically created based on your SQRL table definitions
- Topic configurations are generated during the compilation process
- The topics of mutation tables use `message.timestamp.type=LogAppendTime` in DataSQRL Cloud and in the local `run` and `test` commands. The broker then sets the record timestamp when it stores the record, so a `timestamp` metadata column of a mutation table holds that time, also for a row that an `EXPORT` statement writes into the table. All other topics keep the broker default, usually `CreateTime`, where the writer sets the timestamp. `run` and `test` do not change a topic that already exists. `kafka.json` does not list this setting, so set it on the mutation topics of a deployment that you run yourself
- `kafka.json` lists the topics that a [standalone included project](../configuration#standalone-includes) writes and the current project uses under `includedTopics`, with only their names, because that project owns them and decides their settings: the topics of its internal Kafka tables and of the subscriptions that its deployment exposes. Flink does not write those subscription topics, and the include's `EXPORT` and `INSERT` statements into the log, its internal Kafka tables and external tables don't run, because the included project's deployment runs them
- A Kafka table that the compiler creates for Flink copies every row of the tables it reads. A copy of a mutation table in the mutation topic reads its own output again without end. So the compiler gives the copy a topic of its own. When the `kafka` connector template gives a Kafka table that the compiler creates for Flink the topic of a mutation table, the compiler puts `<table-name>-subscription` in place of `${sqrl:table-name}` in the template's `topic` instead, so `acme-${sqrl:table-name}` gives `acme-Events-subscription`. If the template gives a mutation topic again, for example with a fixed `topic` without `${sqrl:table-name}`, the compile fails with an error. For example, a script defines the mutation table `Events` with `CREATE TABLE` and the `engine(kafka)` hint, and a `SUBSCRIBE` function reads `Events` directly. Flink then copies `Events` into a Kafka table for the subscription. With the default templates, the mutation topic is `Events` and the copy gets the topic `Events-subscription`. An `EXPORT` statement to `log.<name>` or `logger.<name>` that gets the topic of a mutation table fails with an error, for example `EXPORT Orders TO log.Events` when `Events` is a mutation table. Use a different name in the `EXPORT` statement. All other topics keep the name from the template. For an `EXPORT` statement that writes into a table that its query reads, see [Feedback Loops](#feedback-loops)
- Retention settings control how long data is stored in Kafka topics
- Ensure `replication-factor` does not exceed the number of brokers in the target Kafka cluster
- Watermarks are used for handling late-arriving events in stream processing
- A source watermark lets the Kafka connector generate the watermark from the Kafka record timestamps. A table declares it with `WATERMARK FOR <timestamp-column> AS SOURCE_WATERMARK()`. Only our `kafka-safe` and `upsert-kafka-safe` connectors support it: on the plain `kafka` or `upsert-kafka` connector the compile fails. An external table writes this `WATERMARK` line itself. For a mutation table with a `timestamp` metadata column, set `use-source-watermark` (or `use-transaction-source-watermark` for transactional tables), and DataSQRL generates this line in place of the `watermark` delay.
- Kafka serves as the messaging backbone between different engines in the pipeline

## Feedback Loops

An `EXPORT` statement without the `log.`, `logger.` or `print.` prefix writes directly into a table, for example `EXPORT Orders TO Events` when `Events` is a mutation table. The exported query can also read the table that it writes. This works for a mutation table and for an external `kafka-safe` table. Flink then reads its own output again, so make sure that the loop stops:

- Follow each kind of row through every export that reads the table. The loop stops when no path leads back to a kind that an earlier step reads. For example, `PLACED` → `CONFIRMED` → `SHIPPED` stops.
- The loop never stops when a path leads back. This includes one query that writes rows that pass its own filter again, such as `_Echo` below. It also includes two steps such as `PLACED` → `CONFIRMED` and `CONFIRMED` → `PLACED`, although each step writes a different kind than it reads. The compiler does not detect either case. The compile passes, and the topic grows without limit.
- With a `PRIMARY KEY`, make sure that each step writes a new key. A step that writes the key of the row that it reads replaces that row, and the loop can delete it. The `test` command still passes. Export a `DISTINCT` table on the new key, because Flink rejects a direct export whose upsert key differs from the primary key. For an event log where each step writes a new event for the same entity, use a table without a `PRIMARY KEY`.
- The export does not fill a `uuid` metadata column. The server fills it only for API writes, so a step that selects the id column copies the id of the row that it reads. Give the new row its own id, or leave the id column out.

```sql
/*+engine(kafka) */
CREATE TABLE OrderEvents (
    order_id STRING NOT NULL,
    status STRING NOT NULL,
    event_time TIMESTAMP_LTZ(3) NOT NULL METADATA FROM 'timestamp'
);

-- Stops: the filter selects PLACED, and the export writes CONFIRMED.
_Confirmed := SELECT order_id, 'CONFIRMED' AS status, event_time
              FROM OrderEvents WHERE status = 'PLACED';
EXPORT _Confirmed TO OrderEvents;

-- Never stops: every row that _Echo writes has an order_id, so _Echo reads it again.
_Echo := SELECT * FROM OrderEvents WHERE order_id IS NOT NULL;
EXPORT _Echo TO OrderEvents;
```

Choose the table of the loop from what the design needs:

| The design needs | Use |
|---|---|
| Only the API and the script write the table. Order by the record timestamp is enough. | A mutation table. The API writes into it directly, and the script exports into it. |
| Other jobs also write the topic, or the design orders ties by Kafka offset | An external `kafka-safe` table. API writes go into a mutation table, and an `EXPORT` statement copies them into the external table. |

A mutation table has no column for the Kafka offset. Its `METADATA FROM` columns accept only `uuid`, `timestamp` and `auth.<claim>`, so `METADATA FROM 'offset'` fails the compile. Use an external `kafka-safe` table when the design needs the offset.

The `timestamp` column of a mutation table holds the Kafka record timestamp. DataSQRL Cloud and the local `run` and `test` commands create mutation topics with `LogAppendTime`. The broker sets the timestamp when it stores the record, also for the rows that an `EXPORT` writes, so each step gets a later time than the row that it reads. A topic that existed before `run` or `test` started keeps its timestamp type. With `CreateTime`, the writer sets the timestamp, and an `EXPORT` that selects `event_time` gives the new row the time of the row that it reads.

A mutation table uses the `kafka-safe` connector, or the `upsert-kafka-safe` connector when it has a `PRIMARY KEY`. Both connectors generate source watermarks, so `use-source-watermark` works on the table of the loop. A loop runs only while records come in. To move the watermark when the table gets no records, set these options in the `WITH` clause of the mutation table, or in the `kafka-mutation` [connector template](../configuration#connector-templates-connectors) for every mutation table:

| Option | Default | Description |
|---|---|---|
| `scan.source-watermark.idle-advance-timeout` | `0` (off) | How long a partition reads nothing before the watermark moves with the wall clock. Set it above `0` to turn on idle advance. |
| `scan.source-watermark.idle-advance-safety-margin` | `10 s` | Subtracted from the wall-clock time. Covers clock skew between the Kafka brokers and the Flink TaskManagers. |

Idle advance needs a `LogAppendTime` topic.

## Key and Value Formats

The `kafka` and `kafka-mutation` [connector templates](../configuration#connector-templates-connectors) set one `format` (`flexible-json` by default) for the message key and value. To use separate formats, set `key.format` and `value.format` in the template, or in the `WITH` options of an internal table:

```json
{
  "connectors": {
    "kafka-mutation": {
      "key.format": "json",
      "value.format": "flexible-json"
    }
  }
}
```

- `key.format` and `value.format` take precedence over `format`, which the default template always contains.
- Tables with a message key (`PARTITIONED BY` or a primary key) use `key.format` for the key, otherwise `format`, otherwise `value.format`. Tables without a message key drop `key.format`.
- Options of `format`, such as `flexible-json.timestamp-format.standard`, apply only to the key or value that uses that format. Set an option for one side with a `key.` or `value.` prefix, for example `value.flexible-json.timestamp-format.standard`.
- When `key.format` and `value.format` are the same, the compiler notes that `format` is enough.
- The server writes mutations as JSON, so the compiler warns when a mutation table uses a format other than `json` or `flexible-json`.

<!--EXTENDED-->

### Internal Environment Variables

When running pipelines with the DataSQRL `run` command, the following environment variables are used
in the configuration:

* `KAFKA_BOOTSTRAP_SERVERS`
* `KAFKA_GROUP_ID`
