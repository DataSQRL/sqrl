# Kafka Engine Configuration

| Key                                | Type            | Default  | Description                                                                   |
|------------------------------------|-----------------|----------|-------------------------------------------------------------------------------|
| `retention`                        | **string/null** | `null`   | Topic retention time (e.g., `"7d"`, `"24h"`) or indefinite when `null`        |
| `watermark`                        | **string**      | `"0 ms"` | Watermark delay for non-transactional Kafka tables                            |
| `transaction-watermark`            | **string**      | `"0 ms"` | Watermark delay for transactional Kafka tables                                |
| `use-source-watermark`             | **boolean**     | `false`  | Use Flink `SOURCE_WATERMARK()` for non-transactional Kafka tables             |
| `use-transaction-source-watermark` | **boolean**     | `false`  | Use Flink `SOURCE_WATERMARK()` for transactional Kafka tables                 |
| `num-partitions`                   | **integer**     | `1`      | Partition count for generated Kafka topics                                    |
| `replication-factor`               | **integer**     | `3`      | Replication factor for generated Kafka topics; cannot exceed the broker count |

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

The topics of mutation tables use `message.timestamp.type=LogAppendTime` in DataSQRL Cloud and in the local `run` and `test` commands. The broker then sets the record timestamp when it stores the record, so a `timestamp` metadata column of a mutation table holds that time, also for a row that an `EXPORT` statement writes into the table. All other topics keep the broker default, usually `CreateTime`, where the writer sets the timestamp. `run` and `test` do not change a topic that already exists. `kafka.json` does not list this setting, so set it on the mutation topics of a deployment that you run yourself.

Most Kafka producer and consumer settings belong in the Kafka connector templates. The package schema does **not** accept an `engines.kafka.config` object. If client settings need adjustment, use the official Kafka [consumer](https://kafka.apache.org/42/configuration/consumer-configs/) or [producer](https://kafka.apache.org/42/configuration/producer-configs/) documentation, then update the appropriate [connector template](connector-templates.md). Separate formats for the message key and value are configured there as well (see [Kafka key and value formats](connector-templates.md#kafka-key-and-value-formats)).

Set `use-source-watermark` (or `use-transaction-source-watermark` for transactional tables) to make DataSQRL generate `WATERMARK FOR <timestamp-column> AS SOURCE_WATERMARK()` for mutation tables with a `timestamp` metadata column, in place of the watermark delay. These settings require the `kafka-safe` or `upsert-kafka-safe` connector. Put the options of the source watermark, such as `scan.source-watermark.idle-advance-timeout`, in the `WITH` clause of the mutation table, or in the `kafka-mutation` [connector template](connector-templates.md) for every mutation table. For an external `kafka-safe` table, write `SOURCE_WATERMARK()` in its `WATERMARK` line yourself. See the `/manage-connector` skill, `connectors/kafka-safe.md`, Source watermarks. Idle advance needs a `LogAppendTime` topic. DataSQRL Cloud and the local `run` and `test` commands create mutation topics with `LogAppendTime`.

A Kafka table that the compiler creates for Flink copies every row of the tables it reads. A copy of a mutation table in the mutation topic reads its own output again without end. So the compiler gives the copy a topic of its own. When the `kafka` [connector template](connector-templates.md) gives a Kafka table that the compiler creates for Flink the topic of a mutation table, the compiler puts `<table-name>-subscription` in place of `${sqrl:table-name}` in the template's `topic` instead, so `acme-${sqrl:table-name}` gives `acme-Events-subscription`. This happens, for example, when a `SUBSCRIBE` function reads a mutation table (a `CREATE TABLE` with the `engine(kafka)` hint) directly: with the default templates, the mutation `Events` keeps the topic `Events`, and the subscription reads the topic `Events-subscription`. If the template gives a mutation topic again, for example with a fixed `topic` without `${sqrl:table-name}`, the compile fails with an error. An `EXPORT` statement to `log.<name>` or `logger.<name>` that gets the topic of a mutation table also fails with an error, for example `EXPORT Orders TO log.Events` when `Events` is a mutation table: use a different name in the `EXPORT` statement. All other topics keep the name from the template.

## Feedback loops: export into a table that the script reads

An `EXPORT` statement without the `log.` or `logger.` prefix writes directly into a table, for example `EXPORT Orders TO Events` when `Events` is a mutation table. The exported query can also read the table that it writes. This works for a mutation table and for an external `kafka-safe` table. Flink then reads its own output again, so make sure that the loop stops:

* The loop stops when each step writes a different kind of row than it reads, or writes only rows that do not exist yet.
* The loop never stops when the query writes rows that pass its own filter again. The compiler does not detect this case. The compile passes, and the topic grows without limit.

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
| Other jobs also write the topic, or the design orders ties by Kafka offset, needs the broker's append time (`LogAppendTime`), or needs the idle advance of the `kafka-safe` source watermark | An external `kafka-safe` table (`/manage-connector` skill). API writes go into a mutation table, and an `EXPORT` statement copies them into the external table. |

A mutation table cannot read the Kafka offset: its metadata columns accept only `uuid`, `timestamp` and `auth.<claim>`. The Kafka engine sets only `cleanup.policy` and `retention.ms` on the topics that it creates, so a mutation topic keeps the broker's default timestamp type, normally `CreateTime`. Its `timestamp` column then holds the time that each writer sets, not the time that the broker appends the record. Record this choice and its reason where the project records its design decisions.
