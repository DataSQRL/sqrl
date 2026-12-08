# Kafka Safe Connectors

Extends the [kafka](kafka.md) and [upsert-kafka](upsert-kafka.md) connectors (add `-safe` to the respective connector name) with Dead-letter-queue support for messages that do not deserialize (i.e. poison pill messages), and with [source watermarks](#source-watermarks) that can keep moving on idle partitions.

Supports all configuration options of the base kafka connector and these additional ones:

| Options                         | Default | Type    | Description                                                                                                                                         |
|---------------------------------|---------|---------|-----------------------------------------------------------------------------------------------------------------------------------------------------|
| scan.deser-failure.handler      | none    | String  | Use `log` to output failed messages to the logger, `kafka` to output failed messages to a kafka topic, or `none` to fail the job.                   |
| scan.deser-failure.topic        | -       | String  | The topic for the dead-letter-queue that failed messages are written to. Required when the handler is configured to `kafka`.                        |
| scan.key-fields.read-from-value | true    | Boolean | `kafka-safe` only. Read the key fields from the value when it contains every key field; `false` decodes the key and drops records without a key. |

## Key Notes

The dead-letter-queue producer will use the same Kafka configuration that is provided for the Flink SQL table that reads the data.

With `key.fields`, the plain `kafka` connector silently drops records that have no key when the key format, such as `json`, produces no key row for them. When the value contains every key field (`'value.fields-include' = 'ALL'`), `kafka-safe` reads the key fields from the value instead and keeps such records, unless `scan.key-fields.read-from-value` is `false`.

## Source watermarks

`kafka-safe` and `upsert-kafka-safe` can generate the watermark themselves from the Kafka record timestamps. Declare it with `SOURCE_WATERMARK()` on the `timestamp` metadata column:

```sql
CREATE TABLE WorkflowEvents (
  log_time TIMESTAMP_LTZ(3) NOT NULL METADATA FROM 'timestamp',
  WATERMARK FOR log_time AS SOURCE_WATERMARK()
) WITH (
    'connector' = 'kafka-safe',
    'topic' = 'wf.workflow_events',
    'properties.bootstrap.servers' = '${WORKFLOW_KAFKA_BROKERS}',
    'properties.group.id' = '${DEPLOYMENT_ID}',
    'value.format' = 'flexible-json',
    'scan.source-watermark.idle-advance-timeout' = '30 s',
    'scan.source-watermark.max-out-of-orderness' = '1 s',
    'scan.source-watermark.min-records' = '1'
) LIKE _WorkflowEvents_schema;
```

Use a source watermark when event-time windows, timers or temporal joins must fire while partitions get no records. Examples are timeouts and schedules on a topic that is quiet at night. A formula watermark such as `log_time - INTERVAL '1' SECOND` moves only when records arrive. `table.exec.source.idle-timeout` only leaves quiet partitions out of a formula watermark. When every partition is quiet, neither of them moves the watermark.

**Idleness on a source watermark.** A table that declares `WATERMARK FOR <timestamp-column> AS SOURCE_WATERMARK()` ignores `table.exec.source.idle-timeout`. Flink passes that option only to a formula watermark. Without idle advance, set `'scan.watermark.idle-timeout'` in the table's `WITH` clause, for example `'1 s'`. Otherwise one partition with no records holds back every window and timer of the job. The connector ignores `scan.watermark.idle-timeout` while idle advance is on.

**How the source watermark moves:**

- **From records.** The connector keeps the greatest record timestamp of each partition and subtracts an adaptive delay. The delay is a quantile of the recent lateness of the records, between the minimum and the maximum delay. This starts after the partition reads `scan.source-watermark.min-records` records or, with idle advance, as soon as the brokers confirm that the topic uses `LogAppendTime`.
- **On idle partitions (idle advance).** Set `scan.source-watermark.idle-advance-timeout` above `0` to turn it on. A partition that reads nothing for that long, and that is read to the end of its log, then moves its watermark to the wall-clock time of the latest log-end check. The connector subtracts the delay and `scan.source-watermark.idle-advance-safety-margin`. Idle advance does not wait for `min-records`. On a `LogAppendTime` topic, a partition that has produced no row since the job started or was restored is marked idle instead, once it is read to the end of its log, so it does not hold back the others. After a restart in a quiet period, every partition is in that state: the watermark waits for the next record, and timers that came due meanwhile fire with it. An idle watermark trails the wall clock by the delay, the safety margin and up to `idle-advance-broker-check-ttl`, so it can trail by more than `max-out-of-orderness`.

| Option | Default | Description |
|---|---|---|
| `scan.source-watermark.idle-advance-timeout` | `0` (off) | How long a partition reads nothing before idle advance moves its watermark. Set it to turn on idle advance. |
| `scan.source-watermark.idle-advance-safety-margin` | `10 s` | Subtracted from the wall-clock time. Covers clock skew between the brokers and the TaskManagers. |
| `scan.source-watermark.idle-advance-broker-check-ttl` | `10 s` | How long the log-end check is cached. An idle watermark trails the wall clock by up to this long. Keep it close to the idle-advance timeout. |
| `scan.source-watermark.idle-advance-broker-check-timeout` | `1 s` | Timeout of each broker check. |
| `scan.source-watermark.min-records` | `250` | Records a partition must read before its watermark moves from records. Ignored with idle advance once the brokers confirm `LogAppendTime`. |
| `scan.source-watermark.max-out-of-orderness` | `3 d` | The largest delay. Set it to the out-of-order bound of the requirements, for example `1 s`. To keep every record within that bound, set `min-out-of-orderness` to the same value. |
| `scan.source-watermark.min-out-of-orderness` | `50 ms` | The smallest delay. |
| `scan.source-watermark.out-of-orderness-quantile` | `0.95` | The share of recent records, in-order ones included, whose lateness the delay covers. With `0.95` and fewer than 5% late records, the delay drops to `min-out-of-orderness`, and a record later than that falls behind the watermark. |

**Conditions for idle advance.** Each condition has its own outcome when it does not hold:

- **Use the `topic` option.** With `topic-pattern`, the compile passes, but the job fails when it starts: `Watermark idle advance only supports the 'topic' configuration`.
- **Give the connector permission** to describe the topic configuration, its offsets and, on a fresh start from committed offsets, the consumer group. Without these permissions, the job fails with `insufficient Kafka permissions`.
- **Use a topic with `message.timestamp.type=LogAppendTime`, and let the connector reach the brokers.** Otherwise idle advance pauses: no partition moves with the wall clock, and a partition with no record is not marked idle. One empty partition then holds back the watermark of the whole source, and no window fires. The connector writes no log message above debug level about it. With `CreateTime`, a writer can also send a record with an older time than the wall-clock watermark.
  - On an external topic, the team that owns the topic sets `LogAppendTime`.
  - In DataSQRL Cloud and in the local `run` and `test` commands, mutation topics use `LogAppendTime`. Subscription topics use `CreateTime` in Cloud and the broker default, usually `CreateTime`, locally.
  - `run` and `test` do not change a topic that already exists, so it keeps its timestamp type. On a deployment that you run yourself, set `LogAppendTime` on the mutation topics.
- **Leave `scan.watermark.idle-timeout` unset.** The connector ignores it while idle advance is on.

On a `CreateTime` topic, turn idle advance off and set `'scan.watermark.idle-timeout'` instead. Then a quiet partition no longer holds back the others, but the watermark stops when every partition is quiet.

**Low-traffic partitions.** Without idle advance, a partition's watermark moves from records only after it reads `scan.source-watermark.min-records` records, `250` by default. Set it to a small value, such as `1`, when partitions get few records: with one record every 20 s, the default holds the partition's watermark for about 83 minutes after every start or restore. With idle advance on a `LogAppendTime` topic, the connector skips this wait once the brokers confirm the timestamp type.

**Use `SOURCE_WATERMARK()` only with `kafka-safe` or `upsert-kafka-safe`.** `SOURCE_WATERMARK()` is a Flink marker that only a connector with source-watermark support fulfils. On the plain `kafka` or `upsert-kafka` connector, the compile fails: `Table '<name>' declares its watermark as SOURCE_WATERMARK(), but the 'kafka' connector does not generate source watermarks`. The function must also be the whole watermark expression: `SOURCE_WATERMARK() - INTERVAL '1' SECOND` fails the compile on every connector. `test` compiles the test package, so it reports neither error when a test connector replaces the Kafka table (see **Tests**): compile the production package to check. After a compile, check `build/deploy/plan/flink-compiled-plan.json`: the table's source has `"sourceWatermarkEnabled" : true` when the connector generates the watermark.

**Tests.** Test connectors read files, so they keep a formula watermark on a physical timestamp column (see **Test connectors mirror production** in [SKILL.md](../SKILL.md)). Tests therefore do not exercise idle advance. The test runner drains the job instead.
