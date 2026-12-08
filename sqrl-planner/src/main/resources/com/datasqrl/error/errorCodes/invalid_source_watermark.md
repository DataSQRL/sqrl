`SOURCE_WATERMARK()` declares that the connector of the table generates the watermark.
Flink hands the declaration to the connector only if the connector generates source watermarks and the function is the whole watermark expression.
Otherwise the job fails on the first record it reads from the table, because the function has no implementation.

For a Kafka table, use the `kafka-safe` or `upsert-kafka-safe` connector.
On a connector that does not generate source watermarks, compute the watermark from the time column.
For example:
```
WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
```
