# PostgreSQL Engine Configuration

Postgres needs no mandatory engine configuration: DataSQRL generates the physical DDL for tables, indexes, and views. It does support the following settings for TTL-partitioned tables.

| Key                     | Type        | Default | Description                                                     |
|-------------------------|-------------|--------:|-----------------------------------------------------------------|
| `partition-ttl-divisor` | **integer** |   `100` | Divides a table TTL to cap the number of pg_partman partitions. |
| `partition-premake`     | **integer** |     `4` | Number of future partitions that pg_partman creates in advance. |

Tables annotated with a timestamp `partition_key` and a `ttl` hint use range partitions. The TTL unit establishes the smallest interval and the derived width is snapped down to a calendar-aligned interval. For example, with the default divisor, `ttl(14 days)` creates daily partitions. Retention-window partitions are created at setup time, so replayed or late events can land in the correct dated partition.

The `index-selection` object sets the limits of the automatic index selection. The keys that you leave out keep their defaults:

| Key                     | Type        | Default | Description                                                                                      |
|-------------------------|-------------|--------:|--------------------------------------------------------------------------------------------------|
| `max-indexes`           | **integer** |     `8` | The most indexes per table that the compiler selects by query cost. Above it, each filtered column gets its own index when that gives fewer indexes. |
| `max-index-columns`     | **integer** |     `3` | The most columns per index.                                                                      |
| `max-filter-patterns`   | **integer** |    `50` | Above this many distinct filter patterns on a table, each filtered column gets its own index.    |
| `min-cost-reduction`    | **number**  |  `0.05` | How much an index must at least cut the cost of the queries it serves (`0.05` is 5%).            |
| `small-table-row-limit` | **integer** |   `100` | A table with at most this many rows (by definition or `row_count` hint) gets no automatic index. |
| `min-distinct-count`    | **integer** |    `20` | An equality column with fewer distinct values than this (by `row_count` hint) gets no place in an index. `0` turns this off. |

Change them only when a requirement names one. To fix the indexes of a slow query, read the implement-sqrl guide `guides/api-query-indexes.md`.

By default, PostgreSQL writes every table with `ON CONFLICT (...) DO UPDATE`, so that it stores the rows that Flink computes. The exception is a `DISTINCT` on a `STREAM` table whose first `ORDER BY` column is the timestamp of the stream, descending, and that no other table computed in Flink and no `EXPORT` reads: Flink writes the rows of the stream instead of deduplicating them, and PostgreSQL keeps the most recent row of each key with `ON CONFLICT (...) DO UPDATE` guarded by the timestamp column (`'sink.on-conflict.action' = 'TIMESTAMP'` on its sink in `flink-sql.sql`). The guard compares only the timestamp: of rows with the same timestamp it keeps the one written last and ignores any further `ORDER BY` column, so with `ORDER BY ts DESC, version ASC` PostgreSQL can store a different row than the `DISTINCT` selects when two rows of a key share a timestamp. Setting `sink.on-conflict.action` (`UPDATE`, `TIMESTAMP`, or `IGNORE`) in the `postgres` connector template overrides this for every table; `TIMESTAMP` also needs `sink.on-conflict.timestamp-column`. The primary key of a `STREAM` table (a hash of all columns if it has none) is expected, but not enforced, to identify each row, so a conflict is normally a replay of the same row. If rows with the same key differ, as they do for that `DISTINCT`, rows in one write batch are first reduced to one, and the conflict action then decides against the stored row: `DO UPDATE` stores the last row, `DO NOTHING` keeps the stored row, and the timestamp guard keeps the row with the latest timestamp (the last one on a tie), however the rows are split into batches.

The connector templates control how Flink writes to and the server reads from Postgres. The defaults work for most cases; read [connector templates](connector-templates.md) before changing them. For cloud instance sizing, replicas, disks, or PostgreSQL server parameters, read [cloud deployment](cloud-deployment.md).
