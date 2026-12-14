---
title: "Iceberg Engine Configuration"
description: "Configure Apache Iceberg as a table-format engine in DataSQRL pipelines, including the catalog and warehouse of the shared iceberg connector."
---

# Iceberg Engine Configuration

Apache Iceberg is an analytic database format that provides ACID transactions, schema evolution, and time travel capabilities for large analytic datasets.

## Configuration Options

Iceberg is used as a *table-format* engine and must be paired with an [Iceberg query engine](iceberg-query.md) for query access.

## Basic Configuration

Since Iceberg is not a standalone data system but a data format, the configuration for Iceberg is managed through the shared `iceberg` connector:

```json
{
  "connectors": {
    "iceberg": {
      "warehouse": "iceberg-data",      // path the Iceberg table data is written to
      "catalog-name": "default_catalog" // the name of the catalog
    }
  }
}
```

Iceberg mutation tables (`/*+engine(iceberg) */ CREATE TABLE ...`) use this connector too, with the options of an optional `iceberg-mutation` connector on top, for example another `catalog-table`. See [connector templates](../configuration#connector-templates-connectors).

## Queries on Iceberg Source Tables

With DuckDB as the query engine, a query on an Iceberg source table reads the table where it is stored. Flink does not copy the table first, so the query returns the rows that the table holds when the query runs. This applies to two kinds of source tables:

- A table that the Iceberg engine manages (`/*+engine(iceberg) */ CREATE TABLE ...`). An `EXPORT` or `INSERT` of the same script, or the deployment of another project, writes it.
- An external table with the `iceberg` connector that the server is known to reach: a table of a Hadoop catalog in the warehouse of the `iceberg` connector (`'catalog-type' = 'hadoop'` and the same `warehouse`), or a table of the catalog that the server attaches, see [Catalogs](iceberg-query#catalogs). Flink copies every other Iceberg table into the `iceberg` engine, as it does for other sources: a table of another catalog, a Hadoop catalog table in another warehouse, and one that sets `io-impl`, `s3.*` or `client.*` options that the `iceberg` connector does not set to the same value.

When Snowflake, Spark SQL, Redshift or Trino is also enabled, Flink copies every source as before, since these engines only read the tables that the pipeline materializes.

In this script Flink writes `HourlyHistory`, and DuckDB serves `History` from the same table:

```sql title="tables/history.sqrl"
/*+engine(iceberg) */
CREATE TABLE HourlyHistory (
    sensorid BIGINT NOT NULL,
    windowStart TIMESTAMP_LTZ(3) NOT NULL,
    maxTemp DOUBLE NOT NULL
);
```

```sql title="pipeline.sqrl"
IMPORT tables.history AS history;

EXPORT _Hourly TO history.HourlyHistory;

History(sensorid BIGINT NOT NULL) :=
    SELECT * FROM history.HourlyHistory WHERE sensorid = :sensorid ORDER BY windowStart;
```

Several deployments can share such a table when it has the same database and the same `catalog-table` in each of them. The database is the name that the script of the table is imported under (`history` above), or `default_database` for a table of the main script. Deployments that import the script under different names have to set a `catalog-database`, for example with the `iceberg-mutation` [connector template](../configuration#connector-templates-connectors). A table that more than one deployment appends to holds the rows of all of them. Declare a primary key to let later rows replace earlier ones.

A table that a deployment only reads has to exist before the first query, or the query fails. The Flink job creates a missing table when it starts, but only a table that it writes (`EXPORT`, `INSERT`) or reads, for a copy or for a table that Flink computes from it. Deploy the pipeline that writes the table first. `run` and `test` create a missing table when they compile the script, so a query on it returns no rows there. A deployment whose compile step does not reach the warehouse does not get the table that way, for example when an environment variable sets the `warehouse` only at runtime.

Flink still copies an Iceberg source table into a table of its own when:

- the source has a `partition_key` hint, which asks for a copy with that layout
- the query reads the source with Flink options (`/*+ OPTIONS(...) */`)
- the source has a computed or metadata column, which only exists in Flink
- another source with the same table name, from another import, is already read where it is stored: the queries name a table without its database, so only the first of the two is read that way

A table that is defined on a source (`Recent := SELECT ... FROM history.HourlyHistory WHERE ...`) is planned like any other table: by default Flink computes it and stores the result. Flink reads an Iceberg source once when the job starts, unless the source sets `'streaming' = 'true'`, so such a result does not follow later commits. Add `/*+engine(iceberg) */` to the table to compute it from the source on every query instead.

### Pipelines without a Flink Job

When the queries read all their tables where they are stored, Flink has no table to write. The compiled plan then has no `flink-*` files, and `run` and `test` start the server only. Such a project can leave `flink` out of `enabled-engines`:

```json
{
  "enabled-engines": ["vertx", "iceberg", "duckdb"]
}
```

Without `flink`, the query engine computes every table of the script, and the compile fails for a statement that only Flink can run: an `EXPORT` or `INSERT`, a source that has to be copied, or a table that needs a stream operation such as a time window. No Flink job creates the tables then, so each of them has to exist before the first query, as described above for a table that a deployment only reads.

## Table Maintenance

Flink commits to an Iceberg table on every checkpoint, so each checkpoint adds at least one data file. A table whose rows are updated by primary key also gets an equality-delete file and a position-delete file per checkpoint, and every query has to apply all of them. Without maintenance, reads get slower with each commit.

Add the `maintenance(regular)` hint to a table to let the Flink job maintain it after its commits:

```sql
/*+ maintenance(regular) */
CustomerTotals := SELECT customer_id, COUNT(*) AS orders FROM Orders GROUP BY customer_id;
```

The hint also works on a `CREATE TABLE` with the `engine(iceberg)` hint, such as the [target of an export](../sqrl-language#export-statement).

The hint adds the options of the `iceberg-maintenance` connector to the table:

| Key                                                           | Default | Description                                                                                                                                          |
|---------------------------------------------------------------|---------|------------------------------------------------------------------------------------------------------------------------------------------------------|
| `flink-maintenance.rewrite.enabled`                           | `true`  | Compacts data files and drops the delete files it applied. Iceberg runs it after 10 commits or 10 minutes, whichever comes first                     |
| `flink-maintenance.expire-snapshots.enabled`                  | `true`  | Removes old snapshots and the files only they reference. Without it, compacted files stay in the table. Iceberg runs it after 10 commits or one hour |
| `flink-maintenance.expire-snapshots.max-snapshot-age-seconds` | `86400` | Snapshots younger than this (one day) are kept, so time travel reaches back that far                                                                 |
| `write.metadata.delete-after-commit.enabled`                  | `true`  | Deletes old `metadata.json` files after a commit                                                                                                     |
| `write.metadata.previous-versions-max`                        | `100`   | Number of old `metadata.json` files to keep. See the note on Hadoop catalogs below                                                                   |

Override any of them, or add other [Iceberg maintenance options](https://iceberg.apache.org/docs/latest/flink-maintenance/) such as `flink-maintenance.rewrite.schedule.commit-count`, in the `iceberg-maintenance` connector of `package.json`.

The job reads the `flink-maintenance.*` options, so a changed value applies when the job is deployed again. The `write.metadata.*` options are table properties, which Iceberg sets only when it creates the table: a changed value, or the hint added to an existing table, does not reach a table that exists already. Change them on the table instead, for example with Flink SQL `ALTER TABLE ... SET ('write.metadata.previous-versions-max' = '100')` in an Iceberg catalog.

- The maintenance tasks are operators of the Flink job that writes the table. They use its task slots and memory. One task runs at a time per table, and a new one starts at most once a minute (`flink-maintenance.rate-limit-seconds`)
- On a Hadoop catalog a maintenance task fails with `Metadata file for version N is missing` once the `metadata.json` it read last has been deleted, and it fails on every run after that. Each task runs about every two minutes, so keep `write.metadata.previous-versions-max` above the number of checkpoints in two minutes. The default of 100 covers checkpoint intervals down to about 2 seconds
- In a test with 500 keys updated 2,000 times a second and a checkpoint every 5 seconds, a table without the hint held 633 files after 211 commits and a lookup of one row took 64 ms. With the hint the table stayed under 20 data files and the lookup under 4 ms
- Iceberg can also convert equality deletes into deletion vectors on tables with `format-version` 3 (`flink-maintenance.convert-equality-deletes.enabled`). It is not part of `maintenance(regular)`: the task converts the deletes of one commit per run, and in tests with a checkpoint every 5 seconds it fell behind, both with the default of one run a minute (3 of 33 commits converted) and with `flink-maintenance.rate-limit-seconds` set to 2 (9 of 46). Compaction removes equality deletes on its own

## Usage Notes

- Iceberg serves as a storage format, not a query engine
- Must be combined with [compatible query engine(s)](iceberg-query.md)
- Optimized for large-scale analytical workloads
