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
