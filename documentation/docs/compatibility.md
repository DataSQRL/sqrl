---
title: "Version Compatibility"
description: "Which versions of Flink, PostgreSQL, pgvector, Iceberg, and Kafka each DataSQRL release supports and has been tested with."
---

# Version Compatibility

DataSQRL builds on top of Flink and the Flink connector ecosystem.

| DataSQRL | Flink SQL | Flink Runtime                | Postgres             | pgvector | Iceberg                    | Kafka                  |  
|----------|-----------|------------------------------|----------------------|----------|----------------------------|------------------------|
| 0.6.x    | 1.19.x    | 1.19+ <br /> 1.19.1+2 tested | 13+ <br /> 14 tested | 0.8.0    | 1.9+ <br /> 1.9.0 tested   | 3+ <br /> 3.4.0 tested |
| 0.7.x    | 1.19.x    | 1.19+ <br /> 1.19.2+3 tested | 15+ <br /> 17 tested | 0.8.0    | 1.9+ <br /> 1.9.0 tested   | 3+ <br /> 3.4.0 tested |
| 0.8.x    | 1.19.x    | 1.19+ <br /> 1.19.3 tested   | 15+ <br /> 17 tested | 0.8.0    | 1.9+ <br /> 1.9.2 tested   | 3+ <br /> 3.4.0 tested |
| 0.9.x    | 2.2.x     | 2.2+ <br /> 2.2.0 tested     | 17+ <br /> 17 tested | 0.8.0    | 1.10+ <br /> 1.10.0 tested | 3+ <br /> 3.9.1 tested |
| 0.10.x   | 2.2.x     | 2.2+ <br /> 2.2.1 tested     | 17+ <br /> 18 tested | 0.8.0    | 1.10+ <br /> 1.11.0 tested | 3+ <br /> 4.2.0 tested |
| 0.11.x   | 2.3.x     | 2.3+ <br /> 2.3.0 tested     | 17+ <br /> 18 tested | 0.8.0    | 1.11+ <br /> 1.11.0 tested | 3+ <br /> 4.2.0 tested |
| 0.12.x   | 2.3.x     | 2.3+ <br /> 2.3.0 tested     | 17+ <br /> 18 tested | 0.8.0    | 1.12+ <br /> 1.12.0 tested | 3+ <br /> 4.2.0 tested |
| 0.13.x   | 2.3.x     | 2.3+ <br /> 2.3.1 tested     | 18+ <br /> 18 tested | 0.8.0    | 1.12+ <br /> 1.12.0 tested | 4+ <br /> 4.2.0 tested |

## Upgrade Notes

### Upgrading from 0.13

`/*+ maintenance(regular) */` now compacts Iceberg tables and expires their snapshots older than one day. In 0.13 it did nothing. After the upgrade, the job deletes the older snapshots of such a table and the files only they reference, so time travel reaches back one day. See [Table Maintenance](configuration-engine/iceberg#table-maintenance).

A table that 0.13 or earlier created with the hint keeps `write.metadata.previous-versions-max` at 10, because Iceberg sets it only when it creates the table. On a Hadoop catalog with a checkpoint interval under about 12 seconds, its maintenance then fails with `Metadata file for version N is missing`. Raise the property on the table, for example with Flink SQL `ALTER TABLE ... SET ('write.metadata.previous-versions-max' = '100')` in an Iceberg catalog.

### Upgrading from 0.12

DataSQRL 0.13 reads the Iceberg tables of an AWS Glue catalog, and of a REST catalog without authentication, through the catalog: the DuckDB engine attaches it when the server starts. 0.12 read each table with `iceberg_scan` from its directory under `warehouse`. See [Catalogs](configuration-engine/iceberg-query#catalogs) for which catalogs DuckDB attaches.

After the upgrade, a server that reads one of these catalogs with DuckDB needs:

- `DUCKDB_EXTENSIONS_DIR` pointing to the DuckDB extensions, as in the official images. Without it, 0.12 logged a warning and started.
- A connection to the catalog: the connector's `uri` for REST, `glue.<region>.amazonaws.com/iceberg` for Glue.
- For Glue, a region: the connector's `client.region`, or `AWS_REGION` or `AWS_DEFAULT_REGION` of the server.
- For Glue, `glue:GetCatalog` on the catalog and `glue:GetTable` on the catalog, the database and the tables for the server's role. A database that Lake Formation governs needs more, see [Catalogs](configuration-engine/iceberg-query#catalogs).

Without the extensions, the catalog, the Glue region or `glue:GetCatalog`, the server fails to start. For a Glue catalog the compiler now turns on `use-credential-chain`, and neither catalog needs `use-version-guessing` any more.

0.13 adds `pool-size` to the DuckDB engine (default 1) and opens one DuckDB database per server. 0.12 opened one per API version, each running one query at a time with its own `memory-limit`. After the upgrade a server with several API versions runs one DuckDB query at a time, and `memory-limit` caps all versions together. Set `pool-size` to the number of API versions to run as many queries at once as before, unless the server uses `use-credential-chain`, which the compiler turns on for a Glue catalog: see the `pool-size` note in [Usage Notes](configuration-engine/iceberg-query#usage-notes).

An Iceberg mutation table (`/*+engine(iceberg) */ CREATE TABLE ...`) now gets the options of an `iceberg-mutation` [connector template](configuration#connector-templates-connectors) on top of `iceberg`, if the project sets one. 0.12 ignored that template. If your `package.json` sets it, check that its `catalog-table` still names the existing tables, or the deployment writes into new, empty ones.

### Upgrading from 0.11

DataSQRL 0.12.2+ computes the generated `__pk_hash` primary key column with `hash_key` instead of `hash_columns`, which 0.11 used.
This column is the primary key of the database tables for stream tables without a primary key, where it hashes all columns, and for tables with nullable primary key columns, where it hashes the key columns.
`hash_columns` could give distinct rows the same key, so one of them was dropped, and it gave a row with an `ARRAY` or `BYTES` column a different key each time the row was processed.

Rows that a 0.11 deployment already stored keep the keys computed by `hash_columns`, so they do not conflict with rows written after the upgrade:

- **Stream tables without a primary key:** rows that are processed again after the upgrade are stored a second time, for example when the job starts without a savepoint, restores an older checkpoint, or Kafka offsets are reset. Restore the job from a savepoint taken when stopping the 0.11 job, or rebuild these tables as well.
- **Tables with nullable primary key columns:** the first update of an existing row after the upgrade stores a new row, and the old row stays. Rebuild these tables by emptying them and processing their input again from the start.

The key change itself only renames the function in the compiled Flink plan, so it does not affect whether a savepoint can be restored. To check the other changes, compile with `--check-state-upgrade-from` and the 0.11 build folder (see [Upgrading from a Savepoint](compilation-output#upgrading-from-a-savepoint)).
