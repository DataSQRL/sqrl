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

In a project whose only Iceberg query engine is DuckDB, a query on an Iceberg source table now reads the table itself: a table of the `iceberg` engine (`/*+engine(iceberg) */ CREATE TABLE ...`), or an external `iceberg` connector table in the Glue or REST catalog that DuckDB attaches. In 0.13 Flink copied the source into a second Iceberg table when the job started, and the query read that copy. After the upgrade:

- The query returns what the source holds when the query runs. In 0.13 it returned the rows that Flink had copied: for a source without `'streaming' = 'true'`, the rows the source held when the job started.
- The plan no longer has the copy (`CREATE TABLE` and `INSERT` in `flink-sql.sql`, the table in `iceberg.json`). The table that the 0.13 deployment wrote stays in the catalog until you drop it.
- If the pipeline still has a Flink job after the upgrade, the job does not restore from its 0.13 savepoint as it is. The savepoint holds state for the sink of the copy, which the new plan no longer has, and the removed operators can move the ids of the operators that stay, which then lose their state too. Compile with `--check-state-upgrade-from` and the 0.13 build folder to see the affected operators (see [Upgrading from a Savepoint](compilation-output#upgrading-from-a-savepoint)), or start the new job without the savepoint.
- A view on an external table that is read this way lists the table in `referencedTables` of `iceberg.json` as `<database>.<table>`. The table has no statement in the plan, so tooling that looks up each entry among the table statements has to skip it.
- A plan whose queries read all their tables this way has no Flink job and no `flink-*` files. Deployment tooling that always starts the Flink job has to skip it for such a plan.
- The Flink job no longer creates a source table that is missing, unless it still writes or reads the table. In 0.13 the copy created it when the job started. A query on a table that does not exist fails, so deploy the pipeline that writes the table first.
- A source with a `partition_key` hint is still copied. To keep a copy of another source, define a table on it that Flink computes: `/*+engine(flink) */ Copy := SELECT * FROM Source;`.

See [Queries on Iceberg Source Tables](configuration-engine/iceberg#queries-on-iceberg-source-tables).

An `/*+engine(iceberg) */ CREATE TABLE` in the main script of a project with the `vertx` engine now compiles. 0.13 stopped with `Unsupported mutation implementation`, because it tried to expose the table as a GraphQL mutation.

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

DataSQRL 0.13 no longer chooses the [conflict handling](configuration-engine/postgres#conflict-handling) of a PostgreSQL table from its table type.
0.12 wrote `STREAM` tables with ignore and `STATE` tables with timestamp update.
0.13 writes every table with update, so that it stores the rows that Flink computes.
Only a `DISTINCT` table that PostgreSQL deduplicates instead of Flink keeps timestamp update: a `DISTINCT` on a `STREAM` table that is ordered by the timestamp of the stream descending, and that no other table computed in Flink and no `EXPORT` reads.
A `sink.on-conflict.action` in the `postgres` connector template still applies to every table.

The affected tables are the sinks that set `'sink.on-conflict.action'` in the `flink-sql.sql` of the 0.12 build and not in the 0.13 build.
Rows that the 0.12 deployment stored in these tables stay as they are until Flink writes their key again:

- **Tables that used timestamp update:** timestamp update skipped a row whose timestamp was older than that of the stored row, even when Flink had replaced the stored row with it. This happens, for example, for a `DISTINCT` that is not ordered by its timestamp descending, and for an outer join whose `GREATEST` timestamp goes back when the optional side stops matching. Such a table can still hold rows that Flink has replaced. Rebuild it by emptying it and processing its input again from the start.
- **Tables that used ignore:** ignore kept the first of the rows with the same primary key. These rows differ only when the key does not identify each row, for example for a Kafka source with a changelog format such as `debezium-json`. Such a table now stores the last row of each key. Rebuild it to replace the first rows that are already stored.

The tables that keep timestamp update, and every table when the connector template sets `TIMESTAMP`, set the same options in both builds, so they are not in this list.
Their sink now handles one case differently: the 0.12 sink reduced the rows of a key in one write batch to the last one before it compared timestamps, so when two rows of a key arrived in the same batch out of timestamp order, it stored the older row and dropped the newer one.
0.13 keeps the row with the latest timestamp of the batch.
A row stored that way stays until a newer row of its key arrives.
If the source of such a table can deliver the rows of a key out of timestamp order, rebuild the table the same way.

After a restore from a checkpoint, Flink writes the rows since the checkpoint again.
Timestamp update skipped the rows that are older than the stored ones, but update writes each of them, so a query can read an older version of a row until the job catches up.
For a table that used ignore, these rows are the stored rows, so only the number of writes grows.

The change only removes connector options of the sinks in the compiled Flink plan. The PostgreSQL sink keeps no state, so a savepoint restores as before, and the database schema does not change.

### Upgrading from 0.11

DataSQRL 0.12.2+ computes the generated `__pk_hash` primary key column with `hash_key` instead of `hash_columns`, which 0.11 used.
This column is the primary key of the database tables for stream tables without a primary key, where it hashes all columns, and for tables with nullable primary key columns, where it hashes the key columns.
`hash_columns` could give distinct rows the same key, so one of them was dropped, and it gave a row with an `ARRAY` or `BYTES` column a different key each time the row was processed.

Rows that a 0.11 deployment already stored keep the keys computed by `hash_columns`, so they do not conflict with rows written after the upgrade:

- **Stream tables without a primary key:** rows that are processed again after the upgrade are stored a second time, for example when the job starts without a savepoint, restores an older checkpoint, or Kafka offsets are reset. Restore the job from a savepoint taken when stopping the 0.11 job, or rebuild these tables as well.
- **Tables with nullable primary key columns:** the first update of an existing row after the upgrade stores a new row, and the old row stays. Rebuild these tables by emptying them and processing their input again from the start.

The key change itself only renames the function in the compiled Flink plan, so it does not affect whether a savepoint can be restored. To check the other changes, compile with `--check-state-upgrade-from` and the 0.11 build folder (see [Upgrading from a Savepoint](compilation-output#upgrading-from-a-savepoint)).
