# Iceberg Engine Configuration

Iceberg is used as a *table-format* engine and must be paired with at least one query engine for query access. `duckdb` is the only full query engine integrated with the DataSQRL server. `snowflake`, `sparksql`, `redshift`, and `trino` are shallow query engines: they generate engine-specific Iceberg definitions and SQL, but cannot execute generated API queries. Pair a shallow engine with DuckDB when the project also exposes an API. Read [iceberg-query.md](iceberg-query.md) to select and configure one.

Use the exact enabled-engine names: `duckdb`, `snowflake`, `sparksql` (not `spark`), `redshift`, and `trino`. `athena` is not a supported SQRL engine.

Since Iceberg is not a standalone data system but a data format, the configuration for Iceberg is managed through the shared `iceberg` connector:

```json5
{
  "connectors": {
    "iceberg": {
      "warehouse": "iceberg-data",      // path the Iceberg table data is written to
      "catalog-name": "default_catalog" // the name of the catalog
    }
  }
}
```

Mutation tables (`/*+engine(iceberg) */ CREATE TABLE ...`, also those that only an `EXPORT` writes into) use the `iceberg` connector too, with the options of an optional `iceberg-mutation` template on top. See [connector templates](connector-templates.md).

Read [connector templates](connector-templates.md) before adjusting the Iceberg connector templates.

## Table maintenance

Flink adds at least one data file per checkpoint to an Iceberg table, and for a table updated by primary key also an equality-delete and a position-delete file. Reads slow down with every commit unless the table is maintained. Add `/*+ maintenance(regular) */` to such a table: it copies the `iceberg-maintenance` connector onto it, which turns on Iceberg's compaction (`flink-maintenance.rewrite.enabled`, every 10 commits or 10 minutes) and snapshot expiry (`flink-maintenance.expire-snapshots.enabled`, snapshots older than one day). Use it for every Iceberg table with a primary key that DuckDB serves, and for append tables that are queried by key. It goes on a table definition (`MyTable := SELECT ...`) or on a `CREATE TABLE` that has the `engine(iceberg)` hint: `/*+ engine(iceberg), maintenance(regular) */`.

The two `write.metadata.*` keys of the connector are table properties: Iceberg sets them only when it creates a table, so changing them in `package.json`, or adding the hint to an existing table, does not change a table that exists already. On a Hadoop catalog, keep `write.metadata.previous-versions-max` (100 by default) above the number of checkpoints in two minutes, or maintenance fails with `Metadata file for version N is missing`.

Do not set `flink-maintenance.convert-equality-deletes.enabled` or `format-version` 3 to speed up upsert tables: that task converts one commit per run and did not keep up with a checkpoint every 5 seconds in tests, even with `flink-maintenance.rate-limit-seconds` lowered to 2.
