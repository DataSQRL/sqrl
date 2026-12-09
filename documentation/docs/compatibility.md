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

DataSQRL 0.14 uses a new [connector template](configuration#connector-templates-connectors) called `iceberg-mutation` instead of `iceberg`. This template is used to write Iceberg mutation tables (`/*+engine(iceberg) */ CREATE TABLE ...`). This includes tables that are only the target of an `EXPORT`.

Both templates use the same default settings. However, if a project sets the catalog or `warehouse` (like AWS Glue, a REST catalog, or S3) in the `iceberg` template, it must also set them in `iceberg-mutation`.

If you do not set them in `iceberg-mutation`, its mutation tables will be written to the default local Hadoop catalog in `sqrl_iceberg_data`. The system will not show an error. The compiler only warns that the two templates set a different catalog or warehouse. DataSQRL deletes the `sqrl_iceberg_data` directory on every compile, run and test, so the rows written to these mutation tables are lost.

Snowflake (`external-volume`, `catalog-name`), Trino and Spark SQL read Iceberg tables from their own engine configuration, independent of both templates. For mutation tables to be visible in these engines, their configuration must point at the same catalog as `iceberg-mutation`.

Before:

```json
{
  "connectors": {
    "iceberg": {
      "warehouse": "s3://my-bucket/iceberg",
      "catalog-impl": "org.apache.iceberg.aws.glue.GlueCatalog"
    }
  }
}
```

After:

```json
{
  "connectors": {
    "iceberg": {
      "warehouse": "s3://my-bucket/iceberg",
      "catalog-impl": "org.apache.iceberg.aws.glue.GlueCatalog"
    },
    "iceberg-mutation": {
      "warehouse": "s3://my-bucket/iceberg",
      "catalog-impl": "org.apache.iceberg.aws.glue.GlueCatalog"
    }
  }
}
```

### Upgrading from 0.12

DataSQRL 0.13 reads the Iceberg tables of an AWS Glue catalog, and of a REST catalog without authentication, through the catalog: the DuckDB engine attaches it when the server starts. 0.12 read each table with `iceberg_scan` from its directory under `warehouse`. See [Catalogs](configuration-engine/iceberg-query#catalogs) for which catalogs DuckDB attaches.

After the upgrade, a server that reads one of these catalogs with DuckDB needs:

- `DUCKDB_EXTENSIONS_DIR` pointing to the DuckDB extensions, as in the official images. Without it, 0.12 logged a warning and started.
- A connection to the catalog: the connector's `uri` for REST, `glue.<region>.amazonaws.com/iceberg` for Glue.
- For Glue, a region: the connector's `client.region`, or `AWS_REGION` or `AWS_DEFAULT_REGION` of the server.
- For Glue, `glue:GetCatalog` on the catalog and `glue:GetTable` on the catalog, the database and the tables for the server's role. A database that Lake Formation governs needs more, see [Catalogs](configuration-engine/iceberg-query#catalogs).

Without the extensions, the catalog, the Glue region or `glue:GetCatalog`, the server fails to start. For a Glue catalog the compiler now turns on `use-credential-chain`, and neither catalog needs `use-version-guessing` any more.

### Upgrading from 0.11

DataSQRL 0.12.2+ computes the generated `__pk_hash` primary key column with `hash_key` instead of `hash_columns`, which 0.11 used.
This column is the primary key of the database tables for stream tables without a primary key, where it hashes all columns, and for tables with nullable primary key columns, where it hashes the key columns.
`hash_columns` could give distinct rows the same key, so one of them was dropped, and it gave a row with an `ARRAY` or `BYTES` column a different key each time the row was processed.

Rows that a 0.11 deployment already stored keep the keys computed by `hash_columns`, so they do not conflict with rows written after the upgrade:

- **Stream tables without a primary key:** rows that are processed again after the upgrade are stored a second time, for example when the job starts without a savepoint, restores an older checkpoint, or Kafka offsets are reset. Restore the job from a savepoint taken when stopping the 0.11 job, or rebuild these tables as well.
- **Tables with nullable primary key columns:** the first update of an existing row after the upgrade stores a new row, and the old row stays. Rebuild these tables by emptying them and processing their input again from the start.

The key change itself only renames the function in the compiled Flink plan, so it does not affect whether a savepoint can be restored. To check the other changes, compile with `--check-state-upgrade-from` and the 0.11 build folder (see [Upgrading from a Savepoint](compilation-output#upgrading-from-a-savepoint)).
