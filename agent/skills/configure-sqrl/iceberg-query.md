# Iceberg Query Engine Configuration

Apache Iceberg stores analytic data but does not run queries. Enable at least one Iceberg query engine next to `iceberg`, so the pipeline can create the Iceberg tables and query them. Read [iceberg.md](iceberg.md) for the Iceberg engine itself.

## Two Kinds of Query Engines

| Kind | Engines | What it does | Serves API queries and tests? |
|------|---------|--------------|-------------------------------|
| **Full** | `duckdb` | Runs inside the pipeline and is connected to the DataSQRL server. The server runs the generated API queries and the test queries against the Iceberg tables through it. | Yes |
| **Shallow** | `snowflake`, `sparksql`, `redshift`, `trino` | Only generates SQL: the table definitions that register the Iceberg tables in that engine, and query SQL. Run that SQL in the selected external query engine as a separate deployment step. They are not integrated with the DataSQRL server. They cannot execute generated API queries.  | No |

Pick the engines with these rules:

* The project serves an API (`vertx` is enabled) over Iceberg tables, then enable `duckdb`. It is the only full engine, so it is the only engine the server can query.
* The project needs to query Iceberg tables through Snowflake, Spark SQL, Redshift or Trino. Enable that shallow engine. Keep `duckdb` next to it when the project also serves an API, because a shallow engine cannot answer API queries.
* If the requirements specify neither an API nor an external query engine, enable `duckdb`, so the tables can be queried in tests and local runs.
* The project needs to query the tables through several external query engines. Enable each required shallow engine. Each engine gets its own generated SQL files.
* When these query engines are used, add `iceberg` in `enabled-engines` in the configuration file.

## Engine Set Configuration per Environment

`enabled-engines` is an array, and an overlay replaces the whole array. Keep `duckdb` in the shared base, so the test, local and dev environments compile and run their test tables and test queries. When production uses Snowflake, Spark SQL, Redshift or Trino to query the tables instead of DuckDB, list the full production set in the `-prod` overlay together with the shallow engine's `engines.<engine>` block, because `engines` must not name an engine that is not enabled in that environment.

Examples: 
**`<subproject>-shared-package.json`**, the base: DuckDB runs the tests and local runs.

```json
{
  "enabled-engines": ["flink", "iceberg", "duckdb"]
}
```

**`<subproject>-prod-package.json`**, the production overlay: Snowflake might be the only query engine and there is no API, so the array drops `duckdb`.

```json
{
  "enabled-engines": ["flink", "iceberg", "snowflake"],
  "engines": {
    "snowflake": {
      "catalog-name": "my-glue-catalog",
      "external-volume": "my-external-volume",
      "url": "${SNOWFLAKE_JDBC_URL}"
    }
  }
}
```

When production keeps the API, keep `duckdb` in the production array and add the shallow engine to it: `["flink", "iceberg", "duckdb", "snowflake", "vertx"]`.

## Full Query Engines

### DuckDB (`duckdb`)

DuckDB is a vectorized query engine that reads Iceberg tables directly. It runs inside the pipeline and needs no extra infrastructure, which makes it the engine for local development, tests and API serving over a data lake.

| Key                    | Type        | Default          | Description                                                                    |
|------------------------|-------------|------------------|--------------------------------------------------------------------------------|
| `url`                  | **string**  | `"jdbc:duckdb:"` | Full JDBC URL for the database connection                                      |
| `pool-size`            | **integer** | `1`              | Number of queries the server runs on DuckDB at the same time; other queries wait. All API versions of a server share one DuckDB database and this one pool of connections, so the number counts the queries of every version together. With `use-credential-chain`, a value above 1 makes queries fail when the credentials expire, see the usage notes |
| `memory-limit`         | **string**  | -                | Sets DuckDB's `memory_limit`, for example `"8GB"`. The server has one DuckDB database, so the limit holds for the queries of all API versions together |
| `temp-directory`       | **string**  | `sqrl-duckdb` in the JVM temp directory | Directory DuckDB writes spill files to when a query needs more than `memory-limit`. Must be writable. The server image default is `/tmp/sqrl-duckdb` |
| `max-temp-directory-size` | **string** | `"4GB"`        | Disk space DuckDB may use for spill files. A query that needs more fails with an Out of Memory error |
| `use-disk-cache`       | **boolean** | `false`          | Loads the `cache_httpfs` extension (requires `DUCKDB_EXTENSIONS_DIR`, see below). New Iceberg commits to tables that are read with `iceberg_scan` then reach the server late, see the usage notes |
| `use-version-guessing` | **boolean** | `false`          | Sets `unsafe_enable_version_guessing`, so `iceberg_scan` picks the metadata file with the highest version in a table directory without a `version-hint.text`. That file can be one the catalog did not commit. Only for catalogs DuckDB cannot attach, see Catalogs below (requires `DUCKDB_EXTENSIONS_DIR`, see below) |
| `use-credential-chain` | **boolean** | `false`          | Loads the `aws` extension and creates an S3 secret from the AWS credential provider chain: environment variables, profiles, or the EKS IRSA web-identity token. DuckDB refreshes the credentials when S3 rejects them as expired and retries the request (with `pool-size` above 1, see the usage notes). The compiler turns it on for an AWS Glue catalog. Requires `DUCKDB_EXTENSIONS_DIR` |
| `s3-endpoint`          | **string**  | -                | URL of an S3-compatible store such as S3Mock, for example `"http://localhost:9090"`. The `use-credential-chain` secret then uses this endpoint with path-style URLs, and with SSL for `https` URLs. Requires `use-credential-chain` |
| `max-table-staleness`  | **string**  | -                | How long DuckDB reuses the table metadata it got from an attached Iceberg catalog, as a DuckDB interval such as `"5 seconds"`. Unset, DuckDB asks the catalog on every query. See Catalogs below |
| `scan-cte-cardinality-divisor` | **integer** | `1`  | Controls when a query that scans the same Iceberg table multiple times reads it once into a shared CTE. The scan is shared when the number of scans exceeds `max((log2(row count) - 20) / divisor, 1)`; a larger divisor shares scans more eagerly. Requires a known row count (estimated or set via the `row_count` hint). Must be a positive integer |

```json
{
  "engines": {
    "duckdb": {
      "url": "jdbc:duckdb:",
      "memory-limit": "4GB",
      "use-disk-cache": true,
      "use-version-guessing": true
    }
  }
}
```

The DataSQRL server only loads DuckDB extensions (`iceberg`, `httpfs`, `aws`, and `cache_httpfs`) and applies `use-version-guessing` and `use-credential-chain` when the `DUCKDB_EXTENSIONS_DIR` environment variable points to a directory with the preinstalled extensions. The official `datasqrl/cmd` and `datasqrl/sqrl-server` Docker images set it. When running the server elsewhere without it, the server logs a warning and silently skips these settings. A server that has to attach an Iceberg catalog fails to start instead.

#### Catalogs

How DuckDB reads an Iceberg table depends on the catalog of the `iceberg` connector:

| Catalog                     | Connector options                                                                                                                                       | Read                                                                                              |
|-----------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------|
| AWS Glue                    | `catalog-impl` is `org.apache.iceberg.aws.glue.GlueCatalog`                                                                                             | Through the attached catalog, as `<catalog-name>.<catalog-database>.<catalog-table>`              |
| REST without authentication | `catalog-type` is `rest` or `catalog-impl` is `org.apache.iceberg.rest.RESTCatalog`, with a `uri` and none of the authentication options listed below   | Through the attached catalog, as `<catalog-name>.<catalog-database>.<catalog-table>`              |
| Hadoop                      | `catalog-type` is `hadoop`, `catalog-impl` is `org.apache.iceberg.hadoop.HadoopCatalog`, or neither `catalog-type` nor `catalog-impl` is set            | `iceberg_scan('<warehouse>/<catalog-database>/<catalog-table>')`, the catalog's `version-hint.text` names the metadata file |
| Any other                   | For example `catalog-type: hive`, a JDBC or Nessie `catalog-impl`, or a REST catalog with authentication                                               | `iceberg_scan('<warehouse>/<catalog-database>/<catalog-table>')` with `use-version-guessing`. The compiler prints a warning |

For a Glue or REST catalog the server runs an `ATTACH` when it starts, under the connector's `catalog-name` (`default_catalog` unless set). DuckDB then asks the catalog for the table's current metadata file on each query, so a commit shows up on the next query and the table can be at any location. These catalogs need no `use-version-guessing`. DuckDB reads the data files with the credentials of the server, not with credentials the catalog hands out.

A REST catalog counts as authenticated when the connector sets `credential`, `token`, `oauth2-server-uri` or a `header.*` option, sets `rest.sigv4-enabled` to anything but `false`, or sets `rest.auth.type` to anything but `none`.

Glue:

- The compiler turns on `use-credential-chain`, because the `ATTACH` signs its requests with that secret. The `pool-size` note below applies
- DuckDB renews the credentials for Glue requests every 300 seconds, not when Glue rejects them. Credentials that expire before the next renewal make queries fail with a 403 until then
- The catalog is the one of the AWS account in `glue.id`, or of the server's own account when the connector does not set it. The region is `client.region`, or else `AWS_REGION` or `AWS_DEFAULT_REGION` of the server
- DuckDB calls the Glue Iceberg REST endpoint, `glue.<region>.amazonaws.com/iceberg`. It does not use the connector's `glue.endpoint`
- The server's role needs `glue:GetCatalog` on the catalog, `glue:GetTable` on the catalog, the database and the tables, and `s3:GetObject` on the table files
- A database that Lake Formation governs also needs `lakeformation:GetDataAccess` for the server's role, Lake Formation grants on the tables, the account setting `AllowFullTableExternalDataAccess`, and the table location registered with an IAM role instead of the service-linked role

Both:

- The server fails to start when the `ATTACH` fails: the catalog does not answer, the server has no region for Glue, or its role lacks `glue:GetCatalog` (`Forbidden_403` on `/iceberg/v1/config`)
- When the catalog stops answering later, the server keeps running. In a test with a catalog that answered 503, each query waited about 66 seconds before it failed, and with `pool-size` 1 the other queries waited behind it. Queries worked again once the catalog answered, without a restart
- `catalog-name` must not be `memory`, `system`, `temp` or `main`, which DuckDB keeps for its own catalogs. With a file `url` it must also differ from the file's base name, `lake` for `jdbc:duckdb:/data/lake.duckdb`, or the server fails to start
- A REST catalog can treat names as case-sensitive. DuckDB sends `catalog-database` and `catalog-table` as the connector has them
- `max-table-staleness` lets DuckDB reuse what the catalog returned for a table for that long, which saves one catalog request per table and query. A commit then shows up after up to that time

#### Usage Notes
- Ideal for local development and testing of analytical workloads
- Excellent performance on analytical queries with vectorized execution
- Can read Iceberg tables directly without additional infrastructure
- Supports both in-memory and persistent database modes
- Perfect for prototyping before deploying to cloud query engines like Snowflake
- Lightweight alternative to larger analytical databases
- With `use-disk-cache`, the server does not see new Iceberg commits to tables that it reads with `iceberg_scan` right away. Tables of an attached catalog are not affected: a commit shows up on the next query. With `use-version-guessing`, a commit shows up when the cached folder listing expires, after up to 30 minutes. A table with a `version-hint.text` on S3 stays on the snapshot the server read first for as long as the hint file is in the extension's cache directory, `/tmp/duckdb_cache_httpfs_cache`
- With `use-credential-chain`, the server fails to start if the chain finds no credentials
- `pool-size` is 1 by default because of a DuckDB bug, [duckdb-httpfs#462](https://github.com/duckdb/duckdb-httpfs/issues/462): with `use-credential-chain` and a `pool-size` above 1, queries can fail when the AWS credentials expire, which happens once per credential lifetime (an hour by default with EKS IRSA). Every query that gets the expiry error from S3 refreshes the secret, but only one refresh can win: the others fail with `Exception thrown while trying to refresh secret "sqrl_s3_credential_chain"` and `Catalog write-write conflict on alter with "sqrl_s3_credential_chain"`. In a test with four simultaneous queries, three failed at each expiry. The winning query stores the new credentials when it finishes, so requests that start after that work, and a request retried before then fails again. If you raise `pool-size` with `use-credential-chain`, retry failed requests after a delay. The API versions of a server share the pool, so at `pool-size` 1 a server with several API versions runs one DuckDB query at a time for all of them. Without `use-credential-chain`, DuckDB does not refresh credentials and a higher `pool-size` does not hit this bug. [duckdb#24804](https://github.com/duckdb/duckdb/pull/24804) proposes a fix
- Without `use-credential-chain`, DuckDB 2.0 still signs S3 requests with AWS credentials it finds in the environment, but never refreshes them
- For S3Mock (`adobe/s3mock`), set `"use-credential-chain": true` and `"s3-endpoint": "http://s3mock:9090"`, and give the server any keys in `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. S3Mock does not check them, but without keys the credential chain finds nothing and the server fails to start. `AWS_REGION` is optional



Set `memory-limit` when DuckDB runs next to Flink on the same instance and both compete for memory. Read the `.mem-headroom-Nx` size qualifiers in [cloud-deployment.md](cloud-deployment.md) for that case.

Raise `pool-size` when the API serves several requests at once and does not use `use-credential-chain`. The concurrent queries share the database's `memory-limit`.

Set `use-credential-chain` when the Iceberg warehouse is on S3 and the server gets its AWS credentials from the environment, for example through EKS IRSA. Leave `pool-size` at 1 with it. With a Glue catalog the compiler sets it, and DuckDB reads the tables through the catalog: do not add `use-version-guessing`. For local testing against S3Mock, add `s3-endpoint`.

## Shallow Query Engines

Shallow query engines generate engine-specific Iceberg table definitions and query SQL, but are not integrated with the DataSQRL server. They cannot execute generated API queries

Enable a shallow engine by adding its name to `enabled-engines`. Add an `engines.<name>` block only when the engine has required keys (Snowflake) or the generated views need catalog, database or schema prefixes (Spark SQL, Redshift, Trino).

### Snowflake (`snowflake`)

Snowflake reads the Iceberg tables through an AWS Glue catalog and a Snowflake external volume. All three keys are required.

| Key               | Type       | Default | Description                         |
|-------------------|------------|---------|-------------------------------------|
| `catalog-name`    | **string** | -       | Glue catalog name for metadata      |
| `external-volume` | **string** | -       | Snowflake external volume name      |
| `url`             | **string** | -       | Full JDBC URL including auth params |

```json
{
  "engines": {
    "snowflake": {
      "catalog-name": "my-glue-catalog",
      "external-volume": "my-external-volume",
      "url": "${SNOWFLAKE_JDBC_URL}"
    }
  }
}
```

* Put the credentials into the JDBC URL and read the whole URL from an environment variable, for example `"url": "${SNOWFLAKE_JDBC_URL}"`.

#### Usage Notes
- Requires all three configuration parameters
- Designed for large-scale analytical workloads in the cloud
- Integrates with AWS Glue for metadata management
- Uses external volumes for accessing Iceberg data
- Authentication parameters should be included in the JDBC URL
- For local development, consider using DuckDB as a substitute
- Provides enterprise features like data sharing and governance

### Spark SQL (`sparksql`)

Spark SQL generates Spark SQL table definitions and views for the Iceberg tables.

| Key             | Type       | Default   | Description                                                  |
|-----------------|------------|-----------|--------------------------------------------------------------|
| `view-catalog`  | **string** | -         | Catalog that contains generated views                        |
| `view-database` | **string** | `default` | Database that contains generated views when a catalog is set |

With both keys set, the generated view names are qualified as `catalog.database.view`. With only `view-database` set, they are qualified as `database.view` in the current catalog. With only `view-catalog` set, the views go into Spark SQL's `default` database.

```json
{
  "engines": {
    "sparksql": {
      "view-catalog": "analytics",
      "view-database": "reporting"
    }
  }
}
```

### Redshift (`redshift`)

Redshift generates Amazon Redshift table definitions and views for the Iceberg tables.

| Key             | Type       | Default  | Description                                                 |
|-----------------|------------|----------|-------------------------------------------------------------|
| `view-database` | **string** | -        | Database that contains generated views                      |
| `view-schema`   | **string** | `public` | Schema that contains generated views when a database is set |

With both keys set, the generated view names are qualified as `database.schema.view`. With only `view-schema` set, they are qualified as `schema.view` in the current database. With only `view-database` set, the views go into Redshift's `public` schema.

```json
{
  "engines": {
    "redshift": {
      "view-database": "analytics",
      "view-schema": "reporting"
    }
  }
}
```

### Trino (`trino`)

Trino generates Trino SQL definitions for Iceberg tables. Enable it by adding `"trino"` to `enabled-engines` alongside `"iceberg"`.

| Key            | Type       | Default  | Description                                                |
|----------------|------------|----------|------------------------------------------------------------|
| `view-catalog` | **string** | -        | Catalog that contains generated views                      |
| `view-schema`  | **string** | `public` | Schema that contains generated views when a catalog is set |

With both keys set, the generated view names are qualified as `catalog.schema.view`. With only `view-schema` set, they are qualified as `schema.view` in the current catalog. With only `view-catalog` set, the views go into Trino's `public` schema.

For a production deployment queried only through Trino, with no API:

```json
{
  "enabled-engines": ["flink", "iceberg", "trino"],
  "engines": {
    "trino": {
      "view-catalog": "analytics",
      "view-schema": "reporting"
    }
  }
}
```

## Generated Views in the Deployment Plan

`build/deploy/plan/iceberg.json` holds the Iceberg tables under the `""` key and one plan per query engine under the engine name, such as `"trino"` or `"sparksql"`. A view has the same `name` in every query engine plan, with engine-specific `sql`.

Each `VIEW` statement lists the tables it reads in `referencedTables`: the `name`s of `TABLE` statements under `""`, which are the physical Iceberg table names. An external Iceberg table that DuckDB reads where it is stored (see [iceberg.md](iceberg.md)) has no `TABLE` statement, because the pipeline does not create it. Its entry is `<database>.<table>`, the names the table has in its catalog, for example `shared.readings`.

- Create a view only after every table in its `referencedTables` exists. No statement creates a `<database>.<table>` entry: that table has to exist before the deployment.
- When one catalog view carries SQL for several engines, such as an AWS Glue view with Athena (Trino) and Spark SQL definitions, register `referencedTables` as the view's base tables. Glue rejects the view when the list does not match the tables in its SQL.
- Match tables by `name`, not by `logicalName`. When Flink copies a mutation table, the table and its materialization share a `logicalName`, and views read the materialization. With DuckDB as the only query engine Flink does not copy it, and views read the mutation table itself.
- `referencedTables` is absent for views defined by pass-through SQL, because the compiler does not analyze that SQL. Determine their tables from the view `sql` before registering them with a catalog that needs base tables.
