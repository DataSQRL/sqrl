---
title: "Compilation Output"
description: "The files the DataSQRL compiler writes to build and build/deploy, from the data model and pipeline DAG to each engine's physical plan."
---

# Compilation Output

The compiler checks the pipeline across every system before deployment, because in an operational pipeline a mismatch between systems fails in production, not in a test query.

The [`compile`](compiler#compile-command) command writes two kinds of output. Compilation outputs in the `build` folder describe the data model and the pipeline the compiler planned. Deployment outputs in `build/deploy` are the artifacts each engine executes, in `build/deploy/plan`, and the data contracts of the pipeline's tables, in `build/deploy/contracts`. The [`run`](compiler#run-command) and [`test`](compiler#test-command) commands produce the same output before they execute the pipeline.

The output is the basis for validating a pipeline before you deploy it, whether you or a coding agent wrote the SQRL script. Each file shows the pipeline at a different level of detail, from the data model down to the physical plan of each engine. This page lists the files and what they contain at a high level. The best way to learn the details is to compile a project and inspect the files:

```bash
docker run --rm -v $PWD:/workspace datasqrl/cmd compile my-project-prod-package.json
```

:::info
The output goes to `build` and `build/deploy` by default. Use the `-b, --build` and `-t, --target` options of the [compiler](compiler) to write it elsewhere, for example to keep the output of several sub-projects apart.
:::

## Levels of Detail

The output files form a hierarchy. Start at the top to check that the pipeline does the right thing, then go down to check that it does it the right way.

| Level         | Question it answers                                                      | Files                                                                                            |
|---------------|--------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------|
| Source        | What exactly did the compiler compile?                                   | `pipeline_source.sqrl`, `package.json`                                                           |
| Data model    | Which entities, fields, and relationships does the API expose?           | `data_model_visual.html`, `inferred_schema.graphqls`                                             |
| Logical DAG   | How does data flow between tables, and which engine computes each table? | `pipeline_explain.txt`, `pipeline_explain.json`, `pipeline_visual.html`                          |
| Physical plan | How does each engine execute its part of the pipeline?                   | `flink-explained-plan.txt`, `flink-compiled-plan.json`, `postgres-schema.sql`, `vertx.json`, ... |

## Compilation Outputs

The `build` folder contains the following files that describe the compiled pipeline:

| File                              | Contents                                                                                                                                                                                                                                                                                                                                                          |
|-----------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `pipeline_explain.txt`            | A compact text description of every table in the pipeline DAG: its type (`stream` or `state`), the stage (engine) that computes it, primary key, timestamp, estimated row count, schema with data types and nullability, input tables, [tags](configuration#tags-in-the-build-output) under `Tags:`, annotations such as sort orders, and, after a `--- physical ---` line, the database table that stores it with its indexes. |
| `pipeline_explain.json`           | The complete pipeline DAG as JSON. In addition to the information in `pipeline_explain.txt`, it includes source imports with their connector configuration, API queries with their parameters, the SQL and logical plan of each node, and the documentation from the SQRL script.                                                                                 |
| `pipeline_visual.html`            | An interactive visualization of the pipeline DAG. Open it in a browser and click a node to inspect its schema, SQL, logical plan, and physical plan.                                                                                                                                                                                                              |
| `pipeline_source.sqrl`            | The complete SQRL source the compiler processed, with all imported scripts and connector definitions inlined and template variables substituted.                                                                                                                                                                                                                  |
| `pipeline_mutation_database.json` | The schemas of the tables written by API mutations, including engine, DDL, columns, and keys. Keep this file and reference it in the [`script.database`](configuration#source-files-script) configuration to have the compiler check backward compatibility of mutation schemas.                                                                                  |
| `inferred_schema.graphqls`        | The GraphQL schema the compiler generated for the API (only for projects with an API).                                                                                                                                                                                                                                                                            |
| `data_model_visual.html`          | An interactive diagram of the API data model for the latest API version, showing the types, their fields, and the relationships between them (only for projects with an API).                                                                                                                                                                                     |

The `build` folder also contains the staged project files the compiler read: the SQRL scripts, the GraphQL files, and a `package.json` with the effective configuration after merging all package files with the defaults. Check `package.json` to verify which configuration was applied. The compiler log is in the `logs` folder.

### Validating with Compilation Outputs

- **`data_model_visual.html`** and **`inferred_schema.graphqls`** show the data model at the highest level. Use them to confirm that the API exposes the expected entities with the expected fields, and that relationships connect the right entities.
- **`pipeline_explain.txt`** shows the logical plan one table at a time. Use it to confirm that each table is computed by the intended engine, that keys, timestamps, and nullability match your expectations, that the lineage through the input tables is correct, and that the database indexes fit the API queries. Its compact format makes it the preferred input for coding agents, and it is easy to diff between compilations.
- **`pipeline_visual.html`** shows the same DAG as a graph for human review. Follow the data flow from sources to API endpoints and sinks, and drill into individual nodes for the SQL and plans.
- **`pipeline_explain.json`** contains the most detail in a machine-readable format. Use it to build automated checks, such as policies that every source has a watermark, that tables with sensitive columns are not exposed, or that no table runs on an unexpected engine.
- **`pipeline_source.sqrl`** shows exactly what was compiled. Use it to verify that the right connector definitions were imported for the environment and that template variables resolved as intended.

To include SQL, logical plans, or physical plans in `pipeline_explain.txt`, enable them in the [compiler `explain` configuration](configuration#compiler-compiler).

## Deployment Outputs

The `build/deploy/plan` folder contains the deployment artifacts for each enabled engine. The files depend on the engines in your [configuration](configuration). The DataSQRL [run command](compiler#run-command) and the [Flink SQL Runner](https://github.com/DataSQRL/flink-sql-runner) deploy the pipeline from these files. See [Deployment](deployment) for how to deploy them to production.

### Flink

The plan has none of these files when Flink writes no table, see [Pipelines without a Flink Job](configuration-engine/iceberg#pipelines-without-a-flink-job).

| File                               | Contents                                                                                                                                                                                        |
|------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `flink-sql.sql`                    | The complete Flink SQL script: function registrations, `CREATE TABLE` statements for sources and sinks, views for intermediate tables, and the statement set with all `INSERT INTO` statements. |
| `flink-sql-no-functions.sql`       | The same script without the function registrations.                                                                                                                                             |
| `flink-functions.sql`              | The function registrations for system library and user-defined functions.                                                                                                                       |
| `flink-compiled-plan.json`         | The Flink compiled plan that is executed. It fixes every operator, its state, and its connector configuration.                                                                                  |
| `flink-compiled-plan-summary.json` | A condensed version of the compiled plan that lists each operator with a short description.                                                                                                     |
| `flink-explained-plan.txt`         | Flink's optimized execution plan as an operator tree for each sink: sources, watermark assigners, calculations, exchanges, joins, aggregations, ranks, and sinks.                               |
| `flink-config.yaml`                | The Flink configuration for the job, such as runtime mode, checkpointing, and state backend.                                                                                                    |
| `flink.json`                       | A manifest of the Flink job with the SQL statements and the connectors, formats, and functions it depends on.                                                                                   |

The `build/deploy/flink` folder contains the data files that sources read locally, mapped to `${DATA_PATH}`.

### Kafka

| File         | Contents                                                                                                                             |
|--------------|--------------------------------------------------------------------------------------------------------------------------------------|
| `kafka.json` | The topics the pipeline creates, with name, partitions, replication factor, and configuration, plus the topics the test runner uses. A topic that stores a table lists the table's [tags](configuration#tags-in-the-build-output) under `tags`. The topics that a standalone included project writes, i.e. of its internal Kafka tables and of the subscriptions that its deployment exposes, are listed separately under `includedTopics`, by name only, because that project creates them. |

### PostgreSQL

| File                  | Contents                                                                                                          |
|-----------------------|-------------------------------------------------------------------------------------------------------------------|
| `postgres-schema.sql` | `CREATE TABLE` statements for the tables Flink writes to, and `CREATE INDEX` statements for the selected indexes. |
| `postgres-views.sql`  | Views for tables that PostgreSQL computes at query time.                                                          |
| `postgres.json`       | All statements in execution order, including required extensions.                                                 |

### Iceberg

| File                                                    | Contents                                                                                       |
|---------------------------------------------------------|------------------------------------------------------------------------------------------------|
| `iceberg-schema.sql`, `iceberg-views.sql`               | Table and view definitions for the Iceberg tables.                                             |
| `iceberg-duckdb-schema.sql`, `iceberg-duckdb-views.sql` | Table and view definitions for the query engine that reads the Iceberg tables, such as DuckDB. |
| `iceberg.json`                                          | The plans for the Iceberg tables and their query engines.                                      |

`iceberg.json` contains the plan for the Iceberg tables under the empty key `""` and one plan per query engine under the engine name, such as `duckdb` or `trino`. Each plan in `iceberg.json` and `postgres.json` lists its statements with `name`, `type`, `sql`, and `fields`:

- **Table statements** have `logicalName`, the SQRL table name, and `role`, which is `MUTATION` for tables written by API mutations or `MATERIALIZATION` for tables the pipeline computes. A mutation table and its materialization can share a `logicalName`, but their `name` is unique.
- **View statements** have `referencedTables`, the names of the table statements the view reads, sorted and without duplicates. Each entry is the `name` of a table statement in the same file, which is the physical table name. The exception is an external Iceberg table that DuckDB reads where it is stored (see [Queries on Iceberg Source Tables](configuration-engine/iceberg#queries-on-iceberg-source-tables)): the pipeline does not create it, so it has no table statement, and the entry is `<database>.<table>` with the names the table has in its catalog, for example `shared.readings`. Deployment tools use the list to create a view after its tables, or to register the view's tables with a catalog, such as AWS Glue. The list is empty for a view that reads no tables, and the field is absent for views defined by pass-through SQL, because the compiler does not analyze that SQL.
- **Table and view statements** of a tagged table have `tags`, the table's [tags](configuration#tags-in-the-build-output) mapped from tag name to value, with `"true"` for a boolean tag.

### Vert.x Server

| File                           | Contents                                                                                                                                                           |
|--------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `vertx.json`                   | The server model for each API version: the GraphQL schema and, for every query, mutation, and subscription, the parameterized database query or topic it executes. |
| `vertx-config.json`            | The server configuration: ports, database connection, CORS, and protocol settings.                                                                                 |
| `vertx-<version>-openapi.json` | The OpenAPI specification of the REST API for the API version.                                                                                                     |
| `vertx-<version>-mcp-app-<name>.html` | The HTML file of an [MCP app](interface#mcp-apps) of the API version. `vertx.json` names the file of each app, and the server reads it at startup. |

### Tests

| File        | Contents                                                                                                                   |
|-------------|----------------------------------------------------------------------------------------------------------------------------|
| `test.json` | The test plan: database views for tables annotated with `/*+ test */`, and the test queries, mutations, and subscriptions. |

### Data Contracts

The `build/deploy/contracts` folder contains the [data contracts](interface#data-contracts) of the pipeline in ODCS v3 format. They are not needed to run the pipeline: they describe its tables for data catalogs and for the systems that read or write them.

| File                | Contents                                                                                                                                                  |
|---------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------|
| `sources.odcs.yaml` | One schema object for each `CREATE TABLE` that the deployed pipeline reads, including mutation tables.                                                    |
| `sinks.odcs.yaml`   | One schema object for each table that the pipeline writes with `EXPORT` or `INSERT INTO`, including the topics of `EXPORT … TO log.<name>`.              |
| `<main>.odcs.yaml`  | One schema object for each visible table or view that lands in a table-format engine such as Iceberg. The file has the name of the main script.           |

A schema object lists the physical columns of the table with their `logicalType`, `physicalType`, and `required`, the keys, the documentation, and the [tags](configuration#tags-in-the-build-output). A table that has a contract in the project has the schema object of that contract, with all its fields. A public table that the pipeline writes is listed with the columns as the engine stores them. A file without tables is not written. The files are only written by a successful compilation.

### Validating with Deployment Outputs

The deployment outputs show the physical plan, the most detailed level. Use them to validate how the pipeline executes and whether it will hold up in production:

- **`flink-explained-plan.txt`** shows how Flink executes each table. Check that deduplications use the expected rank strategy, that joins are temporal or interval joins where expected rather than regular joins with unbounded state, and that watermarks are assigned with the intended delay.
- **`flink-compiled-plan.json`** is the exact plan that runs. Compile with `--check-state-upgrade-from` to find changes that are incompatible with the state of a running version (see [Upgrading from a Savepoint](#upgrading-from-a-savepoint)).
- **`postgres-schema.sql`** and **`postgres-views.sql`** show which tables are materialized, which are computed at query time, and which indexes the compiler selected. Check that the API queries in `vertx.json` are served by an index. The compiler warns about a filter that no index can serve because it wraps its column in an expression (see [Automatic index selection](sqrl-language#automatic-index-selection)).
- **`vertx.json`** and the OpenAPI specification show exactly which SQL each API endpoint executes. Use them to review the cost of queries and to verify that filters and access restrictions are applied.
- **`flink-config.yaml`**, **`kafka.json`**, and **`vertx-config.json`** show the operational settings. Validate them against your deployment requirements, such as checkpoint intervals, topic retention, and partitioning.

Together, these files let you build an ensemble of reviews: humans inspect the visualizations, coding agents read the text plans, and automated checks enforce compliance, governance, and reliability requirements on the JSON outputs.

### Upgrading from a Savepoint

A running pipeline is upgraded by restoring its Flink job from a savepoint taken with the previous `flink-compiled-plan.json`. Flink maps the saved state to the operators of the new plan and, by default, refuses to start when the savepoint holds state for an operator that the new plan no longer has.

Before an upgrade, check that the new plan can restore the state of the running version. Give the build folder of the running version to `--check-state-upgrade-from` when you compile the new version:

```bash
docker run --rm -v $PWD:/workspace datasqrl/cmd compile my-project-prod-package.json -b my-project --check-state-upgrade-from build/my-project-deployed
```

- **The old build:** use the build folder of the running version. A new compile of an older script can give a different plan than the plan that runs. You can also compile the package files of the running version into a separate build folder, for example with `-b my-project-deployed`. Do this only when the running version has the same script and DataSQRL version as the project.
- **The rule:** each operator of the old plan needs an operator in the new plan with the same `id`, `type` and state fields. The state fields are `state`, `stateMetadata`, `joinSpec`, `inputProperties` and `inputChangelogMode`. An operator also needs the same column types in its `outputType`, in the same order, because an operator with state stores rows of that type. An async function, for example of `stdlib.openai_async`, is the exception: Flink stores the input rows that wait for an answer, so the check compares the column types of the input rows. A new return type of the function is not a break, and a new input column is a break. This column check, and the function check below, apply to every operator except a source or a sink without a `state` field, and the kinds that keep no state, such as `calc`, `exchange`, `union`, a local aggregate, and the window table function of a `TUMBLE`, `HOP` or `CUMULATE` window without an aggregate. A new column, a removed column, a changed type and a changed `NOT NULL` are breaks. A renamed column is not a break. An aggregate also needs the same aggregate functions in the same order. For example, `SUM` changed to `MAX` is a break, because the stored value of the old function does not fit the new function. The check treats `SUM` and `SUM0` as the same function. An operator that only the new plan has is accepted. When both builds set `pipeline.max-parallelism`, the values must be the same. Both builds must also give the operators the same uids, see the operator uids below. The check ignores the TTL of each `state` entry, so a change of `table.exec.state.ttl` gives a notice and not a break.
- **The result:** the compile fails with one line for each break, and the line names the operator and the field, for example `operator id=7 changed: field 'state' differs: <old value> -> <new value> (<operator description>)`. When the check reports a break, the compile still writes the new build to the target folder, so that you can look up the operator ids in its `flink-compiled-plan.json`. Do not deploy that build. Check the exit code of the compile. When only one build sets `pipeline.max-parallelism`, the compile gives a warning. When the check passes, the compile gives the notice "The new Flink plan passes the state upgrade check against the old build".
- **The operator ids:** the ids follow the plan order. A new or removed operator moves the ids of each operator after it, so one change can give many lines. Start at the first id with a break, because the cause is usually there. A moved operator with state loses its state, because Flink gives the old state to the operator at the old id. Its lines get the mark `[unclaimed state]`.
- **The operator uids:** Flink finds the old state of an operator by its uid. By default, the uid is the id and the kind of the operator, for example `4_group-aggregate`. Two Flink options change the uids. The check reads both options from `flink-config.yaml` of each build:
  - `table.exec.uid.format` sets the pattern of each uid. The default is `<id>_<transformation>`. With the pattern `<transformation>_<id>`, the same operator gets the uid `group-aggregate_4`. A changed pattern gives each operator another uid, so no operator claims the old state. The compile fails with the line `table.exec.uid.format differs: <id>_<transformation> -> <transformation>_<id>, so Flink gives each operator another uid [unclaimed state]`.
  - `table.exec.uid.generation` sets if Flink gives the uids from the pattern. For a compiled plan, the default `PLAN_ONLY` and the value `ALWAYS` give the same uids, so a change between them is not a break. `DISABLED` gives no uids from the pattern, and Flink makes the uids from the shape of the job graph. `DISABLED` in only one build is a break. When both builds use `DISABLED`, the compile gives a warning, because the check cannot see these uids.
  - To fix a break, give both options the values of the running version in `engines.flink.config` of the package file. The check cannot see a value that the configuration of the Flink cluster sets.
- **What a pass means:** a pass means that Flink can restore the state of the old build. It does not mean that the results are the same as the results of a fresh run:
  - A new table at the end of the plan starts with empty state. It reads a shared source from the restored position, so it sees only the records after the upgrade. To include the older records, start the new job without the savepoint, when the source still has them.
  - A new table whose operators come before the old operators can take the ids of old operators of the same kind. Flink then gives the old state to the new table, and the check passes. This occurs for a source of the same connector, a deduplicate with the same column types, and an aggregate with the same key type and the same aggregate functions. For example, a new Kafka table at the id of an old source reads the old topic from the old position. To find this, compare the table name of each source with the same id in the two `flink-compiled-plan.json` files.
  - A changed key with the same type, for example a deduplicate on `customer` in place of `id`, restores without an error. The old state then belongs to the wrong keys.
  - A changed input column of the same type in an aggregate, for example `SUM(other)` in place of `SUM(val)`, restores without an error. The new sum then continues from the old sum.
- **The folders:** each compile empties its build folder and its target folder. Give each compile its own `-b` folder. The check fails before the compile when the old plan folder is inside one of these folders.

Run the check again after each change to the script or to the package files.

Flink matches the state of an operator by its id and its kind. The check marks a line with `[unclaimed state]` when no operator of the new plan claims the old state of that line: a removed operator with state, an operator with state whose kind changes at the same id, or a removed `state` entry. A source or a sink counts as an operator with state, because it can hold state that the plan does not show. To accept the marked lines, restore once with `execution.state-recovery.ignore-unclaimed-state: true` in the Flink configuration (`job.allowNonRestoredState: true` with the Flink Kubernetes Operator). Flink then drops that state, so check what that state held before upgrading. The check marks a line with `[incompatible state]` when the operator of the new plan claims the old state but cannot read it, for example after a new column on a joined table. The option does not help for these lines: change the script back, or start the new job without the savepoint. A line without a mark belongs to an operator without state, for example a `calc` or an `exchange`. Such a line can still change the state of the next operator. Example: a changed key on an `exchange` sends each row to the state of another key. When the old and the new key have the same type, Flink restores without an error, but the results are wrong. Remove the option after the restore, so it cannot hide an unexpected state mismatch in a later upgrade.

For example, plans compiled by earlier DataSQRL versions write `STREAM` tables to databases through `WatermarkTimestampAssigner` and `SinkMaterializer` operators, which current plans no longer have. Their state holds rows that were not yet written to the database, and these rows are not written after the restore.

DataSQRL 0.12 also used these two operators for a table that [`pipeline_explain.txt`](#compilation-outputs) lists with the type `relation` or `lookup`, when the upsert key of its query is not part of its primary key. It wrote such a table with `ON CONFLICT DO NOTHING` in `flink-sql.sql`, which keeps the first of the rows that conflict on a primary key. Starting with DataSQRL 0.13.0, such a table is written with `ON CONFLICT DO DEDUPLICATE`, which keeps the latest row, so the stored row can differ after the upgrade. What happens to the state depends on the query of the table:

- **The query only inserts rows:** the new plan has neither operator, and the check marks the sink with `[unclaimed state]`.
- **The query updates rows:** the new plan keeps a `SinkMaterializer` with the same `state` entry, so the check passes. The new operator does not read the state of the old one, so rows that the old operator had not yet written to the database are not written after the restore.
