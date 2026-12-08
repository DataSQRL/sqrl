---
title: "SQRL Language Specification"
description: "Specification of SQRL, the extension of Flink SQL with table functions, relationships, and API definitions that DataSQRL compiles into data pipelines."
---

# SQRL Language Specification

SQRL is Flink SQL plus imports, exports, relationships, and API definitions, used to build real-time pipelines, data APIs, and data products.  
The “R” in **SQRL** stands for *Reactive* and *Relationships*.

This document focuses only on features **unique to SQRL**; when SQRL accepts Flink SQL verbatim we simply refer to the [upstream spec](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/overview/).

## Script Structure

A SQRL script is an **ordered list** of statements separated by semicolons (`;`).  
Only one statement is allowed per line, but a statement may span multiple lines.

Typical order of statements:

```text
IMPORT ...            -- import from other SQRL scripts
CREATE TABLE ...      -- define internal & external sources
MyTable := SELECT ... -- define tables or functions (with hints)
EXPORT MyTable TO ... -- write table data to sinks
```

At compile time the statements form a *directed-acyclic graph* (DAG).  
Each node is then assigned to an enabled execution engine according to the optimizer, and the compiler generates the data processing code for that engine.

## Flink SQL

SQRL inherits full Flink SQL grammar for

* `CREATE {TABLE | VIEW | FUNCTION | CATALOG | DATABASE}`
* `SELECT` queries inside any of the above
* `USE ...`
* `INSERT INTO`

...with the caveat that SQRL tracks **Flink 2** (see [compatibility](compatibility) for the exact version); features from newer Flink releases may not parse.

Refer to the [Flink SQL documentation](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/overview/) for a detailed specification.

:::warning
Be aware that `CREATE CATALOG` statements are only supported in separate scripts, that are NOT imported inline.
To learn more about how `IMPORT` works, see [IMPORT Statement](#import-statement).
:::

## Type System
In SQRL, every table and function has a type based on how the table represents data.
The type determines the semantic validity of queries against tables and how data is processed by different engines.

SQRL assigns one of the following types to tables based on the definition:
- **STREAM**: Represents a stream of immutable records with an assigned timestamp (often referred to as the "event time"). Streams are append-only. Stream tables represent events or actions over time.
- **VERSIONED_STATE**: Contains records with a natural primary key and a timestamp, tracking changes over time to each record, thereby creating a change-stream.
- **STATE**: Similar to VERSIONED_STATE but without tracking the history of changes. Each record is uniquely identified by its natural primary key.
- **LOOKUP**: Supports lookup operations using a primary key against external data systems but does not allow further processing of the data.
- **STATIC**: For data that does not change over time, such as constants.

The table type determines what operators a table supports and how those operators are applied.

## IMPORT Statement

```
IMPORT qualifiedPath.*;                          -- 1. wildcard
IMPORT qualifiedPath (AS identifier)?;           -- 2. other namespace
IMPORT qualifiedPath.tableName (AS identifier)?; -- 3. individual table
```

Imports another SQRL script or a table declared in one into the current script. The `qualifiedPath` is a `.` separated path that maps to the local file system relative to the current script, e.g. `IMPORT my.custom.script` maps to the relative path `./my/custom/script.sqrl`.

1. Imports that end in `.*` are imported inline which means that the statement from that script are executed verbatim in the current script.
2. Whole-script imports will be available within a namespace that's equal to the name of the script or the optional `AS` identifier.
3. Individual table imports are available directly under the table name or the optional `AS` identifier.

Examples:
* `IMPORT my.custom.script.*`: All table definitions from the script are imported inline and can be referenced directly as `MyTable` in `FROM` clauses.
* `IMPORT my.custom.script`: Tables are imported into the `script` namespace and can be referenced as `script.MyTable`
* `IMPORT my.custom.script AS myNamespace`: Tables are imported into the `myNamespace` namespace and can be referenced as `myNamespace.MyTable`
* `IMPORT connectors.sources.Click`: Imports the `Click` table declared in `./connectors/sources.sqrl` and makes it available as `Click`.
* `IMPORT connectors.sources.Click AS ClickEvents`: Imports the same table and makes it available as `ClickEvents`.

Individual table imports select a `CREATE TABLE` statement from a SQRL script. The referenced
table can be either a [connector-backed external table](#create-table-internal-vs-external) or an
engine-managed internal table with an `engine(...)` hint. Other SQRL definitions in the referenced
script are not imported; import the complete script inline or as a namespace when they are needed.

For example, an individual import can use an engine-managed Kafka source:

```sql title="connectors/sources.sqrl"
/*+ engine(kafka) */
CREATE TABLE CustomerEvents (
  customer_id BIGINT NOT NULL,
  full_name STRING,
  `timestamp` TIMESTAMP_LTZ(3) METADATA FROM 'timestamp'
);
```

```sql title="pipeline.sqrl"
IMPORT connectors.sources.CustomerEvents;
```

## CREATE TABLE (Internal vs External)

SQRL understands the complete Flink SQL `CREATE TABLE` syntax, but distinguishes between **internal** and **external** source tables.
External source tables are standard Flink SQL tables with a `connector` table option that connect to an external data source (e.g. database or Kafka cluster).
Internal tables are managed by an SQRL engine selected through an `engine(...)` hint. They may include engine-specific options in `WITH (...)`, but do not specify a `connector` option.

:::important
Internal tables support `kafka` and `iceberg` engines.
:::

| Feature                    | Internal source (managed by SQRL)                               | External Source (connector)  |
|----------------------------|-----------------------------------------------------------------|------------------------------|
| Connector option           | **omitted**                                                     | **required**                 |
| Other `WITH (...)` options | Optional engine-specific options                                | Connector configuration      |
| Engine hint                | **required**                                                    | Not used to select connector |
| Metadata columns           | `METADATA FROM 'uuid'`, `'timestamp'`, `'auth.<claim>'` only    | Passed through               |
| Watermark spec             | **generated**                                                   | **required**                 |
| Primary key                | *Unenforced* upsert semantics                                   | Same as Flink                |

On an internal table, use only the metadata keys `'uuid'`, `'timestamp'` and `'auth.<claim>'`. DataSQRL fills in these columns, so they are not fields of the mutation input. A `METADATA` column without `FROM` uses its column name as the key. Any other key stops the compile with an `Unknown metadata key` error, for example a typing error such as `'auht.sub'` or a key of the Flink Kafka connector such as `'offset'`. Without this check, the column becomes a field of the mutation input and the client sets its value.

With the `kafka` engine, `PARTITIONED BY (col, ...)` on an internal table without a primary key sets the Kafka message key of each record, both for the records that the server writes for a mutation and for the records that the pipeline exports into the table. Records with the same key go to the same Kafka partition, so their order is kept. The clause only declares the key; the table is not partitioned in Flink. The key can contain `METADATA FROM 'uuid'` and `METADATA FROM 'auth.<claim>'` columns, which the server fills in before it writes the record, but not the `METADATA FROM 'timestamp'` column, which is only known after the record is written.
The Flink source of the table reads every column from the message value and ignores the key. Adding `PARTITIONED BY` to an existing table therefore keeps the records written before the table had a key, also when the pipeline reads the topic again from the earliest offset. This relies on the default `kafka-safe` connector; the plain `kafka` connector drops records that have no key.
A table with a primary key is keyed by its primary key instead, and its upsert source drops records that were written without a key.

### Internal Example

```sql
/*+ engine(kafka) */
CREATE TABLE Customer (
  customerid BIGINT,
  email      STRING,
  _uuid      STRING NOT NULL METADATA FROM 'uuid',
  ts         TIMESTAMP_LTZ(3) METADATA FROM 'timestamp',
  PRIMARY KEY (customerid) NOT ENFORCED
);
```

### External Example

```sql
CREATE TABLE kafka_json_table (
  user_id INT,
  name    STRING
) WITH (
  'connector' = 'kafka-safe',
  'topic'     = 'users',
  'format'    = 'flexible-json'
);
```

The `kafka-safe` connector is a DataSQRL-provided Kafka source connector that routes faulty messages to a dead-letter queue. See [connectors](connectors) for details.

## Definition Statements

### Table Definition

```
TableName := SELECT ... ;
```

Equivalent to a `CREATE VIEW` in SQL.

```sql
ValidCustomer := SELECT * FROM Customer WHERE customerid > 0 AND email IS NOT NULL;
```

### DISTINCT Operator

```
DistinctTbl := DISTINCT SourceTbl
               ON pk_col [, ...]
               ORDER BY ts_col [ASC|DESC] [NULLS LAST] ;
```

* Deduplicates a **STREAM** of changelog data into a **VERSIONED_STATE** table.
* Hint `/*+filtered_distinct_order*/` (see [hints](#hints)) may precede the statement to push filters before deduplication for optimization.
* Without a doc string of its own, the table takes the doc string (including [tags](configuration#tags-compilertags)) of the source table.

```sql
DistinctProducts := DISTINCT Products ON id ORDER BY updated DESC;
```

### Function Definition

```
FuncName(arg1 TYPE [NOT NULL] [, ...]) :=
  SELECT ... WHERE col = :arg1 ;
```

Arguments are referenced with `:name` in the `SELECT` query. Argument definitions are identical to column definitions in `CREATE TABLE` statements.

```sql
CustomerByEmail(email STRING) := SELECT * FROM Customer WHERE email = :email;
```

When the compile fails with `Illegal use of dynamic parameter`, cast the argument at that position, for example `LOWER(CAST(:name AS STRING))`. The compiler cannot find the type of an argument inside most function calls, in a `||` concatenation and in the `SELECT` list. A comparison with a column, such as `email = :email`, needs no cast.

#### Accessing JWT Payload

`METADATA FROM 'auth.<claim>'` fills a value with a claim of the JWT in the `Authorization` HTTP header. The server sets the value, so it is not part of the API: a client cannot send it or change it. Use it to give each caller only their own data, and to record who sent a mutation.

A claim can fill four things:

* A function argument, as in `AuthFilter` below.
* A relationship argument, as in `Regions.myOrders` below.
* A `SUBSCRIBE` function argument, so that each caller receives only their own new records. On a mutation table, write the function as `SUBSCRIBE SELECT * FROM <table> WHERE <column> = :<argument>`. Join more than one such condition with `AND`. A column list in place of `*`, a constant condition such as `item = 'pen'`, or another operator such as `<>` stops the compile.
* A column of a mutation table (`/*+engine(kafka)*/ CREATE TABLE`), as in `OrderRequests` below. The server writes the claim into each record.

The text after `auth.` is the name of a claim in the JWT payload:

* `'auth.val'` reads the top-level claim `val`.
* `'auth.org.id'` reads the field `id` of the object claim `org`. A path can go to any depth, for example `'auth.org.location.zip'`.
* A key can contain dots, at the top level and inside an object, for example the namespaced claim `https://example.com/org`. At each level, the server uses the longest key that it finds, and then follows the rest of the path. So `'auth.https://example.com/org_id'` reads a top-level claim, and `'auth.https://example.com/org.id'` reads the field `id` of the claim `https://example.com/org`. In the same way, `'auth.resource_access.com.example.app.roles'` reads the field `roles` of the key `com.example.app` inside the claim `resource_access`.
* A path can end on an array. In the SQRL script, declare the function argument with an `ARRAY<...>` type, for example `roles ARRAY<STRING> NOT NULL METADATA FROM 'auth.realm_access.roles'`.
* Array indexing does not work. For example, `'auth.realm_access.roles.0'` does not read the first role. The server treats it as a missing claim. To check for one item, read the full array and use `array_contains` in the query.
* Each segment of the path must have a name. A key with an empty segment, such as `'auth.org.'` or `'auth.org..id'`, stops the compile.
* When the token has no claim at the path, a request fails with `403 Forbidden` for a `NOT NULL` argument. A nullable argument gets `null`.
* When the claim has the value `null`, a request fails with `Claim '<name>' must not be null` for a `NOT NULL` argument.
* A claim column of a mutation table follows the same two rules. For a `NOT NULL` column, a missing claim or a `null` claim fails the mutation, and the mutation writes no record. A nullable column gets `null`.

In the example below, the JWT payload contains a val field, which is an integer.

```sql
AuthFilter(mySecretId BIGINT NOT NULL METADATA FROM 'auth.val') :=
  SELECT c.* 
  FROM Customer c 
  WHERE c.customerId = :mySecretId;
```

In the example below, the relationship `myOrders` shows only the orders of the caller in each region.

```sql
Regions.myOrders(customer_id STRING NOT NULL METADATA FROM 'auth.sub') :=
  SELECT * FROM Orders o WHERE o.region = this.region AND o.customer_id = :customer_id;
```

In the example below, the mutation table `OrderRequests` takes the owner of each record from the claim `sub`.

```sql
/*+no_query, engine(kafka) */
CREATE TABLE OrderRequests (
  customer_id STRING NOT NULL METADATA FROM 'auth.sub',
  item STRING NOT NULL,
  requested_at TIMESTAMP_LTZ(3) NOT NULL METADATA FROM 'timestamp'
);

/** The order requests of the caller. */
MyOrderRequests(customer_id STRING NOT NULL METADATA FROM 'auth.sub') :=
  SELECT * FROM OrderRequests WHERE customer_id = :customer_id;
```

The claim column is not part of the mutation input, so a caller cannot write a record for somebody else. The mutation returns the claim column in its result.

Add `no_query` to each table that holds the rows of all callers, such as `OrderRequests` above. Without it, the table gets its own query endpoint, and every caller reads every row. The mutation stays.

Follow these rules for the type of a claim, and for a claim argument in the query:

* **Type**: declare the SQL type of the JSON value: a string is `STRING`, an integer is `INT` or `BIGINT`, a decimal number is `DOUBLE`, a boolean is `BOOLEAN`, and an array of strings is `ARRAY<STRING>`. The server does not convert the value. For an argument, the string claim `"tier": "2"` fails a `BIGINT` argument at request time. For a claim column of a mutation table, the server writes the value as it is, and the mutation succeeds. The Flink job that reads the table then fails when it cannot convert the value, for example `"tier": "abc"` for a `BIGINT` column.
* **Optional claim**: a nullable argument gets `NULL` for a missing claim. Postgres cannot find the type of a `NULL` argument in a test such as `:tier IS NULL`, and the request fails with `could not determine data type of parameter $1`. Cast the argument in that test: `WHERE CAST(:tier AS BIGINT) IS NULL OR price < 100 * :tier`.
* **Roles**: check an array claim with `array_contains(CAST(:roles AS ARRAY<STRING>), 'admin')`. Without the cast, the compile fails with `Illegal use of dynamic parameter`.

The server reads a claim only from a token that it checks. A script that reads a claim needs an auth provider in `engines.vertx.config`. This applies to a function argument and to a mutation column. The provider is an `auth` block with at least one issuer (see [Authentication Configuration](configuration-engine/vertx.md#authentication-configuration)). The deprecated `jwtAuth`, or `oauthConfig` with `oauth2Options.site`, also gives a provider. Without a provider, the server checks no token. The compile then fails with the error `The script reads JWT claims (...), but engines.vertx.config has no auth provider.`

The check covers every function and mutation that reads a claim, including those from an inline `IMPORT script.*`. It also covers a function that a custom GraphQL schema leaves out. To keep such a function out of the API without a provider, start its name with `_`, for example `_MyOrders`. A function whose name starts with `_` is not exposed. The `/*+no_query*/` hint does not help here, because it works only on tables.

### Relationship Definition

```
ParentTable.RelName(arg TYPE, ...) :=
  SELECT ...
  FROM Child c
  WHERE this.id = c.parentId
  [AND c.col = :arg ...] ;
```

`this.` is the alias for the parent table to reference columns from the parent row.

```sql
Customer.highValueOrders(minAmount BIGINT) := SELECT * FROM Orders o WHERE o.customerid = this.id AND o.amount > :minAmount;
```

### Column-addition Statement

```
TableName.new_col := expression;
```

Must appear **immediately after** the table definition it extends, and may reference previously added columns of the same table. Cannot be applied after `CREATE TABLE` statements. The table keeps the hints and doc string (including [tags](configuration#tags-compilertags)) of the definition it extends.

### Relation Alias As ROW

A relation alias may be used by itself in a `SELECT` list to produce a `ROW` value that holds all
columns of that relation:

```sql
OrderWithCustomer := SELECT o.id, c AS customer
                     FROM Orders o JOIN Customer c ON o.customerid = c.customerid;
```

The `customer` field is a nested structure with the column names and types of `Customer`, which the
API exposes as a nested object. A column of the same name takes precedence over the relation alias.

### Passthrough Definitions

Passthrough definitions allow you to bypass SQRL's analysis and translation, passing SQL queries directly to the underlying database engine.
This serves as a "backdoor" for SQL constructs that SQRL does not yet support natively.

Passthrough table, function, or relationship definition have a `RETURNS` clause in their signature that defines the result type of the query.

```
TableName RETURNS (column TYPE [NOT NULL], ...) := 
  SELECT raw_sql_query;
```

:::important
- SQL must be written in the exact syntax of the target database engine
- SQRL will not validate, parse, or optimize the query
- Only use when SQRL lacks native support for the required functionality
- Return type must be explicitly declared using the `RETURNS` clause
- Passthrough queries must be assigned to a database engine for execution
:::

The following defines a relationship definition with a recursive CTE that is passed through to the
database engine for execution.
Use `this` to reference parent fields in a relationship definition or `:name` to reference function
arguments as in standard definitions. The only thing that changes is that adding a `RETURNS` declaration
bypasses the SQRL analysis, optimization, and query rewriting.

```sql
Employees.allReports RETURNS (employeeid BIGINT NOT NULL, name STRING NOT NULL, level INT NOT NULL) :=
  WITH RECURSIVE employee_hierarchy AS (
    SELECT r.employeeid, r.managerid, 1 as level
    FROM "Reporting" r
    WHERE r.managerid = this.employeeid
    
    UNION ALL
    
    SELECT r.employeeid, r.managerid, eh.level + 1 as level
    FROM "Reporting" r
    INNER JOIN employee_hierarchy eh ON r.managerid = eh.employeeid
  )
  SELECT e.employeeid, e.name, eh.level
  FROM employee_hierarchy eh
  JOIN "Employees" e ON eh.employeeid = e.employeeid
  ORDER BY eh.level, e.employeeid;
```

## Interfaces

The tables and functions defined in a SQRL script are exposed through an interface.
The term "interface" is used generically to describe a means by which a client, user, or external system can access the processed data.
The interface depends on the [configured engines](configuration.md#engines-enabled-engines): API endpoints for servers, queries and views for databases, and topics for logs.
An interface is a sink in the data processing DAG that's defined by a SQRL script.

How a table or function is exposed in the interface depends on the access type. The access type is one of the following:

| Access type         | How to declare                                        | Surface                                     |
|---------------------|-------------------------------------------------------|---------------------------------------------|
| **Query** (default) | no modifier                                           | GraphQL query / SQL view / log topic (pull) |
| **Subscription**    | prefix body with `SUBSCRIBE`                          | GraphQL subscription / push topic           |
| **No direct query** | `/*+no_query*/` hint                                  | no query endpoint of its own; the table stays in the interface and is reachable through relationships and table functions |
| **None**            | object name starts with `_`                           | not exposed                                 |

Example:

```sql
HighTempAlert := SUBSCRIBE
                 SELECT * FROM SensorReading WHERE temperature > 50;
```
Defines a subscription endpoint that is exposed as a GraphQL subscription or Kafka topic depending on engine configuration.

```sql
HighTemperatures := SELECT * FROM SensorReading WHERE temperature > 50;
```
Defines a query table that is exposed as a query in the API or view in the database.

```sql
HighTemperatures(temp BIGINT NOT NULL) := SELECT * FROM SensorReading WHERE temperature > :temp;
```
Defines a query function that is exposed as a parametrized query in the API.

```sql
_HighTemps := SELECT * FROM SensorReading WHERE temperature > 50;
```
Defines an internal table that is not exposed in the interface.

### CREATE TABLE

CREATE TABLE statements that define an [internal data source](#create-table-internal-vs-external) are exposed as topics in the log, or GraphQL mutations in the server.
The input type is defined by mapping all column types to native data types of the interface schema. Computed and metadata columns are not included in the input type since those are computed on insert.
The mutation returns the metadata columns in its result, so a caller sees the `auth.<claim>` values that the server wrote.

## EXPORT Statement

```
EXPORT source_identifier TO sinkPath.QualifiedName ;
```

* `sinkPath` maps to a connector table definition when present, or one of the **built-in** sinks:
  * `print.*` – stdout
  * `logger.*` – uses configured logger
  * `log.*` – topic in configured log engine

```sql
EXPORT CustomerTimeWindow TO print.TimeWindow;
EXPORT MyAlerts           TO log.AlertStream;
```

An export can also target an individual table declared in another SQRL script. The final path segment names the table and the preceding segments identify the script:

```sql
EXPORT CustomerSubset TO connectors.sinks.CustomerExport;
```

This resolves `CustomerExport` from `./connectors/sinks.sqrl`. The target must either be an [external table](#create-table-internal-vs-external) with a `connector` option or an engine-managed internal table with an `engine(...)` hint.

For example, an individual export can use an Iceberg table managed by the configured Iceberg engine. Engine-specific table options are preserved when SQRL generates the connector configuration:

```sql title="tables/iceberg.sqrl"
/*+ engine(iceberg), maintenance(regular) */
CREATE TABLE CustomerExport (
  customer_id BIGINT NOT NULL,
  total_orders BIGINT NOT NULL,
  `timestamp` TIMESTAMP_LTZ(3)
) WITH (
  'write.distribution-mode' = 'none'
);
```

```sql title="pipeline.sqrl"
EXPORT CustomerTotals TO tables.iceberg.CustomerExport;
```

The generated table is used only as the export target. Unlike a regular internal `CREATE TABLE` source, it is not exposed as a GraphQL mutation.


## Hints

Hints live in a `/*+ ... */` comment placed **immediately before** the definition they apply to.

| Hint                        | Form                                                                                   | Applies to     | Effect                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
|-----------------------------|----------------------------------------------------------------------------------------|----------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **primary_key**             | `primary_key(col, ...)`                                                                | table          | declare the primary key, overriding the inferred key. Required when the compile fails with `Could not determine primary key for table [...]`; does not deduplicate                                                                                                                                                                                                                                                                                                                                                                                                                      |
| **index**                   | `index(type, col [ASC\|DESC], ...)` <br/> Multiple `index(...)` can be comma-separated | table          | override [automatic index selection](#automatic-index-selection). `type` ∈ `HASH`, `BTREE`, `PBTREE`, `TEXT`, `VECTOR_COSINE`, `VECTOR_EUCLID`. `ASC` is the default. `DESC` is supported only for `BTREE` and `PBTREE` indexes. <br />`index` *alone* disables all automatic indexes                                                                                                                                                                                                     |
| **partition_key**           | `partition_key(col, ...)`                                                              | table          | define partition columns for sinks that support partitioning                                                                                                                                                                                                                                                                                                                                                                                                |
| **vector_dim**              | `vector_dim(col, 1536)`                                                                | table          | declare fixed vector length. This is required when using vector indexes.                                                                                                                                                                                                                                                                                                                                                                                    |
| **query_by_all**            | `query_by_all(col, ...)`                                                               | table          | generate interface with *required* filter arguments for all listed columns                                                                                                                                                                                                                                                                                                                                                                                  |
| **query_by_any**            | `query_by_any(col, ...)`                                                               | table          | generate interface with *optional* filter arguments for all listed columns                                                                                                                                                                                                                                                                                                                                                                                  |
| **no_query**                | `no_query`                                                                             | table          | skip the table's own query endpoint; the table stays reachable through relationships and table functions (see *Interfaces*)|
| **insert**                  | `insert(type)`                                                                         | table          | controls the way how mutations will be written to their target sink. `type` ∈ `SINGLE` (default), `BATCH`, `TRANSACTION`                                                                                                                                                                                                                                                                                                                                    |
| **ttl**                     | `ttl(duration)`                                                                        | table          | specifies how long the records for this table are retained in the underlying data system before it can be discarded. Expects a duration string with a unit between minute and day, e.g. `30 min`, `36 hours`, `14 days`. For range-partitioned tables, the partition width is derived from the duration and its unit (see the [postgres engine configuration](configuration-engine/postgres#partitioning)). Disabled by default. |
| **cache**                   | `cache(duration)`                                                                      | table          | how long the results retrieved from this table can be cached on the server before they are refreshed. Expects a duration string like `10 seconds`. Disabled by default.                                                                                                                                                                                                                                                                                     |
| **filtered_distinct_order** | flag                                                                                   | DISTINCT table | eliminate updates on order column only before dedup                                                                                                                                                                                                                                                                                                                                                                                                         |
| **engine**                  | `engine(engine_id)`                                                                     | table          | on a table definition, select the engine that computes the table, such as `flink` or `postgres` (see [DAG Planner](deepdive#dag-planner)). With `flink`, Flink computes the rows and the database stores them, so their columns can be indexed. With `postgres`, the database computes the rows on every request. On a `CREATE TABLE`, name the engine that manages the internal table, such as `kafka` (see [CREATE TABLE](#create-table-internal-vs-external)). `exec` is a deprecated alias of `engine`                                                                                                                                                                                                                                                                                                                                                                                                |
| **maintenance**             | `maintenance(type)`                                                                    | table          | specifies table maintenance type, in case an engine support it (`none`, `regular`)                                                                                                                                                                                                                                                                                                                                                                          |
| **test**                    | `test` or `test(no_rows)`                                                              | table          | marks test case, only executed with [`test` command](compiler#test-command).                                                                                                                                                                                                                                                                                                                                                                                |
| **workload**                | `workload`                                                                             | table          | retained as sink for DAG optimization but hidden from interface                                                                                                                                                                                                                                                                                                                                                                                             |
| **declassify**              | `declassify(tag, ...)`                                                                 | table          | lets the table drop or lower the listed inherited tags: each listed tag takes the value the doc string declares, or no value. Only applies when tags are configured (see [Tags](configuration#tags-compilertags))                                                                                                                                                                                                                                       |
| **row_count**               | `row_count(count)` or `row_count(col1, col2, ..., count)`                              | table          | specifies the estimated row count of the table (e.g. `1e6`), or the number of distinct values of a column combination. [Automatic index selection](#automatic-index-selection) uses both: a table with a row count of at most 100 (by default) gets no automatic index, and a distinct count tells how many rows an equality on those columns matches. |

This example configures the vector length and a vector index for the `SensorTempByHour` table:

```sql
/*+vector_dim(embedding, 1536), index(VECTOR_COSINE, embedding) */
SensorTempByHour := SELECT ... ;
```

Specify the sort order for each column in a `BTREE` or `PBTREE` index with `ASC` or `DESC`:

```sql
/*+index(BTREE, event_time DESC, sensorid ASC) */
RecentSensorReadings := SELECT ... ;
```

### Column names in hints

SQL matches column names case-sensitively, as Flink does. The column names in the hints `primary_key`, `index`, `partition_key`, `vector_dim`, `query_by_all`, `query_by_any` and `row_count` match like identifiers in PostgreSQL:

- A plain name matches the column with the same name, ignoring case: `primary_key(CUSTOMERID)` matches the column `customerId`. When a plain name matches several columns whose names differ only in case, the compile fails and asks for the name in backticks.
- A name in backticks only matches the column with exactly that name. A backtick that is part of the name is doubled, as in Flink SQL.

Unlike PostgreSQL, a plain name is not folded to lower case, because Flink keeps the case of column names. For a table with the columns `cnt` and `CNT`, `index(BTREE, CNT)` fails, and ``index(BTREE, `CNT`)`` indexes `CNT`:

```sql
/*+primary_key(CUSTOMERID), index(BTREE, `CNT` DESC) */
CustomerOrders := SELECT customerId, COUNT(*) AS cnt, SUM(amount) AS CNT
                  FROM Orders GROUP BY customerId;
```

The required columns of a tag in `compiler.tags` match the same way, see [Tags](configuration#tags-compilertags).

### Automatic index selection

Without an `index` hint, the compiler selects the PostgreSQL indexes for a table from the filters of the API queries that read it: the `WHERE` clauses of table functions and relationships, `query_by_*` arguments, the `JOIN ... ON` conditions for the table on the right side of the join, and the filters inside subqueries. An index on a column serves a filter only when the column stands alone on one side of `=`, `<`, `<=`, `>` or `>=`, like `customer_id = :customerId`. A comparison with an uncorrelated scalar subquery, like `customer_id = (SELECT MAX(customer_id) FROM ...)`, counts as a comparison with a parameter.

In a correlated subquery, the columns of the outer query that the subquery compares with act like parameters. Which tables get an index depends on how PostgreSQL runs the subquery:

- `EXISTS (...)` and `IN (SELECT ...)`, combined with the other conditions of the `WHERE` clause by `AND`: PostgreSQL joins the two tables. When the subquery compares its columns with the outer columns only by `=`, as an `IN` always does, PostgreSQL can start from either table, so both get an index. With any other comparison, like `o.ts > c.ts`, PostgreSQL starts from the outer table, and only the subquery's table gets an index.
- `NOT EXISTS (...)`, `NOT IN (SELECT ...)`, a subquery that is part of an `OR`, and a correlated scalar subquery like `(SELECT COUNT(*) ...)`: PostgreSQL runs the subquery once, or for each row of the outer table. Only the subquery's table gets an index, and PostgreSQL reads every row of the outer table that its other conditions leave.

When a filter wraps its column in an expression, PostgreSQL cannot use an index on the column. The compiler then creates no index for that filter and warns at the definition of the table function:

```text
The filter `agency_id + 1 = :agency` in `OrdersByAgency` cannot use an index on table `Orders_2`
because column `agency_id` is wrapped in the expression `agency_id + 1`. Move the arithmetic to
the other side of the comparison so that `agency_id` stands alone.
```

Rewrite the filter as the warning says: move arithmetic to the other side, like `agency_id = :agency - 1`, compare a column with a value of its own type instead of casting the column, and compute any other expression, like `LOWER(email)`, as a column of a table that Flink computes (`/*+engine(flink) */`). An expression from a table that PostgreSQL computes ends up in the filter of every query that reads the table, so the warning can show a `CAST` or a function that the query itself does not contain.

The compiler has no data, so it assumes that an equality on a column matches 5% of the rows of the table. A `row_count` hint with column names gives the number of distinct values of those columns, and the compiler then assumes that an equality on those columns matches one row in that many. When the distinct count of a column reaches the row count of the table, both from `row_count` hints, the compiler indexes that column alone:

```sql
/*+row_count(1e6), row_count(email, 1e6) */
CREATE TABLE Customers (...);

-- Customers gets a hash index on email. Without the second hint, it gets a btree index on (email, country).
CustomersByEmail(email STRING NOT NULL, country STRING NOT NULL) := SELECT * FROM Customers
  WHERE email = :email AND country = :country;
```

A distinct count of several columns, like `row_count(country, city, 2e3)`, applies only to a query with an equality on all of them. A filter with `<`, `<=`, `>` or `>=` on a column does not use its distinct count.

A distinct count also tells the compiler which equality columns narrow the rows too little for an index. The compiler leaves such a column out of the indexes of the table:

- A column with fewer than 20 distinct values. With `row_count(gender, 2)`, the filter `email = :email AND gender = :gender` gets an index on `email` alone, and a filter on `gender` alone gets no index and no warning. A distinct count of several columns that is below 20 holds for each of those columns.
- Every column beyond a unique column set. When the distinct count of some columns is at least the row count of the table, an equality on them matches at most one row, and the query needs no other column in the index, not even one with `<`, `<=`, `>` or `>=`. This takes both hints, the row count of the table and the distinct count of the columns: with `row_count(1e6), row_count(email, 1e6)`, the filter `email = :email AND age > :minAge` gets an index on `email` alone. A row count that the compiler estimates itself, without a `row_count` hint, does not count.
- A column that multiplies the distinct values of the other equality columns by less than 20. With `row_count(country, 200), row_count(country, city, 2e3)`, `city` adds a factor of 10, so the filter `country = :country AND city = :city` gets an index on `country` alone.

The limit of 20 is the [`min-distinct-count`](configuration-engine/postgres#index-selection) of the `postgres` engine. These columns stay in the indexes:

- A column without a distinct count, unless a unique column set makes it unnecessary.
- A column with `<`, `<=`, `>` or `>=`, or the sort column of a query with a `LIMIT`, unless a unique column set makes it unnecessary.
- The leading columns of the primary key that the filter has an equality on, because the primary key index serves the query only with them.

To index a column that the compiler leaves out, add an `index` hint to the table.

A table that holds at most 100 rows gets no automatic index and no such warning. The limit is the [`small-table-row-limit`](configuration-engine/postgres#index-selection) of the `postgres` engine. PostgreSQL reads it in about one page, so an index makes no query faster. PostgreSQL also never analyzes a table that small on its own, and without statistics it can probe an index once for each row of a join instead of building a hash join. The compiler takes the size from the definition of the table, like a `VALUES` list, or from a `row_count` hint. A table that reads another table, even a small one, does not count.

An `index` hint replaces the automatic selection for its table, including these warnings, and also applies to a small table.

### Testing

Add test cases to SQRL scripts with the `/*+ test */` hint in front of a table definition:

```sql
/*+ test */
InvalidCustomers := SELECT * FROM Customer WHERE name = '' OR email IS NULL ORDER BY customerid;
```

Test-annotated tables are only executed when running the [`test` command](compiler#test-command) and otherwise ignored.
DataSQRL queries all test tables at the end of the test and snapshots the results in the [configured](configuration) `snapshot-folder`.

Use `/*+ test(no_rows) */` to assert that a test table returns no rows. These tests will succeed without generating snapshots.

:::warning
Ensure that test tables have a well-defined order and that only predictable columns are selected for the results are stable between test runs.
:::

For repeatable end-to-end tests, keep connector definitions separate from the main script and select production or fixture sources with a configuration variable:

```sql
IMPORT connectors.source-{{variant}}.*;
```

Set `variant` to `prod` in the production package and to `test` in a test package. The test source definitions should expose the same tables as production, but read static JSONL fixtures. Use fixed event timestamps and replace metadata and non-deterministic computed columns with ordinary fixture columns. The test command drains the job before snapshotting, which advances all watermarks; set source idleness to `0 s` in the test package.

The test command also executes GraphQL operations from the configured `test-folder`; table and GraphQL results share the `snapshot-folder`. Its first run creates snapshots, and later runs compare against them. Review and commit accepted snapshots, then run the command in CI. See the [`test-runner` configuration](configuration#test-runner-test-runner) for these folders, delays, checkpoints, and request headers.


---
## NEXT_BATCH

```sql
NEXT_BATCH;
```

For SQRL pipelines where the data processing is in batch (i.e. `"execution.runtime-mode": "BATCH"` in the [Flink configuration](configuration-engine/flink)), use the `NEXT_BATCH` statement to break the data processing into multiple sub-batches that are executed sequentially, proceeding with the next sub-batch only if the previous one succeeded.

A script that uses `NEXT_BATCH` only compiles when Flink is the only enabled engine (`"enabled-engines": ["flink"]`). This restriction applies to `NEXT_BATCH` only; batch pipelines without it can enable other engines.

The batch allocation only applies to `EXPORT .. TO ..` statements. All interfaces are computed in the last batch.

In the following example, the `NEXT_BATCH` guarantees that the `PreprocessedData` is written completely to the sink before processing continues in the next sub-batch.

```sql
PreprocessedData := SELECT ...;
EXPORT PreprocessedData TO PreprocessorSink;
NEXT_BATCH;
...continue processing...
```

:::warning
Sub-batches are executed stand-alone, meaning each sub-batch reads the data from source and not from the intermediate results of the previous sub-batch.
If you wish to start with those, you need to explicitly write them out and read them.
:::


---

## Comments & Doc-strings

* `--` single-line comment
* `/* ... */` multi-line comment
* `/** ... */` **doc-string**: attached to the next definition and propagated to generated API docs. When [`compiler.tags`](configuration#tags-compilertags) is configured, its `@name` and `@name=value` words are tags that the compiler validates and propagates to the tables that read the definition.

A `# Columns` or `# Arguments` section in a doc-string documents the columns or arguments of the definition, as `- name: description` list items. An item that is indented more than the item above it documents a field nested in that item, to any depth: the fields of a `ROW` column, or of the rows of an `ARRAY<ROW<...>>` column. The `*` that starts each line of a doc-string is optional.

```sql
/** Profiles that customers submit
 * # Columns:
 * - email: The contact email
 * - address: The postal address
 *   - street: The street and house number
 *   - geo: The location of the address
 *     - lat: The latitude
 * - orders: The orders of the customer
 *   - total: The order total
 */
CREATE TABLE CustomerProfiles (
  id BIGINT NOT NULL COMMENT 'The customer id',
  email STRING NOT NULL,
  address ROW<street STRING, geo ROW<lat DOUBLE, lon DOUBLE>>,
  orders ARRAY<ROW<orderId BIGINT, total DOUBLE>>
);
```

For compatibility with Flink SQL, a column of a `CREATE TABLE` that the doc-string doesn't document gets its `COMMENT` as its documentation, like `id` above. Prefer the doc-string: Flink SQL keeps the comments of top-level columns only, and a doc-string entry overrides the column's `COMMENT`.

---

## Validation Rules

The following produce compile time errors:

* Duplicate identifiers (tables, functions, relationships).
* Overloaded functions (same name, different arg list) are **not** allowed.
* Argument list problems (missing type, unused arg, unknown type).
* `DISTINCT` must reference existing columns; `ORDER BY` column(s) must be monotonically increasing.
* Basetable inference failure for relationships (see [base tables](interface#base-tables)).
* Malformed or invalid hints (wrong delimiter, other text in the hint block that is not a hint, invalid arguments to a known hint such as `ttl`, or more than one `query_by_*` or `no_query` hint on a table).
* A column name in a hint that matches no column, or that matches several columns whose names differ only in case (see [Column names in hints](#column-names-in-hints)).
* Tag violations when [`compiler.tags`](configuration#tags-compilertags) is configured: an undefined tag or value, an inherited tag that a table does not declare or declares lower, or a missing required column.

An unknown hint name is not an error: the compiler prints the warning `Unrecognized hint: [<name>]` and ignores the hint, so a misspelled hint has no effect.

---

<!--EXTENDED-->

## Cheat Sheet

| Construct        | Example                                                               |
|------------------|-----------------------------------------------------------------------|
| Import           | `IMPORT mypackage.sources AS mySources;`                              |
| Internal table   | `/*+ engine(kafka) */ CREATE TABLE Orders ( ... );`                   |
| External table   | `CREATE TABLE kafka_table (...) WITH ('connector'='kafka');`          |
| Table def.       | `BigOrders := SELECT * FROM Orders WHERE amount > 100;`               |
| Distinct         | `Dedup := DISTINCT Events ON id ORDER BY ts DESC;`                    |
| Function         | `OrdersById(id BIGINT) := SELECT * FROM Orders WHERE id = :id;`       |
| Relationship     | `Customer.orders := SELECT * FROM Orders WHERE this.id = customerid;` |
| Column add       | `Orders.total := quantity * price;`                                   |
| Passthrough func | `Func(id BIGINT) RETURNS (col INT) := SELECT raw_sql WHERE id = :id;` |
| Subscription     | `Alerts := SUBSCRIBE SELECT * FROM Dedup WHERE level='WARN';`         |
| Export           | `EXPORT Alerts TO logger.Warnings;`                                   |
| Hint             | `/*+index(hash,id)*/`                                                 |


## More Information

* Refer to the [Configuration documentation](configuration.md) for engine configuration.
* See [Command documentation](compiler.md) for CLI usage of the compiler.
* See the [Examples](intro/examples) for practical SQRL examples.
