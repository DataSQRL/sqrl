---
name: implement-sqrl
description: Use when writing or editing DataSQRL scripts (.sqrl) for data processing, transformation, aggregation, or serving logic. Use for any pipeline logic implementation. Contains SQRL language spec.
---

# Implement SQRL scripts

SQRL is an extension of Flink SQL that adds support for table functions and convenience syntax to build reactive data processing and serving applications.  
The “R” in **SQRL** stands for *Reactive* and *Relationships*.

This document focuses only on features **unique to SQRL**; when SQRL accepts Flink SQL verbatim we simply refer to the upstream spec.

## Reference Templates

Review project examples in `/opt/datasqrl-examples/README.md` before implementing new features to identify related projects and copy features from those reference implementations.

## Look Up Functions First

Read [functions.md](functions.md) before you write logic that SQL alone cannot express. Always read it before you create a user defined function (UDF). Follow the steps in [Functions](#functions).

## Script Structure

A SQRL script is an **ordered list** of statements separated by semicolons (`;`).  
Only one statement is allowed per line, but a statement may span multiple lines.

Typical order of statements:

```text
IMPORT ...            -- import other SQRL scripts
CREATE TABLE ...      -- define internal & external sources
MyTable := SELECT ... -- define tables or functions (with hints)
EXPORT MyTable TO ... -- write table data to sinks
```

At compile time the statements form a *directed-acyclic graph* (DAG).  
Each node is then assigned to an enabled execution engine according to the optimizer and the compiler generates the data processing code for that engine. See [Where a table runs](#where-a-table-runs).

## Flink SQL

SQRL inherits full Flink SQL grammar for

* `CREATE {TABLE | VIEW | FUNCTION | CATALOG | DATABASE}`
* `SELECT` queries inside any of the above
* `USE ...`
* `INSERT INTO`

SQRL currently tracks Flink 2.3; use its compatible SQL syntax. Refer to the Flink SQL documentation for the detailed specification.

## Type System
In SQRL, every table and function has a type based on how the table represents data.
The type determines the semantic validity of queries against tables and how data is processed by different engines.

SQRL assigns one of the following types to tables based on the definition:
- **STREAM**: Represents a stream of immutable records with an assigned timestamp (often referred to as the "event time"). Streams are append-only. Stream tables represent events or actions over time.
- **VERSIONED_STATE**: Contains records with a natural primary key and a timestamp, tracking changes over time to each record, thereby creating a change-stream.
- **STATE**: Similar to VERSIONED_STATE but without tracking the history of changes. Each record is uniquely identified by its natural primary key.
- **LOOKUP**: Supports lookup operations using a primary key against external data systems but does not allow further processing of the data.
- **STATIC**: For data that does not change over time, such as constants.
- **RELATION**: The planner cannot infer the type, so it does not know if records change. A RELATION has no primary key and no timestamp. Add a `primary_key` hint to store it in a database.

**Note**: `pipeline_explain.txt` shows the types in lower case, and shows VERSIONED_STATE, STATE, LOOKUP and STATIC as `state`.

The table type determines what operators a table supports and how those operators are applied.

## IMPORT Statement

Imports another SQRL script into the current script.
```
IMPORT qualifiedPath (AS identifier)?;
IMPORT qualifiedPath.*;             -- wildcard
```

### Path resolution

A `qualifiedPath` resolves in exactly one of three ways:

* **Relative (default)** — against the directory of the importing script: `IMPORT my.custom.script` maps to `./my/custom/script.sqrl`.
* **`root.` (reserved)** — resolves the rest of the path against the **build root of the top-level project being compiled**, no matter how deeply nested the importing script is. SQRL dot-paths have no `..`, so a script in a **subfolder** cannot climb upward relatively; `root.` is the only way for it to reach something at the project root (`IMPORT root.data_catalog.identity.customers;`, `IMPORT root.functions.my_func;`).
* **`stdlib.` (reserved)** — resolves to compiler built-ins (e.g. `IMPORT stdlib.math.*;`), not the file system. Import a whole library with `.*` or a single function by name.


- The path may continue one segment past a SQRL script to import a **single `CREATE TABLE`** from it. Standard-library paths may similarly select a function, e.g. `IMPORT stdlib.math.hypot AS hypotenuse`. Hyphenated segments are written as they are (`IMPORT connectors.kafka-source.*`); backticking a segment is also accepted (`` IMPORT `data_catalog`.`sources` ``). A `{{...}}` template variable in the path is substituted from `script.config` before the path is resolved (`IMPORT connectors.sources-{{environment}} AS sources;` — see [Config Templating](guides/templating.md)).
- Imports that end in `.*` are imported inline which means that the statement from that script are executed verbatim in the current script.
Otherwise, imports are available within a namespace that's equal to the name of the script or the optional `AS` identifier.

### Examples

* `IMPORT my.custom.script.*`: All table definitions from the script are imported inline and can be referenced directly as `MyTable` in `FROM` clauses.
* `IMPORT my.custom.script`: Tables are imported into the `script` namespace and can be referenced as `script.MyTable`
* `IMPORT my.custom.script AS myNamespace`: Tables are imported into the `myNamespace` namespace and can be referenced as `myNamespace.MyTable`
* `IMPORT connectors.sources-{{environment}} AS sources`: Imports the connector file selected by the `environment` config variable (`sources-test.sqrl`, `sources-prod.sqrl`, …) into the `sources` namespace
* `IMPORT connectors.crm-{{environment}} AS crm`: A source with a data contract has its own base file (`crm.sqrl` with `crm.odcs.yaml`) and its own environment files, so the main script has one such import per base file, next to the `sources` import (invoke the `/manage-connector` skill).
* `IMPORT stdlib.math.*` / `IMPORT stdlib.cel.cel_evaluate`: Imports functions from a DataSQRL standard library (see [functions.md](functions.md)). Use a standard library function when one does the job.
* `IMPORT functions.*` / `IMPORT functions.my_func`: Imports Java UDFs from the project's `functions/` folder. Invoke the `/implement-udf` skill only when no system function or standard library function does the job.

### Import style controls API exposure

Because a wildcard import executes the statements verbatim in the current script (above), its tables become definitions of this script and follow the normal exposure rules (see *Interfaces*). A namespaced import keeps its tables **private**: they can be referenced in `FROM` clauses as `namespace.Table`, but they are not exposed in the interface directly.

```sql
IMPORT connectors.sources AS sources;   -- private: sources.Customer usable in FROM, absent from the API directly
IMPORT connectors.enablement.*;         -- inline: these tables are exposed in the API
```

To publish only what the API needs, import the sources aliased and re-declare the tables that should be exposed:

```sql
IMPORT connectors.sources AS sources;
/** Purchases with computed line total. */
Purchase := SELECT *, quantity * unit_price AS total_price FROM sources.Purchase;
```

When a single table must be a **mutation**, put it in its own connector file and wildcard-import that file, while the read-only sources stay aliased.

### Included projects / multi-project (`script.include`)

A project can import scripts from **another SQRL project**, e.g. a shared data catalog or a metrics layer reused by several pipelines, declared under `script.include` in the project's configuration file. To include another SQRL project, invoke the `/configure-sqrl` skill for configuration. What matters for the language is how the imports resolve:

* At compile time the included project (the directory holding the top-level package file, together with all its subfolders, every `.sqrl` in them is loaded) is **copied into `build/<namespace>/`**, alongside the consumer's own scripts, where `<namespace>` is the key of its `script.include` entry in the configuration file. A script reaches it with a plain **relative** import, like `IMPORT <namespace>.sources AS sources;`, and that is the preferred form. Name include namespaces with underscores (`data_catalog`), because a dash has a different meaning in SQL. When the importing script is in a subdirectory (e.g. `./my-module/module-script.sqrl`), use `IMPORT root.<namespace>.sources;` (see *Path resolution*). Below the namespace the path follows the included project's own directory structure at any depth. Example:`IMPORT data_catalog.customer.customer_data.customer_master-{{environment}} AS cs;`.
* `{{...}}` in the *consumer's* import statement is substituted from the consumer's own `script.config`; `{{...}}` inside the *included project's* scripts (e.g. a catalog's `{{environment}}` or a `{{^is_batch}}…{{/is_batch}}` section) is rendered with the `script.config` of the package file named by `package`, overridden by `script.include.<namespace>.config`.
* **Inside an included project, reference sibling scripts with *relative* imports**, so they travel with the copied files. A `root.` import inside an included project breaks once it is consumed: `root` then points at the consumer's build root, not the included project's.
* A **`standalone`** include (see `/configure-sqrl`) is deployed on its own, so the consumer does not repeat what that deployment writes: the consumer's subscriptions on tables that the include's main script (or its inline imports) subscribes to read the include's topics, and the include's `EXPORT`/`INSERT` statements into the log, its internal Kafka tables and external tables do not run in the consumer (a NOTICE names each). Write your own subscriptions and exports in the consumer's scripts; those always run.

## CREATE TABLE (internal vs external)

SQRL understands the complete Flink SQL `CREATE TABLE` syntax, but distinguishes between **internal** and **external** source tables.
External source tables are standard Flink SQL tables that connect to an external data source (e.g. database or Kafka cluster).
Internal tables are managed by SQRL through an engine hint (`kafka` or `iceberg`). Kafka internal sources are exposed for data ingestion in the interface.

| Feature           | Internal source (managed by SQRL)                                   | External Source (connector)    |
|-------------------|---------------------------------------------------------------------|--------------------------------|
| Connector options | **omitted**; other engine-specific `WITH (...)` options are allowed | **required**                   |
| Engine hint       | **required**                                                        | Not used to select a connector |
| Metadata columns  | `METADATA FROM 'uuid'`, `'timestamp'`, `'auth.<claim>'` only        | Passed through                 |
| Watermark spec    | **generated**                                                       | **required**                   |
| Primary key       | *Unenforced* upsert semantics                                       | Same as Flink                  |

On an internal table, use only the metadata keys `'uuid'`, `'timestamp'` and `'auth.<claim>'`. A `METADATA` column without `FROM` uses its column name as the key. Any other key stops the compile with an `Unknown metadata key` error, for example `'auht.sub'` or the Flink Kafka key `'offset'`. If you see that error, correct the key to one of the three supported keys.

Example (internal): An internal table managed by DataSQRL as a Kafka topic carries the `engine(kafka)` hint (see the `/manage-connector` skill):

```sql
/*+engine(kafka) */
CREATE TABLE Customer (
  customerid BIGINT,
  email STRING,
  ts TIMESTAMP_LTZ(3) METADATA FROM 'timestamp',
  PRIMARY KEY (customerid) NOT ENFORCED
);
```

The internal table does not need `WATERMARK` declaration. SQRL generates the watermark for it. 
Declare a `WATERMARK` explicitely on an internal table only when the user asks for one.

With `engine(kafka)`, `PARTITIONED BY (col, ...)` on an internal table without a `PRIMARY KEY` keys each record by those columns, both the records the server writes for mutations and the records the pipeline exports into the table, so records with the same key stay on one Kafka partition in order.
The key columns can be `uuid` or `auth` metadata columns, but not the `timestamp` metadata column.
The Flink source ignores that key and reads every column from the message value, so adding `PARTITIONED BY` to an existing internal table is safe: records written before the table had a key are still read, also when the topic is read again from the earliest offset.
This relies on the default `kafka-safe` connector. Do not switch internal Kafka tables to the plain `kafka` connector, which drops records that have no key.
Use `PARTITIONED BY` when records only need a Kafka key for partitioning and ordering. A `PRIMARY KEY` also keys the records, but it makes the table an upsert table (`VERSIONED_STATE`), and its upsert source drops records that were written without a key.

Example (external): An external table connects to a data system through a `WITH (...)` clause and declares its own `WATERMARK`:

```sql
CREATE TABLE kafka_json_table (
  user_id    INT,
  name       STRING,
  event_time TIMESTAMP_LTZ(3) NOT NULL METADATA FROM 'timestamp',
  WATERMARK FOR event_time AS event_time - INTERVAL '1' SECOND
) WITH (
  'connector' = 'kafka-safe',
  'topic'     = 'users',
  'format'    = 'flexible-json'
);
```

- Invoke the `/manage-connector` skill before writing or editing any table with a `WITH (...)` clause i.e. every external source and sink. This section covers the statement syntax only. Use that skill to decide which connector and format to use, the watermark rules for the source type, whether the schema belongs in a separate `_schema` table referenced with `LIKE`, and which values become `${VARIABLE}` references.
- With the `_schema` + `LIKE` source pattern, the `WATERMARK`, any `METADATA FROM '...'` column, and any computed (`AS ...`) column belong to the **connector table**, never the `_X_schema` table. Invoke the `/manage-connector` skill for those rules.

### File-based sources: watermarks & snapshot aggregation

File-based sources (`filesystem`, `iceberg`, `hudi`, `deltalake`) behave differently from Kafka streams.

**(A) Watermark column.** A file-based source whose data timestamp is not quasi-monotonic, or whose files do not arrive frequently, watermarks a computed `ingestion_time AS now()` column instead of a data column. The one exception to "prefer event time". The rule that decides this belongs to the source table: invoke the `/manage-connector` skill (Event-Time Processing → Watermarks on production file-based sources).

**(B) Complete-snapshot sources.** If a file source re-lists every object each cycle (e.g. S3 Inventory, full dumps), a global (non-windowed) `GROUP BY` **double-counts** — it counts each object once per snapshot. Aggregate each snapshot independently with a `SESSION` window over the `ingestion_time AS now()` column from (A), `PARTITION BY` the group key (read [SESSION Windows](guides/session-tvf.md) first): each snapshot's records arrive as one ingestion burst and form one session, so they are counted once. A short session gap (e.g. 1 minute) closes the window shortly after a snapshot finishes loading, while the much larger gap between snapshots keeps them in separate sessions.

**Wrong fixes:** a `PRIMARY KEY` on a filesystem source does **not** dedup (the source is append-only); even a correct `DISTINCT`-dedup mishandles deletions (an object disappears by absence in the next snapshot) and grows unbounded state.

## Definition statements

### Table definition

```
TableName := SELECT ... ;
```

Equivalent to a `CREATE VIEW` in SQL.

```sql
ValidCustomer := SELECT * FROM Customer WHERE customerid > 0 AND email IS NOT NULL;
```

A common pattern is stream enrichment with a temporal join:

```sql
-- Temporal join for stream enrichment — intermediate result uses _ prefix
_EnrichedOrders := SELECT o.*, c.name, c.email
  FROM Orders o
  JOIN Customer FOR SYSTEM_TIME AS OF o.event_time AS c
    ON o.customerid = c.customerid;

-- If the enriched table is exposed directly in the API, use a public name:
/** Orders enriched with customer details */
EnrichedOrders := SELECT o.*, c.name, c.email
  FROM Orders o
  JOIN Customer FOR SYSTEM_TIME AS OF o.event_time AS c
    ON o.customerid = c.customerid;
```

### Timestamp of a join result

For every join, decide the timestamp of the result: the time when the result row last changed. Choose it by the type of join:

| Join | Timestamp of the result |
|---|---|
| Temporal join (`FOR SYSTEM_TIME AS OF`) or interval join | The timestamp of the stream side. Each result row is an event at that time, and the join never changes it later. |
| Regular join (an inner or outer join without `FOR SYSTEM_TIME AS OF` or a time bound) | Reason about how the result row changes over time. In the common case, both sides change independently. The row then last changed at the later of the two times: `GREATEST(l.ts, r.ts)`. Give `GREATEST` one argument for each joined table that has a timestamp. A table without a timestamp, such as a table of fixed values, never changes, so it adds no argument. `GREATEST` returns `NULL` when one argument is `NULL`. In an outer join, wrap the timestamp of each side that can be missing in `COALESCE` with the timestamp of another side. For example, in a `LEFT JOIN`, write `GREATEST(l.ts, COALESCE(r.ts, l.ts))`. |

A regular join emits a new version of a result row each time either side changes. A row that keeps the timestamp of one side only looks out of date when the other side changes. API clients that sort or filter by that timestamp then get wrong results.

### DISTINCT operator

```
DistinctTbl := DISTINCT SourceTbl
               ON pk_col [, ...]
               ORDER BY ts_col [ASC|DESC] [NULLS LAST] ;
```

* Deduplicates a **STREAM** of changelog data into a **VERSIONED_STATE** table.
* The SQRL `DISTINCT` statement is not SQL `SELECT DISTINCT`.
* Hint `/*+filtered_distinct_order*/` (see hints) may precede the statement to push filters before deduplication for optimization.

**Use `DISTINCT` when the source table is a `STREAM` of updates to an entity that needs to be converted to a state table, i.e. changelog.** A `DISTINCT` statement adds a stateful operator and changes the semantics of the table.
Check the type of the source table before you write one:

| Source table | What to do |
|---|---|
| A `STREAM` that carries several records for the same key, for example an append-only change feed | Write the `DISTINCT` statement where a consumer needs a single version per entity, either the current one or the one valid at an event's timestamp in a temporal join. It turns the stream into `VERSIONED_STATE`. |
| A table that already declares a `PRIMARY KEY` with upsert semantics, for example an `upsert-kafka` source or an internal table with an engine hint and a primary key | Read the table directly. It is `VERSIONED_STATE` already, so a `DISTINCT` on that same key returns the same rows and only costs state. |

Read the `STREAM` directly where a consumer needs the changes themselves, such as a history endpoint, an aggregation over every update, an alert per change, or a stream-to-stream join. When both consumers exist, keep the `STREAM` and define the `DISTINCT` table, if needed, beside it, so each keeps its own semantics.

```sql
-- Intermediate dedup step (feeds into another table) — use _ prefix
_DistinctProducts := DISTINCT Products ON id ORDER BY updated DESC;

-- Final dedup result exposed directly in the API — use public name
/** Latest version of each product, deduplicated by id */
DistinctProducts := DISTINCT Products ON id ORDER BY updated DESC;
```

### Primary key columns

A table gets a primary key from a `PRIMARY KEY` in its `CREATE TABLE`, or from a `DISTINCT ... ON` or `GROUP BY` on the key columns. Such a table has the type `VERSIONED_STATE` or `STATE` (see [Type System](#type-system)).

Clean the primary key columns before the first table that has that primary key, and select them unchanged in every table that reads from that table, directly or through other tables.
For example, when `Customer` has the primary key `customer_id`, a later table selects `customer_id`, and never `TRIM(customer_id) AS customer_id`.

A function on a key column in such a later table (`TRIM`, `LOWER`, `REGEXP_REPLACE`, `CAST`, `NULLIF`) hides the key from the Flink planner. A function can turn two different keys into the same value, so the planner treats the result as a normal column, not as a key. Every join that reads the later table stores each full row in its state and finds a row by comparing all of its columns (`NoUniqueKey`), instead of finding it by its key. This makes the state larger and every update slower.
Columns that are not part of the key can be cleaned in any table.

These rules apply to entity data (see the `/manage-connector` skill, Entity Data), where each new record replaces the previous version of the same entity, such as a customer or an account.

**Writing entity data.** When the pipeline writes entity data into a table that other tables or projects read, clean the key before the `EXPORT`.
Such a table is a mutation table with a `PRIMARY KEY` (an internal table with an engine hint) or a Kafka sink with a `PRIMARY KEY`.
Every reader then receives the final key value and can select it unchanged.
Follow these steps:

1. Clean the key in a view, and keep only the rows whose cleaned key is not empty.
2. Make the cleaned key unique with `DISTINCT ... ON` the cleaned key.
3. Export the `DISTINCT` table into the table with the primary key.

In this example, `RawCustomerUpdate` is the source table the pipeline reads. It has no key, and its `customer_id` values can contain extra spaces or be empty.

```sql
/*+engine(kafka) */
CREATE TABLE Customer (
  customer_id STRING NOT NULL,
  email STRING,
  event_time TIMESTAMP_LTZ(3) NOT NULL METADATA FROM 'timestamp',
  PRIMARY KEY (customer_id) NOT ENFORCED
);

_CleanCustomerUpdate := SELECT NULLIF(TRIM(REGEXP_REPLACE(customer_id, '\s+', ' ')), '') AS customer_id,
                               email, event_time
                        FROM RawCustomerUpdate
                        WHERE NULLIF(TRIM(REGEXP_REPLACE(customer_id, '\s+', ' ')), '') IS NOT NULL;

_LatestCustomerUpdate := DISTINCT _CleanCustomerUpdate ON customer_id ORDER BY event_time DESC;

EXPORT _LatestCustomerUpdate TO Customer;
```

Step 2 is required.
It keeps the latest version of each key by `event_time`, and makes the cleaned key the upsert key of the exported query.
An `EXPORT` into a table declared with `CREATE TABLE` gets no generated `ON CONFLICT` clause, so when the upsert key of the exported query differs from the `PRIMARY KEY` of that table, Flink rejects the `EXPORT` with the error `The query has an upsert key that differs from the primary key of the sink table`.
A view that only cleans and filters a source without a key has no upsert key at all, so exporting it directly fails with this error. Export the `DISTINCT` table instead.

**Reading keys that arrive dirty.** When the writer is outside this project, for example an external client that calls a mutation endpoint, the pipeline cannot clean the key before it is stored.
Clean it in the first table after the mutation instead:

1. Declare the mutation without a `PRIMARY KEY`, so that each write is stored as an event with the key value exactly as the client sent it.
   A `PRIMARY KEY` on the raw key would make the raw value the key, and cleaning it in a later table would hide that key from the planner.
2. Clean the key in a view, and keep only the rows whose cleaned key is not empty.
3. Make the cleaned key unique with `DISTINCT ... ON` the cleaned key. Every later table reads this `DISTINCT` table.

```sql
/*+engine(kafka) */
CREATE TABLE CustomerUpdate (
  customer_id STRING NOT NULL,
  email STRING,
  event_time TIMESTAMP_LTZ(3) NOT NULL METADATA FROM 'timestamp'
);

_CleanCustomerUpdate := SELECT NULLIF(TRIM(REGEXP_REPLACE(customer_id, '\s+', ' ')), '') AS customer_id,
                               email, event_time
                        FROM CustomerUpdate
                        WHERE NULLIF(TRIM(REGEXP_REPLACE(customer_id, '\s+', ' ')), '') IS NOT NULL;

/** Current version of each customer, with the cleaned id as primary key */
Customer := DISTINCT _CleanCustomerUpdate ON customer_id ORDER BY event_time DESC;
```

Follow the same steps for an external source whose keys can arrive dirty.
When an external source's keys always arrive clean, read its key unchanged and skip the cleaning.

Clean the key in a view, as shown above, and not inside the `CREATE TABLE`.
Flink accepts a `PRIMARY KEY` only on physical columns, so a computed column such as `customer_id AS TRIM(raw_customer_id)` cannot be the key.

The `/*+primary_key(...)*/` hint does not fix this: it declares the key for DataSQRL, but does not deduplicate the data and is not visible to Flink.
When the hint is placed on a state table whose rows the query does not keep unique on the hinted columns, the compiler warns with `PRIMARY_KEY_NOT_UNIQUE`. Do not ignore this warning: replace the hint with `DISTINCT ... ON` the cleaned key.

### Function definition

```
FuncName(arg1 TYPE [NOT NULL] [, ...]) :=
  SELECT ... WHERE col = :arg1 ;
```

Arguments are referenced with `:name` in the `SELECT` query. Argument definitions are identical to column definitions in `CREATE TABLE` statements.

```sql
CustomerByEmail(email STRING) := SELECT * FROM Customer WHERE email = :email;
```

Declare each argument with the type of the column that it is compared with. This includes an argument that reads a JWT claim. Flink does not convert between numbers and strings, so comparing a number with a string fails the compile with `INCOMPARABLE_TYPES`. For a `BIGINT` column `customerId`, `CustomerById(id STRING NOT NULL) := SELECT * FROM Customer WHERE customerId = :id;` fails with ``Cannot compare parameter `id` of type STRING with BIGINT in `customerId = :id`. Declare the parameter as BIGINT``. Declare `id BIGINT NOT NULL` instead.

#### Accessing JWT payload

To access the JWT payload included in the Authorization HTTP header, you can use the `METADATA` expression within the function definition. The text after `auth.` is the name of a claim in the JWT payload:

* `'auth.val'` reads the top-level claim `val`.
* `'auth.org.id'` reads the field `id` of the object claim `org`. A path can go to any depth, for example `'auth.org.location.zip'`.
* A key can contain dots, at the top level and inside an object, for example the namespaced claim `https://example.com/org`. At each level, the server uses the longest key that it finds, and then follows the rest of the path. So `'auth.https://example.com/org_id'` reads a top-level claim, and `'auth.https://example.com/org.id'` reads the field `id` of the claim `https://example.com/org`. In the same way, `'auth.resource_access.com.example.app.roles'` reads the field `roles` of the key `com.example.app` inside the claim `resource_access`.
* A path can end on an array. In the SQRL script, declare the function argument with an `ARRAY<...>` type, for example `roles ARRAY<STRING> NOT NULL METADATA FROM 'auth.realm_access.roles'`.
* Array indexing does not work. For example, `'auth.realm_access.roles.0'` does not read the first role. The server treats it as a missing claim. To check for one item, read the full array and use `array_contains` in the query.
* Give each segment of the path a name. A key with an empty segment, such as `'auth.org.'` or `'auth.org..id'`, stops the compile with an `Invalid metadata key` or `Unknown metadata key` error.
* When the token has no claim at the path, a request fails with `403 Forbidden` for a `NOT NULL` argument. A nullable argument gets `null`.
* The server converts the claim to the type of the argument. A string converts like Flink's `CAST`: a BOOLEAN takes `true`, `t`, `yes`, `y` or `1` and `false`, `f`, `no`, `n` or `0` in any case, and an integer type takes a whole number or drops the fraction, as in `"1.9"` to 1. A number converts to a STRING as its text, and to an integer type without its fraction. A claim that does not convert, such as `"maybe"` for a BOOLEAN or a number out of the range of an INT, fails the query with `Value [maybe] can not be converted to BOOLEAN`.

In the example below, the JWT payload contains a val field, which is an integer.

```sql
AuthFilter(mySecretId BIGINT NOT NULL METADATA FROM 'auth.val') :=
  SELECT c.* 
  FROM Customer c 
  WHERE c.customerId = :mySecretId;
```

A script that reads a claim needs an auth provider in `engines.vertx.config`. This applies to a function argument and to a mutation column. The provider is an `auth` block with at least one issuer. The deprecated `jwtAuth`, or `oauthConfig` with `oauth2Options.site`, also gives a provider. Without a provider, the server checks no token. The compile then fails with the error `The script reads JWT claims (...), but engines.vertx.config has no auth provider.` If you see that error, add an `auth` block with the `/configure-sqrl` skill, and keep the `METADATA FROM 'auth.<claim>'` columns. The check also covers a claim function that a custom GraphQL schema leaves out. If the API must not expose that function, start its name with `_`. The `/*+no_query*/` hint does not help here, because it works only on tables.

### Relationship definition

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

### Column-addition statement

```
TableName.new_col := expression;
```

Must appear **immediately after** the table definition it extends, and may reference previously added columns of the same table. Cannot be applied after `CREATE TABLE` statements.


### Relation alias as ROW

A relation alias is the alias of any `FROM` item: a table, a view, a subquery or a CTE. Used by itself in a `SELECT` list, it produces one `ROW` value holding every column of that relation. The API exposes the column as a nested object. 
The compiler expands the alias to `CAST(ROW(c.col1, ...) AS ROW<...>)` from the relation's validated columns, so the alias replaces writing that cast by hand.

Examples:
```sql
TableName := SELECT o.id, c AS customer FROM Orders o JOIN Customer c ON o.customerid = c.customerid;
```

```sql
/** Orders with the customer as it was when the order was placed */
OrderWithCustomer := SELECT o.id, o.amount, o.event_time, c AS customer
  FROM Orders o
  JOIN Customer FOR SYSTEM_TIME AS OF o.event_time AS c
    ON o.customerid = c.customerid;
```

The `FOR SYSTEM_TIME AS OF` clause selects the customer version valid at `o.event_time`. The alias itself packs whichever row the join produced.

* The flink row carries every column of the relation, including its timestamp column. A `_`-prefixed column is stored inside the row and omitted from the API type.
* A column named like the alias takes precedence, and the alias then resolves to that column. Give the alias a name no column uses when you want the row.
* A bare alias, `SELECT customerid, c FROM Customer c`, names the column after the alias. `c AS customer` names it explicitly.
* The alias combines with `o.*`, works inside CTEs and subqueries, and works with `LEFT JOIN`, where the row stays non-null and every field inside it becomes nullable.
* Read a field back downstream with dot access: `SELECT x.id, x.customer.name FROM OrderWithCustomer x`.
* Copy a field out as its own column as well, `c.tier AS customer_tier`, when the API filters or sorts by it. The nested value is one JSON column in the database and carries no relationships or filter arguments of its own.

Read the [Stream Enrichment](guides/stream-enrichment.md) guide to choose between the whole-row alias, copied scalar columns, and a relationship.

### Passthrough definitions

Passthrough definitions allow you to bypass SQRL's analysis and translation, passing SQL queries directly to the underlying database engine.
This serves as a "backdoor" for SQL constructs that SQRL does not yet support natively.

Passthrough table, function, or relationship definition have a `RETURNS` clause in their signature that defines the result type of the query.

```
TableName RETURNS (column TYPE [NOT NULL], ...) := 
  SELECT raw_sql_query;
```

**⚠️ Important considerations:**
- SQL must be written in the exact syntax of the target database engine
- SQRL will not validate, parse, or optimize the query
- Only use when SQRL lacks native support for the required functionality
- Return type must be explicitly declared using the `RETURNS` clause
- Passthrough queries must be assigned to a database engine for execution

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

## Functions

SQRL supports the Flink 2.3-compatible built-in functions. It adds its own system functions and standard libraries (`stdlib`) of scalar, aggregate, table and process table functions. These functions keep the project code short and easy to read, and they are already tested.

Before you write logic that SQL alone cannot express, do these steps in this order:

1. Read [functions.md](functions.md) in full. It lists every system function group and every standard library with a one-line summary.
2. Open each `functions/<name>.md` file whose summary is related to the task, and read it in detail: its arguments, its output, and its examples.
3. Use a system function, or import a standard library function with `IMPORT stdlib.<library>.*`, when one does the job.
4. Combine these functions in SQL when no single function does the job.
5. Create a user defined function with the `/implement-udf` skill only when steps 1 to 4 give no solution.

A UDF that copies an available function adds Java code to maintain. It also hides the logic from the reader of the script. If you create a UDF, add a SQL comment above its first use. Name in it the functions that you checked.

## Interfaces

The tables and functions defined in a SQRL script are exposed through an interface.
The term "interface" is used generically to describe a means by which a client, user, or external system can access the processed data.
The interface depends on the configured engines: API endpoints for servers, queries and views for databases, and topics for logs.
An interface is a sink in the data processing DAG that's defined by a SQRL script.

How a table or function is exposed in the interface depends on the access type. The access type is one of the following:

| Access type              | How to declare               | Surface                                                                                              |
|--------------------------|------------------------------|------------------------------------------------------------------------------------------------------|
| **Query** (default)      | no modifier                  | GraphQL query / SQL view / log topic (pull)                                                          |
| **Subscription**         | prefix body with `SUBSCRIBE` | GraphQL subscription / push topic                                                                    |
| **No direct query**        | `/*+no_query*/` hint         | still **in** the interface, reachable through a relationship or an explicit function but cannot be queryable directly |
| **Not in the interface but intermediate step** | object name starts with `_`  | not exposed at all                                                                                   |

Example:

```sql
HighTempAlert := SUBSCRIBE
                 SELECT * FROM SensorReading WHERE temperature > 50;
```
Defines a subscription endpoint that is exposed as a GraphQL subscription or Kafka topic depending on engine configuration.
The assignment operator comes first and the `SUBSCRIBE` keyword comes after it (`Name := SUBSCRIBE SELECT ...`).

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

### `_` prefix vs. `/*+no_query*/` — different semantics, never interchangeable

* **`_` prefix** — the object is **not part of the interface at all**: no endpoint, no generated type, unreachable from any client. This is what pipeline intermediates use (dedup, enrichment, filter and join steps).
* **`/*+no_query*/`** — the object **is** part of the interface through relationship but it cannot be queryable directly. Use it for a table clients reach only through a relationship from its parent.

```sql
-- Clients reach Purchase only through Order, so it has no query endpoint of its own.
/** A line of a purchase order, with its total price (quantity times unit price). */
/*+no_query */
Purchase := SELECT *, quantity * unit_price AS total_price FROM sources.Purchase;
Purchase.offering := SELECT * FROM Offering o WHERE o.offering_id = this.offering_id LIMIT 1;
Purchase.customer := SELECT * FROM Customer c WHERE c.customer_id = this.customer_id LIMIT 1;

/** The lines of one purchase order, sorted by offering id. Empty when no order has this id. */
Order(order_id STRING NOT NULL) := SELECT * FROM Purchase WHERE order_id = :order_id ORDER BY offering_id ASC;
```

Applying `no_query` to a `_`-prefixed table is illogical. Pick one: `_` for a pipeline intermediate, `no_query` for an interface object that must not have its own query endpoint.

### CREATE TABLE

CREATE TABLE statements that define an internal data source are exposed as topics in the log, or GraphQL mutations in the server.
The input type is defined by mapping all column types to native data types of the interface schema. Computed and metadata columns are not included in the input type since those are computed on insert.

## EXPORT statement

```
EXPORT source_identifier TO sinkPath.QualifiedName ;
```

* `sinkPath` maps to a connector table definition when present, or one of the **built-in** sinks:
    * `print.*` – stdout
    * `logger.*` – uses the logger that the `compiler.logger` setting in `package.json` selects: `print` (stdout, the default), `none` (the compiler drops the export), or the name of a configured engine such as `kafka` (a topic). In DataSQRL Cloud, `logger.alerts` raises alerts only with `print` (see *Alerts in DataSQRL Cloud*)
    * `log.*` – topic in configured log engine

```sql
EXPORT CustomerTimeWindow TO print.TimeWindow;
EXPORT MyAlerts          TO log.AlertStream;
```

An export may also target one table in another script, for example `EXPORT CustomerSubset TO connectors.sinks.CustomerExport;`. The target must be either an external connector table or an engine-managed internal table.

An export can also write into a table that its own query reads, for example an event table where each step reads one kind of event and writes the next. Make sure that the loop stops: follow each kind of row through every export into the table, and make sure that no path leads back to a kind that an earlier step reads. With a `PRIMARY KEY`, make sure that each step writes a new key. A step that writes the key of the row that it reads replaces that row, and the loop can delete it.

```sql
-- Stops: reads PLACED and writes CONFIRMED into the same mutation table.
_Confirmed := SELECT order_id, 'CONFIRMED' AS status, event_time
              FROM OrderEvents WHERE status = 'PLACED';
EXPORT _Confirmed TO OrderEvents;
```

A query that writes rows that pass its own filter again never stops. Two steps such as `PLACED` → `CONFIRMED` and `CONFIRMED` → `PLACED` also never stop. The compiler does not detect either case. For the rule and for the choice between a mutation table and an external `kafka-safe` table, see Feedback loops in the `/configure-sqrl` skill (`kafka.md`).

### Alerts in DataSQRL Cloud (`logger.alerts`)

Use this export when the requirements ask for an alert in DataSQRL Cloud: an alert that shows on the Alerts page, or that goes to Slack or email. Every row that the exported table inserts or updates raises an alert named `custom:<name>` on the deployment, where `<name>` is the row's `name` value.

The compiler handles `logger.alerts` like any other logger sink: it prints each row to stdout. Only DataSQRL Cloud reads these lines and raises the alerts. A local `run` or `test` only prints the rows, and it does not check the columns.

```sql
_SensorAlerts := SELECT 'high-temp' AS name,
                        'WARN' AS level,
                        CONCAT('sensor ', CAST(sensorid AS STRING), ' at ', CAST(temperature AS STRING)) AS message
                 FROM SensorReading WHERE temperature > 95;
EXPORT _SensorAlerts TO logger.alerts;
```

* Select exactly the columns `name STRING NOT NULL, level STRING, message STRING`, in that order. DataSQRL Cloud fails the deployment for any other columns, and the local compile does not check them.
* Make `name` not null. Use a literal, a `CASE` with an `ELSE` literal, or `COALESCE(..., 'literal')`.
* Keep `name` stable, for example `high-temp`. Each distinct name is its own alert, so put the changing values, such as an id or a measurement, in `message`. Use no comma in `name`. Keep `name` and `message` on one line: wrap each text column from the data in `REGEXP_REPLACE(column, '[\r\n]', ' ')`. A line break splits the output line, and DataSQRL Cloud then loses the alert or raises a fake alert.
* Set `level` to `NOTICE`, `WARN` or `ERROR`. A null or unknown level becomes `NOTICE`.
* Filter the table to the rows where the alert condition is true. Every row raises an alert, so never export a metric table or a full stream.
* For a threshold on a count or a sum, such as "more than 10 readings for one sensor", count in a time window with `TUMBLE`. A plain `GROUP BY` changes its row for each new record, so the counts 11, 12 and 13 raise three alerts. A `TUMBLE` window gives one row for each sensor and window, so it raises one alert.
* Write the sink as `logger.alerts`, in lowercase. Any other logger name, for example `logger.HighTemp`, only writes log lines and raises no alert.
* Keep the `compiler.logger` setting in `package.json` at `print`, the default. With `none`, the compiler drops the export without a warning, and no alert is raised.
* Use a `_` prefix on the alert table, so that it does not become an API query.
* Test the alert condition with a `/*+test */` table that selects from the alert table (see *Testing*). The export itself writes only to stdout.


## Hints

Hints live in a `/*+ ... */` comment placed **immediately before** the definition they apply to.

| Hint                        | Form                                                                       | Applies to     | Effect                                                                                                                                                                             |
|-----------------------------|----------------------------------------------------------------------------|----------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **primary_key**             | `primary_key(col, ...)`                                                    | table          | declare the key when the compile fails with `Could not determine primary key for table [...]`; does not deduplicate (see Primary key columns)                                                                                             |
| **index**                   | `index(type, col [ASC\|DESC], ...)` <br/> Multiple `index(...)` can be comma-separated | table          | replaces automatic index selection for this table. `type` ∈ `HASH`, `BTREE`, `PBTREE`, `TEXT`, `VECTOR_COSINE`, `VECTOR_EUCLID`; `DESC` is supported only for `BTREE` and `PBTREE`. <br />`index` *alone* disables all automatic indexes, except the row-time index of a table behind a paginated query |
| **partition_key**           | `partition_key(col, ...)`                                                  | table          | define partition columns for sinks that support partitioning                                                                                                                       |
| **vector_dim**              | `vector_dim(col, 1536)`                                                    | table          | declare fixed vector length. This is required when using vector indexes.                                                                                                           |
| **query_by_all**            | `query_by_all(col, ...)`                                                   | table          | generate interface with *required* filter arguments for all listed columns                                                                                                         |
| **query_by_any**            | `query_by_any(col, ...)`                                                   | table          | generate interface with *optional* filter arguments for all listed columns                                                                                                         |
| **no_query**                | `no_query`                                                                 | table          | prevent the table from being directly queryable but reachable through relationships and explicit functions (see *Interfaces*)                        |
| **insert**                  | `insert(type)`                                                             | table          | controls the way how mutations will be written to their target sink. `type` ∈ `SINGLE` (default), `BATCH`, `TRANSACTION`                                                           |
| **ttl**                     | `ttl(duration)`                                                            | table          | specifies how long the records for this table are retained in the underlying data system before it can be discarded. Expects a duration string with a unit between minute and day, e.g. `30 min`, `36 hours`, `14 days`. Disabled by default. |
| **cache**                   | `cache(duration)`                                                          | table          | how long the results retrieved from this table can be cached on the server before they are refreshed. Expects a duration string like `10 seconds`. Disabled by default.            |
| **filtered_distinct_order** | flag                                                                       | DISTINCT table | eliminate updates on order column only before dedup                                                                                                                                |
| **engine**                  | `engine(engine_id)`                                                        | table          | on a table definition, select the engine that computes the table, such as `flink` or `postgres` (see [Where a table runs](#where-a-table-runs)). On a `CREATE TABLE`, name the engine that manages the internal table, such as `kafka` (see [CREATE TABLE](#create-table-internal-vs-external)). `exec` is a deprecated alias of `engine` |
| **maintenance**             | `maintenance(type)`                                                        | table          | table maintenance for engines that support it. `type` ∈ `NONE`, `REGULAR`; `REGULAR` on an Iceberg table adds the `iceberg-maintenance` connector options |
| **row_count**               | `row_count(count)` or `row_count(col, ..., count)`                         | table          | estimated total row count (e.g. `1e6`), or the number of distinct values for the listed column combination. Index selection uses both: a table with a total row count of at most 100 (`small-table-row-limit` of the `postgres` engine) gets no automatic index, and a distinct count tells how many rows an equality on those columns matches and which columns are worth an index (see "Distinct counts" in [Indexes for API Queries](guides/api-query-indexes.md)) |
| **test**                    | `test` or `test(no_rows)`                                                  | table          | marks test case, only executed with `test` command.                                                                                                       |
| **workload**                | `workload`                                                                 | table          | retained as sink for DAG optimization but hidden from interface                                                                                                                    |

Multiple hints are comma-separated inside one comment. This example configures the vector length and a vector index for the `SensorTempByHour` table:

```sql
/*+vector_dim(embedding, 1536), index(VECTOR_COSINE, embedding) */
SensorTempByHour := SELECT ... ;
```

SQL matches column names case-sensitively, but hints do not. A plain column name in a hint matches the column with the same name, ignoring case, so `primary_key(CUSTOMERID)` matches `customerId`. A name in backticks only matches the column with exactly that name. When a table has columns whose names differ only in case, such as `cnt` and `CNT`, a plain name fails the compile with `matches columns that differ only in case`: write the name in backticks, like ``index(BTREE, `CNT`)``, or rename one of the columns. The required columns of a tag in `compiler.tags` match the same way.

For choosing between `query_by_all` (required filter arguments) and `query_by_any` (optional filter arguments) when designing table access, invoke the `/design-api` skill (Table Hints for Table Access).

### Where a table runs

The compiler runs each table in Flink or in the database, and picks the cheaper of the two. The `engine` hint replaces this choice for one table:

- `/*+engine(flink) */`: Flink engine computes the rows when the data arrives. When the API reads the table, Flink writes the rows to a Postgres table, and the compiler can index its columns.
- `/*+engine(postgres) */`: Postgres engine stores no rows for the table. When the API reads the table directly, the compiler creates a view with the query of the table. Otherwise, it copies the query into each served query that reads the table. Postgres computes the rows on every request.

The database computes a table only if it can run every function that the table calls. Postgres runs the SQL standard functions, such as `UPPER`, and the functions that DataSQRL translates for Postgres, such as `TRANSLATE`. It cannot run any other function, such as a UDF (scalar, aggregate, table or process table function) or `JSON_QUOTE`, so the compiler computes a table that calls one in Flink, even if the database would be cheaper. With Iceberg, every engine that queries the table, such as DuckDB, has to run the function.

A query function, a relationship or a test table always runs in the database, and so does a table with `/*+engine(postgres) */`. If one of them calls a function that the database cannot run, the compile fails with `Could not find execution stage for [...]`, and the stage analysis below the error names the function: `Stage [postgres] does not support capabilities: [JSON_QUOTE (function)]`. Call the function in a table that Flink computes, and read its result column in the query function or test table (see [Filters in API queries](#filters-in-api-queries)).

Some functions run in Postgres only with some arguments. With another argument, the compile fails with an error that names the function, such as `Postgres can only run DATE_FORMAT with a literal pattern`: compute the call in a table with `/*+engine(flink) */`. `DATE_FORMAT` needs a `TIMESTAMP` or `TIMESTAMP_LTZ` value and a literal pattern without week-based fields, eras or time zones, and `SHA2` needs a hash length of 224, 256, 384 or 512.

Postgres reads the regex of `REGEXP`, `REGEXP_EXTRACT`, `REGEXP_EXTRACT_ALL` and `REGEXP_REPLACE` as a Postgres regular expression, not as a Java one, and the compiler does not convert it: `\b` is a backspace (Postgres writes a word boundary as `\y`), `\p{L}` is an error, and `a|ab` matches `ab`, not `a`. If the regex relies on Java's behavior, compute the function in a table with `/*+engine(flink) */`. Postgres does not run `REGEXP_COUNT`, `REGEXP_INSTR` and `REGEXP_SUBSTR`.

DuckDB runs `ROUND` and `TRUNCATE` of a `DECIMAL` to digits from a column, but fails the whole query when a rounded value needs more integer digits than the `DECIMAL` type of the value has, also inside a `CAST` to a wider type: `ROUND(amount, 0)` of 9999999.999 in a `DECIMAL(10, 3)` raises `Conversion Error: Casting value "10000000" to type DECIMAL(10,3) failed`. If the data can round up to the next power of ten, cast the value to a `DECIMAL` with one more integer digit before the call, such as `ROUND(CAST(amount AS DECIMAL(11, 3)), digits)`.

A table definition accepts only an enabled engine that can compute a table:

| Engine     | Engine type |
|------------|-------------|
| `flink`    | `process`   |
| `postgres` | `database`  |
| `iceberg`  | `database`  |

The hint also accepts the engine type like `engine(database)`, but compiler selects the engine. Use the engine name. Other engines, such as `kafka`, `vertx`, `duckdb` or `snowflake`, cannot compute a table. For what each engine does and when to enable it, see the `/configure-sqrl` skill.

Leave the choice to the compiler, unless a table needs an index that the compiler cannot give it. A served query can use an index only on rows that the database stores. A table that runs in Postgres stores no rows, so no index can serve a column that it computes, such as a `CONCAT_WS` text for `text_search` or a `CAST` value for a filter. In that case, add `/*+engine(flink) */` to the table: Flink computes the column ahead of time, and Postgres stores it in a table that can have an index. The hint also moves every table that this table reads into Flink, because a table in Flink can read only from Flink or Kafka. So the hint costs Flink state for this table and for each upstream table that ran in Postgres before, plus one more database table. Read the `Stage:` lines of the upstream tables after the compile.

After compile, read the `Stage:` line of the table in `pipeline_explain.txt` in the build folder to see which engine computes it.

Put the `engine` hint on a table definition. An API function always runs in the database, so `engine(flink)` on a function fails with `Provided execution stages could not be found or are not configured`.
A table in Postgres cannot feed a table in Flink. Pinning such a table to `postgres` fails with `Could not find execution stage for [table ...]`.

### Filters in API queries

DataSQRL creates the database indexes for the tables that the API queries. The database (Postgres) can use an index only when the filtered column stands alone in the comparison, so write every served query in the following form:

- Compare the bare column: `customer_id = :customerId`.
- Do a type conversion or a derived value in a table that Flink computes, then filter on the result: add `/*+engine(flink) */` to the table, select `CAST(c.customer_id AS STRING) AS customer_id` in it, and filter on `customer_id = :customerId`. A table that runs in the database (an `engine(database)` hint, or the planner's choice) is copied into the served query, so its `CAST` ends up in the filter again. A function on the column in the filter, such as `CAST(customer_id AS STRING) = :customerId` or `LOWER(email) = :email`, makes the database read the whole table.
- Put arithmetic on the parameter side: `day_index = :day - 1`.
- In a `JOIN`, put the table that the `WHERE` clause filters with a parameter first. With the other order, the database reads every row of the table that the `WHERE` clause does not filter. Write `FROM AccountOwners o JOIN Orders c ON c.customer_id = o.customer_id WHERE o.account_id = :accountId`, not `FROM Orders c JOIN AccountOwners o ON o.customer_id = c.customer_id WHERE o.account_id = :accountId`.
- To filter on another table, put `EXISTS (...)` or `IN (SELECT ...)` in the `WHERE` clause and combine it with the other conditions by `AND`: `FROM Orders c WHERE EXISTS (SELECT 1 FROM AccountOwners o WHERE o.account_id = :accountId AND o.customer_id = c.customer_id)`. When the subquery compares with the outer columns only by `=`, the compiler indexes both tables, so the database can start from either one. With `NOT EXISTS (...)`, `NOT IN (SELECT ...)`, or a subquery that is part of an `OR`, the database reads every row of the outer table that the other conditions leave.

The compiler creates no index for a filter that wraps its column in an expression, and warns `The filter ... cannot use an index on table ...`, with the fix. It does not warn about the order of the tables in a `JOIN`.

### Indexes for API queries

The compiler selects the indexes for the tables that the API queries. An `index` hint replaces the automatic index selection for its whole table, so a hint that one query does not need can remove the indexes that other queries need. Leave the index selection to the compiler. Read [Indexes for API Queries](guides/api-query-indexes.md) and fix the query only in these cases:

- The requirements, the plan or a review issue name a slow query or an index.
- The compiler warns that it "Created the maximum of" indexes for a table, or names "a single-column index for each filtered column". This includes the warning that query filter patterns "have no supporting index and require a full table scan". Read "Index warnings" in the guide to decide whether the warning needs a query change, an `index` hint, or no change.


### Constraints and mutual exclusions

**Never combine `/*+no_query*/` with a `_`-prefixed name.** They are used for different purposes (see *Interfaces*): `_` removes the object from the interface entirely and it is used for intermediate processes. On the other hand, table with `no_query` hint cannot be queried directly while is accessible through relationship from other tables.

**`query_by_all` / `query_by_any` need a queryable table.** They generate interface filter arguments, so they are meaningless on a `_`-prefixed table.


### Testing

A `/*+test */` hint in front of a table definition marks a test case: the table is only executed by the `test` command (ignored otherwise), and its result is snapshotted in the configured `snapshot-folder`. Invoke the `/test-sqrl` skill (Writing Tests) for what a test table must satisfy (deterministic `ORDER BY`, predictable columns, the `_`-alias for sort-only columns) and for running tests and snapshots.

## NEXT_BATCH

```sql
NEXT_BATCH;
```

For batch pipelines, use `NEXT_BATCH` to split processing into sequential sub-batches; the next batch runs only when the prior one succeeds. Current SQRL code permits `NEXT_BATCH` only when `enabled-engines` is exactly `["flink"]`.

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

## Pipeline design rules
- Do not combine event time with processing time. Prefer event time for consistency and reproducible results. (Exception: file-based sources may use an ingestion-time `now()` column as the watermark — invoke the `/manage-connector` skill and see Event-Time Processing section.)
- Use Flink 2.3-compatible SQL syntax and table-valued functions (e.g. for time windows)
- Execute as much processing as possible on append-only `STREAM` tables
- Use temporal joins (`FOR SYSTEM_TIME AS OF`) and interval joins when possible
- A temporal join gives each event at most one row for each key. When an event needs all rows of a table as of its time, follow the [All Rows as of the Event Time](guides/as-of-collections.md) guide. A regular join gives the current rows, so old results change later.
- Move stateful operations (global aggs, inner joins) to end of pipeline
- Use Flink time window aggregation when requirements specify time intervals (e.g. "aggregate x by day")

```sql
SensorAvg := SELECT sensorid, window_time AS time_hour,
  AVG(temperature) AS avg_temp
FROM TUMBLE(TABLE SensorReading, DESCRIPTOR(event_time), INTERVAL '1' HOUR)
GROUP BY sensorid, window_start, window_end, window_time;
```

## Comments & Doc-strings

* `--` single-line comment; write it on its own line, never trailing at the end of a statement
* `/* ... */` multi-line comment
* `/** ... */` **doc-string**: attached to the next definition. When DataSQRL generates the GraphQL schema, the doc-string becomes the GraphQL description of the query, mutation, subscription or relationship field, and of the type that the definition creates. For a queryable table, a function or a `CREATE TABLE` mutation, it also becomes the description of its generated REST (OpenAPI) operation and MCP tool. With a custom schema, the descriptions in that schema replace the doc-strings (see `/design-api`, API Descriptions).

How DataSQRL publishes a doc-string:

* A function or relationship that returns the rows of an existing table (`SELECT * FROM T ...`) uses the type of `T`. Its doc-string describes only the field.
* A definition without a doc-string takes the doc-string of its base table as its type description. This includes a hidden `_` table.
* A `CREATE TABLE` doc-string describes the type, the generated query and the mutation.
* A `# Columns:` section describes the columns of the type that the definition creates. A `# Arguments:` section describes the arguments of a function. Each section has one `- name: text` line for each column or argument. A column note becomes the GraphQL field description and the field description in the REST response schema. An argument note becomes the GraphQL argument description and the MCP parameter description.
* A line indented under a column describes a field nested in it, to any depth: the fields of a `ROW` column, or of the rows of an `ARRAY<ROW<...>>` column (e.g. `- address: ...` and below it `  - street: ...`).

```sql
/** A registered person.
# Columns:
- email: Email address. Null when the person gave none.
*/
Person := SELECT name, email, age FROM sources.Person;

/** The people of one age, sorted by name.
# Arguments:
- age: Age in whole years.
*/
PersonByAge(age INT NOT NULL) := SELECT * FROM Person WHERE age = :age ORDER BY name;
```

Write each doc-string for the API consumer, who sees only the API, and this includes the doc-string of a `_` table. State what the object is and what it returns: its key, its order, and when the result is null or empty. Describe the behavior the consumer sees, such as "only the latest version of each order", and leave out how the pipeline computes it. For a `CREATE TABLE`, describe the record it holds, because the same text describes the query and the mutation.

Put requirement IDs and other maintainer notes in `--` or `/* */` comments.

### Tags in doc-strings

When the package configuration defines tags under `compiler.tags`, the `@name` and `@name=value` words in a doc-string are tags that the compiler validates (see the [configuration documentation](https://docs.datasqrl.com/docs/configuration#tags-compilertags)):

* Use only the tags and values defined in `compiler.tags`. A boolean tag is written `@name`; an ordered tag needs a value, e.g. `@pii=raw`.
* A table inherits the tags of every table it reads, including joined and subquery tables. A public table or function must repeat each inherited tag in its doc-string with the same or a higher value, or the compile fails. Copy the tags from the compile error's `inherited from [...]` tables. Hidden tables, relationships and test tables carry their inherited tags without declaring them.
* Tags in `# Columns:` notes, including nested ones, count toward the whole table.
* A tag with `required-columns` in `compiler.tags` requires those columns, with a compatible type, in every table that carries the tag, including hidden tables and tables that are only written into. Keep the column in the `SELECT`, or declassify the tag when the requirements allow it.
* A `CREATE TABLE` that `INSERT INTO` or `EXPORT` writes into must declare the tags of the written data when other tables read it, it is an internal table with an `engine` hint (e.g. an Iceberg or Kafka table in a separate script), or it has a data contract.
* To drop or lower an inherited tag, e.g. for an aggregate that no longer contains personal data, add `/*+declassify(tag, ...) */` and declare the lower value or none. Only declassify when the requirements say the data allows it.

## Validation rules

The following produce compile time errors:

* Reserved SQL keywords used as identifiers without escaping as column names (`value`, `timestamp`, `time`, `date`, `upper`, `lower`, `from`) or as table names (`Order`, `Group`, `Value`, `Key`, `Table`, `Index`, `Row`, `User`, `Transaction`, `Schema`). Use descriptive alternatives instead: `event_value`, `event_timestamp`, `upper_bound`; `ClinicalOrder`, `PatientGroup`, `AccountTransaction`.
* Duplicate identifiers (tables, functions, relationships).
* Overloaded functions (same name, different arg list) are **not** allowed.
* Argument list problems (missing type, unused arg, unknown type).
* A comparison of a number with a string, such as `customerid = '1'` (`INCOMPARABLE_TYPES`: `Cannot compare BIGINT with CHAR(1) in ...`). Flink does not convert one into the other. Write `customerid = 1`, or cast one side to the type of the other, such as `CAST(external_id AS BIGINT) = id`. For a function argument, declare it with the type of the column (see Function definition).
* `DISTINCT` must reference existing columns; `ORDER BY` column(s) must be monotonically increasing.
* An `ORDER BY` column that does not also appear in the `SELECT` list — in any table definition, including `/*+test*/` tables (`All sort columns must be part of the SELECT clause`. The `/test-sqrl` skill shows how to sort by a column you do not want in the result).
* Basetable inference failure for relationships.
* Malformed or invalid hints (wrong delimiter, other text in the hint block that is not a hint, invalid arguments to a known hint such as `ttl`, or more than one `query_by_*` or `no_query` hint on a table).
* A column name in a hint that matches no column, or that matches several columns whose names differ only in case (see Hints).
* Tag violations when `compiler.tags` is configured (see Tags in doc-strings above).
* A statement without its terminating `;` before the next definition (`Missing ';' at the end of the statement`, reported where the `;` belongs). Both statements are still compiled.

An unknown hint name is **not** an error: the compiler prints the warning `Unrecognized hint: [<name>]` and drops the hint, so a misspelled hint has no effect. Check the compile output for this warning after adding a hint.

A compile reports all errors of the script at once, each with its position, so fix all of them before you compile again. It leaves out the errors that only follow from another error:
* A table, column or function whose definition failed is not reported again as not found where it is used. A failed column is recognized by its name, so no table is reported as missing a column of that name until you fix its definition.
* After an `IMPORT package.*` whose package cannot be loaded, no table or function is reported as not found.
* The tables imported from a script that fails to parse report only the script's parse errors.
* A statement that adds a column to, exports or inserts into a table whose definition failed is skipped, as is a passthrough definition (`RETURNS`) whose query reads from it.
* After a `USE` statement fails, the rest of the script is skipped. In an imported script, that is the rest of that script, and of the importing script too if the script is imported inline (`IMPORT package.script.*`).

So a fix can bring up new errors in the statements that were skipped or used the failed object. Compile again until no errors are left.

## Additional pattern guides
For additional patterns, read these guides:
* [Stream Enrichment](guides/stream-enrichment.md): How to enrich a data stream with dimensional information or state consistently, and how to carry the whole dimension row as one nested object.
* [All Rows as of the Event Time](guides/as-of-collections.md): How one event reads all rows of a small table, such as rules, configuration or members, as they were at the event time. Read it before you plan or write a join without an equality on the full key, or a UDF that reads many rows of a table.
* [Config Templating](guides/templating.md): How to use variables in SQRL scripts for templating that gets substituted at compile time with mustache engine.
* [Indexes for API Queries](guides/api-query-indexes.md): How the compiler selects indexes, and how to check and fix the indexes of a slow API query. Read it only in the cases that Indexes for API queries names.
* [SESSION Windows](guides/session-tvf.md): The `SESSION` TVF for window aggregation has limitations and quirks. Always read this guide before implementing `SESSION` windows.
