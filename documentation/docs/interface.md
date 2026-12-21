---
title: "Designing the Interface"
description: "Design the GraphQL, REST, and MCP APIs and the data lake and database views that DataSQRL generates from a SQRL script, including mutations and subscriptions."
---

# Designing the Interface

Based on the SQRL script, DataSQRL generates the interface for the compiled data pipeline. DataSQRL supports the following interfaces:

* Data Lake and Database Views
* GraphQL (Mutations, Queries, and Subscriptions)
* MCP (Tools)
* REST (GET and POST)

For data lake and database views, DataSQRL generates view definitions as deployment assets in `build/deploy/plan` which can be queried directly.

The compiler also writes [data contracts](#data-contracts) for the tables that the pipeline reads, writes, and publishes, and checks the contracts that the project provides.

The last three are APIs that can be invoked programmatically. Every compiled API model uses the GraphQL execution model.
The `protocols` [compiler configuration](configuration.md#compiler-compiler) controls which public API protocols the server exposes.

## Data Lake and Database Views

For data lake and database views, each visible table defined in the SQRL script is exposed as a view or physical table depending on the pipeline optimization. The mapping between visible tables in the SQRL script and exposed tables in the interface is 1-to-1.

We recommend generating unique table names for the physical tables by configuring a table-name suffix in the [connector configuration](configuration-default), e.g. by configuring the `table-name` for `postgres` or the `catalog-table` for `iceberg` to `${sqrl:table-name}_MY_SUFFIX` . This separates views from physical tables to provide modularity and support updates without impacting downstream consumers. 

## Data Contracts

A data contract describes a table that the pipeline shares with other systems: its columns, their types, its keys, and its tags. DataSQRL reads and writes data contracts in the [Open Data Contract Standard](https://bitol-io.github.io/open-data-contract-standard/) (ODCS) v3 format.

The compiler does two things with data contracts:

* It **generates** a contract for the tables the deployed pipeline reads and writes, and for the tables it publishes in a table-format engine such as Iceberg.
* It **checks** the contracts that the project provides against the `CREATE TABLE` statements they describe. The compilation fails if a table and its contract differ.

Contracts are optional. A project without contract files compiles as before and still gets the generated contracts.

### Generated Contracts

The compiler writes up to three files to `build/deploy/contracts`:

| File                | Tables                                                                                                                                                                             |
|---------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `sources.odcs.yaml` | The tables that the pipeline reads: every `CREATE TABLE` that the deployed pipeline reads from, including mutation tables.                                                         |
| `sinks.odcs.yaml`   | The tables that the pipeline writes with `EXPORT` or `INSERT INTO`, including the topics of `EXPORT … TO log.<name>`. The `print` and `logger` sinks are left out.                 |
| `<main>.odcs.yaml`  | The public tables of the project: the visible tables and views that land in a table-format engine such as Iceberg. The file is named after the main script, e.g. `pipeline.odcs.yaml` for `pipeline.sqrl`. |

Which tables are in these files:

* Only tables that the deployed pipeline uses. A table that nothing reads has no contract, and neither do [test tables](sqrl-language#testing) and the tables that only tests read.
* A table that the pipeline reads and writes is in both `sources.odcs.yaml` and `sinks.odcs.yaml`.
* A table in PostgreSQL has no contract, because PostgreSQL serves the API of the deployment and other systems don't query it. A subscription has none either, because it is internal to the deployment. To publish such data under a contract, define a `CREATE TABLE` for the target, such as a Kafka topic, and `EXPORT` to it.
* Hidden tables that land in a table-format engine have no contract.
* A table is listed under the name of its `CREATE TABLE`. Two different tables of the same name, such as tables of two scripts, are both listed. In a project with contract files, the compiler warns about them, because a consumer that finds a schema object by its name cannot tell them apart.
* A file without tables is not written. If the main script is named `sources.sqrl` or `sinks.sqrl`, the public tables are written into that file.

Each table is one schema object of the contract:

```yaml
apiVersion: v3.2.0
kind: DataContract
id: sources
name: sources
version: 1.0.0
schema:
- name: Products
  physicalName: shop-products
  physicalType: topic
  logicalType: object
  description: Products of the shop
  tags:
  - classification=internal
  properties:
  - name: id
    logicalType: integer
    logicalTypeOptions:
      format: i64
    physicalType: BIGINT
    required: true
    primaryKey: true
    primaryKeyPosition: 1
  - name: price
    logicalType: number
    physicalType: "DECIMAL(10, 2)"
```

* The properties are the **physical columns** of the table. Metadata columns and computed columns are not part of a contract.
* `required` is `true` for a `NOT NULL` column or field, and absent otherwise.
* `primaryKey` and `partitioned`, with their positions, are the declared `PRIMARY KEY` and `PARTITIONED BY` of a `CREATE TABLE`.
* `description` is the doc string of the table, and the documentation of the column.
* `physicalName` and `physicalType` say what stores the table. For a `CREATE TABLE`, the name is the `topic`, `table-name`, `catalog-table`, or `path` option of the connector, and the type is `topic`, `table`, or `file`. For a public table, the name is the name of the table or view in the engine, and the type is `table` or `view`. The properties of a public table that the pipeline writes are the columns as the engine stores them.
* `tags` and `classification` are described [below](#tags-and-classification).

The schema object of a table that has a contract in the project is the provided one, with all its fields. All other schema objects are generated.

#### Type Mapping

| Column type                          | `logicalType`              | `logicalTypeOptions`                    |
|--------------------------------------|----------------------------|-----------------------------------------|
| `BOOLEAN`                            | `boolean`                  |                                         |
| `TINYINT`, `SMALLINT`, `INT`, `BIGINT` | `integer`                | `format`: `i8`, `i16`, `i32`, `i64`     |
| `DECIMAL(p, s)`                      | `number`                   |                                         |
| `FLOAT`, `DOUBLE`                    | `number`                   | `format`: `f32`, `f64`                  |
| `CHAR(n)`, `VARCHAR(n)`, `STRING`    | `string`                   | `maxLength`: `n` (not for `STRING`)     |
| `BINARY`, `VARBINARY`, `BYTES`       | `string`                   | `format`: `binary`                      |
| `DATE`                               | `date`                     |                                         |
| `TIME`                               | `time`                     |                                         |
| `TIMESTAMP`, `TIMESTAMP_LTZ`         | `timestamp`                | `timezone`: `false`, `true`             |
| `INTERVAL`                           | `string`                   |                                         |
| JSON                                 | `object`, without properties |                                       |
| Vector                               | `array` of `number`        |                                         |
| `ROW`                                | `object`, with `properties` |                                        |
| `ARRAY`, `MULTISET`                  | `array`, with `items`      |                                         |
| `MAP`                                | `map`, with `map.key` and `map.value` |                              |

`physicalType` is the column type as Flink writes it, such as `DECIMAL(10, 2)` or `TIMESTAMP_LTZ(3)`. It keeps what ODCS has no field for, like the precision of a decimal.

These are the types of ODCS v3.2, which the compiler reads and writes. Older versions have fewer types: v3.0 has no `timestamp` and `time`, and only v3.2 has `map`. A contract with an older `apiVersion` is rejected and has to be converted to v3.2.0 first.

#### Tags and Classification

When [tags](configuration#tags-compilertags) are configured, a contract lists them without the `@`: `gdpr` for a boolean tag and `pii=raw` for a tag with a value.

* The tags of a schema object are the tags of the table.
* The tags of a property are the tags in the documentation of that column, except the classification.
* The tag named `classification` is the ODCS `classification` of a property when its column declares it. The classification of the table is the `classification=<value>` tag of the schema object, because ODCS has the field only on properties. Tags count toward the whole table, so a table with one `confidential` column is `confidential`.

### Providing Contracts

To check a table against a contract, put the contract next to the script that defines the table:

```
connectors/
├── crm.sqrl         # CREATE TABLE Customers …, CREATE TABLE Orders …
└── crm.odcs.yaml    # schema objects Customers and Orders
```

* `<name>.odcs.yaml` belongs to `<name>.sqrl`, or to `<name>.table.sql`, in the same folder. This holds for every script that defines tables: the main script, imported scripts, and the scripts of `EXPORT` targets.
* A schema object describes the `CREATE TABLE` of the same name. Names are matched ignoring case. The name is the one in the statement, not the alias of an `IMPORT … AS`.
* A contract can cover some tables of a script. The other tables get a generated schema object.
* A contract can describe more tables than the script defines, so a contract from a data catalog can be used unchanged. The compiler prints a notice for each schema object that matches no table.
* The public tables that the pipeline computes cannot have a provided contract, since no `CREATE TABLE` defines them. To control the contract of such data, define a `CREATE TABLE` and `EXPORT` to it.

A good way to start is to compile without a contract, copy the schema objects you need from `build/deploy/contracts` into `<name>.odcs.yaml` next to the script, add the top-level fields (`apiVersion`, `kind`, `id`, `version`, `status`), and edit from there. A contract must have an `apiVersion` of ODCS v3.2, such as `v3.2.0`.

#### Contracts and Environments

When a source has one connector table per environment, the contract belongs to the file with the columns that the environments share. A table that takes its columns from another table with `LIKE` also looks for its schema object in the contract next to the file that defines that table, and so on along the `LIKE` clauses:

```
connectors/
├── crm.sqrl         # CREATE TABLE _Customers_schema (…): the shared columns
├── crm.odcs.yaml    # schema object Customers
├── crm-test.sqrl    # CREATE TABLE Customers (…) WITH (…) LIKE _Customers_schema
└── crm-prod.sqrl    # CREATE TABLE Customers (…) WITH (…) LIKE _Customers_schema
```

The schema object is named like the table, `Customers`, not like the schema table, whose name plays no part. Both environments are checked against the same contract. A table can also have its schema object in the contract next to its own script, but not in both files.

### Compatibility Rules

The compiler compares a provided schema object with the `CREATE TABLE` on the fields that matter for the schema and for compliance. It reports every difference at its line of the contract file, and then once per table how many there are:

| Field                         | Rule                                                                                                                                                                                                |
|-------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Properties                    | The same set as the physical columns of the table, ignoring case and order. A column that the contract doesn't list is an error, and so is a property that is not a physical column of the table.    |
| `logicalType`                 | Equal, also in the `properties` of an object, the `items` of an array, and the `map.key` and `map.value` of a map.                                                                                  |
| `required`                    | Equal at every level. A missing `required` is `false`.                                                                                                                                              |
| `primaryKey`, `partitioned`   | Optional. A key that the contract declares must be the key of the table: the same columns, and the same order if the contract gives the position of each key column.                               |
| `tags`                        | Compared for each column and for the table. The tags of a property, including those of its nested properties, must be the tags that the column declares in its documentation. The tags of the schema object and of its properties together must be the tags of the table, so a tag from the doc string of the table goes on the schema object. Only tags that are defined in `compiler.tags` are compared. Other tags are labels of the catalog and are ignored. |
| `classification`              | The `classification` of a property is the tag of that name and follows the rule for tags: a property has it exactly when its column declares it. The classification that the table declares is the `classification=<value>` tag of the schema object. |
| Everything else               | Ignored: `physicalType`, `physicalName`, descriptions, `logicalTypeOptions`, `quality`, `examples`, `customProperties`, and the top-level fields of the contract.                                   |

Further rules:

* **A watermark column that the connector table adds is outside the column match.** The column that the `WATERMARK` of a table is declared on often differs between environments: test data carries it as a physical column, and production reads it from the metadata of the record. So a contract may leave out a physical watermark column that the table adds itself to the columns it takes over with `LIKE`, and it may list the watermark column when the table reads it from metadata or computes it. A watermark column that comes through `LIKE` is data and must be in the contract, and so must the watermark column of a table without `LIKE`. Any other physical column must be in the contract.
* **A table with a contract is checked even if the pipeline doesn't use it**, so a contract cannot drift unnoticed.
* **A sink with a contract declares the tags of the data written into it.** The contract lists the tags of its table, so the table has to declare them, see [tags](configuration#propagation-and-validation).
* Without `compiler.tags`, tags and classification are not compared. The compiler warns once for each contract file that declares any.

A pipeline that needs fewer columns than a contract lists still defines all of them in the `CREATE TABLE` and selects the ones it needs in a table of its own.

### Contract Files That Are Not Applied

A contract is found by its file name, so a misnamed file would be ignored silently and look like a contract that passed. The compiler therefore reports every contract file that it doesn't apply:

| Situation                                                                                                   | Result                                                        |
|-------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------|
| The contract file has no `<name>.sqrl` or `<name>.table.sql` next to it.                                    | Error                                                         |
| The file is named `<name>.odcs.yml` or `<name>.odcs.json`.                                                  | Error                                                         |
| The name of the contract file differs from the expected one only in case, e.g. `Crm.odcs.yaml` or `crm.ODCS.YAML` next to `crm.sqrl`. | Error                                                         |
| None of the schema objects of the file matches a table.                                                     | Error                                                         |
| A schema object matches more than one table, or a table has a schema object in two contract files.          | Error                                                         |
| The file has more than one YAML document, or is not valid ODCS v3.2.                                        | Error                                                         |
| The script next to the file is not part of this compilation, e.g. the connectors of another environment.    | Warning. The file is skipped.                                 |
| Some schema objects of the file match no table.                                                             | Notice for each of them. The other schema objects are checked. |

These checks only concern contract files. A script without a contract file is never reported, so a project can add contracts one script at a time. The files in the `contracts` folder of a deployment folder are output of the compiler, not contract files of the project, also when an earlier compilation wrote them into a folder of the project.

The warning and the notice look like this:

```
[NOTICE] Schema object [Invoices] matches no table and is not checked
[WARN] Contract file [sinks/archive-prod.odcs.yaml] is skipped: the script next to it is not part of this compile
```

## APIs

When a server engine is configured, the tables, relationships, and functions defined in a SQRL script map to API endpoints exposed by the server.
DataSQRL builds an object-relationship model from the tables and relationships between them. Tables are mapped to objects with each scalar column as a field. Fields that are nested rows are mapped to child objects with field name as the parent-to-child relationship. Relationships defined between tables are mapped to relationships between the corresponding objects.

### GraphQL

DataSQRL uses the GraphQL data model as the base model for all API access to data because there is a natural 1-to-1 mapping between the object-relationship model of a SQRL project and GraphQL schema:
Each object maps to a type or input and each relationship maps to a relationship field on the respective types.

#### Model-to-Schema Mapping

Specifically, tables and functions are exposed as query endpoints of the same name and argument signature (i.e. the argument names and types match).
Tables/functions defined with the `SUBSCRIBE` keyword are exposed as subscriptions.
Kafka internal table sources are exposed as mutations with the input type identical to the columns in the table excluding computed columns.
Iceberg internal tables are not exposed: only an `EXPORT` or `INSERT INTO` in the pipeline writes them.

In addition, the result type of the endpoint matches the schema of the table or function. That means, each field of the result type matches a column or relationship on the table/function by name and the field type is compatible.
A relationship field resolves to the relationship defined on the table that has the same name as the GraphQL type. If there is no such relationship or column, it resolves to the relationship on the [base table](#base-tables) of the table/function.
When a relationship field resolves on the base table, all tables/functions that return this GraphQL type must have the same base table.
The field type is compatible with the column/relationship type iff:
* For scalar or collection types there is a native mapping from one type system to the other
* For structured types (i.e. nested or relationship), the mapping applies recursively.

#### Base Tables

To avoid generating multiple redundant result types in the API interface, the compiler infers the base table for each defined table and function.

The base table for a defined table or function is the right-most table in the relational tree of the SELECT query from the definition body if and only if that table type is equal to the defined table type. If no such table exists, the base table is the table itself.

The result type for a table or function is the result type generated for that table's base table.
Hidden columns, i.e. columns where the name starts with an underscore `_`, are not included in the generated result type.

#### Schema Generation

If no GraphQL schema is configured, the compiler infers one from the SQRL script and writes it to `build/inferred_schema.graphqls`.

To provide and customize a schema for the default `v1` API, configure its path as `script.graphql` in [`package.json`](configuration.md#source-files-script).
To serve multiple API versions, configure each version under `script.api`. Each version must define at least one of a GraphQL `schema`, GraphQL `operations`, an `openapi` compatibility specification, an `mcp-apps` directory, a `name`, or a `description`. When a version does not define a schema, the compiler infers its GraphQL schema from the SQRL script. See [API Versioning](configuration.md#api-versioning).

A useful customization workflow is to compile without a configured schema, copy `build/inferred_schema.graphqls` into the project (for example, `api/schema.v1.graphqls`), then configure that file as the API schema.

#### Schema Description

The description of the `schema` block describes the API version to its clients. The compiler also uses it as the OpenAPI `info.description` and the MCP server `instructions` of the version, so that every API of the version has the same description:

```graphql
"""
Bookings API. A User is a customer account; a Booking links one User to
one Listing for a date range. All times are UTC.
"""
schema {
  query: Query
  mutation: Mutation
}
```

For an inferred schema, set `script.api.<version>.description` instead, and the compiler adds the `schema` block with the description to the schema it serves for that version. `build/inferred_schema.graphqls` is shared by all API versions and has no description. When you configure a schema file, put the description in its `schema` block: the compiler warns about a `description` in `package.json` and does not use it. See [API Name and Description](configuration.md#api-name-and-description).

#### Schema Customization

If a GraphQL schema is defined, the compiler maps the object-relationship model onto the provided schema. You can write your own GraphQL schema or modify the generated GraphQL schema to control the exposed interface. Any modifications must preserve the mapping to the object-relationship model described above.

You can customize the GraphQL schema by:
* Changing field cardinalities (e.g. `[Person]!` to `Person!`)
* Changing scalar types (e.g. `Long` to `Int`)
* Changing the argument name for mutations (e.g. `event` to `payload`)
* Changing the type of fields to compatible types (e.g. `Person` to `SpecificPerson`)
* Adding enums
* Adding interfaces and structuring types with interfaces

A custom schema can leave out queries, relationships, and subscriptions, but the compiler still computes them and writes the tables they read to the database or log. If no API version's schema uses an endpoint, the compiler prints a warning that lists it. Endpoints on Iceberg are not listed: an Iceberg table is a data product that other engines read from the catalog, so the API is not its only reader. Postgres tables exist to serve the API, so a Postgres endpoint is listed even when something reads its view directly. The [`test` command](compiler#test-command) uses the inferred schema unless `test-runner.use-inferred-schema` is `false`, so by default it does not warn. To stop computing an endpoint that nothing in the schema reads, remove it or start its name with `_`. If the table has to stay, because it is a mutation table or a relationship or table function in the schema returns its rows, hint it `/*+no_query*/` instead: the table stays, without a query endpoint of its own.

Mutation input fields must match the column types of the table. A `String` column also accepts enum, `ID`, and `JSON` inputs, where JSON objects and arrays are stored as JSON text. Nullable columns can be omitted from the mutation input. If the mutation result type still includes them, those fields must be nullable and return `null`.

:::warning
The compiler raises errors when the provided GraphQL schema is not compatible with the object-relationship model.
:::

#### Pagination

Every generated query endpoint takes `limit` and `offset` arguments to page through the result (`limit` defaults to the configured `default-limit`). By default the endpoint returns the rows directly and the client tracks the offsets itself.

Set `paginated-results` to `true` in the [`api` compiler configuration](configuration.md#compiler-compiler) to get pagination metadata alongside the rows. The generated schema then wraps every multi-row query result in a page type:

```graphql
type PersonPage {
  results: [Person!]
  pagination: OffsetPageInfo
}

type OffsetPageInfo {
  pageSize: Int!
  currentPage: Int!
  totalRecords: Long!
  totalPages: Int!
  hasNextPage: Boolean!
  hasPreviousPage: Boolean!
  nextOffset: Int
  prevOffset: Int
  firstEventTime: DateTime
  lastEventTime: DateTime
}
```

A query then selects the rows and the metadata it needs:

```graphql
query GetPeople {
  Person(limit: 10, offset: 20) {
    results { name email }
    pagination { currentPage hasNextPage nextOffset }
  }
}
```

`firstEventTime` and `lastEventTime` are the earliest and latest event time of the *entire* result set, not of the returned page. They are `null` when the query result has no event time (rowtime) column.

If you provide your own GraphQL schema, pagination is opt-in per query: give the query a result type with exactly two fields — a list of the result type, and a field of type `OffsetPageInfo` — and declare `OffsetPageInfo` exactly as shown above. The field names of the wrapper type are up to you. The compiler validates that:
* the `OffsetPageInfo` type is declared and matches the definition above
* the paginated query declares both a `limit` and an `offset` argument
* the query returns multiple rows (i.e. it is not restricted to a single row) and is a query, not a subscription

The server computes only the metadata a request actually selects, so paginated queries cost no more than unpaginated ones unless you ask for more:
* `pageSize`, `currentPage`, `hasPreviousPage`, and `prevOffset` are derived from the request arguments and cost nothing.
* `hasNextPage` and `nextOffset` make the query fetch one extra row, which is discarded before the results are returned. Without a `limit` argument the page holds every remaining row and `hasNextPage` is `false`.
* `firstEventTime` and `lastEventTime` run a second `MIN`/`MAX` query over the event time column. The compiler adds an index on that column for paginated queries.
* `totalRecords` and `totalPages` run a `COUNT(*)` over the entire result set, ignoring `limit`/`offset`.

Selecting event times and totals together costs a single combined aggregate query, not two, so a request never makes more than one extra round trip.

:::warning
`totalRecords` and `totalPages` are expensive: the `COUNT(*)` behind them cannot be answered from the page the request asked for and generally requires a full table scan, which gets slower as the table grows. Select them only when the client really needs an exact total, and prefer `hasNextPage`/`nextOffset` for plain "is there more?" paging.
:::

#### Authoritative Model

DataSQRL uses the GraphQL schema as the authoritative model for all API protocols. It is the foundation for operations, endpoints, and access patterns.
This simplifies the conceptual model and server execution since any API operation maps to a GraphQL query which is executed by a centralized and optimized GraphQL engine.

The GraphQL query execution engine sits at the core of the DataSQRL server engine and executes all requests even if the GraphQL API is not exposed. This ensures uniform execution of all requests and a shared authentication and authorization mechanism for security.

The `compiler.api.protocols` setting controls the public API surface for every compiled version:

* Include `GRAPHQL` to expose the versioned GraphQL HTTP and WebSocket endpoint, and GraphiQL when it is enabled in the server configuration.
* Include `REST` and/or `MCP` to expose operations through those protocols.
* Omit `GRAPHQL` to make a REST-only, MCP-only, or REST-and-MCP-only server. The GraphQL execution engine remains internal and executes those bridge requests, but no GraphQL HTTP, WebSocket, or GraphiQL route is registered.

The default includes all three protocols.

```mermaid
flowchart TD
    A[Incoming Request] --> B[HTTP + Authentication]
    B --> C[Router]
    
    C --> D[GraphQL]
    C --> E[REST]
    C --> F[MCP]
    
    F --> G[Operations]
    E --> G
    D --> H[GraphQL Query Engine]
    G --> H
    
    subgraph Server
        B
        C
        D
        E
        F
        G
        H
    end
```

### MCP and REST

DataSQRL exposes MCP and REST endpoints by converting GraphQL operations. With the default `compiler.api.endpoints: "FULL"`, it also generates one operation for each query and mutation field in the GraphQL schema.

* Generated queries are mapped to GET REST endpoints under `rest/queries`; generated mutations are mapped to POST REST endpoints under `rest/mutations`. For generated result sets, DataSQRL follows relationship fields up to the configured `max-result-depth` without loops.
* When `add-prefix` is enabled (the default), generated query and mutation operations are named with `Get` and `Add` prefixes respectively. MCP exposes generated operations as tools. Nested input types, such as mutation inputs with nested rows or lists of rows, are passed to MCP tools as nested JSON objects and arrays. Add `@api(mcp: NONE)` to a query or mutation field in the GraphQL schema to omit its generated operation from MCP.

The MCP server of an API version is named by `script.api.<version>.name`, or `datasqrl-mcp-server` without one, and its version is the API version name, such as `v1`. The description of the API version is the `instructions` of the server, which MCP clients read before they call tools. Use it to explain the domain, what the ids mean, and the order of calls, not the individual tools, which have their own descriptions. See [Schema Description](#schema-description).

For complete control over the exposed MCP tools and REST endpoints, define named GraphQL queries or mutations in one or more `.graphql` files configured under `script.api.<version>.operations` (or under the deprecated top-level `script.operations`) in [`package.json`](configuration.md#api-versioning).

The GraphQL file defining the operations contains named queries or mutations.
The name of the operation is the name of the MCP tool and REST endpoint and must be unique.

Apply the `@api` directive to an operation to control how it is exposed:
* `rest`: `NONE`, `GET`, or `POST` to configure the HTTP method or not expose as REST endpoint.
* `mcp`: `NONE` or `TOOL` to configure whether the operation is exposed as an MCP tool. `TOOL` is the default.
* `uri`: An RFC 6570 template to configure the REST path. Any operation arguments that are not defined in the uri template are considered part of the payload for REST (and the method must be POST).
* `appName`: The name of the [MCP app](#mcp-apps) that renders the tool's result. An empty value (`appName: ""`) links no app.
* `visibility`: `[MODEL]`, `[APP]`, or `[MODEL, APP]` (the default) to configure who an MCP tool is for when [MCP apps](#mcp-apps) are used. Hosts with MCP Apps support hide a tool without `MODEL` from the model, and the extension requires them to reject calls from apps to a tool without `APP`, which not every host does. Hosts without MCP Apps support ignore it and show every tool to the model. It is not an access restriction: the server lists and runs the tool for every MCP client, and the operation keeps its REST endpoint unless you set `rest: NONE`.

```graphql
# Returns up to 10 people of the given age.
query GetPersonByAge($age: Int!) @api(rest: GET, mcp: TOOL, uri: "/queries/personByAge/{age}") {
    Person(age: $age, limit: 10, offset: 0) {
        name
        email
    }
}
```

This defines an operation `GetPersonByAge` which is the name of the MCP tool and REST endpoint with the path `/queries/personByAge/{age}` using GET method.

The `#` comment lines above an operation are its REST (OpenAPI) description and its MCP tool description. A `"""` description before an operation fails the compile with `Invalid syntax`. In the schema file, write descriptions with `"..."` or `"""..."""`.

By default, DataSQRL adds explicit operations to the generated ones. Set `compiler.api.endpoints` to `OPS_ONLY` in the [`package.json`](configuration) to omit generated MCP and REST operations and restrict a public GraphQL endpoint to explicitly defined named operations. The server executes its stored operation definition, so clients cannot alter its selection set. Whether the GraphQL endpoint is publicly available is controlled independently by whether `compiler.api.protocols` includes `GRAPHQL`.

The MCP server uses the Streamable HTTP transport at `/<version>/mcp` (e.g. `/v1/mcp`) and supports the MCP protocol versions `2024-11-05`, `2025-03-26`, `2025-06-18`, and `2025-11-25`. On `initialize`, it responds with the protocol version the client requests if that version is supported, and with the latest supported version, `2025-11-25`, otherwise.

### MCP Apps

An MCP app is an interactive HTML UI for an MCP tool. MCP hosts that support the [MCP Apps extension](https://github.com/modelcontextprotocol/ext-apps) (`io.modelcontextprotocol/ui`) render the app of a tool in a sandboxed iframe when the tool is called. The app receives the tool's input and result from the host, and it can call the server's tools through the host.

An app has to initialize with the host before it gets any data: it sends `ui/initialize`, and the host sends the tool's input and result after the app confirms with `ui/notifications/initialized`. The `App` class of `@modelcontextprotocol/ext-apps` does this in `connect()`. The apps of the [`mcp-apps` use case](https://github.com/DataSQRL/sqrl/tree/main/sqrl-testing/sqrl-testing-integration/src/test/resources/usecases/mcp-apps/apps) show it without a library.

Configure the directory with the apps of an API version in `script.api.<version>.mcp-apps` in the [`package.json`](configuration.md#api-versioning):

```json
"script": {
  "api": {
    "v1": {
      "schema": "api/schema.v1.graphqls",
      "operations": ["api/operations-v1/ops.graphql"],
      "mcp-apps": "api/apps-v1"
    }
  }
}
```

Without `mcp-apps`, the API version has no MCP Apps support. Apps are only served when `compiler.api.protocols` includes `MCP`.

Each app is a single, self-contained `.html` file directly in the apps directory, with all scripts, styles, and assets inlined. Subdirectories and other files are ignored. The app's name is its file name without `.html`. It must start with a letter, a digit, or `_`, and may only contain letters, digits, `_`, `-`, and `.`. You can build apps with any framework that writes single-file HTML into the apps directory, for example Vite with `vite-plugin-singlefile`. DataSQRL only picks up the finished files.

An app is a static file that every user gets, and hosts may prefetch and cache it. Don't put secrets or a user's data into an app: data reaches an app only through tool results and the tools it calls.

A tool is linked to an app as follows. All names match regardless of case.
* By default, a tool is linked to the app with the tool's name. For example, the operation `GetSales` is linked to `api/apps-v1/GetSales.html`.
* `@api(appName: "SalesChart")` links the tool to the app `SalesChart` instead, and `@api(appName: "")` links no app. One app can serve several tools.
* A tool with `visibility: [APP]` doesn't need an app of its own. Typical app-only tools are helpers that an app calls, such as a drill-down query or a mutation that the user submits from a form. Use `visibility: [MODEL]` for a tool that apps must not call.

```graphql
# Sales by region and product for a time range.
query GetSales($from: DateTime!, $to: DateTime!) @api(mcp: TOOL, appName: "SalesChart") { ... }

# Daily sales for one region. Called by the SalesChart app for drill-downs.
query GetDailySales($region: String!, $from: DateTime!, $to: DateTime!) @api(visibility: [APP]) { ... }
```

DataSQRL serves each app as the MCP resource `ui://apps/<name>` with the MIME type `text/html;profile=mcp-app`, and lists it in `resources/list`. When the project is compiled, each app is written to the deployment assets as `vertx-<version>-mcp-app-<name>.html`, next to the server model `vertx.json`, which names the file of each app. The server reads these files when it starts, so deploy them together with `vertx.json`. A tool linked to an app has the app's URI in `_meta.ui.resourceUri`. With MCP Apps support, each tool has `_meta.ui.visibility`: its `visibility`, or `["model", "app"]` if it sets none. The server advertises the `io.modelcontextprotocol/ui` extension on `initialize`. Tool results don't change: apps parse the JSON in the result's `content`.

When you define your own GraphQL schema, declare `appName` and `visibility` in the `@api` directive:

```graphql
enum _McpMethodType { NONE, TOOL }
enum _McpVisibility { MODEL, APP }
enum _RestMethodType { NONE, GET, POST }
directive @api(mcp: _McpMethodType, rest: _RestMethodType, uri: String, appName: String, visibility: [_McpVisibility!]) on QUERY | MUTATION | FIELD_DEFINITION
```

The compilation fails when the apps directory doesn't exist or has no apps, when an app's file name is not a valid app name, when the names of two apps differ only in case, when an `appName` names an app that doesn't exist, when an operation with `mcp: NONE` has a non-empty `appName` or a `visibility`, and when a `visibility` is empty. It warns about an app that is linked to no tool, about a tool with `visibility: [APP]` in an API version that serves MCP without `mcp-apps`, and about an app whose markup loads external or relative resources with `<script src>`, `<link href>`, or `<img src>` other than `data:` URLs. That last check does not see what scripts and stylesheets load.

### OpenAPI

OpenAPI describes the REST API derived from GraphQL operations. It is not a second API definition.
For every compiled API version, DataSQRL generates an OpenAPI 3 document from operations that expose a REST endpoint.
The document describes the REST endpoints only, including their paths, parameters, request bodies, and response schemas.

The generated specification is packaged as `build/deploy/plan/vertx-<version>-openapi.json`.
With the default Vert.x server configuration and at least one REST operation, it is served at `/v1/openapi` and Swagger UI is served at `/v1/swagger-ui`.
Set `engines.vertx.config.openApiConfig.enabled` to `false` to disable those runtime documentation endpoints.
The same configuration can customize the documentation endpoints and metadata, including `endpoint`, `uiEndpoint`, `title`, `description`, contact details, and license details.
The `name` and `description` of the API version in `script.api` take precedence over `title` and `description` (see [API Name and Description](configuration.md#api-name-and-description)).
The `info.version` of the document is always the API version name, such as `v1`. `openApiConfig` has no `version` setting, and a `version` in an older configuration is ignored.
Compilation still generates the specification artifact.

### GraphQL and OpenAPI Configuration

GraphQL defines each API version, and OpenAPI is generated from that version's REST operations.
The configuration determines which GraphQL schema is used and whether compilation checks the generated OpenAPI specification for backward compatibility.

The `script.api.<version>.openapi` field points to a previously generated OpenAPI document for that compatibility check.
It is not used as the served specification and does not define or customize the API.

To customize the API, update the GraphQL schema or the GraphQL operations that define the endpoints, as described above.

| `package.json` configuration                                      | GraphQL schema              | OpenAPI behavior                                                                                                       |
|-------------------------------------------------------------------|-----------------------------|------------------------------------------------------------------------------------------------------------------------|
| Neither `script.graphql` nor `script.api`                         | Inferred as `v1`            | A `v1` OpenAPI artifact is generated; no compatibility check runs.                                                     |
| `script.graphql`                                                  | Configured as `v1`          | A `v1` OpenAPI artifact is generated; no compatibility check runs.                                                     |
| `script.api.<version>.schema`                                     | Configured for each version | An OpenAPI artifact is generated for each version.                                                                     |
| `script.api.<version>.schema` and `.openapi`                      | Configured for each version | The generated specification is compared with the configured prior document; compilation fails on incompatible changes. |
| `script.api.<version>.operations` without `.schema` or `.openapi` | Inferred for that version   | An OpenAPI artifact is generated; no compatibility check runs.                                                         |
| `script.api.<version>.openapi` without `.schema`                  | Inferred for that version   | The generated specification is compared with the configured prior document; compilation fails on incompatible changes. |

Use the versioned `script.api` form when you need OpenAPI compatibility checks. When `script.api` is present, it defines the API versions to compile and serve.
The top-level `script.graphql` and `script.operations` are not used for those versions.

### Testing

DataSQRL's automated testing via the [`test` command](compiler#test-command) executes all GraphQL queries inside the [configured](configuration) `test-folder` and snapshots the returned results. Queries are executed in this order:

1. All subscription queries are registered
2. Mutations are executed sequentially in alphabetical order of filename. The test runner waits the configured `mutation-delay-sec` between mutations. Results are written as snapshots to the snapshot folder.
3. The test runner waits for the pipeline to process the data (see `delay-sec` and `required-checkpoints` in the test-runner configuration).
4. Queries are executed and results written as snapshots.
5. All subscription results are sorted and written as snapshots.

If a snapshot already exists, results are compared and the test fails if they are unequal. If a snapshot does not exist yet, it is created and, provided no other test failed, verified by re-running the pipeline in the same test invocation.

The test runner uses the configured `headers` for accessing the API. To test authentication and authorization with different access tokens, create a properties file with the same name as the GraphQL file to configure header properties per query.

For example, if your test folder contains `myquery.graphql` you can configure custom headers for this query in `myquery.properties`:
```text
Authorization: Bearer XYZ
```

By default, tests use the inferred schema, even when a custom schema is configured. Set `test-runner.use-inferred-schema` to `false` in [`package.json`](configuration) to test against the configured schema instead.

#### Test Coverage

Set `test-runner.coverage` to `true` to measure which conditions in the SQRL scripts the test data exercises. The compiler splits the `WHERE` and `HAVING` clauses of each table and function definition at `AND` and `OR`, and also takes the `ON` condition of each join and the `WHEN` conditions of each `CASE`. For each of these conditions, the Flink job of the test counts the input rows that make it true and those that make it false:

| Condition | True branch                                       | False branch                            |
|-----------|---------------------------------------------------|-----------------------------------------|
| `WHERE`   | rows of the `FROM` clause that match              | rows that don't match                   |
| `CASE`    | rows that the `WHERE` clause keeps and that match | rows that it keeps and that don't match |
| `ON`      | joined rows                                       | rows of the left side without a match   |
| `HAVING`  | groups that match                                 | groups that don't match                 |

A row that the pipeline retracts, for example when a join finds a match later, no longer counts. Conditions on function parameters are left out, since only a query sets their value. A condition that Flink can't evaluate outside of its query, for example one on a temporal join, is listed as not measured.

A branch is covered when at least one row takes it and a test reads its rows: the snapshot of a GraphQL test query or subscription, or of a `/*+test*/` table, reads the definition of the condition or a definition downstream of it. A `WHERE` or `HAVING` condition removes the rows of its false branch, and a join drops the left rows without a match, so their false branch also needs a test that reads an input of the definition without going through the definition. A line is covered when all branches of its conditions are covered.

The test command prints the line and branch coverage, the conditions with a branch that no row took, and those with a branch that rows took but no test reads. It writes the report in the LCOV format to `build/coverage/lcov.info`, which editors and Codecov display, where a branch that no test reads has a count of 0, and with the counts and tests of each branch to `build/coverage/coverage.json`. The file paths in the report are relative to the project root.

```text
Lines:    1/4 (25%)
Branches: 2/8 (25%)
Not covered: coverage.sqrl:14 GoldOrders [WHERE] c.level > 1 (true: 2, false: 0)
Not covered: coverage.sqrl:16 HugeOrders [WHERE] amount > 1000 (true: 0, false: 3)
Not asserted: coverage.sqrl:13 GoldOrders [JOIN] o.customer_id = c.cid (true: 2, false: 1)
Not asserted: coverage.sqrl:14 GoldOrders [WHERE] c.level > 1 (true: 2)
Not asserted: coverage.sqrl:16 HugeOrders [WHERE] amount > 1000 (false: 3)
```

The extra inserts run in the test job only, so they don't change the compiled plan of `compile` or `run`.
