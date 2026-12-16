---
name: test-sqrl
description: Use when adding or updating tests for a DataSQRL pipeline. Use after implementing features to verify correctness.
---

Always implement test coverage for major features or complex data transformations implemented in SQRL.
Prefer table tests. Use API tests for complex interaction patterns (mutation followed by query/subscription) or authorization.

# Writing Tests

## Test Types

DataSQRL supports two snapshot test types (run via `test` command):
1. **Table tests**: SQRL tables annotated with `/*+test */` hint
2. **API tests**: GraphQL operations (queries/mutations/subscriptions) in a configured test folder.

## Table Tests

Add `/*+ test */` hint to any table definition:

```sql
-- Tests that the query returns an identical snapshot of data
/*+ test */
CustomerRetrievalTest :=
SELECT customerid, name, email
  FROM Customer
  WHERE name = 'John' ORDER BY customerid;

-- Tests an invariant and returns failing records
/*+ test(no_rows) */
InvalidCustomersTest :=
SELECT * FROM Customer
  WHERE name = '' OR email IS NULL;
```

**Requirements:**
- Use `/*+ test(no_rows) */` hint to test invariants
- Snapshot results must have deterministic order (use `ORDER BY`)
- Only select predictable columns and exclude non-deterministic ones (e.g. columns computed via `RAND()` or `NOW()`)
- Table tests do not include relationships
- A table test runs in Postgres, so it can call only functions that Postgres runs, and no UDF. Call such a function in a table without the `test` hint, and select its result column in the test. Otherwise the `test` command fails with `Could not find execution stage for [table ...]` (see "Where a table runs" in the `/implement-sqrl` skill).
- Every column in `ORDER BY` must also appear in `SELECT`. To sort by a column without including it in snapshot output, alias it with a `_` prefix: `event_time AS _event_time`. Omitting an ORDER BY column from SELECT causes: `All sort columns must be part of the SELECT clause for table definitions, missing: [col]`.

## API Tests

Place `.graphql` files in the configured test folder, **one operation definition per file**. The file name (without extension) is the test name and the snapshot name: every `query`/`mutation`/`subscription` block in a file is registered under that name, so a second block in the same file is compared against the first one's snapshot and fails on every run. One block may still query several root fields at once (use aliases: `byOrg: alerts(...) {...}  byDeployment: alerts(...) {...}`); that is a single operation and a single snapshot.

`GetAllCustomers.graphql`:
```graphql
query GetAllCustomers {
  Customer { customerid name email }
}
```

`AddCustomer.graphql`:
```graphql
mutation AddCustomer {
  Customer(event: {customerid: 123, email: "test@example.com", name: "Test"}) {
    customerid
  }
}
```

**Test Execution Order:**
1. Subscribe to all subscriptions (must be triggered by mutation)
2. Execute mutations sequentially (alphabetical filename order) with `mutation-delay-sec` between
3. Wait for configured timeout, then drain the Flink job
4. Execute queries
5. Collect subscription results

**Testing SUBSCRIBE tables:**
If your implementation adds or modifies a `SUBSCRIBE` statement, complete all three steps before compiling:
1. Add `kafka` to `enabled-engines` in the test `*-package.json` — subscriptions are backed by Kafka topics even in test mode. Omitting kafka produces BUILD SUCCESS but the Subscription type will be absent from the generated schema.
2. Create a `.graphql` API test file in the test folder containing the subscription query.
3. Ensure test data includes records that trigger the subscription.

If no mutation exists to trigger the subscription, document why testing is not feasible and add a table test validating the subscription's data source instead.

## Test Data Sources

Provide test input through sources that suit the behavior under test and fit the project's existing setup. A test source should expose the table schema and event-time behavior that the SQRL pipeline expects; it does not need to mirror the production connector or require a project restructuring.

- For bounded fixture data, a filesystem source is often convenient. Choose a format supported by the connector and appropriate for the project, such as `flexible-json`, `csv`, or another suitable format.
- For CSV sources, the header data only lives in the schema: the column names go into the `CREATE TABLE` statement, and the CSV file contains only data rows. Write CSV fixtures without a header row. If a provided CSV file starts with a header row, remove the header from the file before you use it. Flink's `csv` format reads every line as data, so a header row becomes a bad record, and the compiler warns `CSV file [...] seems to start with a header row`. The warning only checks that every field of the first line starts with a letter, so a data row such as `alice,paris` also triggers it. Compare the line with the expected columns before you remove it. Note the column names first, then remove the line: `tail -n +2 data.csv > data.csv.tmp && mv data.csv.tmp data.csv`, or for a compressed file `zcat data.csv.gz | tail -n +2 | gzip > data.csv.gz.tmp && mv data.csv.gz.tmp data.csv.gz`. 
CSV files have no schema discovery, so declare the columns in the `CREATE TABLE` statement in the order of the removed header. `` LIKE `data.csv` `` fails at compile time with `Cannot infer the schema of CSV file [...]` (see the `manage-connector` skill's `formats/csv.md`).
- Use data files for streaming tests as well. A `datagen` source fills random fields and timestamps with new values on every run, so snapshot tests over them fail.
- Reuse an existing test source or connector configuration when it already supplies the required data and semantics.
- When a query depends on event time, define the event-time column and watermark in the test source. Use fixed, ordered timestamps when deterministic window or temporal-join results are required.
- If production data comes from connector metadata or non-deterministic expressions, provide stable values that allow the test to exercise the same downstream logic.

**Test Data Guidelines:**
- Use realistic data covering relationships and joins.
- Cover edge cases and failure scenarios.
- For any filter that excludes records (e.g. `enabled = false`, reading out of bounds), include at least one record that should be excluded and verify it is absent from the output snapshot. Tests containing only passing records cannot detect broken filter logic.
- Make the data deterministic where snapshot output depends on it.
- The `timestamp-format.standard` option for `flexible-json` is required for ISO-8601 timestamps (`2024-01-01T10:00:00.000Z`) in the data file; the format's default is `SQL` (`2024-01-01 10:00:00.000`), and timestamps in the other notation fail to parse.

Before taking snapshots, the `test` command drains the Flink job, which advances all watermarks to the end, so fixtures do not need dummy sentinel records to close windows or temporal joins. Do not set `table.exec.source.idle-timeout` to more than 0 seconds in the test package, since the test runner disables idleness. If a base package sets it, override it with `"0 s"` in the test overlay. With idleness enabled, the drain can drop the last events behind chained temporal joins.

A feedback loop is an `EXPORT` into a Kafka table that its own query reads. It also runs in `test`, because the test runner uses a real Kafka broker. Mutations start the loop, and the job reads its own output back. A Kafka source does not end, so its watermark moves only when a new record arrives:

- A loop of filters and projections needs no watermark. It runs to its end during the test.
- Some loop steps wait for event time: a window, an interval join or an event-time timer. Such a step fires only when a later record moves the watermark past its time. If no later record comes, it fires only at the drain. The drain fires each waiting timer once, but the sources stop first, so the job does not read that output back. The loop stops there, and the snapshots do not show that output in tables that read the loop.

To test the step after an event-time step, add the events that the event-time step writes to the test input, for example as mutations.

The `test` command runs in UTC, so snapshots show `TIMESTAMP_LTZ` values and time-zone-dependent results (e.g. casting a `TIMESTAMP_LTZ` to a string) in UTC. Write fixture timestamps with an explicit offset (e.g. `2025-10-13T12:11:26.575Z`) so they are independent of the time zone. When the logic depends on a different session time zone, set `table.local-time-zone` in the Flink configuration of the package (`/configure-sqrl` skill) instead of changing the container's `TZ`.

Before the queries run, the `test` command prepares every PostgreSQL query of the API, including queries that no test calls. A query that PostgreSQL cannot plan, for example because a function does not take the type of an argument, fails the test with `Postgres cannot prepare the query of Query.<field>` and the PostgreSQL error. A new test case does not help: change the query function, for example by casting the argument or by calling the function in a table that Flink computes (see "Where a table runs" in the `/implement-sqrl` skill).

## Authentication Testing

Configure custom headers per query using `.properties` file (same name as `.graphql` file):
```text
Authorization: Bearer XYZ
```

A script that reads a claim (`METADATA FROM 'auth.<claim>'`) compiles only with an auth provider in `engines.vertx.config`. The test overlay needs it too. Put the `auth` block in the shared base, or add it to the `-test` overlay. If only the `-prod` overlay has it, the `test` command fails with `The script reads JWT claims (...)`.

## Test Configuration

```json
{
  "test-runner": {
    "snapshot-folder": "snapshots/myproject/", // Snapshots output directory (default: "./snapshots")
    "test-folder": "api/tests/",               // Directory containing test GraphQL queries (default: "./tests")
    "use-inferred-schema": true,               // Use inferred GraphQL schema when true, else use the one configured at "script.graphql" (default: true)
    "delay-sec": 30,                           // Max wait in sec for the job to finish before taking snapshots; ends early when the job terminates. -1 = wait until all operators are idle and required-checkpoints completed (streaming) or until the job completes (batch) (default: 30)
    "mutation-delay-sec": 0,                   // Pause(s) between mutation queries (default: 0)
    "required-checkpoints": 0,                 // Minimum completed Flink checkpoints before taking snapshots (requires delay-sec = -1)
    "create-topics": ["topic1", "topic2"],     // Kafka topics to create before tests start
    "headers": {                               // Any HTTP headers to add during the test execution. For example, JWT auth header
      "Authorization": "Bearer <token>"
    }
  }
}
```

`snapshot-folder` and `test-folder` are relative to the project root and must stay inside `/workspace`, also through symbolic links. A folder of a sibling project, such as `../shared/tests`, works when both projects are in `/workspace`. An absolute path, or one that leads out of `/workspace`, fails the `test` command with `Value [<path>] for key [test-runner.snapshot-folder] is not valid. A path must be relative to the project root and stay inside the workspace.` (or `test-runner.test-folder`). See Paths in the `/configure-sqrl` skill.
