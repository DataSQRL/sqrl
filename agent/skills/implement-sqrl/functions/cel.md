# CEL Functions

Import with `IMPORT stdlib.cel.*;`. Use these functions for rules that users add or change at runtime, such as access grants, approval rules, alert conditions or alert messages. A rule is a Common Expression Language (CEL) policy: an expression stored as data, for example `temp > 80 && status == "ACTIVE"` (returns a `BOOLEAN`) or `temp > 80 ? "too hot" : "ok"` (returns a `STRING`). A rule change needs no new deployment and no UDF.

| Function | Kind | What it does |
|----------|------|--------------|
| `cel_evaluate(input, policy [, output_type], on_time)` | Process table function | Evaluates the policy of each row against the same row, and appends the result. |
| `cel_check(policy, variables_type [, output_type])` | Scalar function | Compiles a policy against the given columns, without evaluating it. Returns the compile error, or NULL when the policy is valid. |
| `cel_check(policy)` | Scalar function | Checks only the CEL grammar. Returns the grammar error, or NULL. |

Square brackets mark an optional argument.

## cel_evaluate

```sql
/*+ primary_key(device, event_time) */
ReadingResult := SELECT device, CAST(event_time AS TIMESTAMP_LTZ(3)) AS event_time,
    cel_output, cel_error
  FROM cel_evaluate(
    input       => TABLE _ReadingsWithPolicy,
    policy      => DESCRIPTOR(policy),
    output_type => 'BOOLEAN',              -- optional, BOOLEAN is the default
    on_time     => DESCRIPTOR(event_time));
```

### Arguments

| Argument | Required | Value |
|----------|----------|-------|
| `input` | yes | `TABLE t`. The table must be insert-only, for example a stream or the result of a temporal join. For an aggregate or another table that changes, see [Tables that change](#tables-that-change). |
| `policy` | yes | `DESCRIPTOR(column)`. Exactly one column of type `STRING` that holds the CEL policy of each row. |
| `output_type` | no | A string literal with the Flink type of the policy result, for example `'STRING'` or `'MAP<STRING, STRING>'`. The default is `'BOOLEAN'`. |
| `on_time` | if the input has an event-time attribute | `DESCRIPTOR(event_time)`. The event-time column of the input. |

Every input column except the policy column is a CEL variable of the same name. A policy reads the column `temp` as `temp`.

### Output

The output is all input columns, followed by these columns, followed by `rowtime` when `on_time` is given:

| Column | Type | Value |
|--------|------|-------|
| `cel_output` | the `output_type`, `BOOLEAN` by default, always nullable | The result of the policy. |
| `cel_error` | `STRING` | Why the policy failed to compile or to evaluate. NULL when the policy ran. |
| `rowtime` | `TIMESTAMP_LTZ(3)` | The event time of the row. Only with `on_time`. |

| Case | `cel_output` | `cel_error` |
|------|--------------|-------------|
| The policy ran | the result | NULL |
| The policy failed to compile or to evaluate | NULL | the reason |
| The row has no policy (the policy is NULL) | NULL | NULL |

A failed policy never stops the job. Filter on `cel_error IS NOT NULL` to find bad policies. A policy that returns `null`, for example from a NULL column, is a failure with the error `The policy returned null, but the output type is STRING.`

### Output types

| `output_type` | Example policy | `cel_output` |
|---------------|----------------|--------------|
| `'BOOLEAN'` (default) | `temp > 80 && status == "ACTIVE"` | `true` |
| `'STRING'` | `temp > 80 ? "too hot" : "ok"` | `too hot` |
| `'MAP<STRING, STRING>'` | `{"msg": "too hot", "severity": "high"}` | `{msg=too hot, severity=high}` |
| `'ARRAY<STRING>'` | `tags.filter(t, t.startsWith("eu"))` | `[eu-west]` |
| `'BIGINT'` | `temp * 2` | `180` |

- Use a `STRING` output to explain a decision, for example why access was denied. A `BOOLEAN` output gives only yes or no.
- The output type can be any type in the type table below, also inside an `ARRAY` or `MAP`, except `ROW` and `DATE`. A policy cannot build a `ROW`, so return a `MAP` for a result with several fields.
- Use `STRING` and `BYTES`, not `VARCHAR(n)`, `CHAR(n)` or `BINARY(n)`. A type with a length limit fails during planning. Cast the column in SQL after `cel_evaluate` if you need a length limit.
- A policy whose result has another type fails to compile, for example `temp > 80` with `'STRING'`: `expected type 'string' but found 'bool'`.
- CEL rejects `null` in a conditional: `temp > 80 ? "too hot" : null` does not compile. Return an empty value, such as `""` or `{}`, for "no result".
- One `cel_evaluate` call has one output type for all rows. Keep the policies of each output type in their own table, and check them with the same output type.

## cel_check

```sql
PolicyChecked := SELECT rule_set, policy, updated_at,
    cel_check(policy, 'ROW<device STRING NOT NULL, temp INT, status STRING>') AS policy_error,
    cel_check(policy, 'ROW<device STRING NOT NULL, temp INT, status STRING>', 'STRING') AS message_error,
    cel_check(policy) AS grammar_error
  FROM PolicySubmissions;
```

| Argument | Value |
|----------|-------|
| `policy` | The CEL policy. A NULL policy returns NULL. |
| `variables_type` | A string literal with a Flink `ROW` type. Each field is a policy variable. |
| `output_type` | Optional. The same output type as in `cel_evaluate`. The default is `'BOOLEAN'`. |

The function returns the compile error as a `STRING`, or NULL when the policy is valid.

| Policy | `cel_check(policy, 'ROW<temp INT, status STRING>')` | `cel_check(policy)` |
|--------|------------------------------------------------------|---------------------|
| `temp > 75 && status == "ACTIVE"` | NULL | NULL |
| `tmp > 75` | `... undeclared reference to 'tmp' ...` | NULL |
| `temp > 75 &&` | `... mismatched input '<EOF>' ...` | the same error |
| `temp > "high"` | `... found no matching overload for '_>_' ...` | NULL |
| `temp + 1` | `... expected type 'bool' but found 'int' ...` | NULL |

- Write `variables_type` with the columns of the `cel_evaluate` input, without the policy column. Copy each type exactly, also each `NOT NULL` marker. CEL has no nullable flag like Flink: `INT` becomes `wrapper(int)`, which a policy can compare with `null`, and `INT NOT NULL` becomes `int`, which it cannot. With a different marker, `cel_check` can accept a policy that `cel_evaluate` rejects on every row.
- Give the same `output_type` as the `cel_evaluate` call that runs the policy.
- `cel_check(policy)` does not know the columns or the result type. Use it only where the columns are not known when a policy is submitted.
- A missing, non-literal or invalid `variables_type` or `output_type` fails during planning.

## Pattern

Check each submitted policy, keep the latest valid policy with a temporal join, then evaluate it:

```sql
IMPORT stdlib.cel.*;

PolicyChecked := SELECT rule_set, policy, updated_at,
    cel_check(policy, 'ROW<device STRING NOT NULL, temp INT, status STRING, event_time TIMESTAMP_LTZ(3) NOT NULL>') AS policy_error
  FROM PolicySubmissions;

_AcceptedPolicies := SELECT rule_set, policy, updated_at FROM PolicyChecked WHERE policy_error IS NULL;
_PolicyCur := DISTINCT _AcceptedPolicies ON rule_set ORDER BY updated_at DESC;

_ReadingsWithPolicy := SELECT r.device, r.temp, r.status, r.event_time, p.policy
  FROM Readings r
  LEFT JOIN _PolicyCur FOR SYSTEM_TIME AS OF r.event_time AS p ON p.rule_set = r.rule_set;

/*+ primary_key(device, event_time) */
ReadingResult := SELECT device, CAST(event_time AS TIMESTAMP_LTZ(3)) AS event_time,
    cel_output AS matched, cel_error
  FROM cel_evaluate(
    input   => TABLE _ReadingsWithPolicy,
    policy  => DESCRIPTOR(policy),
    on_time => DESCRIPTOR(event_time));
```

- A rejected policy never reaches `_PolicyCur`, so the last valid policy stays in force.
- Return `policy_error` to the user who submits the policy, for example in the API result.
- Over a `STREAM`, such as the result of a temporal join, the `cel_evaluate` result is a `STREAM`. It needs no `primary_key` hint: without one, the database export uses a hash of all columns as the key. Add a hint, such as `device, event_time`, to give the result a key with a meaning: one row for each device and event time.
- Cast the passed-through `event_time` to `TIMESTAMP_LTZ(3)`. `cel_evaluate` appends `rowtime`, which stays the only event-time attribute.
- Policies change rarely, so a quiet policy source can hold back the event-time temporal join. Read the idle-timeout rules in the `/configure-sqrl` skill, `flink.md`.
- Write no `engine` hint for a table that calls `cel_evaluate` or `cel_check`. PostgreSQL cannot run these functions, so the compiler computes those tables in Flink. Add `/*+ engine(flink) */` only for a reason that the compiler cannot see, such as an index, see "Where a table runs" in [SKILL.md](../SKILL.md).
- Call `cel_evaluate` and `cel_check` in a table, not in a query function or a test table. A query function and a test table always run in the database. With PostgreSQL, the `compile` command fails for a query function, and the `test` command fails for a test table, with `Stage [postgres] does not support capabilities: [cel_check (function)]`. For a test table, `compile` succeeds, so run `test` to find the error. Read the `cel_output` or `policy_error` column of the table in the query function or test table.

## Tables that change

`cel_evaluate` reads only insert-only tables. An aggregate, a regular join, a `DISTINCT` table or a CDC source updates its rows, so a direct call fails to compile:

```text
StreamPhysicalProcessTableFunction doesn't support consuming update changes which is produced by node GroupAggregate(...)
```

Put the Flink function `TO_CHANGELOG` in front. It turns each change into an inserted row, and a new column `op` holds the kind of the change: `INSERT`, `UPDATE_BEFORE` (the old row), `UPDATE_AFTER` (the new row) or `DELETE`.

The result of `cel_evaluate` is then a stream. In many cases you can use this stream as it is. Converting it back to a table that changes is optional. Choose by the result that you need:

| Result | After `cel_evaluate` | Table type |
|--------|----------------------|------------|
| One event for each new value, such as an alert or a decision log | Nothing, use the stream | `STREAM` |
| The latest policy result of each key, when deletes do not matter | `DISTINCT ... ON` | `STATE` |
| The current policy result of each key, without the deleted rows | `FROM_CHANGELOG` | `RELATION` |

Example: each order updates the total of its customer, and the CEL policy gives the customer a tier, `gold` or `basic`. All three results start from this table, which changes and has a policy column:

```sql
_Totals := SELECT customer_id, SUM(amount) AS total, MAX(order_time) AS last_order_time
  FROM Orders GROUP BY customer_id;
_TotalsWithPolicy := SELECT customer_id, total, last_order_time,
    'total >= 1000 ? "gold" : "basic"' AS policy
  FROM _Totals;
```

**Events.** List only the new rows in `op_mapping`. `TO_CHANGELOG` drops each kind that the map leaves out, so `cel_evaluate` runs one time for each update:

```sql
_NewTotals := SELECT * FROM TO_CHANGELOG(
    input      => TABLE _TotalsWithPolicy,
    op_mapping => MAP['INSERT', 'INSERT', 'UPDATE_AFTER', 'UPDATE_AFTER']);
TierEvent := SELECT customer_id, total, last_order_time, cel_output AS tier, cel_error
  FROM cel_evaluate(input => TABLE _NewTotals, policy => DESCRIPTOR(policy), output_type => 'STRING',
                    on_time => DESCRIPTOR(last_order_time));
```

**Latest result.** Start from the events, and keep the newest row of each key. A key never disappears: when its row leaves the source table, the key keeps its last result:

```sql
LatestTier := DISTINCT TierEvent ON customer_id ORDER BY last_order_time DESC;
```

**Current table.** `FROM_CHANGELOG` also applies the deletes, so a deleted key disappears from the result. It is useful when you need only the rows that are in the source table now. Keep every kind of change, and pass `op` on to `FROM_CHANGELOG`, which turns the rows back into a table that changes:

```sql
_TotalsChangelog := SELECT * FROM TO_CHANGELOG(input => TABLE _TotalsWithPolicy);
_TierChangelog := SELECT op, customer_id, total, cel_output AS tier, cel_error
  FROM cel_evaluate(input => TABLE _TotalsChangelog, policy => DESCRIPTOR(policy), output_type => 'STRING',
                    on_time => DESCRIPTOR(last_order_time));
/*+ primary_key(customer_id) */
CustomerTier := SELECT * FROM FROM_CHANGELOG(input => TABLE _TierChangelog);
```

- Call `cel_evaluate` directly on a `STREAM`. It is insert-only already.
- `on_time` is necessary only when the input of `cel_evaluate` has an event-time column, because `cel_evaluate` then fails to compile without it. `TO_CHANGELOG` keeps the event-time column without `on_time`, and Flink rejects `on_time` there when the input table changes. The maximum of an event-time column is also an event-time column, such as `last_order_time` in the example.
- `on_time` adds a second event-time column, `rowtime`. A table with two event-time columns fails to compile, so select only one of them, or cast the other one to a regular timestamp.
- For `DISTINCT ... ON`, an event-time column that never decreases for a key gives the newest row, such as `last_order_time` in the example. For two rows with the same event time, `DISTINCT` keeps the later one. With a regular timestamp it keeps the first one, and with a value that can decrease, such as a total, it can keep an old row.
- Keep `UPDATE_BEFORE` in front of `FROM_CHANGELOG`. An `op_mapping` with `UPDATE_AFTER` and without `UPDATE_BEFORE` fails to compile with `Invalid input arguments`.
- Add a `primary_key` hint to the `FROM_CHANGELOG` result with the key of the original table. A database export without it fails with `Could not determine primary key`.
- To see that a row left the table, the current-table pattern is safer than a filter on `op`. A row that a `WHERE` filter removes can give only an `UPDATE_BEFORE` row and no `DELETE` row, so a filter on `op = 'DELETE'` misses it.

## Policy variables

| Flink type | CEL type |
|------------|----------|
| `CHAR`, `VARCHAR` | `string` |
| `BOOLEAN` | `bool` |
| `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT` | `int` |
| `FLOAT`, `DOUBLE`, `DECIMAL` | `double` (a `DECIMAL` keeps about 15 significant digits) |
| `BINARY`, `VARBINARY` | `bytes` |
| `TIMESTAMP`, `TIMESTAMP_LTZ` | `timestamp` (a `TIMESTAMP` is read as UTC) |
| `DATE` | `timestamp` at midnight UTC |
| `INTERVAL DAY TO SECOND` | `duration` |
| `ARRAY<T>` | `list(T)` |
| `MAP<K, V>` with a string, integer or boolean key | `map(K, V)` |
| `ROW` | a struct with one typed field for each Flink field: a policy reads `location.city` |

- A policy can read a column only if its name is a CEL identifier: a letter or `_`, then letters, digits or `_`, and not a reserved word such as `in` or `null`. Rename other columns in SQL, for example `` `my-col` AS my_col ``.
- Convert a column of another type, such as `TIME`, in SQL before `cel_evaluate`. The compile logs a warning for each column that no policy can read, and a policy that reads one fails with an error that names the column type.
- Test a nullable column before you use it: `temp != null && temp > 80`. Without the test, a NULL value gives an evaluation error.
- A nullable `ARRAY` or `MAP` column is `dyn`. A policy can test it with `== null`, but the compiler does not check its element types.
- A `ROW` keeps its field types, so a wrong field name, such as `location.ctiy`, fails when the policy compiles. For a NULL field, `has(location.city)` is false and `location.city == null` is true. `0`, `""` and an empty array count as set. To read a field of a nullable nested `ROW`, test the `ROW` first: `has(item.detail) && has(item.detail.a)`.
- An int and a double compare with each other: `amount >= 100` works for a `DOUBLE` column. In arithmetic, write a double literal with a double column: `amount + 1.0`.
- The CEL standard library and its macros (`has`, `all`, `exists`, `exists_one`, `map`, `filter`) are available. CEL extensions are not.
- A policy cannot read the current time. Compare with a column, such as `event_time`, so that a replay gives the same result.
- One evaluation runs at most 100,000 macro iterations. A policy that needs more fails with `Iteration budget exceeded` in `cel_error`.

## Errors in cel_error

| Policy | Row | `cel_error` |
|--------|-----|-------------|
| `tmp > 80` | any | `ERROR: <input>:1:1: undeclared reference to 'tmp' ...` |
| `temp > 75 &&` | any | `ERROR: <input>:1:13: mismatched input '<EOF>' ...` |
| `temp > 80` | `temp` is NULL | `evaluation error at <input>:5: No matching overload for function '_>_' ...` |
| `opens_at == null` | `opens_at` is a `TIME` | `Column 'opens_at' has the type TIME(0), which a CEL policy cannot read. ...` |
| `temp > 80` with `output_type => 'STRING'` | any | `ERROR: <input>:1:6: expected type 'string' but found 'bool' ...` |
| `tags[0]` with `output_type => 'STRING'` | `tags` is `[NULL]` | `The policy returned null, but the output type is STRING.` |
