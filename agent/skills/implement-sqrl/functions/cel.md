# CEL Functions

Import with `IMPORT stdlib.cel.*;`. Use these functions for rules that users add or change at runtime, such as access grants, approval rules or alert conditions. A rule is a [CEL](https://cel.dev) policy, an expression that returns a boolean, stored as data: `temp > 80 && status == "ACTIVE"`. A rule change needs no new deployment and no UDF.

| Function | Description |
|----------|-------------|
| `cel_evaluate(input => TABLE t, policy => DESCRIPTOR(policy_column), on_time => DESCRIPTOR(event_time))` | Process table function. Evaluates the policy in `policy_column` of each row against the same row. Every other column whose name is a CEL identifier is a CEL variable of the same name and type. Passes all input columns through and appends `matched BOOLEAN` and `error STRING`. `on_time` is required if the input has an event-time attribute. |
| `cel_check(String policy, String variables_type)` | Returns the compile error of a policy against the columns in `variables_type`, for example `'ROW<device STRING, temp INT, status STRING>'`, or NULL if the policy is valid. It finds unknown columns, type mismatches and a result that is not a boolean. |
| `cel_check(String policy)` | Returns the grammar error of a policy, or NULL. It does not check columns or types, so a valid result does not mean that `cel_evaluate` can run the policy. Use the two-argument form when the columns are known. |

## Pattern

Check each submitted policy, keep the latest valid policy in force with a temporal join, then evaluate it:

```sql
IMPORT stdlib.cel.*;

PolicyChecked := SELECT rule_set, policy, updated_at,
    cel_check(policy, 'ROW<device STRING, temp INT, status STRING>') AS policy_error
  FROM PolicySubmissions;

_AcceptedPolicies := SELECT rule_set, policy, updated_at FROM PolicyChecked WHERE policy_error IS NULL;
_PolicyCur := DISTINCT _AcceptedPolicies ON rule_set ORDER BY updated_at DESC;

_ReadingsWithPolicy := SELECT r.device, r.temp, r.status, r.event_time, p.policy
  FROM Readings r
  LEFT JOIN _PolicyCur FOR SYSTEM_TIME AS OF r.event_time AS p ON p.rule_set = r.rule_set;

/*+ primary_key(device, event_time) */
ReadingResult := SELECT device, CAST(event_time AS TIMESTAMP_LTZ(3)) AS event_time, matched, error
  FROM cel_evaluate(
    input   => TABLE _ReadingsWithPolicy,
    policy  => DESCRIPTOR(policy),
    on_time => DESCRIPTOR(event_time));
```

- List in `variables_type` the columns of the `cel_evaluate` input, without the policy column.
- Write no `engine` hint for a table that calls `cel_evaluate` or `cel_check`. PostgreSQL cannot run these functions, so PostgreSQL is never a choice for those tables, and the compiler computes them in Flink. Add `/*+ engine(flink) */` only for a reason that the compiler cannot see, such as an index, see "Where a table runs" in [SKILL.md](../SKILL.md).
- Call `cel_evaluate` and `cel_check` in a table, not in a query function or a test table. A query function and a test table always run in PostgreSQL, so the compile fails with `Stage [postgres] does not support capabilities: [cel_check (function)]`. Read the `matched` or `policy_error` column of the table in the query function.
- Add a `primary_key` hint to the result table. SQRL cannot find the key after a process table function.
- Cast the passed-through `event_time` to `TIMESTAMP_LTZ(3)`. `cel_evaluate` appends `rowtime`, which stays the only event-time attribute.
- Set `table.exec.source.idle-timeout` for the Flink engine when the policy source gets few records, so that the temporal join advances.

## Results

| `matched` | `error` | Meaning |
|-----------|---------|---------|
| `true` or `false` | NULL | The policy ran. |
| NULL | the compile or evaluation error | The policy failed. The job continues. |
| NULL | NULL | The row has no policy. |

## Column types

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
| `ROW` | `map(string, dyn)`, keyed by field name |

- A policy can read a column only if its name is a CEL identifier: a letter or `_`, then letters, digits or `_`, and not a reserved word such as `in` or `null`. Rename other columns in SQL, for example `` `my-col` AS my_col ``.
- Convert a column of another type, such as `TIME`, in SQL before `cel_evaluate`. The compile logs a warning for each column that no policy can read.
- Test a nullable column before you use it: `temp != null && temp > 80`. Without the test, a NULL value gives an evaluation error.
- A policy cannot read the current time. Compare with a column, such as `event_time`.
