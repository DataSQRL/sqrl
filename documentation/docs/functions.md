---
title: "Functions"
description: "Use Flink and DataSQRL system functions, import library functions, and write your own user-defined functions (UDFs) in SQRL scripts."
---

# Functions

## System Functions

DataSQRL supports all of [Flink's built-in system functions](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/functions/systemfunctions/).

SQRL adds [system functions](functions-system-generated) with support for:
* a binary JSON type (JSONB) to represent semi-structured data efficiently.
* a vector type to represent embeddings.
* text manipulation and full text search.

System functions are always available and do not need to be imported. Take a look at the [full list of SQRL system function](functions-system-generated).

## Function Libraries

SQRL includes [standard libraries](functions-library-generated) that can be imported into a SQRL script as follows:

```sql
IMPORT stdlib.math.*;
```
Imports all functions from the `math` library into the script. Replace `math` with the library you wish to import.

```sql
IMPORT stdlib.math.hypot AS hypotenuse;
```
Imports a single function `hypot` from the `math` library under the name `hypotenuse`. The renaming with `AS` is optional and is omitted when you want to use the original name.

Check out the [full list of function libraries](functions-library-generated).

### Evaluating Rules with CEL

The `cel` library evaluates rules that users add or change at runtime, such as access grants, approval rules, alert conditions or alert messages. A rule is a [Common Expression Language (CEL)](https://cel.dev) policy, an expression stored as data, for example `temp > 80 && status == "ACTIVE"` (returns a `BOOLEAN`) or `temp > 80 ? "too hot" : "ok"` (returns a `STRING`). A rule change needs no new deployment.

The pattern has three steps: check each submitted policy, keep the policy in force at each event's time, and evaluate it against the event.

```sql
IMPORT stdlib.cel.*;

-- 1. Check each submitted policy against the columns that cel_evaluate reads in step 3
PolicyChecked := SELECT rule_set, policy, updated_at,
    cel_check(policy, 'ROW<device STRING NOT NULL, temp INT, status STRING, event_time TIMESTAMP_LTZ(3) NOT NULL>') AS policy_error
  FROM PolicySubmissions;

-- 2. Keep the latest valid policy for each rule set, and give each reading the policy in force at its time
_AcceptedPolicies := SELECT rule_set, policy, updated_at FROM PolicyChecked WHERE policy_error IS NULL;
_PolicyCur := DISTINCT _AcceptedPolicies ON rule_set ORDER BY updated_at DESC;

_ReadingsWithPolicy := SELECT r.device, r.temp, r.status, r.event_time, p.policy
  FROM Readings r
  LEFT JOIN _PolicyCur FOR SYSTEM_TIME AS OF r.event_time AS p ON p.rule_set = r.rule_set;

-- 3. Evaluate the policy of each reading against the same reading. A device sends many readings,
--    so the key is the device and the event time.
/*+ primary_key(device, event_time) */
ReadingResult := SELECT device, CAST(event_time AS TIMESTAMP_LTZ(3)) AS event_time, cel_output, cel_error
  FROM cel_evaluate(
    input   => TABLE _ReadingsWithPolicy,
    policy  => DESCRIPTOR(policy),
    on_time => DESCRIPTOR(event_time));
```

`cel_evaluate` makes every input column except the policy column a CEL variable of the same name and type. It passes all input columns through and appends two columns:

| Column | Value |
|--------|-------|
| `cel_output` | The result of the policy. Its type is the `output_type` argument, `BOOLEAN` by default. NULL when the policy fails or the row has no policy. |
| `cel_error` | Why the policy failed to compile or to evaluate. NULL otherwise. A failed policy never stops the job. |

A policy can also return a value other than a boolean, for example a message that explains a decision. Give the type of the result in the `output_type` argument:

```sql
/*+ primary_key(device, event_time) */
ReadingMessage := SELECT device, CAST(event_time AS TIMESTAMP_LTZ(3)) AS event_time, cel_output AS message, cel_error
  FROM cel_evaluate(
    input       => TABLE _ReadingsWithMessagePolicy,
    policy      => DESCRIPTOR(policy),
    output_type => 'STRING',
    on_time     => DESCRIPTOR(event_time));
```

With the policy `temp > 80 ? "too hot" : "ok"`, a reading with `temp = 90` gives `message = 'too hot'`. A policy whose result has another type fails to compile, and `cel_check(policy, variables_type, 'STRING')` rejects it when it is submitted.

- `cel_check(policy, variables_type [, output_type])` returns the compile error of a policy, or NULL when it is valid. List the columns of the `cel_evaluate` input in `variables_type`, without the policy column. Copy each type exactly, also each `NOT NULL` marker: CEL has no nullable flag like Flink, so `INT` and `INT NOT NULL` become different CEL types. `cel_check(policy)` checks only the CEL grammar, so it accepts a policy that reads an unknown column.
- A rejected policy never reaches `_PolicyCur`, so the last valid policy stays in force.
- Policies change rarely, so a quiet policy source can hold back the event-time temporal join. See the idle-timeout rules in [Flink configuration](configuration-engine/flink).
- `cel_evaluate` passes `event_time` through and also appends `rowtime`. Cast the passed-through `event_time` to `TIMESTAMP_LTZ(3)`, so that `rowtime` stays the only event-time attribute.
- PostgreSQL cannot run `cel_evaluate` or `cel_check`, so PostgreSQL is never a choice for the tables that call them. The compiler computes those tables in Flink without an `engine` hint.
- Call `cel_evaluate` and `cel_check` in a table, not in a query function or a test table. A query function and a test table always run in the database. With PostgreSQL, the compile fails for a query function, and the [test command](compiler#test-command) fails for a test table, with `Stage [postgres] does not support capabilities: [cel_check (function)]`. Read the `cel_output` or `policy_error` column of the table in the query function or test table. See [Functions in the Database](#functions-in-the-database).

#### Policy Variables and Output Types

Each input column of `cel_evaluate`, except the policy column, is a CEL variable with this type:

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

- Test a nullable column before you use it: `temp != null && temp > 80`. Without the test, a NULL value gives an evaluation error in `cel_error`.
- For a NULL field of a `ROW`, `has(location.city)` is false and `location.city == null` is true.
- A policy can read a column only if its name is a CEL identifier, such as `temp` or `event_time`. Rename other columns in SQL, for example `` `my-col` AS my_col ``.
- Convert a column of another type, such as `TIME`, in SQL before `cel_evaluate`.
- The `output_type` can be any type in the table, also inside an `ARRAY` or `MAP`, except `ROW` and `DATE`. Return a `MAP` for a result with several fields.
- Use `STRING` and `BYTES` as output types, not `VARCHAR(n)`, `CHAR(n)` or `BINARY(n)`. A type with a length limit fails during planning.

## Functions in the Database

The compiler computes a table in the database only if the database can run every function that the table calls. PostgreSQL runs the SQL standard functions, such as `UPPER`, and the functions that DataSQRL translates for PostgreSQL, such as `TRANSLATE`. It cannot run other functions, such as user-defined functions (scalar, aggregate, table and process table functions) or `JSON_QUOTE`, so the compiler computes a table that calls one in Flink. With Iceberg, every engine that queries the table, such as DuckDB, has to run the function.

Query functions, relationships and test tables always run in the database, and so does a table with `/*+ engine(postgres) */`. If one of them calls a function that the database cannot run, the compile fails with `Could not find execution stage for [...]`, and the stage analysis below the error names the function:

```
Stage [postgres] does not support capabilities: [JSON_QUOTE (function)]
```

Call the function in a table that Flink computes, and read its result column in the query function or test table.

Some functions that PostgreSQL runs take only some arguments there. With another argument, the compile fails with an error that names the function, such as `Postgres can only run DATE_FORMAT with a literal pattern`:

- `DATE_FORMAT` needs a `TIMESTAMP` or `TIMESTAMP_LTZ` value and a literal pattern that uses only the fields `y`, `u`, `M`, `L`, `d`, `D`, `Q`, `q`, `E`, `a`, `H`, `h`, `m`, `s` and `S`, so no week-based fields, eras or time zones.
- `SHA2` needs a hash length of 224, 256, 384 or 512.
- `TIMESTAMPDIFF` counts months and years only between `TIMESTAMP`, `TIMESTAMP_LTZ` or `DATE` values.
- `PRINTF` needs a literal format.

Compute such a call in a table with `/*+ engine(flink) */`.

PostgreSQL reads the pattern of `REGEXP`, `REGEXP_EXTRACT`, `REGEXP_EXTRACT_ALL` and `REGEXP_REPLACE` as a PostgreSQL regular expression, not as the Java regular expression that Flink reads. The compiler does not convert the pattern, and many patterns match the same text in both, but not all of them: `\b` is a word boundary in Java and a backspace in PostgreSQL, which writes a word boundary as `\y`, PostgreSQL rejects `\p{L}`, and for `a|ab`, Java takes the first alternative that matches, `a`, while PostgreSQL takes the longest match, `ab`. If the pattern relies on Java's behavior, compute the function in a table with `/*+ engine(flink) */`. PostgreSQL does not run `REGEXP_COUNT`, `REGEXP_INSTR` and `REGEXP_SUBSTR`, for the same reason.

The PostgreSQL translations of `ARRAY_SORT` and `ARRAY_REVERSE` use functions that PostgreSQL 18 added (see [Version Compatibility](compatibility.md)).

The compiler cannot check everything that PostgreSQL rejects, such as an argument type that a PostgreSQL function does not take. The [test command](compiler#test-command) prepares every PostgreSQL query of the API, and fails on a query that PostgreSQL cannot plan.

DuckDB runs `ROUND` and `TRUNCATE` of a `DECIMAL` to a number of digits that comes from a column. The result has the `DECIMAL` type of the value, as in Flink, and DuckDB fails the query when a rounded value needs more integer digits than that type has. For `amount` of type `DECIMAL(10, 3)`, `ROUND(amount, 0)` of 9999999.999 fails with `Conversion Error: Casting value "10000000" to type DECIMAL(10,3) failed`, also inside a `CAST` to a wider `DECIMAL`, while Flink returns 10000000.000. One such row fails the whole query. If the data can round up to the next power of ten, cast the value to a `DECIMAL` with one more integer digit before the call, such as `ROUND(CAST(amount AS DECIMAL(11, 3)), digits)`.

## User Defined Functions

Extend SQRL with Java implementations of [Flink user-defined functions (UDFs)](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/functions/udfs/), such as scalar, table, aggregate, and asynchronous scalar functions.
SQRL discovers functions in your project and makes them available through `IMPORT` statements.

Choose the authoring workflow that fits your function:

* [JBang scripts](#jbang-scripts) are the quickest option for self-contained functions, functions with a small number of dependencies, or functions that [share helper code](#shared-code). DataSQRL builds them during compilation.
* [Java projects](#java-projects) are appropriate for larger UDFs, extensive testing, or an existing Maven or Gradle build. The JAR must be built and packaged manually!

In both workflows, the function is imported by its project directory and class name, not by its Java package name. For example, a function placed in `usrlib/` is imported as:

```sql
IMPORT usrlib.MyScalarFunction;
```

### JBang Scripts

[JBang](https://www.jbang.dev/) lets you write a UDF as a single Java source file. DataSQRL builds and packages these scripts during compilation. Installing JBang locally is optional, it can be useful to build a script independently:

```shell
jbang --version
```

Place the script in a directory within the SQRL project. The following layout defines a function named `MyScalarFunction` that can be imported from `myudf.sqrl`:

```text
my-project/
├── myudf.sqrl
└── usrlib/
    └── MyScalarFunction.java
```

Every JBang UDF script must meet these requirements:

* Its first line must be exactly `///usr/bin/env jbang "$0" "$@" ; exit $?`.
* It must contain exactly one `public` class that extends a supported Flink UDF base class, such as `ScalarFunction`, `TableFunction`, or `AggregateFunction`.
* The public class name must match the file name.

For example, create `usrlib/MyScalarFunction.java`:

```java
///usr/bin/env jbang "$0" "$@" ; exit $?
//DEPS org.apache.flink:flink-table-common:2.3.1

import org.apache.flink.table.functions.ScalarFunction;

public class MyScalarFunction extends ScalarFunction {

  public long eval(long left, long right) {
    return left + right;
  }
}
```

Import and use the function in your SQRL script:

```sql
IMPORT usrlib.MyScalarFunction;

Result := SELECT MyScalarFunction(2, 3) AS total;
```

#### Dependencies

Declare dependencies with JBang's `//DEPS` directives. Every JBang UDF must declare `flink-table-common` to compile against Flink. The [`add-func` command](compiler#add-func-command) generates UDFs that already declare it.
Use the Flink version supported by the DataSQRL release:

```java
///usr/bin/env jbang "$0" "$@" ; exit $?
//DEPS org.apache.flink:flink-table-common:2.3.1
//DEPS org.apache.commons:commons-text:1.12.0

import org.apache.commons.text.WordUtils;
import org.apache.flink.table.functions.ScalarFunction;

public class TitleCase extends ScalarFunction {

  public String eval(String value) {
    return WordUtils.capitalizeFully(value);
  }
}
```

JBang does not support provided dependencies, so DataSQRL treats the Flink artifacts that its runtime ships, such as `flink-table-common`, and the Iceberg Flink runtime, `iceberg-flink-runtime-<Flink minor>`, as provided: the deployed JAR bundles neither them nor the libraries that only they pull in. The runtime's versions of them, listed in the [compatibility table](compatibility.md), are what run. To use Iceberg classes in a UDF, declare `iceberg-flink-runtime-<Flink minor>` and not `iceberg-core` or `iceberg-api`, which the JAR would bundle. Declare every library that your UDF imports, even if Flink already depends on it, like `commons-text` above, as the Flink runtime might not provide it. The compiler warns when a UDF uses a library that it only gets through Flink.

DataSQRL compiles all eligible JBang scripts in the project into a deployable JAR and discovers their functions automatically. No `@AutoService` annotation or manual JAR build is required. It caches the result as `jbang-udfs.jar` in the deepest directory that contains all JBang scripts of the project and rebuilds it when a script changes, or when a newer DataSQRL version builds it differently. Delete `jbang-udfs.jar` to force a rebuild. An [included project](configuration.md#include-other-sources) with JBang scripts gets its own JAR, deployed as `jbang-udfs-<namespace>.jar`. Since each JAR bundles its own dependencies, the compiler warns when the project and its included projects outside of the project folder deploy more than one JBang JAR, as different versions of the same dependency can cause failures at runtime. The compilation fails if two projects define different JBang UDFs with the same class name, because only one of them can be loaded at runtime, so give them distinct names or packages.

#### Shared Code

To share code between JBang UDFs, put it in a helper `.java` file next to the scripts, and name the helper in each UDF that uses it with JBang's `//SOURCES` directive. Write the helper without the `///usr/bin/env jbang` first line, so that DataSQRL does not treat it as a UDF:

```java
///usr/bin/env jbang "$0" "$@" ; exit $?
//DEPS org.apache.flink:flink-table-common:2.3.1
//SOURCES TextUtils.java

import org.apache.flink.table.functions.ScalarFunction;

public class Slug extends ScalarFunction {

  public String eval(String value) {
    return TextUtils.slug(value);
  }
}
```

DataSQRL reads `//DEPS` only from the UDF scripts, not from the helpers. Declare each library that a helper imports in each UDF that names the helper, or the deployed JAR does not bundle it. DataSQRL also checks only the UDF scripts for changes: delete `jbang-udfs.jar` after you change a helper.

#### Process Table Functions

A process table function (PTF) extends `ProcessTableFunction`. It reads a table, keeps state for each partition key, and can set event-time timers. Call it with named arguments, and give the partition key and the event-time column:

```sql
IMPORT usrlib.FirstStartReady;

-- FirstStartReady emits at most one row for each workflow_id
/*+primary_key(workflow_id) */
Decisions := SELECT * FROM FirstStartReady(
               event => TABLE WorkflowEvents PARTITION BY workflow_id,
               on_time => DESCRIPTOR(log_time));
```

The output has the partition columns, then the columns of the PTF, then the event-time column `rowtime`.

The planner gives the output a [table type](sqrl-language#type-system), and the type decides if the output needs a `primary_key` hint:

| PTF | Output type | `primary_key` hint |
|-----|-------------|--------------------|
| The PTF only emits new rows. This is the case for every PTF that does not implement `ChangelogFunction`, with row or set semantics, over any input | `STREAM` | Not necessary. Each row is a new event. Without a key, the database export uses a hash of all columns as the key. The database then keeps every output row, as a history. For the latest row of each key, such as each sensor, add `DISTINCT ... ON <key> ORDER BY <time> DESC` after the PTF. |
| The PTF emits updates or deletes: it implements `ChangelogFunction`, and its `getChangelogMode` returns updates or deletes | `RELATION` | Necessary. The output rows can change, and the planner cannot infer a key. Without the hint, the compile fails with `Could not determine primary key`. |

The planner uses the same rule as Flink. A PTF declares updates or deletes only with `ChangelogFunction`, so a PTF that does not implement it only emits new rows, also when it keeps state. A PTF that implements `ChangelogFunction` declares its output in `getChangelogMode`. The planner calls this method with the changelog mode of each input table: `ChangelogMode.insertOnly()` for a `STREAM`, and `ChangelogMode.all()` for any other table type. When the method returns `ChangelogMode.insertOnly()`, the output is a `STREAM`.

The output of `ScoreOrder` needs no hint:

```java
// ScoreOrder reads one row at a time and keeps no state: its table argument has row semantics
@DataTypeHint("ROW<risk STRING>")
public class ScoreOrder extends ProcessTableFunction<Row> {
  public void eval(@ArgumentHint(ArgumentTrait.ROW_SEMANTIC_TABLE) Row input) {
    Double amount = input.getFieldAs("amount");
    collect(Row.of(amount != null && amount > 100 ? "high" : "low"));
  }
}
```

```sql
IMPORT usrlib.ScoreOrder;

-- ScoreOrder does not implement ChangelogFunction, so ScoredOrders is a STREAM
ScoredOrders := SELECT * FROM ScoreOrder(input => TABLE Orders, on_time => DESCRIPTOR(`time`));
```

`FirstStartReady` above has set semantics and keeps state for each `workflow_id`, but it does not implement `ChangelogFunction`. So its output is a `STREAM` too, and its `primary_key` hint gives the database one row for each `workflow_id`. For a hint, use columns that are unique for each output row. The partition key alone is unique only when the PTF emits at most one row for each key. Otherwise, add a column of the PTF output that tells the rows of one key apart, such as the id of the input row. Rows with the same key replace each other in the database. `rowtime` alone does not tell the rows apart, because two rows can have the same time.

### Java Projects

Use a standard Java project when your UDF has a more involved build, or dependencies that are better managed with Maven or Gradle. Place the built JAR in a directory within the SQRL project. The directory containing the JAR becomes the import namespace.

For example, this project layout imports `MyScalarFunction` from the Maven `target` directory:

```text
my-project/
├── myudf.sqrl
└── myjavafunction/
    ├── pom.xml
    ├── src/
    │   └── main/java/com/example/MyScalarFunction.java
    └── target/
        └── myjavafunction.jar
```

Implement a Flink UDF and register it with Java's service loader. The [`@AutoService`](https://github.com/google/auto/tree/main/service) annotation generates the required registration when your build includes its annotation processor:

```java
package com.example;

import com.google.auto.service.AutoService;
import org.apache.flink.table.functions.ScalarFunction;

@AutoService(ScalarFunction.class)
public class MyScalarFunction extends ScalarFunction {

  public long eval(long left, long right) {
    return left + right;
  }
}
```

If you do not use `@AutoService`, add the equivalent service-loader file yourself. For the example above, create `META-INF/services/org.apache.flink.table.functions.ScalarFunction` in the JAR with this content:

```text
com.example.MyScalarFunction
```

Package any dependencies your UDF needs at runtime into the deployable JAR. Mark Flink dependencies as provided or compile-only so that the UDF uses DataSQRL's Flink runtime rather than shipping a second copy.

Build the project before compiling SQRL, then import the function using the directory that contains the JAR:

```shell
mvn -f myjavafunction/pom.xml package
```

```sql
IMPORT myjavafunction.target.MyScalarFunction;
```

DataSQRL scans JARs under the project directory during compilation, discovers registered Flink UDFs, and packages the JAR with the application.

See the [complete UDF examples](https://github.com/DataSQRL/datasqrl-examples/tree/main/user-defined-function), including [JBang](https://github.com/DataSQRL/datasqrl-examples/tree/main/user-defined-function/jbang) and [Maven project](https://github.com/DataSQRL/datasqrl-examples/tree/main/user-defined-function/maven-project) variants.
