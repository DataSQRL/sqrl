---
name: implement-udf
description: Use when SQRL/SQL, the system functions and the standard library functions (stdlib) together cannot implement required logic. Use to create custom scalar, aggregate, table or process table functions in Java, or to use the functions of a jar in the project.
---

# Implement User Defined Function

Look up the available functions before you implement a UDF:

1. Read [functions.md](../implement-sqrl/functions.md) of the `implement-sqrl` skill in full.
2. Read in detail each `functions/<name>.md` file that is related to the task.
3. Use a Flink SQL function, a DataSQRL system function or a standard library function (`IMPORT stdlib.<library>.*`) when one does the job. A combination of them in SQL is also good.

Implement a UDF only when step 3 gives no solution. The available functions keep the project code short and easy to read, and they are already tested.

## Two Ways DataSQRL Loads a UDF

| Source | Who builds the jar | When to use it |
|---|---|---|
| A JBang script, such as `functions/MyFunction.java` | `compile`, `test` and `run` build it | Every function that you write |
| A jar that the user built and keeps in the project, such as `udfs/acme-functions.jar` | The user, outside DataSQRL | Functions that the user already has |

- Write every new function as a JBang script. This applies to every function kind (scalar, async scalar, aggregate, table and process table functions), and also to a project that already has a jar from the user.
- Never run Maven or Gradle. The container has neither tool, so you cannot build a Maven or Gradle project.

## When the Requirements Ask for Maven or Gradle

You cannot build a Maven or Gradle project, so you cannot follow such a requirement as written. This is a decision for the user. Tell the user about the conflict, quote the requirement, and give both options:
1. JBang scripts in `functions/`. You build and test them. Use this option unless the user chooses option 2.
2. A Maven or Gradle project that the user builds and brings as a jar. You can write its sources, but you cannot test them until the user adds the jar.

## Implement New UDF

Follow these steps:
- Initialize function with `/opt/agent/cmd.sh add-func -r <project-root> <function-name>` to create a scalar UDF. Append `--aggregate` to create an aggregate function. For an async scalar, table or process table function, write the file yourself with the same two first lines. `-r` is the project root relative to `/workspace`, the same value you pass to `compile` and `test`, and not the current directory. It must stay inside `/workspace`: a root such as `../other` is rejected with `Project root must be inside the workspace`. Without `-r` the project root is `/workspace`.
- New function implementation is added in the project's `functions/` folder with the name `<function-name>.java`
- The generated file declares `//DEPS org.apache.flink:flink-table-common:<version>` with the compiler's Flink version. Keep this line: the UDF does not compile without it.
- Import the function into the SQRL script as [Import a UDF](#import-a-udf) shows.

## Edit UDF

Follow these steps:
- Edit the `.java` file in the `functions/` folder
- Use the Java standard library, or a library that you declare with `//DEPS`, as [Libraries](#libraries) says
- Use JBANG `//DEPS` to include dependencies, next to the generated `flink-table-common` one. Declare every library you import, even one that Flink already depends on: Flink's own dependencies are not bundled, and the compiler warns with `JBang UDFs use libraries that only come with the provided Flink dependencies` when a UDF uses one without declaring it. For Iceberg classes, declare `org.apache.iceberg:iceberg-flink-runtime-<Flink minor>`, which is provided like Flink, and not `iceberg-core` or `iceberg-api`, which would be bundled
- `compile`, `test` and `run` build the UDFs with JBang. A build failure stops the command with `[FATAL] Failed to build JBang UDF(s) [...]` followed by the javac output: fix the reported file and line before anything else
- Implement tests for the function in the `main` method
- Execute the `main` method after each edit to ensure function compiles and works correctly

## Import a UDF

The import path is the folder path of the file, with dots between the folder names, followed by the class name. Use the class name, not the Java package. The same rule applies to a JBang script and to a jar from the user.

| File | Import from a script in the project root |
|---|---|
| `functions/MyFunction.java` (JBang) | `IMPORT functions.MyFunction;`, or `IMPORT functions.*;` for all functions in the folder |
| `udfs/acme-functions.jar` with the class `com.acme.NormalizeIban` | `IMPORT udfs.NormalizeIban;` |
| `wf_functions/target/wf-functions.jar` with the class `com.example.wf.WfHash` | `IMPORT wf_functions.target.WfHash;` |
| `acme-functions.jar` directly in the project root | `IMPORT NormalizeIban;` |

The name of the jar file is not part of the import.

**From a script in a subfolder**, start the path with the reserved `root` prefix: `IMPORT root.functions.MyFunction;` or `IMPORT root.udfs.NormalizeIban;`. In a script that another script imports, SQRL resolves a path without `root` from the folder of that script, and a relative dot-path cannot climb upward. So in `scripts/logic.sqrl`, `IMPORT udfs.NormalizeIban;` fails with `Could not find module [udfs.NormalizeIban] at path: [udfs/NormalizeIban]`. The `root` prefix works from every script. (Inside an included project, keep the import relative so it travels with the copied files.)

## Share Code Between UDFs

Put shared code in a helper `.java` file in `functions/`, and name it in each UDF that uses it with `//SOURCES`. Write the helper without the `///usr/bin/env jbang` first line: DataSQRL treats only a file with that line as a UDF, and ignores the helper.

- Declare each library of the helper with `//DEPS` in each UDF that names the helper, not in the helper. DataSQRL bundles only the `//DEPS` of UDF scripts, so a `//DEPS` line in the helper compiles, but the job fails with `NoClassDefFoundError`.
- After you change a helper, delete `jbang-udfs.jar` next to the UDF scripts before `compile` or `test`. DataSQRL checks only the UDF scripts for changes, so it otherwise reuses the jar with the old helper code and shows `Skip building JBang UDFs, as a valid JBang JAR is already present`.

```java
///usr/bin/env jbang "$0" "$@" ; exit $?
//DEPS org.apache.flink:flink-table-common:<version>
//SOURCES WorkflowIds.java

import org.apache.flink.table.functions.ScalarFunction;

public class WfHash extends ScalarFunction {
  public String eval(String workflowId, String step) {
    return WorkflowIds.hash(workflowId, step);  // one implementation, shared with other UDFs
  }
}
```

## Process Table Functions

A process table function (PTF) extends `ProcessTableFunction<Row>`. It reads a table, keeps state for each partition key, and can set event-time timers. Use it for per-key logic that SQL cannot express, such as "the first START for each workflow emits one READY".

```java
///usr/bin/env jbang "$0" "$@" ; exit $?
//DEPS org.apache.flink:flink-table-common:<version>
//SOURCES WorkflowIds.java

import java.time.Instant;
import org.apache.flink.table.annotation.ArgumentHint;
import org.apache.flink.table.annotation.ArgumentTrait;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.StateHint;
import org.apache.flink.table.functions.ProcessTableFunction;
import org.apache.flink.types.Row;

@DataTypeHint("ROW<event_type STRING, step_id STRING>")
public class FirstStartReady extends ProcessTableFunction<Row> {

  public static class WorkflowState {
    public String workflowId;
    public Boolean readyEmitted;
  }

  // Flink calls eval for each row. The state is the state of the row's partition key.
  public void eval(Context ctx, @StateHint WorkflowState state,
      @ArgumentHint({ArgumentTrait.SET_SEMANTIC_TABLE, ArgumentTrait.REQUIRE_ON_TIME}) Row event) {
    TimeContext<Instant> time = ctx.timeContext(Instant.class);
    if ("START".equals(event.getFieldAs("event_type")) && state.workflowId == null) {
      state.workflowId = event.getFieldAs("workflow_id");
      time.registerOnTime("act", time.time());  // fires when the watermark passes this time
    }
  }

  // Flink calls onTimer when a timer fires. A PTF without timers has no onTimer.
  public void onTimer(OnTimerContext ctx, WorkflowState state) {
    if (state.readyEmitted == null) {
      collect(Row.of("READY", WorkflowIds.hash(state.workflowId, "start")));
      state.readyEmitted = true;
    }
  }
}
```

Call it in SQRL with named arguments:

```sql
IMPORT functions.FirstStartReady;

/*+primary_key(workflow_id) */
_Decisions := SELECT * FROM FirstStartReady(
                 event => TABLE WorkflowEvents PARTITION BY workflow_id,
                 on_time => DESCRIPTOR(log_time));
```

- `TABLE ... PARTITION BY <key>` gives the input table and the state key. The argument needs set semantics (`ArgumentTrait.SET_SEMANTIC_TABLE`): the PTF reads the rows of each key as a group, and can keep state and set timers for each key.
- `on_time => DESCRIPTOR(<time-column>)` names the event-time column. The argument needs `REQUIRE_ON_TIME` for timers.
- The output starts with the partition column, then the PTF columns, then the time column `rowtime`. The `on_time` column (`log_time` in the example) is not in the output under its own name.
- The table type of the output (see "Type System" in the `implement-sqrl` skill) decides if the output needs a `primary_key` hint:
  - **`STREAM`, no hint necessary:** the table argument has row semantics (`ArgumentTrait.ROW_SEMANTIC_TABLE`): the PTF reads one row at a time and keeps no state. The PTF only emits new rows: it does not implement `ChangelogFunction`. Each input table is a `STREAM`. Example: `eval(@ArgumentHint(ArgumentTrait.ROW_SEMANTIC_TABLE) Row input)`, called with `input => TABLE Orders`, where `Orders` is a `STREAM`. Each output row is a new event, and the database export uses a hash of all columns as the key. The database then keeps every output row, as a history. For the latest row of each key, such as each sensor, add `DISTINCT ... ON <key> ORDER BY <time> DESC` after the PTF.
  - **`RELATION`, hint necessary:** any other PTF. Example: `FirstStartReady` above, with set semantics and `PARTITION BY workflow_id`. The planner cannot infer a key, and without the hint the compile fails with `Could not determine primary key`.
- For a `RELATION` output, give the `primary_key` hint columns that are unique for each output row. The partition column alone is unique only when the PTF emits at most one row for each key, as in the example. Otherwise, give the PTF output a column that tells the rows of one key apart, such as the id of the input row, and add it to the key. Rows with the same key replace each other with no error. `rowtime` alone does not tell the rows apart, because two rows can have the same time.

## Where a Java Function Runs

Only Flink can run a Java function. The compiler computes a table that calls a UDF in Flink, so the table needs no engine hint. This applies to every UDF kind, a PTF included.

A query function, a relationship and a `/*+test */` table always run in the database, so they cannot call a UDF. A UDF call in one of them stops the build with `Could not find execution stage for [...]` and `Stage [postgres] does not support capabilities: [<Function> (function)]`. For a query function or a relationship, `compile` stops. For a test table, only `test` stops, because `compile` skips test tables. Call the UDF in a table, and select the result column in the query function or test table:

```sql
_CheckedDecisions := SELECT workflow_id, step_id = WfHash(workflow_id, 'start') AS step_id_ok
                     FROM _Decisions;
/*+test */
DecisionsTest := SELECT workflow_id, step_id_ok FROM _CheckedDecisions ORDER BY workflow_id;
```

The `/implement-sqrl` skill gives the full rule in "Where a table runs".

## Use a Jar from the User

A jar from the user holds functions that the user built outside DataSQRL, for example with Maven. Follow these steps:
1. Check that the jar registers its functions: `jar tf <path-to-jar> | grep META-INF/services/`. DataSQRL finds a function in a jar only through a service file that is named after its Flink base class, such as `META-INF/services/org.apache.flink.table.functions.ScalarFunction`. The file lists the full class names of the functions.
2. Import each function as [Import a UDF](#import-a-udf) shows.
3. Use the jar as it is. Do not build it, do not change its Maven or Gradle project, and do not rewrite its functions as JBang scripts.

When the jar has no service file, `compile` and `test` log `No UDFs found in JAR file: <jar-name>` and then stop with `Could not find module [<path>] at path: [...]`. A wrong import path gives the same `Could not find module` error, so use the `jar tf` check of step 1 to tell the two causes apart.

These cases are a decision for the user. Tell the user what must change and that they must build the jar, and continue with the rest of the work:
- The jar has no service file.
- A function of the jar must change.
- The project has the sources of a Maven or Gradle project, but no built jar.

## Libraries

Use a library for a solved problem, such as JSON parsing, and write only the logic that no library gives. For JSON, declare Jackson with `//DEPS com.fasterxml.jackson.core:jackson-databind:<version>`. Never write your own JSON parser.
