---
name: implement-udf
description: Use when SQRL/SQL, the system functions and the standard library functions (stdlib) together cannot implement required logic. Use to create custom scalar, aggregate, or table functions in Java.
---

# Implement User Defined Function

## Implement New UDF 

Look up the available functions before you implement a UDF:

1. Read [functions.md](../implement-sqrl/functions.md) of the `implement-sqrl` skill in full.
2. Read in detail each `functions/<name>.md` file that is related to the task.
3. Use a Flink SQL function, a DataSQRL system function or a standard library function (`IMPORT stdlib.<library>.*`) when one does the job. A combination of them in SQL is also good.

Implement a UDF only when step 3 gives no solution. The available functions keep the project code short and easy to read, and they are already tested.

Follow these steps:
- Initialize function with `/opt/agent/cmd.sh add-func -r <project-root> <function-name>` to create a scalar UDF. Append `--aggregate` to create an aggregate function. `-r` is the project root relative to `/workspace`, the same value you pass to `compile` and `test`, and not the current directory. It must stay inside `/workspace`: a root such as `../other` is rejected with `Project root must be inside the workspace`. Without `-r` the project root is `/workspace`.
- New function implementation is added in the project's `functions/` folder with the name `<function-name>.java`
- The generated file declares `//DEPS org.apache.flink:flink-table-common:<version>` with the compiler's Flink version. Keep this line: the UDF does not compile without it.
- Import into SQRL script with `IMPORT functions.<function-name>` or `IMPORT functions.*` for all functions. `functions/` sits at the project root, so from a script in a **subfolder** use the reserved `root` prefix — `IMPORT root.functions.<function-name>` — since SQRL relative dot-paths cannot climb upward. (Inside an included project, keep the import relative so it travels with the copied files.)

## Edit UDF

Follow these steps:
- Edit the `.java` file in the `functions/` folder
- Try to use standard java libraries
- Use JBANG `//DEPS` to include dependencies, next to the generated `flink-table-common` one. Declare every library you import, even one that Flink already depends on: Flink's own dependencies are not bundled, and the compiler warns with `JBang UDFs use libraries that only come with the provided Flink dependencies` when a UDF uses one without declaring it. For Iceberg classes, declare `org.apache.iceberg:iceberg-flink-runtime-<Flink minor>`, which is provided like Flink, and not `iceberg-core` or `iceberg-api`, which would be bundled
- `compile`, `test` and `run` build the UDFs with JBang. A build failure stops the command with `[FATAL] Failed to build JBang UDF(s) [...]` followed by the javac output: fix the reported file and line before anything else
- Implement tests for the function in the `main` method
- Execute the `main` method after each edit to ensure function compiles and works correctly