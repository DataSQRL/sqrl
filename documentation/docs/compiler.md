---
title: "DataSQRL Command"
description: "Install and use the DataSQRL command to initialize, compile, run, and test SQRL projects with Docker, including all options."
---

# DataSQRL Command

The DataSQRL command initializes, compiles, runs, and tests SQRL projects.

You invoke the DataSQRL command through Docker, which works on any machine that has Docker installed.

## Installation

Always pull the latest Docker image to ensure you have the most recent updates:

```bash
docker pull datasqrl/cmd:latest
```

## Command Overview

The DataSQRL CLI provides the following commands:

```bash
docker run --rm -v $PWD:/workspace datasqrl/cmd -h
```

```
Usage: sqrl [-hV] [COMMAND]
  -h, --help      Show this help message and exit.
  -V, --version   Print version information and exit.
Commands:
  init      Initializes an empty SQRL project.
  add-func  Adds a new function definition into the 'functions' folder of an
              existing project.
  compile   Compiles an SQRL project and produces all build artifacts.
  test      Compiles, then tests a SQRL project.
  run       Compiles, then runs a SQRL project in a lightweight, standalone
              environment.
  exec      Executes an already compiled SQRL script using its existing build
              artifacts.
  format    Formats SQRL scripts: indents their lines by the structure of their
              queries and normalizes the spaces between tokens.
  lsp       Runs the SQRL language server for editors, communicating over stdin
              and stdout.
```

:::warning
You need to mount the current directory (`$PWD` or `${PWD}` on Windows with Powershell) to the `/workspace`
directory for file access in Docker. The package files and the paths in them must stay inside `/workspace`,
so when a project includes or references a sibling project, mount the directory that holds both and select the
project with `-r` or by the path of its package file. See the [configuration documentation](configuration.md#source-files-script).
:::

:::info
Note that most commands accept package configuration files as arguments to configure all aspects of the project.
See the [configuration documentation](configuration.md) for more details.
:::

### Time Zone

The `datasqrl/cmd` image, and the agent images built on it, run in UTC (`TZ=UTC`).
The `run` and `test` commands execute the pipeline inside the container, so time-zone-dependent operations use UTC by default.
That includes casting a `TIMESTAMP_LTZ` to a string or a `TIMESTAMP`, and parsing timestamps without an offset.
Flink's session time zone (`table.local-time-zone`) defaults to the system time zone, so it is UTC as well.

To use another session time zone, set it in the Flink configuration of the package, which applies wherever the pipeline runs:

```json
{
  "engines": {
    "flink": {
      "config": {
        "table.local-time-zone": "America/Los_Angeles"
      }
    }
  }
}
```

You can also change the time zone of the container, e.g. `docker run -e TZ=America/Los_Angeles ...`.
Prefer `table.local-time-zone`: `TZ` changes the time zone of the whole JVM and the bundled services, and only applies to that container.

## Init Command

The `init` command creates a new SQRL project with the necessary files and directory structure.

```bash
docker run --rm -v $PWD/<project-folder>:/workspace datasqrl/cmd init -h
```

```
Usage: sqrl init [-hV] [--batch] <projectType> <projectName>
Initializes an empty SQRL project.
      <projectType>   Project type. Valid values: STREAM, DATASET, API.
      <projectName>   Project name — used as the base name for both the SQRL
                        script and the package configuration files.
      --batch         Use BATCH mode in Flink.
  -h, --help          Show this help message and exit.
  -V, --version       Print version information and exit.
```

### Example

```bash docs-test=init-add-func
docker run --rm -v $PWD:/workspace datasqrl/cmd init stream my-project
```

This creates a new streaming project in the `my-project` subdirectory of the mounted directory, with the `my-project.sqrl` script, `my-project-prod-package.json` and `my-project-test-package.json` package configurations, source definitions and test data in `connectors/`, and an initial test snapshot in `snapshots/`.

The test package reads the sample data in `connectors/test-data/`, so the project compiles and tests out of the box. The production package depends on the project type:

| Type      | Production engines             | Production source (`connectors/sources-prod.sqrl`)                                                          | Output                                                                     |
|-----------|--------------------------------|-------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------|
| `stream`  | Flink, Kafka                   | Internal Kafka table (`/*+ engine(kafka) */`)                                                               | `HelloWorld` is written to a Kafka topic (`EXPORT HelloWorld TO log.HelloWorld;`) |
| `dataset` | Flink, Iceberg, DuckDB         | Existing Iceberg table (`'connector' = 'iceberg'`). Point the catalog options to your lakehouse.            | `HelloWorld` is written to Iceberg and queried through DuckDB              |
| `api`     | Flink, PostgreSQL, Kafka, Vert.x | Internal Kafka table (`/*+ engine(kafka) */`), exposed as a GraphQL mutation                              | `HelloWorld` is served by the GraphQL API                                  |

## Add-Func Command

The `add-func` command adds a new user-defined function (UDF) to an existing SQRL project.

```bash
docker run --rm -v $PWD/<project-folder>:/workspace datasqrl/cmd add-func -h
```

```
Usage: sqrl add-func [-hV] [--aggregate] [-r=<projectRoot>] <fnName>
Adds a new function definition into the 'functions' folder of an existing
project.
      <fnName>      Name of the function.
      --aggregate   Adds an aggregate function instead of the default scalar
                      one.
  -h, --help        Show this help message and exit.
  -r, --project-root=<projectRoot>
                    Project root folder. Must be a relative path inside the
                      workspace. If omitted, it is inferred from the package
                      path(s), or is "/workspace" for a command that takes none.
  -V, --version     Print version information and exit.
```

### Example

Run `add-func` inside the project created by the [`init` example](#example):

```bash docs-test=init-add-func
cd my-project

docker run --rm -v $PWD:/workspace datasqrl/cmd add-func MyAwesomeFunction
docker run --rm -v $PWD:/workspace datasqrl/cmd compile my-project-test-package.json
```

This creates a new scalar function template in the `functions/` directory, which the `compile` command builds with JBang.
Use `--aggregate` to create an aggregate function instead.

To add a function without changing into the project folder, pass the project root with `-r`. It is relative to the mounted directory and must be an existing directory inside it:

```bash
docker run --rm -v $PWD:/workspace datasqrl/cmd add-func -r my-project MyAwesomeFunction
```

The template is a [JBang UDF](functions#jbang-scripts) that already declares `//DEPS org.apache.flink:flink-table-common:<version>` with the Flink version of the CLI.
Keep this line and declare additional dependencies with further `//DEPS` lines.
The `compile`, `test` and `run` commands build the functions with JBang. If a function doesn't compile, the command fails with a `[FATAL] Failed to build JBang UDF(s)` error that includes the compiler output.

## Compile Command

The `compile` command processes a SQRL project into a deployable data pipeline.
It stages all files needed by the compiler in the `build` directory and outputs the created deployment
artifacts for all engines in the target folder (defaults to `build/deploy`).

```bash
docker run --rm -v $PWD:/workspace datasqrl/cmd compile -h
```

```
Usage: sqrl compile [-BhV] [-b=<buildFolder>]
                    [--check-state-upgrade-from=<oldBuildFolder>]
                    [-r=<projectRoot>] [-t=<targetFolder>] [<packageFiles>...]
Compiles an SQRL project and produces all build artifacts.
      [<packageFiles>...]   Package configuration file(s) of the project.
                              Default: "package.json".
  -b, --build=<buildFolder> Subfolder of "<project-root>/build" for build
                              output. The value must be a relative path that
                              remains within that build folder. For example,
                              "--build development" writes to
                              "<project-root>/build/development". If omitted,
                              output is written directly to
                              "<project-root>/build". This setting determines
                              the default target folder when "--target" is
                              omitted.

  -B, --batch-output        Run in batch output mode (disables colored output).
      --check-state-upgrade-from=<oldBuildFolder>
                            Build folder of the deployed (old) version, for
                              example "build/my-project-deployed". After the
                              compile, the compile fails when Flink cannot
                              restore the state of that build from the new
                              compiled plan. Also accepts a target folder or a
                              plan folder. The path must be relative to the
                              project root and stay inside the workspace.

  -h, --help                Show this help message and exit.
  -r, --project-root=<projectRoot>
                            Project root folder. Must be a relative path inside
                              the workspace. If omitted, it is inferred from
                              the package path(s), or is "/workspace" for a
                              command that takes none.
  -t, --target=<targetFolder>
                            Folder for deployment artifacts and plans. The
                              value must be a relative path that remains within
                              "<project-root>". Unlike "--build", an explicit
                              value is resolved directly from the project root:
                              "--target artifacts" writes to
                              "<project-root>/artifacts", independent of
                              "--build". If omitted, the target is
                              "<build-folder>/deploy". For example, "--build
                              development" defaults the target to
                              "<project-root>/build/development/deploy".

  -V, --version             Print version information and exit.
```

### Example

The `init` command creates `my-project-prod-package.json` and `my-project-test-package.json`. Pass the package configuration file for the environment you want to compile:

```bash
cd my-project

docker run --rm -v $PWD:/workspace datasqrl/cmd compile my-project-prod-package.json
```

When you pass multiple package files, they are merged in order, with later files overriding earlier ones (see the [configuration documentation](configuration.md)).

### Output

Upon successful compilation, the compiler writes:
- Data processing DAG to `build/pipeline_explain.txt`
- Visual representation to `build/pipeline_visual.html` (open in browser to inspect the DAG)
- Deployment artifacts to the target folder: the plans of the engines in `plan`, and the [data contracts](interface#data-contracts) of the pipeline's tables in `contracts`

See [Compilation Output](compilation-output) to learn more about the files the compiler produces and how to use them to validate a pipeline or learn how to [deploy those files](deployment).

### Errors

The compiler reports all errors of a script in one run, each with its position, so you can fix them together. Compilation fails if there is any error.

If a statement is missing its `;` before the next definition (`Name :=`), the compiler reports `Missing ';' at the end of the statement` where the `;` belongs and still compiles both statements, so their other errors are reported as well.

To avoid knock-on errors, the compiler does not report the errors that only follow from a failed statement:
- If a table, column or function is not found because its definition failed, that error is not reported. The compiler stops at the first error of a statement, so the other errors of the statement can only show up once that definition is fixed.
- A column that failed is also missing from the tables that select all columns of its table, so the compiler recognizes it by its name: no column of that name is reported as not found, in any table, until its definition is fixed.
- If the package of an `IMPORT package.*` cannot be loaded, no table or function is reported as not found, since the compiler cannot tell which ones the package has. If only some of its tables fail, the others are still imported.
- If you import tables from a script that fails to parse, only the parse errors of the script are reported, not each import of its tables.
- A statement that adds a column to, exports or inserts into a table whose definition failed is skipped, and so is a passthrough definition (with `RETURNS`) whose query reads from it.
- After a `USE` statement fails, the rest of the script is skipped, since it would run in another catalog or database. In an imported script, that is the rest of the imported script, and if the script is imported inline (`IMPORT package.script.*`), also the rest of the importing script.

## Run Command

The `run` command compiles and runs the generated data pipeline in Docker.

```bash
docker run --rm -it -p 8081:8081 -p 8888:8888 -p 9092:9092 -v $PWD:/workspace datasqrl/cmd run -h
```

```
Usage: sqrl run [-BhV] [-b=<buildFolder>] [-r=<projectRoot>]
                [-t=<targetFolder>] [<packageFiles>...]
Compiles, then runs a SQRL project in a lightweight, standalone environment.
      [<packageFiles>...]   Package configuration file(s) of the project.
                              Default: "package.json".
  -b, --build=<buildFolder> Subfolder of "<project-root>/build" for build
                              output. The value must be a relative path that
                              remains within that build folder. For example,
                              "--build development" writes to
                              "<project-root>/build/development". If omitted,
                              output is written directly to
                              "<project-root>/build". This setting determines
                              the default target folder when "--target" is
                              omitted.

  -B, --batch-output        Run in batch output mode (disables colored output).
  -h, --help                Show this help message and exit.
  -r, --project-root=<projectRoot>
                            Project root folder. Must be a relative path inside
                              the workspace. If omitted, it is inferred from
                              the package path(s), or is "/workspace" for a
                              command that takes none.
  -t, --target=<targetFolder>
                            Folder for deployment artifacts and plans. The
                              value must be a relative path that remains within
                              "<project-root>". Unlike "--build", an explicit
                              value is resolved directly from the project root:
                              "--target artifacts" writes to
                              "<project-root>/artifacts", independent of
                              "--build". If omitted, the target is
                              "<build-folder>/deploy". For example, "--build
                              development" defaults the target to
                              "<project-root>/build/development/deploy".

  -V, --version             Print version information and exit.
```

:::info
Note the additional port mappings to access the individual data systems that are running the pipeline.
Additionally, `run` loads [configuration settings](https://raw.githubusercontent.com/DataSQRL/sqrl/refs/heads/main/sqrl-planner/src/main/resources/default-run-package.json)
that are applicable exclusively during runtime.
These `run`-specific configuration options will be replaced if they are defined in any custom package configuration file.
:::

### Example

```bash
cd my-project

docker run --rm -it -p 8081:8081 -p 8888:8888 -p 9092:9092 -v $PWD:/workspace datasqrl/cmd run my-project-prod-package.json
```

This compiles, then runs the SQRL project in the `my-project` folder,
exposing the Flink UI on port 8081, the Vert.x server on port 8888, and Redpanda on port 9092. 

### Engines

The run command uses the following engines:
* Flink as the stream engine
  * The Flink cluster is accessible through the WebUI at http://localhost:8081/
* PostgreSQL as the transactional database engine
* Iceberg + DuckDB as the analytic database engine
* Redpanda as the log engine
  * The Redpanda cluster is accessible on port 9092 (via Kafka command line tooling)
* Vert.x as the server engine 
  * The GraphQL API is accessible at http://localhost:8888/v1/graphiql/
  * The Swagger UI for the REST API is accessible at http://localhost:8888/v1/swagger-ui
  * The MCP API is accessible at http://localhost:8888/v1/mcp/

### Data Access

DataSQRL runs up the data systems listed above and maps your local directories for data access.
To access this data in your DataSQRL jobs during local execution use:
* `${KAFKA_BOOTSTRAP_SERVERS}` to connect to the Redpanda Kafka cluster
* `${DATA_PATH}/` to reference `.jsonl` or `.csv` data in your project

This allows DataSQRL to map connectors correctly and also applies to [testing](#test-command).

### Data Persistence

To preserve inserted data between runs, mount a directory for Redpanda to persist the data to:

```bash
docker run -it -p 8081:8081 -p 8888:8888 -p 9092:9092 --rm -v /mydata/project:/data/redpanda -v $PWD:/workspace datasqrl/cmd run my-project-prod-package.json
```

The volume mount contains the data written to the log engine and persists it to the local `/mydata/project` directory
where you want to store the data (adjust as needed and make sure the directory exists).


When you terminate (via `CTRL-C`) and re-run your SQRL project, it will replay prior data.

### Deployment 

The run command is primarily used for local development and quick iteration cycles. It supports small-scale deployments.
Check out the [Deployments documentation](deployment) on how to manage production deployments.

## Test Command

With live consumers, data quality has to be proven before deployment, so tests replay real event timing: the simulator runs the compiled pipeline and replays events at their original timestamps.

The `test` command compiles and runs the data pipeline, then executes the provided test API queries and API endpoints
for all tables annotated with `/*+ test */` to snapshot the results.

When you first run the test command or add additional test cases, it creates the missing snapshots. If all other
tests pass, the test command then resets the environment and runs the pipeline a second time to verify that the new
snapshots are reproducible: the test succeeds if the second run produces identical results, else it fails.
All subsequent runs of the test command compare the results to the previously snapshotted results and succeed
if the results are identical, else fail.

```bash
docker run --rm -it -p 8081:8081 -p 8888:8888 -p 9092:9092 -v $PWD:/workspace datasqrl/cmd test -h
```

```
Usage: sqrl test [-BhV] [-b=<buildFolder>] [-r=<projectRoot>]
                 [-t=<targetFolder>] [<packageFiles>...]
Compiles, then tests a SQRL project.
      [<packageFiles>...]   Package configuration file(s) of the project.
                              Default: "package.json".
  -b, --build=<buildFolder> Subfolder of "<project-root>/build" for build
                              output. The value must be a relative path that
                              remains within that build folder. For example,
                              "--build development" writes to
                              "<project-root>/build/development". If omitted,
                              output is written directly to
                              "<project-root>/build". This setting determines
                              the default target folder when "--target" is
                              omitted.

  -B, --batch-output        Run in batch output mode (disables colored output).
  -h, --help                Show this help message and exit.
  -r, --project-root=<projectRoot>
                            Project root folder. Must be a relative path inside
                              the workspace. If omitted, it is inferred from
                              the package path(s), or is "/workspace" for a
                              command that takes none.
  -t, --target=<targetFolder>
                            Folder for deployment artifacts and plans. The
                              value must be a relative path that remains within
                              "<project-root>". Unlike "--build", an explicit
                              value is resolved directly from the project root:
                              "--target artifacts" writes to
                              "<project-root>/artifacts", independent of
                              "--build". If omitted, the target is
                              "<build-folder>/deploy". For example, "--build
                              development" defaults the target to
                              "<project-root>/build/development/deploy".

  -V, --version             Print version information and exit.
```

:::info
Like `run`, `test` loads the `run`-specific configuration settings. It also loads [configuration settings](https://raw.githubusercontent.com/DataSQRL/sqrl/refs/heads/main/sqrl-planner/src/main/resources/default-test-package.json)
that are applicable exclusively during tests, which disable Flink source idleness: the test drains the Flink job before taking snapshots, and idle sources can make the drain drop the last events behind chained temporal joins.
These `test`-specific configuration options will be replaced if they are defined in any custom package configuration file.
:::

### Example

```bash
cd my-project

docker run --rm -it -p 8081:8081 -p 8888:8888 -p 9092:9092 -v $PWD:/workspace datasqrl/cmd test my-project-test-package.json
```

The Test Command related configuration can be adjusted via the [`test-runner`](configuration.md#test-runner-test-runner) configuration.
The `tests` directory contains GraphQL queries that are executed against the API of the generated data pipeline. 

### Test Execution Overview

Subscriptions are registered first. This ensures that any incoming data events are captured as soon as they occur.

Next, mutations are executed in alphabetical order. This controlled ordering allows predictable state changes during testing.

Queries are executed after all mutations have been applied. This step retrieves the system state resulting from the preceding operations.

Once all queries complete, the subscriptions are terminated and the data collected during their active phase is assembled into snapshots.

:::warning
Subscriptions can only be tested in conjunction with mutations at this time.
:::

## Exec Command

The `exec` command executes an already compiled SQRL project using its existing build artifacts, without recompiling.
This is useful when you want to run a previously compiled pipeline.

```bash
docker run --rm -it -p 8081:8081 -p 8888:8888 -p 9092:9092 -v $PWD:/workspace datasqrl/cmd exec -h
```

:::warning
Be aware that `exec` does not apply all run-specific Flink configuration that we previously described at [run command](#run-command).
It only sets `execution.target` to `local` if it is missing to be able to deploy, but other than that takes the configuration from the given `targetFolder` as is.
:::

```
Usage: sqrl exec [-hV] [-b=<buildFolder>] [-r=<projectRoot>] [-t=<targetFolder>]
Executes an already compiled SQRL script using its existing build artifacts.
  -b, --build=<buildFolder>
                  Subfolder of "<project-root>/build" for build output. The
                    value must be a relative path that remains within that
                    build folder. For example, "--build development" writes to
                    "<project-root>/build/development". If omitted, output is
                    written directly to "<project-root>/build". This setting
                    determines the default target folder when "--target" is
                    omitted.

  -h, --help      Show this help message and exit.
  -r, --project-root=<projectRoot>
                  Project root folder. Must be a relative path inside the
                    workspace. If omitted, it is inferred from the package path
                    (s), or is "/workspace" for a command that takes none.
  -t, --target=<targetFolder>
                  Folder for deployment artifacts and plans. The value must be
                    a relative path that remains within "<project-root>".
                    Unlike "--build", an explicit value is resolved directly
                    from the project root: "--target artifacts" writes to
                    "<project-root>/artifacts", independent of "--build". If
                    omitted, the target is "<build-folder>/deploy". For
                    example, "--build development" defaults the target to
                    "<project-root>/build/development/deploy".

  -V, --version   Print version information and exit.
```

### Example

```bash
cd my-project

docker run --rm -it -p 8081:8081 -p 8888:8888 -p 9092:9092 -v $PWD:/workspace datasqrl/cmd exec
```

## Format Command

The `format` command formats the SQRL scripts of a project the same way as the [language server](editors) in your editor: it indents lines by the structure of their queries and normalizes the spaces between tokens.
It keeps line breaks, comments, literals, templates, and the case of names, and only changes whitespace.

```bash
docker run --rm -v $PWD:/workspace datasqrl/cmd format
```

It formats the scripts in the given files and directories, by default the current directory, and skips hidden directories and `build`, `output`, and `node_modules`.
With `--check`, it changes nothing and fails if a script is not formatted, e.g. in CI:

```bash
docker run --rm -v $PWD:/workspace datasqrl/cmd format --check
```

## LSP Command

The `lsp` command runs the SQRL language server, which brings the compiler into your editor: errors as you type, completion, documentation, go to definition, renaming, and more.
Editors start it and communicate with it over stdin and stdout with the Language Server Protocol, so you don't run it yourself.

```bash
docker run --interactive --rm --tmpfs /workspace -v $PWD:$PWD datasqrl/cmd lsp
```

See [Editor Support](editors) for what the language server does and how to set up your editor.
