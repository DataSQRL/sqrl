# DataSQRL CLI Reference

Run every DataSQRL command you execute through `/opt/agent/cmd.sh`. It resets the local Postgres and Redpanda state, blocks oversized data files, serializes concurrent calls, and ends with `COMPILE_DONE: exit_code=<n>`. It exists only inside this container: for commands the user runs in their own terminal, see [Commands for the user](#commands-for-the-user).

## Package configuration layering

Commands that take package files merge them **in the order given**: later files override fields of earlier ones, objects are deep-merged, and arrays are replaced wholesale. The built-in defaults are applied first.

Projects use a shared base plus thin per-environment overlays (see the `configure-sqrl` skill):

```
<project>-shared-package.json   # common settings: version, enabled-engines, script.main, engines
<project>-test-package.json     # test overlay: test-runner, test-only overrides
<project>-prod-package.json     # production overlay
```

Always pass the base first and the overlay second. The CLI default (`package.json`) rarely exists, so always name the package files explicitly.

## Common options

| Option                        | Meaning                                                                                                   |
|-------------------------------|-----------------------------------------------------------------------------------------------------------|
| `-r, --project-root=<dir>`    | Project root, relative to `/workspace` and not to the current directory: `-r .` is `/workspace` itself. It must be inside `/workspace`. Package file paths are relative to the project root and must stay inside `/workspace`. If omitted, `compile`, `test` and `run` infer it from the package paths; `exec` and `add-func` use `/workspace`. |
| `-b, --build=<dir>`           | Subfolder of `<project-root>/build` for build output, e.g. `-b fraud_store` for a sub-project.            |
| `-t, --target=<dir>`          | Folder for deployment artifacts. Defaults to `<build-folder>/deploy`.                                     |
| `-B, --batch-output`          | Disable colored output.                                                                                   |

## Commands

### init

Creates a new project in the `/workspace/<name>/` folder with `<name>.sqrl`, `<name>-prod-package.json`, and `<name>-test-package.json`. It creates no `<name>-shared-package.json`: pass the generated package file alone until the project has a shared base. `<type>` is `stream`, `dataset`, or `api`; `--batch` selects Flink batch mode. The production sources depend on the type: an internal Kafka table for `api` and `stream` (`stream` also exports its result to a Kafka topic), and an existing Iceberg table for `dataset`. See the `init-sqrl` skill.

```bash
/opt/agent/cmd.sh init api myproject
```

### add-func

Adds a Java UDF template to the `functions/` folder of an existing project. `-r` names the project root, relative to `/workspace` and inside it; without it the file goes to `/workspace/functions/`. `--aggregate` creates an aggregate function instead of a scalar one.

```bash
/opt/agent/cmd.sh add-func -r myproject MyFunction
```

### compile

Compiles the project and writes `build/pipeline_explain.txt`, `build/pipeline_visual.html`, and the deployment artifacts in `build/deploy` (plans in `build/deploy/plan`, data contracts of the pipeline's tables in `build/deploy/contracts`).

```bash
/opt/agent/cmd.sh compile -r myproject myproject-shared-package.json myproject-prod-package.json
```

`--check-state-upgrade-from <oldBuildFolder>` checks that Flink can restore the state of an older build. The folder is the build folder of the running version. The path must be relative to the project root and stay inside the workspace. The compile fails with one line for each removed operator and for each changed field of an operator, for example `operator id=7 changed: field 'state' differs: <old value> -> <new value> (<operator description>)`. The ids follow the plan order, so one new operator can move the ids of the operators after it. Give the new compile its own `-b` folder. Each compile empties its build folder first, and the default build folder `build` holds every other build folder:

```bash
/opt/agent/cmd.sh compile -r myproject myproject-shared-package.json myproject-prod-package.json -b myproject --check-state-upgrade-from build/myproject-deployed
```

For a replay overlay, compile the replay first, and then check the steady state against the build folder of the replay:

```bash
/opt/agent/cmd.sh compile -r myproject myproject-shared-package.json myproject-prod-package.json myproject-replay-package.json -b myproject-replay &&
/opt/agent/cmd.sh compile -r myproject myproject-shared-package.json myproject-prod-package.json -b myproject --check-state-upgrade-from build/myproject-replay
```

### test

Compiles and runs the pipeline in simulation, drains the Flink job, executes the GraphQL tests and `/*+ test */` tables, and compares the results against the snapshots. New tests create a snapshot; if no other test failed, the pipeline is reset and re-run in the same invocation to verify the new snapshots, and the test passes if the results match.

```bash
/opt/agent/cmd.sh test -r myproject myproject-shared-package.json myproject-test-package.json
```

### run

Compiles and runs the pipeline with all engines locally. The API is served at `http://localhost:8888/v1/graphiql/`. `run` keeps running until it is terminated, so prefer `test` for verification.

```bash
/opt/agent/cmd.sh run -r myproject myproject-shared-package.json myproject-prod-package.json
```

### exec

Runs an already compiled project from its existing build artifacts without recompiling. It takes no package files.

```bash
/opt/agent/cmd.sh exec -r myproject
```

## Sub-projects

When several sub-projects share a repository, give each its own build folder so their outputs do not overwrite each other:

```bash
/opt/agent/cmd.sh test -r . fraud-shared-package.json fraud_store-test-package.json -b fraud_store
```

## Commands for the user

The user runs DataSQRL with the `datasqrl/cmd` Docker image, not `/opt/agent/cmd.sh`. When you give the user a command, use the `docker run` form below with the same CLI arguments you pass to `cmd.sh`. Both images run the CLI in `/workspace`, so the paths stay valid when the user runs the command from the directory they mounted as `/workspace` when starting the agent; tell them to run it from there.

```bash
docker run --rm -v "$PWD":/workspace datasqrl/cmd:latest compile -r myproject myproject-shared-package.json myproject-prod-package.json
docker run -it --rm -v "$PWD":/workspace datasqrl/cmd:latest test -r myproject myproject-shared-package.json myproject-test-package.json
docker run -it --rm -p 8888:8888 -p 8081:8081 -v "$PWD":/workspace datasqrl/cmd:latest run -r myproject myproject-shared-package.json myproject-prod-package.json
```

`init` and `add-func` take the Docker options of `compile`, and `exec` takes the `run` options. The port mappings of `run` and `exec` expose the API at `http://localhost:8888/v1/graphiql/` and the Flink UI at `http://localhost:8081/`; add `-p 9092:9092` when the user needs to reach Redpanda with Kafka tooling. The pipeline keeps running until the user stops it with `Ctrl-C`. In Windows PowerShell, mount the directory with `-v "${PWD}:/workspace"`.
