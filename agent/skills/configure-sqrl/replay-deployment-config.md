# Replay Deployment Configuration

## What a replay is

A Flink job reads its sources, for example Kafka topics or Iceberg tables. When a new deployment starts, the sources can already hold months of old records. The job must process all of these old records before it can process the new records as they arrive. This first phase is the **replay**.

A replay processes much more data than normal operation. A **replay overlay** is a package file with settings that make the replay faster, for example more task managers and fewer checkpoints.

DataSQRL Cloud and [cloud-deployment.md](cloud-deployment.md) use the name **catch-up** for the same thing: a catch-up deployment is a replay, and a catch-up profile is a replay overlay. Treat a request for a catch-up deployment as a request for a replay overlay.

The team that operates the project deploys it in two phases:

1. The first deployment uses the replay overlay, and the job processes the old records.
2. When the job reaches the newest records, the team upgrades the same deployment without the replay overlay. The job keeps its state and continues with the normal settings. This is the **steady-state deployment**.

Your tasks are the four steps below: write the replay overlay, compile it, check the steady state against it, and fix each break. Then [write the deploy and upgrade steps](#deploy-and-upgrade) in the project README. The team does the deployment and the upgrade.

## When to create a replay overlay

Create `<sub-project>-replay-package.json` only when a replay deployment is requested:

- The user asks for a replay overlay or a replay deployment, or
- the requirements (`adr/requirements_<ts>.md`) or the plan (`adr/plan_<ts>.md`) ask for one.

The sub-project must also meet all three conditions:

- It has `flink` in `enabled-engines`.
- It has a `<sub-project>-prod-package.json`.
- Its Flink job is a streaming job that runs continuously. The production configuration has no `engines.flink.deployment.schedule`, and it does not set `execution.runtime-mode` to `BATCH`.

When a replay deployment is requested and a condition is not met, create no replay overlay, and tell the user which condition is missing.

The team uses the same file again for each later deployment that starts with empty state.

A batch job gets no replay overlay. A scheduled batch job runs to completion at each fire time, and then DataSQRL Cloud removes its Flink cluster. A batch job without a schedule runs once and then stops. Neither job stays at the newest records, so the team cannot upgrade it in place from a checkpoint (see [Scheduled batch jobs](cloud-deployment.md#scheduled-batch-jobs)).

## The rule: each operator keeps its id, type and state

At the upgrade, DataSQRL Cloud takes a checkpoint of the replay job. A checkpoint is a saved copy of the state of each operator. The steady-state job then starts from that checkpoint. Flink finds the state of each operator by the operator id in `deploy/plan/flink-compiled-plan.json`.

Before the upgrade, DataSQRL Cloud compares the replay plan with the steady-state plan. For each operator in the replay plan, it finds the operator with the same `id` in the steady-state plan. It refuses the upgrade when one of these is true:

- No operator in the steady-state plan has that `id`.
- The operator has a different `type`.
- The operator has a different `state`, `stateMetadata`, `joinSpec`, `inputProperties` or `inputChangelogMode` block.

DataSQRL Cloud ignores all other fields of an operator, for example `configuration` and the connector `options`. An operator that only the steady-state plan has is accepted.

## Step 1: Write the replay overlay

Put only the values from [Values for the replay overlay](#values-for-the-replay-overlay) in the file. All other settings come from the base and the production overlay. Leave `script`, `compiler` and `test-runner` out of the file.

Use this table to find out if a value can go in the replay overlay:

| Value | Allowed in the replay overlay |
|---|---|
| The keys in [Values for the replay overlay](#values-for-the-replay-overlay) | yes |
| All other `engines.<engine>.deployment` keys, for example `schedule`, `taskmanager-cpu-request-factor` and `disk-size-gb` | no |
| All other `engines.flink.config` keys, for example `execution.runtime-mode` and `pipeline.max-parallelism` | no |
| `engines.flink.config` keys that start with `table.` | no |
| every `connectors.*` option | no |

The listed keys change only the resources, the checkpoints and the write speed. Other keys can change the job itself. For example, `schedule` and `execution.runtime-mode` make a batch job. `taskmanager-cpu-limit-factor` without `taskmanager-slot-scaling: false` changes the slots of each task manager, so the replay overlay sets the two keys together.

When the replay and the steady state both need a value, put it in the base or the production overlay. Then the replay job and the steady-state job both use it.

### Values for the replay overlay

Start from these values, and size them for the number of old records. At the upgrade, each value goes back to its production value, or to its default.

| Setting | Replay value | Why |
|---|---|---|
| `engines.flink.deployment.taskmanager-count`, `taskmanager-size` | larger than production, for example twice the production count | More task managers process the old records faster. The parallelism is `taskmanager-count` times the slots of `taskmanager-size`. DataSQRL Cloud requires that the parallelism of both deployments divides `pipeline.max-parallelism` (see [Values that stay out](#values-that-stay-out-of-the-replay-overlay)). |
| `engines.flink.deployment.jobmanager-size` | one size larger, when the replay has more subtasks than the production size supports | A subtask is one copy of one operator. Twice the task managers give twice the subtasks. The number of subtasks is at most the number of operators in `deploy/plan/flink-compiled-plan.json` times the parallelism. Each job manager size supports a range, for example 100 to 800 subtasks for `small` (see [cloud-deployment.md](cloud-deployment.md)). |
| `engines.flink.deployment.taskmanager-cpu-limit-factor` and `taskmanager-slot-scaling` | The limit factor above the Max CPU Burst of `taskmanager-size`, at least `taskmanager-cpu-request-factor` and at most `4`. Use `false` for `taskmanager-slot-scaling`. Set the two keys together. | Each task manager can use more CPU, and the extra CPU makes the subtasks faster. The Max CPU Burst is `1` for `small` to `xxlarge` and `2` for `dev`. A limit factor below the request factor makes Kubernetes reject the task manager. With `taskmanager-slot-scaling: false`, the slots and the parallelism stay the slots of `taskmanager-size`. Without it, the limit factor changes the slots, and the parallelism can break the `pipeline.max-parallelism` rule. |
| `engines.flink.deployment.taskmanager-disk-size-gb` | larger than the default of the size, when the state is large | The RocksDB state grows fast during a replay. Kubernetes stops a task manager that uses more disk than it has. |
| `engines.flink.deployment.do-not-disrupt` | `true` | The autoscaler does not stop the long replay job to move it to a different machine. |
| `execution.checkpointing.interval` | `30 min` | Fewer checkpoints leave more time for processing. After a failure, the job repeats up to 30 minutes of work. Keep the production value when a Kafka sink uses `'sink.delivery-guarantee' = 'exactly-once'` (see [Values that stay out](#values-that-stay-out-of-the-replay-overlay)). |
| `execution.checkpointing.timeout` | `30 min` | During a replay the job runs at full load, so each checkpoint takes longer. |
| `execution.checkpointing.tolerable-failed-checkpoints` | `5` | One slow checkpoint does not stop the job. |
| `execution.checkpointing.unaligned.enabled` | `true` | Checkpoints can complete while the job runs at full load. |
| `execution.buffer-timeout.interval` | `500ms` | Flink sends larger network batches. This gives more throughput and adds up to 500 ms of delay. Nobody reads the results during the replay, so the delay has no cost. |
| `state.backend.rocksdb.writebuffer.size`, `writebuffer.count`, `thread.num` | `256mb`, `4`, `4` | Larger write buffers and more threads let RocksDB keep up with the fast state writes of the replay. |
| `engines.postgres.deployment.instance-size` | one size larger than production | The database receives all the writes of the replay. Also set `disk-size-gb` in the production overlay (see [Values that stay out](#values-that-stay-out-of-the-replay-overlay)). |
| `engines.postgres.deployment.create-indexes` | `false` | Writes to tables without indexes are faster. The upgrade builds the indexes. |
| `engines.postgres.deployment.data-checksums` | `false` | Writes without data checksums are faster. At the upgrade, DataSQRL Cloud stops the database, turns the checksums on and starts the database again. This step takes longer for a larger database. |
| `engines.postgres.deployment.parameters` | `shared_buffers` about a quarter of the instance memory, `max_wal_size: "32GB"` | These parameters make writes faster. Keep `synchronous_commit` at its default `on` (see [Values that stay out](#values-that-stay-out-of-the-replay-overlay)). At the upgrade, each parameter that the steady-state configuration does not set goes back to its default. |
| `engines.postgres.deployment.replica-count` | `0` when production has replicas | Replicas copy every write of the replay, and they serve no traffic yet. |
| `engines.postgres.deployment.iops-factor` | `2`, `4` or `8`, when the replay is I/O bound on Postgres writes | It multiplies the IOPS and the throughput of the Postgres volumes. DataSQRL Cloud changes the volumes in place, without a restart. |
| `engines.vertx.deployment.instance-count` | `1` | The API serves no traffic before the upgrade. |

### Values that stay out of the replay overlay

Keep these values out of the replay overlay. Set them in the base or the production overlay, or leave them at their defaults:

- **`pipeline.max-parallelism`**: keep the base as it is. Add no value, and change no value. The checkpoint stores this value, so DataSQRL Cloud refuses an upgrade that changes it. DataSQRL Cloud also requires a parallelism that divides this value. The parallelism is `taskmanager-count` times the slots of `taskmanager-size` (see [cloud-deployment.md](cloud-deployment.md)). Check both deployments:
  - When the base sets the value, the replay parallelism and the steady-state parallelism must both divide it.
  - When the base does not set the value, DataSQRL Cloud computes it at the first deployment from the replay sizes, and it keeps the value at the upgrade. Compute the value the same way: `max(120 × max(1, slots / 2), 4 × parallelism)` with the replay slots and the replay parallelism, rounded up to a multiple of the replay parallelism. `slots / 2` rounds down. The steady-state parallelism must divide the result.
  - Example: 4 `large` task managers give a replay parallelism of 16 and the value `max(120 × 2, 64)` = 240. A steady state with 2 `large` task managers has a parallelism of 8. 240 / 8 = 30, so the upgrade works. A steady state with 7 `small` task managers has a parallelism of 7, which does not divide 240.
  - When a check fails, change the replay `taskmanager-count` or `taskmanager-size`.
- **`engines.postgres.deployment.disk-size-gb`**: set it in the production overlay when the replay sets a larger `instance-size`. Each size has its own default disk, for example 256 GB for `medium` and 512 GB for `large`. A Postgres disk cannot shrink, so without the value the steady-state deployment keeps the larger disk of the replay.
- **All `table.*` keys.** Some keys add, remove or change operators, for example `table.exec.mini-batch.*`, `table.optimizer.*` and `table.exec.sink.upsert-materialize`. The check finds these changes. Other keys change only the results, for example `table.local-time-zone`. The check does not find these changes, because it ignores the `configuration` of an operator.
- **All `connectors.*` options.** A changed `topic`, `table-name` or `format` makes the replay write other data, or write it to another place. The check does not find these changes, because it ignores the connector `options`.
- **`synchronous_commit: "off"`**: Postgres then confirms a write before the write is on disk. A Postgres crash can lose rows that Flink already counted in a checkpoint. Flink does not write these rows again, so the job continues without an error, and the rows are missing.
- **A long checkpoint interval with an exactly-once Kafka sink**: a Kafka sink with `'sink.delivery-guarantee' = 'exactly-once'` keeps each transaction open from one checkpoint to the next. Kafka stops a transaction that stays open longer than `transaction.max.timeout.ms`, 15 minutes by default, and the job fails. For such a job, keep `execution.checkpointing.interval` and `execution.checkpointing.timeout` at their production values.

### Source start position

The replay reads the old records only when the source starts at the oldest record. Set the start position in the production configuration, not in the replay overlay:

- **An external source** gets its connector options from the `WITH (...)` clause of its table in the production source file, for example `sources-prod.sqrl` (see the `/manage-connector` skill). A package overlay cannot change these options. Set the start position for each connector:
  - **`kafka` and `kafka-safe`**: set `'scan.startup.mode' = 'earliest-offset'`.
  - **`upsert-kafka` and `upsert-kafka-safe`**: set no start position. These connectors always read a topic from the oldest record, and they reject `scan.startup.mode`.
  - **Iceberg**: set `'streaming' = 'true'` and `'starting-strategy' = 'TABLE_SCAN_THEN_INCREMENTAL'`. Without `streaming`, the source reads one snapshot and then stops, and it ignores `starting-strategy`.
- **A table that DataSQRL creates**, for example a mutation table, gets its options from a connector template in the base or the production overlay (see [connector-templates.md](connector-templates.md)). In DataSQRL Cloud, the `kafka` and `kafka-mutation` templates set `scan.startup.mode: earliest-offset`, so each new deployment reads from the oldest record. Outside DataSQRL Cloud, the default `kafka-mutation` template starts from the committed offsets of the consumer group `${KAFKA_GROUP_ID}`. It reads from the oldest record only when that group has no committed offsets. Give each new deployment a new group id, or set `scan.startup.mode: earliest-offset` in the template of the production overlay.

The default Iceberg `starting-strategy` is `INCREMENTAL_FROM_LATEST_SNAPSHOT`, so a new job reads only new snapshots and skips the old records (see [iceberg.md](../manage-connector/connectors/iceberg.md)). An external Kafka source without `scan.startup.mode` uses `group-offsets`, so it starts from the committed offsets of its consumer group (see [kafka.md](../manage-connector/connectors/kafka.md)).

After the upgrade, the job continues from the source position in its state, so the start position has no effect then.

### Example

`event_audit-replay-package.json`, after `event_audit-shared-package.json` and `event_audit-prod-package.json`:

```json
{
  "engines": {
    "flink": {
      "config": {
        "execution.checkpointing.interval": "30 min",
        "execution.checkpointing.timeout": "30 min",
        "execution.checkpointing.tolerable-failed-checkpoints": "5",
        "execution.checkpointing.unaligned.enabled": "true",
        "execution.buffer-timeout.interval": "500ms",
        "state.backend.rocksdb.writebuffer.size": "256mb",
        "state.backend.rocksdb.writebuffer.count": "4",
        "state.backend.rocksdb.thread.num": "4"
      },
      "deployment": {
        "taskmanager-size": "large.mem",
        "taskmanager-count": 4,
        "do-not-disrupt": true
      }
    },
    "postgres": {
      "deployment": {
        "instance-size": "large",
        "create-indexes": false,
        "data-checksums": false,
        "parameters": {
          "shared_buffers": "4GB",
          "max_wal_size": "32GB"
        }
      }
    },
    "vertx": {
      "deployment": { "instance-count": 1 }
    }
  }
}
```

## Steps 2 and 3: Compile the replay overlay and check the steady state

The replay overlay is the last file in the list, after the production configuration. The first command compiles the replay into `build/<sub-project>-replay` (step 2). The second command compiles the steady state with `--check-state-upgrade-from` and the build folder of the replay (step 3). It compares the two Flink plans before the deployment.

```bash
/opt/agent/cmd.sh compile -r . <project>-shared-package.json <sub-project>-prod-package.json <sub-project>-replay-package.json -b <sub-project>-replay &&
/opt/agent/cmd.sh compile -r . <project>-shared-package.json <sub-project>-prod-package.json -b <sub-project> --check-state-upgrade-from build/<sub-project>-replay
```

- Give each compile its own `-b` folder. Each compile empties its build folder first, so the replay plan stays in `build/<sub-project>-replay`.
- Keep the `&&` between the two compiles. When the first compile fails, the second compile does not start, so the check never compares an old replay plan.
- The check uses the rule of DataSQRL Cloud above. It also compares the column types and the aggregate functions of each operator with state. See [Upgrading from a Savepoint](flink.md#upgrading-from-a-savepoint).

The check passes when the second compile exits with 0 and gives the notice "The new Flink plan passes the state upgrade check against the old build". Otherwise the compile fails with one line for each break, for example `operator id=7 changed: field 'state' differs: <old value> -> <new value> (<operator description>)`.

## Step 4: Fix each break

Fix each break, also a line with the mark `[unclaimed state]`. The steady-state job must keep all the state of the replay. Find the value in the replay overlay that causes the break, for example a value from [Values that stay out](#values-that-stay-out-of-the-replay-overlay). Move it to the base or the production overlay when the steady state can use the same value. Then run both compiles again.

The check does not test the `pipeline.max-parallelism` rule of DataSQRL Cloud. Check it yourself for the replay sizes and the steady-state sizes (see [Values that stay out](#values-that-stay-out-of-the-replay-overlay)).

## Deploy and upgrade

These steps are for the team that operates the project. Write them in the deployment section of the project README:

1. Deploy the sub-project with the production configuration and `<sub-project>-replay-package.json` as an extra package file, for example `--extra-package-json <sub-project>-replay-package.json`.
2. For a Kafka source, watch the metric "Kafka Source Lag Max" in DataSQRL Cloud. The lag is the number of records that the job did not read yet. The Kafka consumer reports it from its read position, so it goes down while the job reads, also between checkpoints. Wait until the lag stops going down and stays small. For other sources, wait until the newest source records appear in the results.
3. Upgrade the same deployment in place without the replay overlay, for example `--upgrade-deployment-name <deployment-name> --omit-package-json <sub-project>-replay-package.json`. Without `--omit-package-json`, the upgrade keeps the package files of the deployment, and the job continues with the replay overlay. The job restarts from its latest checkpoint, Postgres builds the indexes, and the sizes and parameters go back to their production values.
4. Send API traffic to the deployment only after the upgrade.
