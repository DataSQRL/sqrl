# Cloud Deployment Configuration

Use `engines.<engine>.deployment` only for DataSQRL Cloud resources. These fields are cloud deployment settings, not local Flink, Postgres, or Vert.x runtime settings.

## Flink (`engines.flink.deployment`)

Flink has one JobManager and one or more identically sized TaskManagers.

```json
{
  "engines": {
    "flink": {
      "deployment": {
        "jobmanager-size": "small",
        "taskmanager-size": "medium.mem-4x",
        "taskmanager-count": 2,
        "taskmanager-disk-size-gb": 400
      }
    }
  }
}
```

| TaskManager size | CPU | Slots | Memory | Default NVMe |
|---|---:|---:|---:|---:|
| `dev` | 0.5 | 1 | 2 GiB | 20 GB |
| `small` | 1 | 1 | 4 GiB | 55 GB |
| `medium` | 2 | 2 | 8 GiB | 110 GB |
| `large` | 4 | 4 | 16 GiB | 220 GB |
| `xlarge` | 8 | 8 | 32 GiB | 440 GB |
| `xxlarge` | 16 | 16 | 64 GiB | 880 GB |

`taskmanager-disk-size-gb` independently overrides the default local-NVMe allocation. It must be positive and no greater than 4000 GiB. Treat it as a hard scheduling requirement: an unavailable requested disk size leaves the pod Pending.

Size qualifiers apply to every size, including `dev`:

| Qualifier | Effect | Use for |
|---|---|---|
| `.cpu` | doubles CPU; baseline memory | CPU-bound work |
| `.mem` or `.mem-2x` | doubles pod memory; Flink heap + managed memory scale proportionally | state-heavy jobs |
| `.mem-4x`, `.mem-8x` | multiplies memory by 4 or 8 | very large state |
| `.mem-headroom-2x`, `.mem-headroom-4x`, `.mem-headroom-8x` | adds pod memory while retaining Flink's baseline allocation | DuckDB sidecars, JNI, or native/page-cache needs |

The legacy `.mem-headroom` form is deprecated; use an explicit `-Nx` qualifier. `medium.mem-4x`, for example, requests 32 GiB of pod memory.

| JobManager size | Expected subtasks | CPU | Memory |
|---|---:|---:|---:|
| `dev` | under 100 | 0.5 | 1 GiB |
| `small` | 100–800 | 0.5 | 2 GiB |
| `medium` | 801–2000 | 1 | 4 GiB |
| `large` | over 2000 | 2 | 8 GiB |

### Scheduled batch jobs

Use a schedule only with a batch pipeline. A scheduled run creates the Flink cluster at each fire time and removes it after the job completes; a streaming job never reaches the next fire time.

```json
{
  "engines": {
    "flink": {
      "config": { "execution.runtime-mode": "BATCH" },
      "deployment": {
        "schedule": { "cron": "0 3 * * *", "timezone": "America/New_York" }
      }
    }
  }
}
```

`cron` is a five-field UNIX expression and `timezone` is an IANA timezone. Both are required. Runs never overlap; an occurrence while the previous run is active is skipped.

## PostgreSQL (`engines.postgres.deployment`)

Postgres has one primary and zero or more same-sized read replicas.

```json
{
  "engines": {
    "postgres": {
      "deployment": {
        "instance-size": "medium",
        "replica-count": 1,
        "disk-size-gb": 256,
        "auto-expand-percentage": 0.2,
        "create-indexes": true,
        "data-checksums": true,
        "parameters": {},
        "iops-factor": 1
      }
    }
  }
}
```

| Size | CPU | Memory | Default disk | Connections |
|---|---:|---:|---:|---:|
| `dev` | 0.5 | 2 GiB | 10 GB | 100 |
| `small` | 1 | 4 GiB | 128 GB | 100 |
| `medium` | 2 | 8 GiB | 256 GB | 200 |
| `large` | 4 | 16 GiB | 512 GB | 300 |
| `xlarge` | 8 | 32 GiB | 1 TB | 600 |

`replica-count` is zero or greater. `disk-size-gb` must be positive; `auto-expand-percentage` is zero to disable and otherwise less than one. `create-indexes` defaults to `true`; set it to `false` only for a catch-up deployment, then upgrade to a steady-state profile that creates indexes before serving production traffic. `data-checksums` defaults to `true`. Set it to `false` only for a catch-up deployment: at the upgrade to a profile with `true`, DataSQRL Cloud stops the database, turns the checksums on and starts the database again. An upgrade from `true` to `false` does not turn the checksums off. `parameters` overrides PostgreSQL server parameters, typically only for an explicit catch-up profile.

`iops-factor` is optional and must be `1`, `2`, `4` or `8`; when unset, volumes run at the gp3 baseline. It multiplies the baseline of every volume the Postgres cluster uses (today data, and WAL if configured):

| Factor | IOPS | Throughput | Minimum volume size |
|---|---:|---:|---:|
| `1` | 3,000 | 125 MiB/s | - |
| `2` | 6,000 | 250 MiB/s | 12 GiB |
| `4` | 12,000 | 500 MiB/s | 24 GiB |
| `8` | 24,000 | 1,000 MiB/s | 48 GiB |

It is best effort: EBS allows at most 500 IOPS per GiB, so each volume is independently rounded down to the highest factor its size allows (the `dev` 10 GB data disk always stays at `1`), using the smaller of the requested and live size on an upgrade. Rounding down logs a warning but does not fail the deployment, and the node's own EBS bandwidth limit can still cap actual performance. Changing it on an upgrade modifies the volumes in place without data loss or restart; removing it returns them to the baseline. AWS allows at most four modifications per volume per 24 hours, one at a time, so do not toggle it repeatedly. Factors above `1` cost extra per volume. Raise it in a catch-up profile when a backfill is I/O bound on Postgres writes, then drop it for steady state.

## Vert.x (`engines.vertx.deployment`)

```json
{
  "engines": {
    "vertx": {
      "deployment": {
        "instance-size": "small",
        "instance-count": 2
      }
    }
  }
}
```

| Size | CPU | Memory | Pg pool size |
|---|---:|---:|---:|
| `dev` | 0.25 | 1 GiB | 5 |
| `small` | 0.5 | 2 GiB | 5 |
| `medium` | 1 | 4 GiB | 10 |
| `large` | 2 | 8 GiB | 15 |
| `xlarge` | 4 | 16 GiB | 20 |

`instance-count` must be positive. The `.disk` qualifier enables local NVMe when needed.

The `datasqrl/sqrl-server` image starts the JVM with `-XX:+ExitOnOutOfMemoryError` and `-XX:MaxRAMPercentage=75`: an out-of-memory error exits the process so the container restarts, and the heap is capped at 75% of the container memory limit (1.5 GiB on `small`). JVM options in the `SQRL_JVM_ARGS` environment variable come after these defaults and override them: `-XX:MaxRAMPercentage=<n>` or `-Xmx` changes the heap, and `-XX:-ExitOnOutOfMemoryError` disables the exit (not recommended). When a server restarts repeatedly from out-of-memory errors, raise `instance-size` or add a `.mem-Nx` qualifier instead of disabling the exit.

## Dedicated nodes and disruption protection

Dedicated-node names are hard scheduling requirements: the workload remains Pending if no matching node exists. Use `taskmanager-dedicated-nodes` and `jobmanager-dedicated-nodes` for Flink, or `dedicated-nodes` for Postgres and Vert.x. Each name requires the cluster operator to label matching nodes `<name>=true` and taint them with `<name>=true:NoSchedule`.

`do-not-disrupt` prevents voluntary autoscaler disruption. It defaults to `false` for Flink and Vert.x and `true` for Postgres. Use it for stateful, long-running, or hard-to-reschedule work.

```json
{
  "engines": {
    "flink": {
      "deployment": {
        "taskmanager-dedicated-nodes": ["nvme"],
        "do-not-disrupt": true
      }
    }
  }
}
```

## Upgrading an existing deployment from 0.12

DataSQRL 0.12 wrote `STREAM` tables to Postgres with `ON CONFLICT (...) DO NOTHING` and `STATE` tables with `DO UPDATE` guarded by their timestamp column. DataSQRL 0.13 writes every table with `DO UPDATE`, except a `DISTINCT` table that Postgres deduplicates instead of Flink, which keeps the guard: a `DISTINCT` on a `STREAM` table ordered by the timestamp of the stream descending, that no other table computed in Flink and no `EXPORT` reads (see `postgres.md`). A `sink.on-conflict.action` in the `postgres` connector template still applies to every table.

Find the affected tables: the sinks in the `flink-sql.sql` of the deployed build that set `'sink.on-conflict.action'`, and in the new `flink-sql.sql` do not. Their `'table-name'` is the Postgres table. Tell the user that rows stored before the upgrade stay as they are until Flink writes their key again:

- Tables that used the guard (`TIMESTAMP`): the guard skipped a row with an older timestamp than the stored row, even when Flink had replaced the stored row with it, for example for a `DISTINCT` not ordered by its timestamp descending, or an outer join whose `GREATEST` timestamp goes back. Such a table can still hold rows that Flink has replaced. Rebuild it by emptying it and processing its input again from the start.
- Tables that used `IGNORE`: the stored row is the first of the rows with the same primary key, and the new job stores the last one. They differ only when the key does not identify each row, for example a Kafka source with `debezium-json`. Rebuild such a table to replace the first rows.

The tables that keep the guard, and every table when the template sets `TIMESTAMP`, set the same options in both builds, so they are not in that list. Their sink still changed: the 0.12 sink reduced the rows of a key in one write batch to the last one before the guard, so when two rows of a key arrived in one batch out of timestamp order, it stored the older row and dropped the newer one; 0.13 keeps the row with the latest timestamp. Such a row stays until a newer row of its key arrives. Ask the user whether the sources of these tables can deliver the rows of a key out of timestamp order, and if so, rebuild the tables the same way.

After a restore from a checkpoint, `DO UPDATE` writes the rows since the checkpoint again, so a query can read an older version of a row until the job catches up. The change only removes sink options from the compiled Flink plan: the Postgres sink keeps no state, so the savepoint restores as before, and the database schema does not change.

## Upgrading an existing deployment from 0.11

DataSQRL 0.12.2+ computes the generated `__pk_hash` primary key column with `hash_key` instead of `hash_columns`, which 0.11 used, so the same row gets a different key than before.
Rows that a 0.11 deployment already stored keep their old keys and do not conflict with rows written after the upgrade:

- Stream tables without a primary key (the key hashes all columns): rows processed again after the upgrade are stored twice. Restore the job from a savepoint taken when stopping the 0.11 job, or rebuild these tables as well. Do not restore an older checkpoint or reset Kafka offsets.
- Tables whose primary key has nullable columns (the key hashes those columns): the first update of an existing row stores a new row and leaves the old one. Rebuild these tables by emptying them and processing their input again from the start.

Find the affected tables in the compiled `flink-sql.sql`: their inserts compute `hash_key(...) AS __pk_hash`.
The key change itself only renames that function in the compiled Flink plan, so it does not affect whether a savepoint can be restored. To check the other changes, compile with `--check-state-upgrade-from` and the build folder. See "Upgrading from a Savepoint" in `flink.md`.
