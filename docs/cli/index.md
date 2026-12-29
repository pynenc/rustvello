# Rustvello CLI

The `rustvello` program shows and changes what a SQLite database holds: runs, their
history, signals and queued work.

## Installation

```bash
cargo install rustvello-cli
```

## Commands

There is no command that starts a worker: a worker needs your tasks compiled in. For Rust,
start it from your own program ({doc}`../getting_started`, step 4). For Python, use the
[launcher](#python-worker-launcher) below.

### `status` — Check Invocation Status

```bash
rustvello status <INVOCATION_ID> [OPTIONS]
```

| Option                 | Description                                 |
| ---------------------- | ------------------------------------------- |
| `-a, --app-id <ID>`    | Application namespace (default `rustvello`) |
| `-d, --db-path <PATH>` | SQLite database path                        |

**Example:**

```bash
rustvello status 550e8400-e29b-41d4-a716-446655440000 --db-path ./tasks.db
```

A workflow that sleeps or waits for a signal has the status `RETRY` and a line
that says what it waits for:

```text
Status:     RETRY
Waiting:    for signal "approval", since 2026-01-01 14:00:00 UTC
```

`rustvello investigate` shows the same line with `--format text`, and a `waiting`
object in its JSON.

This command inspects a persisted invocation. Rustvello intentionally keeps
state-machine rendering in {doc}`../architecture` rather than adding Pynenc's
unrelated `status render` subcommand under the same public command name.

---

### `cancel` — Cancel an Invocation

```bash
rustvello cancel <INVOCATION_ID> --db-path <PATH> [OPTIONS]
```

| Option                 | Description                                 |
| ---------------------- | ------------------------------------------- |
| `-a, --app-id <ID>`    | Application namespace (default `rustvello`) |
| `-d, --db-path <PATH>` | SQLite database path                        |

Moves an unfinished invocation (queued, backing off before a retry, or running)
to `CANCELLED`. A running attempt is abandoned by its worker within
`cancellation_check_interval_seconds`. An invocation that already finished is
left unchanged and the command exits with code `3`. See
{doc}`../retries-timeouts-cancellation`.

---

### `signal` — Send a Signal to a Workflow

```bash
rustvello signal <INVOCATION_ID> <NAME> [JSON] --db-path <PATH> [OPTIONS]
```

| Option                 | Description                                 |
| ---------------------- | ------------------------------------------- |
| `-a, --app-id <ID>`    | Application namespace (default `rustvello`) |
| `-d, --db-path <PATH>` | SQLite database path                        |

The workflow receives the JSON value (default `null`) from `wait_signal`. A signal
sent before the workflow waits for it is kept.

```bash
rustvello signal 550e8400-e29b-41d4-a716-446655440000 approval '{"by": "ana"}' \
    --app-id my-app --db-path ./tasks.db
```

The command prints one of:

- `Signal "approval" stored for workflow <ID>`
- `Signal "approval" was already sent to workflow <ID>; the first one counts`
- `Workflow <ID> has ended; signal "approval" was not stored`

All three exit with code `0`. An error, such as invalid JSON or an unknown
workflow, exits with code `1`.

---

### `list` — List Invocations

```bash
rustvello list [OPTIONS]
```

| Option                  | Description                                                                                     |
| ----------------------- | ----------------------------------------------------------------------------------------------- |
| `-s, --status <STATUS>` | Filter by status: `REGISTERED`, `PENDING`, `RUNNING`, `SUCCESS`, `FAILED`, `RETRY`, `CANCELLED` |
| `-t, --task <TASK_ID>`  | Filter by task ID (format: `module.name`)                                                       |
| `-a, --app-id <ID>`     | Application namespace (default `rustvello`)                                                     |
| `-d, --db-path <PATH>`  | SQLite database path                                                                            |

**Example:**

```bash
rustvello list --status RUNNING --db-path ./tasks.db
rustvello list --task my_crate.process_order --db-path ./tasks.db
```

---

### `purge` — Delete All Data

```bash
rustvello purge [OPTIONS]
```

| Option                 | Description                                 |
| ---------------------- | ------------------------------------------- |
| `-a, --app-id <ID>`    | Application namespace (default `rustvello`) |
| `-d, --db-path <PATH>` | SQLite database path                        |
| `-y, --yes`            | Skip confirmation prompt                    |

```{warning}
`purge` deletes all of one application: broker queues, invocations, results, and heartbeat records.
This action is irreversible.
```

---

### `info` — System Information

```bash
rustvello info
```

Prints the version and the documentation and repository links.

---

### `config` — Show Effective Configuration

```bash
rustvello config [OPTIONS]
```

| Option                | Description             |
| --------------------- | ----------------------- |
| `-c, --config <FILE>` | TOML configuration file |
| `-a, --app-id <ID>`   | Application ID          |

Prints the resolved `AppConfig`, merging all sources (file, env, defaults).
Useful for debugging configuration priority issues.

---

## Python worker launcher

The Python package ships its own launcher for standalone `rustvello.App`
applications (the equivalent of `pynenc runner` / `celery worker`):

```bash
python -m rustvello.worker package.module:app [--processes N | --workers N] \
    [--queues q1 q2 ...] [--idle-sleep-ms MS] [--no-triggers] [--loglevel LEVEL]
```

| Option            | Description                                                    | Default |
| ----------------- | -------------------------------------------------------------- | ------- |
| `--processes N`   | Run task code in N worker processes (one interpreter each)     | —       |
| `--workers N`     | In-process worker slots when `--processes` is not given        | `4`     |
| `--queues ...`    | Broker queues this runner consumes (overrides `runner_queues`) | config  |
| `--idle-sleep-ms` | Sleep when no work is available                                | `50`    |
| `--no-triggers`   | Do not evaluate trigger conditions on this runner              | —       |
| `--loglevel`      | Python logging and runner log level                            | config  |

Configuration comes from `RUSTVELLO__*` environment variables and the optional
TOML / `pyproject.toml` sources (see Configuration), so a Kubernetes manifest
can set `RUSTVELLO__RUNNER_QUEUES=hpa` per deployment instead of passing flags.

## Python doctor (readiness probe)

```bash
python -m rustvello.doctor package.module:app [--json] [--allow-no-runners]
```

Imports the app, reads every backend once and prints the report of
`App.health()` (the monitor's `/health`): the status and implementation of
each component, active runners, queue depths and problems. Exit codes:

| Code | Meaning                                                                           |
| ---- | --------------------------------------------------------------------------------- |
| `0`  | Every backend answered and at least one runner is alive                           |
| `1`  | A backend refused a read: wrong credentials, missing permission, unreachable      |
| `2`  | Backends answer but no runner sent a heartbeat recently (`--allow-no-runners`: 0) |

Use it as the Kubernetes liveness or readiness probe of a worker image, and
as the first command when the monitor shows no runners.

## Python monitor launcher

```bash
python -m rustvello.monitor package.module:app [--host H] [--port P] [--read-only] [--no-check]
```

Serves the dashboard until SIGTERM or Ctrl-C ([Monitoring](../monitoring/index.md)).
Exits `1` when a backend refuses the monitor's credentials, unless `--no-check`.

## Environment Variables

The `config` command reads the `RUSTVELLO__*` variables, as `RustvelloBuilder::from_env()`
does in a program. The other commands take only their options.

See {doc}`../configuration/index` for the full environment variable reference.
