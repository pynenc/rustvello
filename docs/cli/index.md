# Rustvello CLI

The `rustvello` program shows and changes what a SQLite database holds: runs, their
history, signals and queued work. It does the same with a [Celler](../celler.md) store, and
runs its keepers.

## Installation

```bash
cargo install rustvello-cli
```

## Commands

There is no command that starts a worker: a worker needs your tasks compiled in. For Rust,
start it from your own program ({doc}`../getting_started`, step 4). For Python, use the
[launcher](#python-worker-launcher) below.

A command never makes a store. When `--db-path` names no Celler folder and the app has no SQLite
file there, it ends with exit code 1.

### `status` — Check Invocation Status

```bash
rustvello status <INVOCATION_ID> [OPTIONS]
```

| Option                 | Description                                                            |
| ---------------------- | ---------------------------------------------------------------------- |
| `-a, --app-id <ID>`    | Application namespace (default `rustvello`)                            |
| `-d, --db-path <PATH>` | SQLite database, or a Celler store: its folder or `celler://host:port` |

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

`rustvello investigate` shows the same line with
`--format text`, and a `waiting` object in its JSON.

This command inspects a persisted invocation. Rustvello intentionally keeps
state-machine rendering in {doc}`../architecture` rather than adding Pynenc's
unrelated `status render` subcommand under the same public command name.

---

### `investigate` — Everything About One Run

```bash
rustvello investigate <INVOCATION_ID> --db-path <PATH> [OPTIONS]
```

| Option                 | Description                                                            |
| ---------------------- | ---------------------------------------------------------------------- |
| `--format <FORMAT>`    | `json` (default) or `text`                                             |
| `-a, --app-id <ID>`    | Application namespace (default `rustvello`)                            |
| `-d, --db-path <PATH>` | SQLite database, or a Celler store: its folder or `celler://host:port` |

Prints the run with its error, its history, and the workers that had it. Of a long history it shows
the last 200 entries; `older_history_left_out` in the JSON says whether there are more.

---

### `cancel` — Cancel an Invocation

```bash
rustvello cancel <INVOCATION_ID> --db-path <PATH> [OPTIONS]
```

| Option                 | Description                                                            |
| ---------------------- | ---------------------------------------------------------------------- |
| `-a, --app-id <ID>`    | Application namespace (default `rustvello`)                            |
| `-d, --db-path <PATH>` | SQLite database, or a Celler store: its folder or `celler://host:port` |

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

| Option                 | Description                                                            |
| ---------------------- | ---------------------------------------------------------------------- |
| `-a, --app-id <ID>`    | Application namespace (default `rustvello`)                            |
| `-d, --db-path <PATH>` | SQLite database, or a Celler store: its folder or `celler://host:port` |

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
| `-t, --task <TASK_ID>`  | Filter by task ID, `python::module.name`; without a language it is a Rust task                  |
| `--limit <N>`           | How many to show: 50 by default, at most 1000                                                   |
| `--after <PLACE>`       | Go on after this place, which the list before printed                                           |
| `-a, --app-id <ID>`     | Application namespace (default `rustvello`)                                                     |
| `-d, --db-path <PATH>`  | SQLite database, or a Celler store: its folder or `celler://host:port`                          |

**Example:**

```bash
rustvello list --status RUNNING --db-path ./tasks.db
rustvello list --task python::shop.orders.process --db-path ./tasks.db
```

The run that was submitted last comes first. Without a filter the list has all runs, and with both
filters those that fit both. The first line has the number of all runs that fit, counted up to
10,000. When there are more than the list shows, the last line says which `--after` shows the next.

---

### `purge` — Delete All Data

```bash
rustvello purge [OPTIONS]
```

| Option                 | Description                                                            |
| ---------------------- | ---------------------------------------------------------------------- |
| `-a, --app-id <ID>`    | Application namespace (default `rustvello`)                            |
| `-d, --db-path <PATH>` | SQLite database, or a Celler store: its folder or `celler://host:port` |
| `-y, --yes`            | Skip confirmation prompt                                               |

```{warning}
`purge` deletes all of one application: triggers and what they have pending, queues, invocations,
results, and heartbeat records.
This action is irreversible.
```

---

### `celler` — Run and Look After a Celler Store

[Celler](../celler.md) is an optional store, new and not yet used in production.

```bash
rustvello celler <COMMAND> --help
```

**Run a keeper:**

| Command                                            | What it does                                                                                                                                                     |
| -------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `serve [--config <TOML>] [OPTIONS]`                | Runs a keeper until SIGTERM or Ctrl-C. Then it hands over to another keeper, if there is one, and ends                                                           |
| `up [--folder <FOLDER>] [--join <NAMES>]`          | Runs the keeper that `auto:<folder>` would start here, in the foreground, with nothing to set up                                                                 |
| `manifests --name <N> --namespace <N> --image <I>` | Prints the YAML for the keepers of one store in Kubernetes: [In Kubernetes](../celler-operations.md#in-kubernetes)                                               |
| `start --from <FOLDER> --note <TEXT>`              | Runs a keeper from a folder that the referee does not list. For when all listed keepers are gone for good                                                        |
| `takeover <HOST:PORT> --note <TEXT> --force`       | Makes a keeper the writer although others are missing                                                                                                            |
| `accept-loss <HOST:PORT> --note <TEXT> --yes`      | Lets a keeper go on without the places that are lost for good                                                                                                    |
| `finalize <HOST:PORT> --note <TEXT> --yes`         | Writes the newest format from now on, after an update of all keepers. Older versions cannot read the store any more: [A new version](../celler.md#a-new-version) |

`serve --metrics-listen <HOST:PORT>` also answers `/metrics` for Prometheus and the probes `/livez`
and `/readyz`, without a secret: [Watching a keeper](../celler-operations.md#watching-a-keeper).

`start`, `takeover` and `accept-loss` are decisions of a person: what only the missing keepers have is
lost. The note is recorded, also that of `finalize`. Keepers on several machines are experimental, see
[Celler](../celler.md#two-or-three-keepers).

**Look at a store**, a folder, `auto:<folder>` or `celler://host:port`:

| Command                                | What it does                                                                                                                     |
| -------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| `status <STORE> [--json]`              | Keepers, positions, rows of each app, and what needs a person. It also makes a real call and says when that does not get through |
| `set-aside <STORE> [--json]`           | Calls that stopped the store and are refused now                                                                                 |
| `release <STORE> <HASH>`               | Lets such a call run again                                                                                                       |
| `drop-app <STORE> --app-id <ID> --yes` | Deletes everything of one app                                                                                                    |

**Work on the files** of a stopped store or of a copy (`backup` also takes a running one):

| Command                                           | What it does                                                                                                                     |
| ------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| `verify <FOLDER> [--json]`                        | Reads and checks every file, and works through the log again                                                                     |
| `show run <FOLDER> <ID> [--app-id <ID>]`          | Every row that names a run, with arguments and result                                                                            |
| `log show <FOLDER> [--from <P>] [--to <P>]`       | The changes from one position to another                                                                                         |
| `dump <FOLDER> [--app-id <ID>]`                   | All rows as lines of JSON                                                                                                        |
| `export <FOLDER> --sqlite <FILE> [--app-id <ID>]` | Copies the runs of one app into a new SQLite database. Queues, limits, joins and triggers are not copied                         |
| `import <NEW FOLDER> --from <STORE>`              | Brings the runs of one app (`--app-id`) from SQLite, PostgreSQL, Redis or MongoDB into a new store                               |
| `backup <STORE> <NEW FOLDER>`                     | Copies a store into a new folder, also while it runs, and checks the copy                                                        |
| `restore <FOLDER> <NEW FOLDER> --to <P>`          | Makes a new store as it was after position `P`, or with `--at <TIME>` as it was at that time, for example `2026-12-31T18:30:00Z` |
| `repair <FOLDER> --from <FOLDER>`                 | Replaces damaged and missing files with those of another keeper or a copy                                                        |
| `bisect <FOLDER> [<FOLDER>] [--json]`             | Finds the first position where two stores, or a store and its own hashes, differ                                                 |

`show run`, `dump` and `export` take `--at <P>`: the rows as they were after that position.
`export` adds the app to the name of the file, as the SQLite backend does: `--sqlite copy.db
--app-id shop` makes `copy_shop.db`, which `rustvello list --db-path copy.db --app-id shop`
reads. It never writes into a file that is there.

`import` takes a SQLite database as `--db-path` names it, or an address, from `--from` or from the
environment variable `RUSTVELLO_IMPORT_FROM`. Stop the app first. It never changes the old store, and
it copies nothing when something cannot come along. Options:

- `--finished-only` takes only finished runs.
- `--restart-running` queues the runs that a worker had again.
- `--priority <PATTERN=NUMBER>` gives queued runs their priority when their queue is in RabbitMQ,
  which does not show it. It can be repeated, and the highest one that fits counts.
- `--mongo-db <NAME>` is the `mongo_db` of the app, `--mongo3` says that it has `backend="mongo3"`.

Redis is read only without TLS (encryption of the connection): `rediss://` is refused. See
[Moving an app to Celler](../celler.md#moving-an-app-to-celler).

`restore` never changes the old folder. The new one is a store of its own with a new id, so programs
that know the old store refuse it until they are started again. See
[Backups](../celler.md#backups).

Exit codes: `0` when all is well, `1` for an error, `3` when damage or a difference was
found, a keeper is not `OK` or does not answer, or there was nothing to change.

The commands that talk to keepers take `--secret-file <FILE>`. The other commands with
`--db-path celler://..` read the secret from the environment variable
`RUSTVELLO_CELLER_SECRET`.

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

| Option            | Description                                                                              | Default |
| ----------------- | ---------------------------------------------------------------------------------------- | ------- |
| `--processes N`   | Run task code in N worker processes (one interpreter each)                               | —       |
| `--workers N`     | In-process worker slots when `--processes` is not given                                  | `4`     |
| `--queues ...`    | Broker queues this runner consumes (overrides `runner_queues`)                           | config  |
| `--idle-sleep-ms` | Longest pause before an idle worker asks again, for a queue that cannot tell of new work | `50`    |
| `--no-triggers`   | Do not evaluate trigger conditions on this runner                                        | —       |
| `--loglevel`      | Python logging and runner log level                                                      | config  |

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
does in a program. The other commands take only their options, and
`RUSTVELLO_CELLER_SECRET` for the keepers of a Celler store.

See {doc}`../configuration/index` for the full environment variable reference.
