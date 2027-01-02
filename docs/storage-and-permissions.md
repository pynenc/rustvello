# Storage layout and permissions

What each backend creates for an application, the name it uses, and the
minimal rights the credentials need. Read this before provisioning a
database or a message broker for Rustvello, and when a runner starts and
exits with "refused the runner context write".

## What fails when a permission is missing

Every process checks its backends at start-up:

- A runner (`App.run`, `python -m rustvello.worker`, `into_runner()` in Rust) writes
  its runner context, reads it back, writes a heartbeat, reads the active
  runners and reads the queue depths. The first refused action stops the
  process with a non-zero exit code and a message that names the backend,
  the action and the backend's own error (for MongoDB, the database name is
  in that error: `not authorized on rustvello_shop`).
- The monitor (`App.start_monitor`, `python -m rustvello.monitor`) reads
  every component before serving. A refused read raises `RuntimeError`
  (`check_backends=False` serves anyway). While serving, `GET /health`
  answers 503 with the failing component as soon as a read fails.
- Background work that keeps failing (heartbeats) is logged at `ERROR`, once
  at the first failure and then at most once per minute with a count, and a
  recovery is logged at `INFO`.

`python -m rustvello.doctor module:app` runs the same checks on demand and
exits non-zero on a refused read or when no runner is alive
([CLI](cli/index.md)).

## Rate limits

A [rate limit](rate-limits.md) keeps one small record per task and key, and the number of
starts per period for the monitor. They are in the same database as the status of the runs and need no
other rights, but on PostgreSQL the first start of 0.17.0 creates their tables ([below](#upgrading-to-a-new-version)).
The record of a key that is not used any more is deleted after an hour or two.

## Large values

Values of 64 KiB (kibibytes) or more (arguments, results, retry carries,
workflow data) are kept in chunks of 1 MiB in the same database as the rest of
the state, in the tables, collections or keys listed for each backend below.
They need no other rights. How they are written and cleaned up:
[Large arguments and results](payloads.md).

Since 0.12.0 the client data store tables and collections of earlier versions
are no longer used; they can be dropped.

## MongoDB (`backend="mongo"` and `backend="mongo3"`)

| Setting            | Value                                                                                                                                                                                                                                                      |
| ------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Database name      | `<mongo_db>_<app_id>` (default `mongo_db="rustvello"`)                                                                                                                                                                                                     |
| Exact name instead | `App(mongo_db="ops_tasks", mongo_db_verbatim=True)`                                                                                                                                                                                                        |
| Collections        | `broker_queue`, `orch_*` (status, retries, auto purge, atomic service timeline), `state_*` (invocations, history, runner contexts, workflow runs), `trg_*` (conditions, definitions, events, trigger runs), `payloads` and `payload_chunks` (large values) |
| Minimal role       | `readWrite` on that database, also for transactions                                                                                                                                                                                                        |
| Indexes            | Created on first connect; needs `readWrite`. If it fails, a replica set (`backend="mongo"`) does not start; elsewhere the app logs it and runs without them. Those that no query uses any more are removed                                                 |
| `purge()`          | `delete_many` on every collection: `readWrite` is enough; `dropDatabase` is never needed                                                                                                                                                                   |

`mongo_db` is a prefix, not the final name, so that several applications can
share one cluster. An operator who creates and grants databases ahead of time
can pass `mongo_db_verbatim=True` to use the name as given; every process of
the application (producers, workers, monitor, cron images) must then pass the
same `mongo_db`.

```python
app = App(
    app_id="shop",
    backend="mongo3",
    mongo_url="mongodb://tasks:secret@mongo:27017/?authSource=admin",
    mongo_db="rustvello",
)  # data in rustvello_shop
```

Grant, as a database administrator:

```javascript
db.getSiblingDB("admin").createUser({
  user: "tasks",
  pwd: "secret",
  roles: [{ role: "readWrite", db: "rustvello_shop" }],
});
```

The Python pool objects report the final name:
`RustMongo3Pool(url, "rustvello", "shop").database_name == "rustvello_shop"`.

The version after 0.21.0 changes how runs under a concurrency limit are stored, and its indexes. The
first process that connects moves the stored runs; with many runs this takes a while. With
`backend="mongo3"`, stop the workers of the old version first. With `backend="mongo"` both versions
can run side by side for a while, but a task that refuses a second submission may accept one then.

### Replica set or standalone server

MongoDB has transactions only as a **replica set**. One node is enough
(`mongod --replSet rs0`, then `rs.initiate()` once). `backend="mongo"` then uses them by
itself: there is no setting. It needs MongoDB 4.4 or newer. What you get when a process
dies depends on the setup:

| Setup                                      | Row in the [guarantee matrix](guarantees.md) |
| ------------------------------------------ | -------------------------------------------- |
| `backend="mongo"` on a replica set         | `mongodb`                                    |
| `backend="mongo"` on a standalone server   | `mongodb-standalone`                         |
| `backend="mongo"` with `broker="rabbitmq"` | `mongodb-standalone`                         |
| `backend="mongo"` on a sharded cluster     | `mongodb-standalone` (not tested yet)        |
| `backend="mongo3"`, whatever the server    | `mongodb3`                                   |

The matrix says, for each column, what is guaranteed, what is best effort, and which test
proves it. The monitor shows the row of the running app at `/api/capabilities`.

**No row loses a run** that was accepted. On a standalone server, with RabbitMQ and with
`mongo3`, a submission and the end of a run are several writes. A run is noted before its
status says that it is queued, and maintenance queues what a dead process left, after a
minute. A process killed between two writes can still leave a run without a line in its
history.

**What stays best effort:** everything the matrix does not call guaranteed.

**Not covered in any row:**

- A task or a step can run twice, as on every backend: make its effects
  [idempotent](idempotency.md).
- One node is as durable as its disk. Use three to survive the loss of a machine.
- A worker killed in the middle of a transaction leaves it open on the server. The run it
  belongs to waits until another worker ends that transaction, or until the server does
  (`transactionLifetimeLimitSeconds`, 60 seconds by default). Other runs go on.

To refuse to start without transactions, call this after creating the app:

```python
app.require_crash_consistent_publication()  # ConfigurationError on a standalone server
```

The app connects when it is created and fails there if MongoDB is down.

On a replica set a single submit takes more round trips than on a standalone server. To
submit many tasks, use `task.submit_many([...])`: a block of up to 500 takes about as many
as one task.

**Changing the setup.** Moving a standalone server to a replica set needs no migration:
restart the app's processes afterwards, because each looks only once. Before going back
to a standalone server or to a version before 0.17.0, let the workers finish what is
queued.

## PostgreSQL (`backend="postgres"`)

| Setting      | Value                                                                                                                                                                                                           |
| ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Database     | The one in `postgres_url`                                                                                                                                                                                       |
| Schema       | One schema per application, named after the `app_id` (`CREATE SCHEMA IF NOT EXISTS "<app_id>"`); every connection sets `search_path` to it                                                                      |
| Tables       | `broker_queue`, `invocations`, `calls`, `results`, `errors`, `history`, the orchestrator, trigger and runner tables, and `payloads`, `payload_chunks`, `payload_holders` (large values), created at first start |
| Minimal role | `CREATE` on the database at first start (the schema and its tables); afterwards `USAGE` on the schema and `SELECT`, `INSERT`, `UPDATE`, `DELETE` on its tables                                                  |
| `purge()`    | `DELETE` on the app's rows; no `DROP` needed                                                                                                                                                                    |

### Upgrading to a new version

A new version can add tables, columns and indexes; it does so when its first process starts.
That process needs a role that owns the app's tables and has `CREATE` on the schema. If your
workers run with a smaller role, start one process of the new version with the owner's role
first. 0.17.0 adds the tables `rate_limits` and `rate_starts`, and three columns to
`broker_queue`.

The version after 0.21.0 adds the table `service_turns`, columns to `broker_queue`, `joins`,
`join_members`, `workflow_runs`, `trg_events` and `runner_heartbeats`, and new indexes. With many
stored runs the first start can take minutes (it gives up after ten), and the other processes wait for
it. Stop the workers of the old version first.

### When a connection fails

The error names its cause: the code (SQLSTATE) and message of the server, or that the connection was
refused, timed out, or that the name was not found. It never has the connection string, a user or a
password. For `too many clients already`, raise `max_connections` of the server or lower
`max_pool_size`. It is 4, and the upkeep of a worker uses half of them at most, so that its
heartbeats always find one: with a larger pool the runs of dead workers come back sooner.

## Redis (`backend="redis"`)

| Setting        | Value                                                                                                                     |
| -------------- | ------------------------------------------------------------------------------------------------------------------------- |
| Keys           | Prefixed with `rustvello:<app_id>:`; large values under `rustvello:<app_id>:payload:`                                     |
| Minimal rights | Read and write on those keys (an ACL rule such as `~rustvello:<app_id>:*` with `+@all`, or a dedicated logical database)  |
| `purge()`      | Deletes the app's keys                                                                                                    |
| Layout         | The key `rustvello:<app_id>:format` has its number. A store with another layout is refused, and the error says what to do |

The version after 0.21.0 has a new layout. Let the old workers finish and stop them. Then delete the
keys `rustvello:<app_id>:*`, or use another app id.

## SQLite (`backend="sqlite"`)

One file (`db_path`) holds everything, large values included (tables
`payloads`, `payload_chunks`, `payload_holders`); the process needs read and write
access to the file and its directory (SQLite creates `-wal` and `-shm` files
next to it). Every process of the app must use the same path.

A new version adds its columns and indexes when it opens the file for the first time. With many stored
runs that takes a while. Stop the workers of the old version first.

Do not open this file with Python's `sqlite3` module (or an ORM that uses it) inside a
process that also runs the app. That module is a second copy of SQLite, and two copies in
one process [undo each other's file locks](https://www.sqlite.org/howtocorrupt.html#multiple_copies_of_sqlite_linked_into_the_same_application):
a committed write can be lost. Read the file from another process, for example with the
`sqlite3` command line tool.

## Celler (`backend="celler"`)

Optional and new, see [Celler](celler.md). One folder (`celler_url`) holds everything, for one
or more apps: `list.a` and `list.b`, `log-*` files, and `snapshot-*`, `payload-*` and `cold-*`
files. Leave them all where they are. The process that opens the folder needs read and write
access to it and holds it alone (`LOCK`). With a keeper, the apps need only the address and the
secret. Whoever knows the secret can read and change everything, and with it all connections to the
keepers are encrypted (TLS 1.3); the files of the folder are not. `purge()` deletes the app's rows. The
settings are in [Operating Celler](celler-operations.md#settings), and copies in
[Backups](celler.md#backups).

## RabbitMQ (`broker="rabbitmq"`)

RabbitMQ carries only the queue; state and results stay in the backend. It works with
`backend="mongo"`, `"mongo3"`, `"celler"` and `"memory"`. SQLite, PostgreSQL and Redis need their
own queue, because they change the queue and the status together: with them, creating
the app fails with a configuration error.
Queues are durable and messages persistent.

| Setting        | Value                                                                                                                                                                                                                          |
| -------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Vhost          | The one in `rabbitmq_url` (default `/`)                                                                                                                                                                                        |
| Queues         | `<rabbitmq_prefix>_rustvello_broker_<language>_<queue>` per declared queue and task language, for example `shop_rustvello_broker_python_default` (`rabbitmq_prefix` defaults to the `app_id`)                                  |
| Minimal rights | On that vhost: `configure` (to declare the queues), `write` (publish) and `read` (consume), for example `rabbitmqctl set_permissions -p / tasks "^shop_rustvello_broker_" "^shop_rustvello_broker_" "^shop_rustvello_broker_"` |
| Wait queues    | `<queue name>_delay_<milliseconds>ms`, durable, one per delay bucket used by a retry delay, for example `shop_rustvello_broker_python_default_delay_2000ms`; covered by the same rights                                        |
| `purge()`      | Purges the app's queues, wait queues included; no delete right needed                                                                                                                                                          |

## In-memory (`backend="memory"`)

Nothing is created outside the process. Only for tests and single-process
development.
