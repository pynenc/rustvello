# Changelog

For detailed information on each version, please visit the [GitHub Releases page](https://github.com/pynenc/rustvello/releases).

## Unreleased

A store of our own, Celler, and a limit for every read: a page, a worker or a command reads a part of
what is stored, never all of it.

**Before you update:** Redis needs an empty store, see "Changed". SQLite and PostgreSQL get new
columns and indexes at the first start, which can take minutes with many stored runs: stop the old
workers first. See [Storage and permissions](storage-and-permissions.md).

### Added

- **Celler**, a store that needs no database server: in memory, in a folder of one process, or in
  keeper processes for many. It is optional and new, **not yet used in production**, and nothing
  changes for the other backends. Python `backend="celler"`, Rust feature `celler`, command line
  `rustvello celler`. See [Celler](celler.md) and [Operating Celler](celler-operations.md). In short:
  - With two or three keepers another one goes on when one is lost. When a disk is slow or away, a
    keeper works on in the shared memory of its machine and says so.
  - With the address `auto:<folder>` the first process starts the keeper and nothing has to be set up.
  - With a secret, the connections between workers and keepers are encrypted (TLS 1.3), without
    certificates.
  - `rustvello celler backup` and `restore` copy a store while it runs, and go back to a moment.
  - `rustvello celler import` moves the runs of an app from SQLite, PostgreSQL, Redis or MongoDB into a
    new store.
  - `rustvello celler status`, the page **Store** of the monitor, `/metrics` of each keeper and
    OpenTelemetry say what the answers stand on, what happened, and what to do.
  - The program that submits is told too: `saved_on` of a run is `"disk"`, or `"memory"` while a disk
    is slow or away. With the other backends it is `None`.
  - Its time comes from the clocks of all its keepers: one wrong clock does not move or stop it.
  - It forgets: joins, events and trigger runs that are over go by age and by a share of the memory.
  - Keepers on several machines, `peers:` as the referee and `auto:` with `?join=` are experimental.
- `rustvello list`, `status`, `investigate`, `cancel`, `signal` and `purge` take a Celler folder or
  address as `--db-path`.
- **Metrics to scale workers on**, for every backend: the monitor has `GET /metrics` for Prometheus,
  and workers send OpenTelemetry gauges. They say how many runs wait in each queue, how many run, and
  how many cron times are over that no worker has started. See
  [Metrics and autoscaling](monitoring/autoscaling.md), with examples for Kubernetes.
- **The monitor lists the runs of a run or of a workflow** whenever they ran: `/invocations?parent=`
  and `?workflow=`. **Older** goes on to the runs before the shown time.

### Removed

- **Methods of the backend traits that returned whole lists** (Rust, and the same names in Python).
  Each has a call that gives a page, or a count that stops. The ones that were used most:

  | Before                                                                              | Now                                                                             |
  | ----------------------------------------------------------------------------------- | ------------------------------------------------------------------------------- |
  | `get_invocations_by_status`, `_by_task`, `_by_call`, `get_invocation_ids_paginated` | `list_runs`                                                                     |
  | `count_invocations` (of the orchestrator)                                           | `count_runs`                                                                    |
  | `get_existing_invocations`                                                          | `find_existing`                                                                 |
  | `get_stale_pending_invocations`, `get_stale_running_invocations`                    | `stale_runs`                                                                    |
  | `get_active_runner_ids`, `get_active_runners`                                       | `list_active_runners`                                                           |
  | `get_history`, `get_history_in_timerange`                                           | `list_history`, `history_page`                                                  |
  | `get_child_invocations`, `get_workflow_invocations`                                 | `list_related`; in Python `list_child_invocations`, `list_workflow_invocations` |
  | `get_workflow_runs`, `get_all_workflow_runs`                                        | `list_workflow_runs`                                                            |
  | `get_events`, `get_trigger_runs`                                                    | `list_events`, `list_trigger_runs`                                              |

- **The records of workflow sub-invocations** (`store_workflow_sub_invocation` and
  `get_workflow_sub_invocations`). Nothing wrote or read them.
- **The settings `atomic_service_interval_minutes` and `atomic_service_spread_margin_minutes`.**
  Workers no longer share out a time window. In Python, `with_atomic_services` takes only
  `check_interval_minutes`.
- **Settings that nothing read**: `enable_scheduler`, `scheduler_interval_seconds`,
  `recover_pending_cron`, `recover_running_cron`, `blocking_control`, `cached_status_time_seconds`,
  `trigger_task_modules`, `print_arguments`, `log_use_colors` and the task option
  `parallel_batch_size`.

### Changed

- **Redis: the store has a new layout, and one of an older version is refused.** Let the old workers
  finish and stop them, then delete the keys `rustvello:<app_id>:*` or use another app id.
- **Redis is asked less when much waits.** A worker reads only the queue of its language, a limit by
  arguments reads one list, and no script looks at more than about 1,000 lines, so one question
  cannot hold up the server.
- **Redis: a limit by arguments counts the runs with exactly the same limited arguments.** After a
  change of `key_arguments`, runs that started under the old ones do not count under the new ones.
- **Lists come in pages.** In Rust a page has at most 1,000 lines and a cursor, the place where the
  next one begins (`rustvello_core::page`). In Python `list_runs`, `list_active_runners` and the
  others take `limit` and `after` and return `(lines, next)`. See [API](api/index.md) and [Adding a
  new backend](architecture.md#adding-a-new-backend).
- **One worker at a time does the upkeep for all**: recovery, triggers, purge and gauges. Another one
  takes over when it stops. `check_atomic_services` takes only the id of the runner.
- **Workers ask the store less.** A process sends one sign of life for all its slots. Where the store
  can tell of new work (memory and Celler), idle workers wait for that. With the others one idle
  slot of a worker asks for all of them; until now each slot did, so an idle worker with 50 slots
  asked 50 times as often as one with a single slot. The default of `with_idle_sleep` in Rust is now
  50 ms, as in Python, and a pause above 100 ms is no longer cut to 100 ms.
- **With PostgreSQL the free slots of a worker share one question for their next runs**, in one
  commit. Until now each slot asked on its own, and the more workers there were, the more of them
  met at the first entries of a queue. With `round_robin` or `random` the queues take turns by
  question now, not by run.
- **The end of a run waits twice for PostgreSQL**, not twelve times, unless the run holds a place of
  a concurrency limit or stands in the line of a rate limit.
- **Waiting for a result asks far less.** `result()`, `result_async()` and `wait_results()` in
  Python, and `InvocationHandle::wait` in Rust, are told by the store when the run ends.
  `poll_interval` is now the longest time between two looks. `result_async()` holds a thread only
  while it asks the store.
- **The upkeep works on 16 runs at a time**, not on one after the other: the runs of dead workers,
  the runs of triggers, joins, parked runs and the purge. With a store that answers in 50 ms, the
  1,000 runs that a fast scale down leaves behind are back in about 10 seconds, not in two minutes.
  And the purge makes no pause while more are due.
- **The retention removes events and trigger runs too**, when they are older than
  `auto_final_invocation_purge_hours` and older than 7 days. They were kept forever. Workers that
  are dead for long and that no stored run names are forgotten as well.
- `rustvello list` shows 50 runs, the last submitted first, and works without a filter; `--limit` and
  `--after` show more. `rustvello investigate` shows the last 200 entries of a history.
- **The monitor reads a fixed amount for each page**, and a time range once for all open tabs. A page
  with too much to show says from when it is complete.
- **Monitor with several apps:** each browser has its own choice, and a request that changes
  something must name its app (`?app=`).
- **JSON of the monitor:** `/api/invocations` and `/api/runners` go on with `after` and `next`, not
  with `offset`. `/invocations/{id}/history` answers `{history, next}`. `/health` answers within
  about 2 seconds and has no `queues`; `App.health()` still has them.
- **PostgreSQL: an operation may take 30 seconds** (`operation_timeout_ms`), not 5. A server with a
  slow disk no longer throws away work that it would have finished.
- MongoDB: indexes that no query uses any more are removed at the first connection.
- SQLite and PostgreSQL: claiming work no longer reads runs that sleep or are for another language,
  and limits by arguments no longer read all runs that share one argument. With PostgreSQL, only runs
  that are due count for `max_queue_rows`.
- MongoDB: claiming work, concurrency limits and later pages of a list cost the same however many
  entries wait, are delayed or are for another language. A concurrency limit by arguments counts only
  runs with exactly the same arguments. The first process that connects moves the stored runs: see
  [Storage and permissions](storage-and-permissions.md).
- A backend of your own (Rust) needs the method `list_workflow_data`, which names what a workflow
  saved. A broker can implement `queued_runs`, so that its runs can move to Celler with their place in
  the queue.
- `EventEmitter::on_queue_depth` (Rust), which nothing ever called, is now `on_app_gauges`. A sink
  that uses it also returns `true` from `wants_app_gauges`.

### Fixed

- **A Rust task in a module of your crate works.** `#[rustvello::task]` in any file but `main.rs` or
  `lib.rs` stopped the program with "TaskId module must not contain '::'", unless it named a
  `module`. Now `add` in `shop::orders` is the task `shop.orders.add`, as in Python. The names of
  the other tasks stay. `TaskId::in_module(module_path!(), "add")` makes the same name by hand.
- **Triggers of an app without a named backend** (Rust): `Rustvello::builder()` without `.memory()`
  kept everything in memory but had no triggers, and did not say so.
- **SQLite: many processes that open a new file together** no longer fail with "database is locked"
  when the disk is slow. The tables are made in one transaction, about 80 before, and a file that has
  them is opened without a write.
- **SQLite with several processes**: waking the runs that waited for another run, and taking the
  triggers of a task away, could fail with "database is locked" when another process wrote at the same
  moment.
- **A worker that is told to stop while it starts hears it.** It listened only once it had begun to
  work. As the first process of a container it missed a signal that came before, for example while its
  database was away, and ran until it was killed.
- **A worker that is told to stop ends in time when its database does not answer.** It heard the
  signal only between two calls to the database, so it could go on for minutes, and Kubernetes
  killed it. Now an idle worker ends after about 5 seconds and a busy one gives the last results
  20 seconds; a run that was not saved by then is taken back by another worker. An async task also
  goes on while the database does not say whether it was cancelled.
- **Runs that waited for a concurrency limit stayed parked after the limit was raised.** They now go
  back to their queue.
- **`skip_if_running` skips.** For a task without a concurrency limit the trigger never saw that
  the last run was still going, so it started the next one every time. A run that still waits in
  its queue counts now too: with all workers busy, each firing added one more.
- **Runs at their limit no longer slow the work behind them.** A worker that met eight of them in a
  row took its idle pause before the next eight. With thousands at the head of a queue, work that
  could start had to wait for many seconds.
- **An event names all its runs.** When one event started several tasks together, its page could
  miss some of them.
- **Waiting work no longer holds up other work.** 1,000 trigger runs of a task that no worker had
  stopped all triggers of the app. They, a join that cannot be completed, and many concurrency keys
  are now passed, and every one has its turn.
- **A `when_all` or `then` could wait for ever** when the retention removed one of its finished runs.
  They are kept until it has their results.
- **The Rayon runner** ended when its store was away for a moment.
- **`max_invocation_recoveries` counted workers that died before the run began.** Only a run that
  had begun counts now. And a run is given up only if it is still lost: before, one that a living
  worker had just taken could end as failed.
- **Triggers that wait for two events**: many events that waited for their other half stopped all
  other triggers.
- Many large submits at the same moment went to the store in one block without a limit of its size. A
  block now has at most 16 MiB of arguments.
- **`rustvello purge` left the triggers.** It deletes them too. A mistyped `--db-path` is an error
  and makes no file.
- **Python:** `result_async()` no longer stops the event loop while the store answers, calls of several
  threads through one `App` no longer wait for each other, and `hide_arguments()` hides them.
- **OpenTelemetry metrics** began a new series for each worker slot and each start of a process.
- **Monitor:** a purge, a sweep or **Run again** that failed looked like a success; now it answers
  503 and says why. **Run again** is only offered for a run that waits, and uses the queue and
  priority of its task. Pages do not wait for a full count, and say when a store stopped looking. A
  run on a dead worker no longer looks as if it ran when there are more than 1,000 slots.
- MongoDB and Redis: the Events page ignored the filters "matched" and "triggered" and showed the
  first page again, and some lists had no order. On Redis the runs of a worker were missing.
- PostgreSQL: a connection that failed did not say why.
- MongoDB: events and trigger runs written by 0.21 or older are forgotten after their time too.
- Redis and MongoDB took `*` and `.` in an id for a pattern. On Redis, a purge of an app with `*` in
  its id deleted keys of other apps.

## 0.21.0 - 2026-12-29

Settings that did nothing are gone, and wrong ones are refused at the start.
No stored data has to be migrated.

### Removed

- **`registration_concurrency` and `submit_with_cc`** (Rust). They looked for a waiting run and then
  submitted, in two steps on every backend, so two callers at the same moment could both submit. Use
  an idempotency key: it allows one run per key on every backend.
- **`max_retries` and `cache_results` of `foreign_task`** (Python). They had no effect. Set them on the
  function that has the code.
- **`cache_results`, `disable_cache_args` and `on_diff_non_key_args_raise`** (Python and Rust). Nothing
  read them: results were never cached. For one run per key, use an idempotency key.
- **`rustvello run`** (command line). A worker needs your tasks compiled in, which this program cannot
  have, so it failed every run that it took. Start the worker from your own program.

### Changed

- **The command line program is called `rustvello`**, as the docs say. It was built as `rustvello-cli`.
- **Every command of it that reads a database needs `--db-path`.** Without it, they looked at an empty
  database in memory.
- **SQLite refuses the path `:memory:`.** It created a real file with that name. Use the memory backend.
- **`runner_dead_after_seconds` must be at least two heartbeats.** With less, living workers counted
  as dead and their runs started a second time. The error names both settings.
- **`App(backend="rabbitmq")`** (Python) now says to use `broker="rabbitmq"`, and with which backends.
- **Workflows with `workflow_root()` run in synchronous dev mode** (Python). Sleeps end at once, and
  `wait_signal` is a clear error.

### Fixed

- A worker that lost its run no longer starts it, and no longer replaces the retry data of the new
  worker. A very short gap between check and write remains.
- `rustvello list` and `rustvello purge` take `--app-id`. They reached only the app `rustvello`.
- Two workers that take back the same run at the same moment no longer log an error.
- The first connection to MongoDB creates all indexes of a collection with one command, which is
  faster on slow disks.

### Tests and docs

- Python tasks now run in the checks on MongoDB, alone and with RabbitMQ (`make test-python-services`).
- `make monitor-demo` keeps its data in a temporary SQLite file, so no run is lost when its worker dies.
- The docs no longer show `RUSTVELLO__DB_PATH`, `RUSTVELLO__REDIS_URL` and two builder methods for Rust,
  which never existed.
- The FAQ no longer recommends RabbitMQ for speed, which was never measured, and names the Python
  backends correctly.

## 0.20.0 - 2026-12-28

A new monitor: it says what is wrong, what waits and why, on pages that show much more at once.
No stored data has to be migrated.

### The monitor

- **Overview** shows what is wrong now, what waits and why, what runs, and which workers answer.
- **Runs** lists the runs that need a look first: failed ones, and those whose worker died. Click
  a line to open the run beside the list.
- **The page of a run** shows its whole life as one bar, and says for each state how long it
  stayed, on which worker and why.
- **Timeline** shows every change of status as a point, and lines that follow a run from worker to
  worker, from a parent to its children, and from an event or a trigger to the runs it started.
  Click a bar or a point to open the run in a panel at the right or below, with its history,
  arguments and family tree; the rest turns pale. A click on an event opens the event. J and K go
  from run to run. A line **Waiting** shows how
  many runs waited at each moment. Open it to see one line per reason: each rate limit and key,
  each queue, places, sleeps, signals and next attempts.
- **Logs** links more: ids on their own in a message, lists of ids, events, JSON lines and lines of
  older versions. Beside each run stand its status and its task, and a click opens the run in the
  page.
- **Tasks** shows, for each task, its runs by state, the usual and the longest time of an
  attempt, and how long runs wait.
- **Task occupancy** has the time axis of the timeline above it, and each task keeps its colour.
- **One time range** for these pages, at the top right. It stays when you change the page.
- **The menu** stands at the left and shows all pages, with a new page **Settings**. It can shrink to
  icons.
- **All pages have one look**, made for many rows on a screen: the same tables, names, colours of a
  status and sizes everywhere. Nothing is cut without its full text on hover.
- **It works without internet.** Styles, scripts and icons come from the monitor itself; before,
  three libraries came from other servers.
- Addresses and JSON routes from before still work.

See [Monitoring](monitoring/index.md), or try it with `make monitor-demo` in the repository.

### New words

Only the words on the pages change. The JSON and the API keep their names, and each status has
the name that is stored.

| Before      | Now     |
| ----------- | ------- |
| Invocations | Runs    |
| Runners     | Workers |
| Broker      | Queues  |

### Notes in the history

- **The history says why a run waited.** It keeps the queue when it is not the default one, the
  key of the rate limit, the name of a sleep or a signal, and the time of the next attempt with
  the error of the last one. Before, a past sleep looked like a retry.
- Runs from before this version have no notes. The monitor shows less for them. A note is never
  needed to run anything.

### Fixed

- **Warnings and errors in the log name their app, worker and run** also when only warnings or
  errors are logged. Before, those lines lost all three.
- A JSON log line has the values of its event in `text`. Colour codes no longer get into a log that
  does not go to a terminal.
- The family tree shows how long a run took. Before, it was always 0.
- **MongoDB 3.6: a slow server could let one run too many pass a concurrency limit.** When the
  server needed more than five seconds to give a worker its place, a second worker could get the
  same place, and both ran at once. Now the first worker notices it, and tries again. Only the
  backend for MongoDB 3.6 had this.

### Changed for Rust

- **`AppInstance` has a new field, `task_configs`**: the options of the tasks, which the monitor
  shows and uses to name queues and limits. Code that builds an `AppInstance` must add it; an
  empty map works. See [Running the Dashboard](monitoring/index.md#running-the-dashboard). In
  Python, `App.start_monitor` fills it.
- **`PublicationChange::Retry` and `DelayedRetry` carry the error** of the attempt, when it is
  known. Only code that writes its own backend meets them.

## 0.19.0 - 2026-12-27

An accepted run is not lost when a worker or a client dies, on every database. Before, this
was guaranteed on SQLite, PostgreSQL and MongoDB as a replica set only.

**Update all workers of an app together.** Older workers cannot read the trigger records
that this version writes. No stored data has to be migrated.

### No lost run

- **MongoDB without a replica set, MongoDB 3.6 and RabbitMQ.** There, the status of a run and
  its place in the queue are two writes. A process killed between them left a run that
  nobody started. Now the run is noted first, and the maintenance of any worker queues what
  a dead process left, after a minute.
- **A run stays in its queue until a worker has it.** A worker killed just after it got a run
  gives it back after a minute.
- **RabbitMQ: a message that the server refuses is an error of the submission.** Before, it
  was dropped silently. RabbitMQ keeps the queue; the statuses are in MongoDB.
- **Redis:** retry, sleep, signal, waiting for a place and saving a step change the status and
  the queue in one script. A worker that was replaced can no longer change the run. What
  Redis forgets when Redis itself crashes depends on its persistence, as before.
- **MongoDB 3.6:** the place of a killed worker under a concurrency limit is given back.
- **The price:** a submission writes a note and removes it. On one machine it took about 4 ms in
  place of 3 on a single MongoDB server, and 7 in place of 4 with RabbitMQ. Nothing changes on
  SQLite, PostgreSQL, Redis and a MongoDB replica set.
- Each claim has a test that kills real processes at every point; see the new first column of
  the [guarantee matrix](guarantees.md).

A submission that ends with an error can still run: the connection may break after the run
was stored. To submit again safely, use an [idempotency key](idempotency.md) on a database
with transactions.

### Workflows in worker processes

- **Workflows run with `python -m rustvello.worker --processes N`**, with saved steps, sleeps
  and signals. Before, they needed worker threads. The memory backend cannot be shared
  between processes: the worker says so.

### Triggers

- **A cron schedule does not skip a time when a worker dies** in the middle of starting it,
  and does not start it twice.
- **A trigger on the end of a run fires also when the worker dies** just after the run
  ended. The triggers on a success, a failure, a result, an exception and a cancellation are
  covered. A trigger on a status in between, such as `PENDING` or `RETRY`, can still be missed.

### Changed on Redis

- A run that waits for its retry or sleeps gives back its place under a concurrency limit.
- `max_queue_rows` refuses new runs only. Before, it could also refuse a retry or a recovery.

### Documentation

- **New page: Python API.** Every public class and function, taken from the code
  ([Python API](api/python.md)).
- The Cargo snippets name the current version, and a check fails when a release forgets them.

## 0.18.0 - 2026-12-25

Say what runs next when you submit: `then` and `when_all` replace group, chord and chain.
No stored data has to be migrated.

**Update all workers of an app together, and let groups, chords and chains finish first.**
Steps stored by an older version still run, but until they start they are reported as
unknown, not as `PENDING`.

### `then` and `when_all`

- **[`price.then(add_tax)`](workflows.md#then-and-when_all-run-a-task-after-others)** runs a
  task with the result of a run, and **`app.when_all(runs).then(add_up)`** runs one with the
  results of several. The next step is stored in the database; no worker waits for it.
- **The result goes to the first parameter without a value**, so the task needs no special
  parameter name. `into="price"` names another one. In Rust this is known for tasks written
  with `#[rustvello::task]`; for others use `.into_arg("price")`.
- **What `then` returns is a normal run.** Before it starts it has the status `PENDING`, it
  can be cancelled, waited for, passed to `when_all` or continued with `then`, also from
  another process that only has its id.
- **`result()` raises the first error**, with the task that failed, however many steps later.
- Several steps in one call, `price.then(a, b)`, are stored in one write.
- A wrong argument is an error when you call `then`, not later in a worker.
- The monitor shows after which runs a run started, and what comes next.

### Test code that calls tasks

- **[`with app.mock(price, returns=42) as calls:`](testing.md)** replaces a task in a test,
  also one written in another language. It can return a value, fail (`raises=...`) or call a
  function, and `calls` lists the arguments of each call. In Rust:
  `app.mock(&PriceTask::new(), |_| Ok(42))`, and `app.mock_foreign` for other languages.
- A mocked task gives a normal run: `then`, `when_all`, waiting and errors work as with a
  worker, and wrong arguments are still an error.
- **Rust: in synchronous dev mode every way to submit runs the task at once**, not only
  `app.call`. Before, `submit_call` and the others left it in a queue that nothing read.
  `then` and `when_all` work there too.

### Removed

| Before                                                            | Now                                     |
| ----------------------------------------------------------------- | --------------------------------------- |
| `app.group(runs).then(task)`                                      | `app.when_all(runs).then(task)`         |
| `app.chord(runs, task)`                                           | `app.when_all(runs).then(task)`         |
| `app.chain(run, a, b)`                                            | `run.then(a, b)`                        |
| `results_arg=`, `result_arg=`                                     | `into=`                                 |
| `on_member_failure="call"`                                        | `app.when_all(runs, on_failure="call")` |
| `is_member_error`, `JOIN_ERROR_KEY`                               | `is_run_error`                          |
| `JoinHandle`                                                      | A normal `Invocation`                   |
| `app.current_invocation().group_id`                               | Gone; it cost a query on every call     |
| Rust: `Group`, `Chain`, `JoinHandle`, `JoinOutcome`, `WaitTarget` | `WhenAll`, `Steps`, `InvocationHandle`  |

The error type of a step that never ran is now `EarlierRunFailed` (was `JoinMemberFailed`).

### Fixed

- **In synchronous dev mode, a call to a task of another language fails at once** and says
  why. Before, it was submitted, and `result()` waited for a worker until its timeout.
- **`task.submit(...)` fills in default arguments** and refuses wrong ones, like calling the
  task. Before, a default was left out, so a run could get another concurrency or rate limit
  key than the same call written as `task(...)`.
- A Python task with `**kwargs` gets them as they were given, not inside a dict named `kwargs`.

## 0.17.0 - 2026-12-25

Tasks can have a rate limit and can wait for other tasks without jamming the worker, and
MongoDB uses transactions when it runs as a replica set. No stored data has to be migrated.

**PostgreSQL: the first start adds tables and columns**, so it needs a role that owns the
app's tables. See
[Upgrading to a new version](storage-and-permissions.md#upgrading-to-a-new-version).

**Update all workers of an app together.** Older workers still jam, still take waited-for
runs of any queue, and ignore rate limits. On MongoDB they do not see the places that new
workers take under a `running_concurrency` limit, so the limit can be passed while both run.

### Rate limits

- **[Rate limits](rate-limits.md): `@app.task(rate_limit="10/m")`** starts at most 10 runs
  per minute, counted over all workers together. Celery's option has the same format but
  counts per worker. In Rust: `#[rustvello::task(rate_limit = "10/m")]`.
- **One limit per customer** or other argument: `rate_limit_by="keys"` with
  `key_arguments=["customer_id"]`. `rate_limit_burst` sets how many runs may start at once
  after a quiet time.
- **A run over the limit waits in the database**, in order, and holds no worker. Retries and
  recovered runs count as starts too.
- **After a crash the limit still holds.** A crash can cost a start, never add one. What each
  backend promises is in [After a crash](rate-limits.md#after-a-crash).
- The monitor has a page for the limits and shows why a run waits. The numbers are also at
  `/api/rate-limits`, in `app.rate_limits()`, and in two OpenTelemetry metrics.
- **Changed: the queue of an app on Redis holds up to 100,000 runs**, as on PostgreSQL. It
  was 10,000, which a long line would fill; a full queue refuses new runs of every task.
- Before you go back to an older version, remove the limits and let the waiting runs return
  to their queue: [how](rate-limits.md#upgrading-and-going-back).

### Tasks that wait

- **Waiting tasks no longer block their children.** Before, a worker with 4 slots and 8
  tasks that waited for children stopped for good: every slot was taken by a waiting task.
  Now the worker lends each waiting task an extra slot, which runs only what somebody waits
  for. It works with threads, worker processes and Rayon, for `result()`,
  `result_async()`, `wait_results()`, the handle of a join, and `wait(..)` in Rust. See
  [Tasks that wait for other tasks](workflows.md#tasks-that-wait-for-other-tasks).
- **More tasks can be open than `num_workers`.** The setting now counts tasks that run;
  waiting ones come on top. The new `max_lent_slots` is the most a worker adds: 256 with
  threads (fewer if `num_workers` is above 192), 4 times `num_processes` with processes,
  `0` to turn it off.
- **Changed: a waited-for child runs only on workers of its queue.** Before, a worker of
  any queue could take it. If you relied on that, start a worker for the child's queue.
- **`wait_results()` reads all states with one query per 500 tasks**, not one per task at
  every poll.
- **A wait ends when the waiting task is cancelled** or runs past its timeout, also in a
  plain `def` task. A task that waits for itself gets an error at once.
- A worker that shuts down still runs the children its open tasks wait for.
- The monitor shows what a task waits for and how many slots a worker lends.

### MongoDB

- **A replica set now uses transactions**, with one node or more and no setting: a
  submission, and the end of a run with its result, its status and its next queue entry,
  are saved together. What this promises, and what is tested, is in the rows `mongodb` and
  `mongodb-standalone` of the [guarantee matrix](guarantees.md).
- **Still best effort:** a standalone server, MongoDB with RabbitMQ, a sharded cluster, and
  `mongo3`. See
  [Replica set or standalone server](storage-and-permissions.md#replica-set-or-standalone-server).
- **`submit_many()` is much faster on a replica set:** about 7,500 runs per second, before
  about 175 (a laptop, one node, journal on). A block of 500 is saved at once.
- **Changed: a single submit on a replica set takes more round trips** than before. In the
  same measurement it was not slower; with a server far away it can be.
- **Changed: the app fails when it is created if MongoDB is down**, not at the first task.
  This is for `backend="mongo"`; `mongo3` still connects at its first use.
- `app.require_crash_consistent_publication()` in Python raises unless the backend saves
  such changes together. SQLite, PostgreSQL, Redis and a MongoDB replica set do; a
  standalone MongoDB server, RabbitMQ and memory do not.
- Before you go back to an older version, let the workers finish what is queued.

### Packages

- The wheel for Intel Macs is optional: every release tries to build it, and no longer
  waits for it. When it is missing, `pip` compiles Rustvello on those machines, which
  needs Rust.

## 0.16.3 - 2026-12-24

The rest of the retry fix of 0.16.2, and an early error for a RabbitMQ setup that cannot
work. No migration; the fix holds once every worker runs this version.

### Fixes

- **A retry keeps its `retry_delay` on SQLite and PostgreSQL in every case.** 0.16.2 left
  a rare gap that its notes did not mention: a worker that got a child from the queue and
  was slow to start it could start the child's retry at once, if another worker ran the
  child in between. A retry now only starts from its own queue entry. On Redis the gap is
  smaller than before, but not closed.
- **RabbitMQ next to SQLite, PostgreSQL or Redis fails when the app is created.** It never
  worked: before, the first submit failed, with a message that was hard to understand.
  RabbitMQ carries only the queue and works with MongoDB or memory.

### Documentation

- **The benchmark page has new numbers.** Rustvello 0.16.0 on SQLite, PostgreSQL, Redis,
  MongoDB and RabbitMQ, next to Celery and DBOS, measured five times each on a quiet
  Linux machine. See [Benchmark](benchmarks.md).
- Limits of several runs at once: `running_concurrency` sets how many; the table said
  "at most one".
- Delayed retries on Redis, MongoDB and RabbitMQ are stored, not refused; and what
  RabbitMQ and PostgreSQL are used for.
- The online docs build without compiling Rust, and two broken links are repaired.

## 0.16.2 - 2026-12-24

Two fixes for tasks and workflows that wait for a child with `.result()`, and the missing
error exports. No migration; the fixes hold once every worker runs this version.

### Fixes

- **Waiting for a running child no longer stops the other workers.** While a task waited
  for a child that was already running, idle workers tried to take that child over and
  over, kept a CPU busy and did not start other queued tasks until it ended.
- **A child's `retry_delay` is kept while its parent waits.** Another worker could start
  the retry at once, so a child that calls a service that is down used up its retries
  within moments. On Redis and MongoDB a small gap is left: the check and the claim are
  two steps, so a retry stored exactly between them can still start early. On RabbitMQ
  the child's first queue message cannot be removed and can still start the retry early.
  SQLite and PostgreSQL have a rare gap too, fixed in 0.16.3.
- **All errors can be imported from `rustvello`**, for example `InvocationNotFoundError`
  and `RustvelloError`. Most were only in `rustvello.rustvello`.

The first two affect every backend but not `app.wait_results()`, which never had the
problem. MongoDB gets one more index, on the queue's `invocation_id`; it is created at
the first connection.

## 0.16.1 - 2026-12-24

One fix, for Python tasks that move work to another thread. No migration.

### Fixes

- **The running invocation is known in the other threads of a task body**: in
  `asyncio.to_thread`, and in the plain `def` tools of a
  [Pydantic AI agent](pydantic_ai.md), which run in a thread. Before,
  `app.current_invocation()` was `None` there, `workflow_root()` raised, and a child
  task started there was saved without its parent and its workflow, with no warning.
  See [the execution model](async_tasks.md#execution-model) for threads you start
  yourself.

## 0.16.0 - 2026-12-23

Workflows that sleep and wait for signals, and durable Pydantic AI agents. No
migration, no change to stored data. Upgrade in any order, and start the first
workflow that sleeps or waits after the last older worker is gone: an older worker
that picks one up fails it.

### Changes

- **[Sleep without a worker](workflows.md#sleep-without-a-worker).** `root.sleep(name,
duration)` and `root.sleep_until(name, time)`, with `_async` variants, in Python
  and Rust. The workflow leaves its worker, survives restarts, wakes up on time and
  uses up no retry.
- **[Signals](workflows.md#wait-for-a-signal).** A workflow waits for a named message
  with `root.wait_signal(name, timeout=...)`, also without a worker. Any process sends
  it with `app.send_signal(workflow, name, value)`, or `rustvello signal` from a shell. A
  signal sent before the wait is kept; of several with one name, the first counts.
- **[Pydantic AI agents](pydantic_ai.md).** `rustvello[pydantic-ai]`: each model
  request and tool call is a saved step, so a crash does not repeat, or pay for, the
  finished ones. A tool can wait for a person's approval with a signal.
- The dashboard, the investigation API and `rustvello status` show what a workflow
  sleeps or waits for, and until when. Its stored status is `RETRY`.
- New OpenTelemetry event `task.suspended`. The [guarantee matrix](guarantees.md) has a
  column for sleeps and signals: guaranteed on SQLite and PostgreSQL, with a process
  kill at every boundary.
- The [benchmark](benchmarks.md) can now measure DBOS too, and runs with one command.
  The published numbers are still those of 0.7.0.
- Rust API: `StepCounter`, `PublicationChange`, `RuntimePublication` and `Broker` have
  additions for waits, and `BackendGuarantees` has a new field, `sleeps_and_signals`;
  code that matches or builds them must handle it.

### Fixes

- MongoDB and memory backends: a worker that picked up an old queue entry of a task
  that was already running could free that task's place in its concurrency limit, so
  one task too many could run.
- `max_retries` is now counted from the stored retry counter, not from the status
  history, so waits never use up a retry.

## 0.15.0 - 2026-12-23

Saved steps for workflows. No migration, no change to stored data. Upgrade in
any order; a workflow that uses steps needs 0.15.0 on every worker that can run
it.

### Changes

- **[Saved steps](workflows.md#saved-steps).** Python: `root.step(name, fn, ...)`,
  `root.step_async`, `root.submit_step(name, task, ...)` and
  `current_step().key`. Rust: `WorkflowRoot::step`, `step_with_input`, their
  `_async` variants and `RustvelloApp::submit_step`. A finished step is not run
  again when its workflow is retried or its worker dies. A workflow whose code
  no longer matches its saved steps fails with `WorkflowStepMismatch`, without a
  retry.
- The [guarantee matrix](guarantees.md) has a column for saved steps: guaranteed
  on SQLite and PostgreSQL, with a process kill at every boundary; best effort on
  Redis and MongoDB.
- Rust API: `InvocationContext` has a new public field, `steps`; code that builds
  one adds `steps: Default::default()`. `BackendGuarantees` has a new field,
  `saved_steps`, and `properties()` returns seven entries. Additive:
  `StateBackend::set_workflow_data_if`, with a default that a backend should
  override when it can check and write in one transaction, and three error variants.
- Python: `rustvello.WorkflowRoot` is now a Python class around the compiled one.
  Get it from `workflow_root()`, as before.
- Docs: the install commands name the current version.

## 0.14.0 - 2026-12-23

Faster submits on PostgreSQL, and a bulk submit. No migration, no change to
stored data. Upgrade in any order.

### What to know before upgrading

- **PostgreSQL: `max_queue_rows` is now approximate.** Each process counts the
  queue at most once a second and adds its own submits in between, instead of
  locking one shared row and counting the table on every submit. The queue can
  pass the limit by about what other submitters add in one second. A process
  that submits one task at a time still stops exactly at the limit, and a process
  counts again before it refuses, so an old count never refuses a task.
- **PostgreSQL: a full queue refuses new submits only.** Retries, recoveries and
  tasks woken after a concurrency limit are work already accepted: they are now
  queued above the limit. Before, a full queue made them fail.

### Changes

- PostgreSQL: a submit waits for the server twice instead of 33 times. All its
  statements travel in two groups inside one transaction, and statements stay
  prepared on their connection, which also makes workers wait less. A test counts
  the waits on the wire and fails if they grow.
- PostgreSQL: session options are set once per connection. With
  `Database::from_pool`, where several apps may share the pool, they are set at
  every checkout.
- New bulk submit ([Submitting many tasks at
  once](idempotency.md#submitting-many-tasks-at-once)): `task.submit_many([...])` in
  Python, `app.submit_many` and `app.submit_many_calls` in Rust. SQLite and
  PostgreSQL save each block of up to 500 tasks in one transaction; other
  backends submit one by one.
- SQLite: processes that open the same new file at the same moment no longer fail
  with `PRAGMA journal_mode failed: database is locked`.
- Rust API (additive): `RustvelloError::PartialSubmission`;
  `RuntimePublication::submit_block` and `submits_blocks_atomically`, both with
  defaults.
- Docs: the banner shows the current release, the minimum Rust version is
  stated as 1.99, and the link to the Pynenc MongoDB package works.

## 0.13.0 - 2026-12-06

Additive release: no breaking change, no migration, no change to stored data.
Upgrade in any order.

### Changes

- Two OpenTelemetry (OTel) events for a workflow run, so an alert can watch the
  run instead of every task: `rustvello.workflow.started` and
  `rustvello.workflow.finished`. They are OTLP (OpenTelemetry Protocol) log
  records with an `eventName`. Each carries `rustvello.workflow.type` and
  `rustvello.workflow.id`; the finish also carries `rustvello.workflow.outcome`
  (`succeeded`, `failed` or `cancelled`). The task logs (`task.started`,
  `task.succeeded`, `task.failed`, with the attribute `rustvello.event`) are
  unchanged. See [Workflow run events](monitoring/index.md#opentelemetry-export).
- One start and one end per run. The start comes with the first attempt of the
  workflow's root task (a retry or a recovered attempt is the same run). The end
  comes from the one write that moves the root invocation to `Success`,
  `Failed` or `Cancelled`; the status machine refuses a second final status, so
  a late attempt or a recovery pass cannot end a run twice. A sub-workflow is a
  run of its own; a task inside a workflow adds no event.
- Rust API (additive): `WorkflowLifecycleEvent`, `WorkflowLifecycleKind` and
  `WorkflowOutcome` in `rustvello_core::observability`;
  `EventEmitter::on_workflow_lifecycle` and `EventEmitter::wants_workflow_events`
  (both with defaults, so existing emitters compile unchanged);
  `LifecycleEvent::Workflow`. A custom `EventEmitter` that wants the events
  implements both methods. Python applications get the events with
  `otlp_endpoint`, with no code change.

## 0.12.0 - 2026-12-03

Breaking release: large arguments and results. The stored layout and call ids
change on every backend. There is no migration code.

### Upgrading from 0.11

1. Stop the producers and let the workers drain the queues, or accept that
   queued and retrying runs are lost.
2. Upgrade every process at once (producers, workers, the monitor, scheduled
   jobs), and upgrade `pynenc_rustvello` to its matching release at the same
   time.
3. Start with empty Rustvello collections, tables or keys (drop them, or use a
   new database, prefix or `app_id`). The old client data store tables and
   collections are no longer used and can be dropped.
4. Rust code: replace the client data store API (list below).

### Changes

- New payload layer ([Large arguments and results](payloads.md)): every
  argument, result, retry carry and workflow value of 64 KiB (kibibytes) or
  more is compressed with zstd (Zstandard) when that saves at least a tenth,
  named by its SHA-256 (Secure Hash Algorithm, 256 bits) digest, stored once in
  chunks of 1 MiB in the backend's own database, and the record keeps a small
  reference. Smaller values stay inline. A value shared by many tasks is
  stored once. Before, every value was stored inline, so a 14 MB argument
  failed on MongoDB's 16 MB document limit.
- A chunked payload store for every backend: MongoDB, MongoDB 3.6,
  PostgreSQL, SQLite, Redis and memory. Chunks are written first and the
  manifest last, so a reader never sees half a value; a stored value is never
  rewritten; a read checks the chunk count and length. Tables and collections:
  [Storage layout and permissions](storage-and-permissions.md).
- Stored values are cleaned up: purging an invocation releases what it held,
  and the sweep (in the workers' maintenance slot) deletes values nobody holds
  and nobody used for `sweep_grace_secs` (one hour by default).
- `RustvelloError::PayloadTooLarge` (Python `PayloadTooLargeError`): a value
  over `max_payload_size` (1 GiB by default) is refused at submit, before
  anything is written. A result over the limit fails its invocation.
- Task errors are bounded: the message and the traceback are each cut to
  64 KiB, the cut marked.
- Trigger filters on argument or result values never match a stored (large)
  value.
- Join steps (group, chain and chord callbacks): their extra arguments go
  through the payload layer too, so `max_payload_size` is their only size
  limit.
- Redis: `RedisOptions::max_payload_bytes` (the largest single record) now
  defaults to 1 MiB, as on PostgreSQL; inline values are under 64 KiB.
- Call ids hash the digests of the argument values, so a call id is the same
  whether a value is inline or stored. Ids differ from 0.11.
- The guarantee matrix has a "largest payload" column: 1 GiB by default on
  every backend.
- Breaking, Rust API:
  - The client data store is removed: `ClientDataStore`,
    `ClientDataStoreManager`, `ClientDataStoreConfig` and references with a
    prefix. Use `PayloadStore`, `PayloadManager` and `PayloadConfig`.
  - Builder: `.client_data_store(..)` and `.client_data_store_config(..)` are
    replaced by `.payload_store(Arc<dyn PayloadStore>)` and
    `.payload_config(PayloadConfig)`. `RustvelloApp::client_data_store()` is
    replaced by `RustvelloApp::payloads()`.
  - State backend methods take and return `Payload`: `store_result`,
    `get_result`, `set_retry_carry`, `get_retry_carry`, `set_workflow_data`,
    `get_workflow_data`.
  - `SerializedArguments` holds `Payload` values.
  - `InvocationHandle::new` takes a payload manager.
- Breaking, Python API: the keyed client data classes
  (`RustSqliteClientDataStore` and the others) keep their names and
  `store`, `retrieve` and `purge`, now backed by the payload store, so
  pynenc's client data store keeps working. `store_if_large` and `resolve` are
  removed.

## 0.11.0 - 2026-12-02

### Upgrading from 0.10

- `rustvello.SoftTimeLimitExceeded` is removed: catch
  `rustvello.TaskTimeoutError`. Rustvello names its own exceptions; the
  Celery page maps the Celery names.

### Changes

- Fix: a join waiting on another join's final step waited forever when that
  join failed (for example a group whose member is a chain that fails
  partway). The failed join now marks its callback, and every later step of
  its chain, as `FAILED` with a `JoinMemberFailed` error. The joins waiting
  on them then fail (`on_member_failure="fail"`) or pass the error to
  their callback (`"call"`), so nested canvases always end.
- CI: a release now creates the `v<version>` tag and a GitHub release whose
  text is that version's changelog section (before, versions reached PyPI
  only; the last tag was `v0.1.6`). `scripts/changelog_section.py` cuts the
  section.

## 0.10.0 - 2026-12-02

Breaking release: the stored layout changed on every backend and several task
options were renamed or removed. There is no migration code.

### Upgrading from 0.9

1. Stop the workers.
2. Let the queues drain first, or accept that queued and retrying runs are
   lost.
3. Upgrade every process at once: producers, workers, the monitor and
   scheduled jobs. A 0.9 process and a 0.10 process cannot share a backend.
4. Start with empty Rustvello collections, tables or keys (drop them, or use a
   new database, prefix or `app_id`). The stored layout changed on every
   backend.
5. Rename or remove these options:
   - `reroute_on_cc=True` becomes `on_concurrency_limit="wait"`;
     `reroute_on_cc=False` (the old default) is `on_concurrency_limit="skip"`,
     still the default.
   - `retry_for` now matches exception classes and their parents, not a
     substring of the class name. Check that each listed class is the one
     your code raises (or one of its parents).
   - `auto_final_invocation_purge_hours` now defaults to `168` (7 days). Set
     it to `0` to keep finished invocations forever, as before.
   - Redis, MongoDB, MongoDB 3.6 and RabbitMQ no longer retry at once when a
     delay is asked for: they wait. A runner refuses to start on a broker
     without delayed delivery (a custom broker must implement it).
6. RabbitMQ queues are now durable and their messages persistent. Delete the
   0.9 queues before starting: RabbitMQ refuses to redeclare a non-durable
   queue as durable.
7. Redis 5 or later (delayed delivery reads the server clock inside a
   script).
8. Task code that runs in worker processes (`--processes`) must not use
   `SIGALRM` itself: the worker uses it to raise the timeout inside the body.

### Changes

- Delayed delivery on every built-in backend: MongoDB, MongoDB 3.6, Redis and
  RabbitMQ join SQLite and PostgreSQL, so a retry delay is kept everywhere.
  RabbitMQ uses wait queues with fixed lifetimes: a delay rounds up to the
  next step of a √2 scale (never early, at most about 41 % late, from 1 s to
  about 12 days). The immediate-retry fallback is gone, and the runner
  refuses to start on a broker without delayed delivery.
- Concurrency limits: `reroute_on_cc` is replaced by
  `on_concurrency_limit="skip" | "wait"` (default `"skip"`, as before).
  `"wait"` parks a refused run; the run that frees the place wakes the next
  one. No repeated requeues, one history entry per wait, arrival order kept.
  A maintenance sweep repairs a lost wake.
- Triggers: `skip_if_running=True` on `on_cron(...)` and `on_interval(...)`
  skips a firing while the previous run of the task is still pending or
  running.
- Timeouts: `timeout` now raises `TaskTimeoutError` inside the body first
  (alias `SoftTimeLimitExceeded`, for code ported from Celery), then, after
  `timeout_grace` (default 10 s), abandons or kills the attempt as before.
  Reliable with worker processes; in threads it cannot interrupt a blocking
  C call.
- `raise rustvello.Retry(delay=..., max_retries=..., carry=..., exc=...)` from
  a task body: a delay and a retry budget for this call, and a value carried
  to the next attempt (`app.current_invocation().carry`). The arguments never
  change.
- `retry_for` matches exact exception classes and their parents (was a
  substring match on the class name).
- Per-task `max_recoveries`: how often an invocation is re-run after its
  worker died. `0` never re-runs it (Celery's `acks_late=False`).
- Native `app.group(...).then(...)`, `app.chord(...)` and `app.chain(...)`:
  a stored join, the last member to finish submits the callback, and no
  worker slot is held while waiting. `on_member_failure="fail" | "call"`;
  members see `app.current_invocation().group_id`.
- A retry is subject to the concurrency limit like any other run: a refused
  retry is parked or dropped according to `on_concurrency_limit`.
- The retry decision and concurrency admission use the resolved task
  configuration, so TOML and environment overrides of `max_retries`,
  `retry_for_errors` and the limit now apply to them.
- A body that catches the timeout and returns within `timeout_grace` now
  succeeds with its result.
- Monitoring: the investigation JSON shows `retry_carry` and
  `member_of_joins`.
- Rust API: `rustvello::Retry` (builder with `delay`, `max_retries`, `carry`,
  `failure`) and `InvocationContext::retry_carry()`; `AttemptSignal`
  `deadline()`, `is_past_deadline()`, `deadline_reached()`; `app.group`,
  `app.chain` and `JoinHandle`; `TriggerBuilder::skip_if_running`;
  `TaskConfig` fields `on_concurrency_limit`, `timeout_grace_ms`,
  `max_recoveries`. Breaking: `RustvelloError::TaskExecution` has
  `error_types`; `RustvelloError::Retry` carries a `Retry` request;
  `StateBackend` requires `StateBackendJoin`; `OrchestratorConcurrency` has
  the parked-run methods; `PublicationChange::ConcurrencyReroute` is replaced
  by `Park`.
- The purge removes every stored record of a finished invocation on every
  backend (status, history, result, error, indexes, submission record, retry
  carry, parked entry, its call when unshared, unused runner contexts), in
  bounded batches whose cost does not grow with the stored history. Large
  values in the client data store are kept: they are shared by content.
- Finished invocations are purged after 7 days by default
  (`auto_final_invocation_purge_hours=0` keeps them). Workers now run the
  purge in their maintenance slot (before, the purge was scheduled but never
  ran). `App.health()`, `/health`, `/api/health`, `/api/config` and
  `python -m rustvello.doctor` show the retention (`retention.purge_hours`,
  and `retention.purge` is `"off"` when it is `0`).
- Redis: changing the status of a run whose status name has two words
  (`CONCURRENCY_CONTROLLED`, `RUNNING_RECOVERY`, ...) no longer retries
  forever: the status check compared `ConcurrencyControlled` with
  `CONCURRENCY_CONTROLLED`.

## 0.9.1 - 2026-10-26

- Fix: a fresh worker's running invocation could be "recovered" within
  seconds, and its concurrency slot then leaked for good, blocking the task
  (reported after a pod start: the main queue was blocked for about an hour).
  Four changes, on every backend:
  - each worker sends its first heartbeat when it is registered (and after a
    reconnect), not at the next management cycle;
  - a runner with no heartbeat yet gets a grace period: its RUNNING
    invocation counts as stale only once the RUNNING status itself is older
    than `runner_dead_after_seconds`;
  - when a completion is rejected because recovery took the invocation over,
    the attempt ends cleanly (no worker restart), the outcome is discarded
    with a warning, and the concurrency slot is released unless the rerouted
    copy already runs elsewhere;
  - a concurrency slot check no longer counts the invocation's own leftover
    entry, so its rerouted copy can run.
- Wheels use Python's stable ABI (`abi3`): one wheel per platform for every
  CPython from 3.12 up, including 3.14, instead of one per Python version. A
  release shrinks from 21 wheels (about 370 MB) to 5.
- Minimum Python is 3.12 (3.9 and 3.10 are end of life).
- Fix: a Redis TLS connection (`rediss://`) panicked with "Could not
  automatically determine the process-level CryptoProvider" in builds that
  link two rustls crypto backends, such as the Python wheel. rustvello now
  installs aws-lc-rs as the default before the redis crate builds its TLS
  configuration (kept if the application set one).
- PyO3 0.29, and the storage drivers rusqlite 0.40, redis 1.7, lapin 4,
  mongodb 3.9 (MongoDB 3.6 stays on its 2.8 driver), plus toml 1, askama
  0.16, syn 3, reqwest 0.13, tower-http 0.7 and other crates, each at a
  version at least 15 days old. No behaviour or API change: the backend
  suites ran against real Redis, PostgreSQL, MongoDB, MongoDB 3.6 and
  RabbitMQ.
- Rust toolchain and `rust-version` 1.99; the resolver keeps dependencies
  compatible with it.
- Dependencies upgraded, each to a version at least 15 days old: `rand` 0.10,
  `croner` 4, `lru` 0.18, OpenTelemetry 0.33, and the Python development
  tools (pytest 9, mypy 2, ruff 0.17, maturin 1.15).
- CI: fewer workflow runs per pull request (PR metadata in one workflow,
  label sync and release notes only on `main`), Rust tests once per system,
  macOS tested on the oldest and newest Python in pull requests, superseded
  runs cancelled. A pull request build is uploaded to TestPyPI only after
  its tests pass. Dependabot opens one monthly pull request for all
  ecosystems.

## 0.9.0 - 2026-10-25

Operations feedback from a Celery migration on Kubernetes (MongoDB 3.6, RabbitMQ).

- Fix: the monitoring dashboard served from the wheel had no CSS, JavaScript or
  logo (every `/static/*` answered 404) because the assets were looked up on
  disk in a source checkout. They are now compiled into the binary
  (`include_dir`), so `App.start_monitor` and the CLI are self-contained. The
  source-tree and CI fallback paths are gone; `RUSTVELLO_MONITORING_STATIC_DIR`
  still serves a directory from disk for front-end work, and a value that is
  not a directory is logged and ignored.
- Runners fail loudly at start-up: the runner context write and read, the
  first heartbeat, the active-runner read and the queue depth read are checked
  before any work, and the first refused action stops the process with a
  non-zero exit and a message naming the backend, the action and the backend's
  own error (for MongoDB, `not authorized on <db>`). Heartbeat failures are
  logged at `ERROR`, rate-limited to one line per minute with a count, with an
  `INFO` line on recovery; before, they were `WARN` lines that were easy to miss.
- `GET /health` (and `/api/health`) reports every component: 200 when every
  backend answered, 503 otherwise, with a JSON body (`status`, `components`
  with implementation and error, `runners.active`, `queues`, `problems`). The
  monitor probes the backends before serving and refuses to start when one
  refuses its credentials (`check_backends=False`, `--no-check` skip it).
- JSON API for scripts and agents: `/api/runners`, `/api/invocations?status=`,
  `/api/queues`, `/api/config`; `/api/capabilities` lists them (new fields only, so `schema_version` stays 1).
- `python -m rustvello.doctor module:app [--json]` prints the health report and
  exits 1 on a refused read or 2 when no runner is alive, for Kubernetes probes.
  `App.health()` returns the same dictionary.
- `python -m rustvello.monitor module:app [--read-only]` serves the dashboard
  until SIGTERM or Ctrl-C; `App.start_monitor(block=True)` does the same in a
  script. Before, a monitor process that was PID 1 in a container ignored
  SIGTERM because nothing handled it.
- Read-only monitor: `App.start_monitor(read_only=True)`, `--read-only` or
  `RUSTVELLO_MONITORING_READ_ONLY=1` refuses purge, rerun and cancel (403) and
  hides the purge buttons.
- `App.send_task("module.task", kwargs, queue=..., priority=...)` submits a
  task by name from a process that never imports its code (Celery's
  `send_task`); a proxy carries the routing. `App.get_task` errors now say to
  import the module or use `send_task`.
- Fix: recovery could leave invocations in `RUNNING_RECOVERY` forever. The
  non-atomic path (MongoDB, MongoDB 3.6, Redis, in-memory) wrote the recovery
  status before resolving the task's route, so a task unknown to the
  recovering process stopped there, and the error aborted the rest of the
  pass. Now the route is resolved first (an unknown task is left untouched
  for a runner that knows it), one invocation's error is logged and the pass
  continues, and invocations left in `RUNNING_RECOVERY` / `PENDING_RECOVERY`
  are recovered again once stale, on every backend.
- Recovery limit: an invocation recovered `max_invocation_recoveries` times
  (default 3, `0` for no limit) fails with a stored `RecoveryLimitExceeded`
  error instead of being re-queued forever. Both recovery statuses may now
  move to `FAILED`.
- `App.run()` and `App.start_monitor()` start the Rust logger from the
  configuration (`logging_level`, `log_format`, `compact_log_context`, so
  `RUSTVELLO__LOGGING_LEVEL` applies); before, runner warnings and errors
  were dropped unless the application called `init_logging()`. An earlier
  `init_logging()` call keeps its settings.
- Fix: `init_logging(stream="stderr")`, the default, wrote to stdout: the
  stderr branch never set its writer. Logs now go to stderr, so a program's
  own stdout stays clean.
- Fix: a worker that dequeued a task it did not know returned an error after
  setting the invocation to `Running`, which left it `Running` until stale
  recovery. It now fails the invocation with a stored `TaskNotRegistered`
  error that says to import the module in the worker image.
- Worker processes (`App.run(num_processes=...)`) announce the tasks they
  registered; a worker whose `import_path` loads fewer tasks than the runner
  knows is refused at start-up with the module and the missing tasks named,
  instead of failing every invocation in the child. `App.run` and the Celery
  guide say that the `import_path` module must import every task module
  (Celery's `include`).
- Backends report their implementation (`SQLite`, `PostgreSQL`, `Redis`,
  `MongoDB`, `MongoDB 3.6`, `RabbitMQ`) on the dashboard, in `/health` and in
  `/api/config`, instead of "Unknown".
- MongoDB: `App(mongo_db_verbatim=True)` (and `RustMongoPool(...,
verbatim=True)`) uses `mongo_db` as the database name with no `_<app_id>`
  suffix; the pools expose `database_name`. The `App` docstring says that
  `mongo_db` is a prefix and applies to `mongo3` too.
- Docs: a storage layout and permissions page (names and minimal rights per
  backend, what `purge()` needs), more Celery rows (`send_task`,
  `soft_time_limit`, `worker_prefetch_multiplier`, liveness probes, Flower,
  `acks_late` and the "no invocation lost, no accidental repetition" contract),
  the invocation id in log lines, and `llms.txt` entries for all of the above.
- Typed: `App.start_monitor` returns `MonitorServer` (exported from
  `rustvello`), which gains `url` and `read_only`.
- Rust: `MonitorConfig` gains `read_only` and `check_backends`;
  `serve_with_options`, `check_backends` and `health::health_report` are
  public; `Broker::backend_name` is a new defaulted trait method.

## 0.8.0 - 2026-09-25

- Fix: Python `app.trigger(...).register()` stored nothing, so cron and
  interval triggers never fired. It now registers the cron condition and the
  trigger in the app's trigger store (idempotent), rejects an invalid cron
  expression or a foreign task with `ValueError`, and accepts a task argument
  named `kind`. `on_cron` takes `min_interval_seconds` (default 50 for 5-field
  expressions, as in Rust, 0 for 6-field ones).
- Fix: cron conditions fired only when an evaluation (every few seconds) landed
  on the slot's exact second, so a minute cron such as `*/5 * * * *` rarely
  fired. Evaluation now fires the latest due slot once, up to two minutes late
  (`cron_slot_due`); older missed slots are skipped, not replayed.
- Fix: `idle_sleep_ms` (`with_idle_sleep`, `App.run(idle_sleep_ms=...)`,
  `python -m rustvello.worker --idle-sleep-ms`) had no effect: an idle worker
  always waited the broker's fixed 100 ms before polling again. It now caps
  that wait, so the Python default (50 ms) and smaller values reduce the
  dispatch delay of an idle worker, at the cost of more idle polling. Found by
  the Celery benchmark.
- The investigation report (`/invocations/{id}/investigation`) adds the
  current `status` and the stored `error` of a failed invocation.
- Python `App.start_monitor` binds before returning: `port=0` picks a free port
  that `address` reports, requests made right after the call are served, and a
  bind error raises `OSError`.
- The in-memory trigger store indexes a trigger registered twice only once, and
  `RuntimeError("Task failed: …")` no longer repeats the error type when the
  stored message already starts with it.
- Agent skill `skills/rustvello/` (`SKILL.md` format, no MCP needed): set up an
  app on SQLite, sync and async tasks with retries, backoff, timeouts and
  cancellation, workers, submit and wait, cron triggers, choosing a backend
  from the guarantee matrix, and investigating a failure through
  `/api/capabilities` and the investigation report, with helper scripts
  (`guarantees.py`, `investigate.py`). CI copies the skill alone and runs its
  examples against the built wheel (`make skill-examples`), and checks its
  version pin and the API used by its snippets. New pages: `llms.txt` (served
  at the docs root) and "Using Rustvello from an agent" (`docs/agents.md`).
- Cross-model eval harness in `evals/`: install, implement and recover tasks
  plus discovery prompts that do not name Rustvello, scored for task success,
  wrong or nonexistent API use, interventions and recommendation rate. Calls
  Anthropic, OpenAI(-compatible) or Gemini models when their key is in the
  environment and skips them otherwise; mock models validate the harness in CI
  (`make evals-check`).
- Idempotency keys: `InvocationId::from_key(task_id, key)` (Rust) and
  `InvocationId.from_key(task_key, key)` (Python) derive the same UUID v5 for a
  task and a caller key. `RustvelloApp::submit_call_with_key` and
  `TaskHandle.submit_with_key` submit through the idempotent durable submission,
  so repeating a request with the same key returns the same invocation
  (SQLite and PostgreSQL; other backends fail closed). The agent skill,
  `llms.txt` and "Using Rustvello from an agent" cover keyed submission, with a
  runnable skill example (`examples/idempotent_submit.py`).
- New guide: [Idempotency and the at-least-once contract](idempotency.md), with
  a new kill test (`idempotency_kill.rs`, in `make test-fault`) showing that a
  worker killed after its side effects has its body run again under the same
  invocation id, and that an effect keyed by that id is applied once. A new test
  shows that a timed-out synchronous body overlaps its retry.
- New pages: [When to use Rustvello](when-to-use.md),
  [Migrating from Celery](migrating-from-celery.md) with a runnable before/after
  example checked in CI (`make migration-example`), and a reproducible
  [benchmark against Celery](benchmarks.md) under equal durability settings
  (`benchmarks/`, `make bench-up bench bench-down`).

## 0.7.0 - 2026-09-25

- Native async tasks. `#[rustvello::task]` and `#[rustvello::workflow]` accept
  `async fn`: the runner awaits the body on its Tokio runtime without a blocking
  thread, bounded by `num_workers`. The invocation, runner and W3C trace contexts
  and the worker's tracing span follow the body across `.await` points.
  `Task`/`DynTask` gain `is_async` and `run_async`/`execute_async` with defaults,
  so existing implementations are unchanged; `block_on_task_future` serves the
  synchronous entry points. A panicking or aborted body fails the attempt
  (`TaskCancelled`) instead of hanging, and a dropped worker aborts its body so
  stale recovery can re-run the invocation. `blocking = true` on an `async fn` is
  a compile error.
- Python `@app.task` accepts `async def`. Each worker thread (or worker process)
  owns one reusable event loop, so the invocation context and OpenTelemetry context
  work unchanged. Tasks a coroutine leaves running are cancelled when it returns.
  `Invocation.result_async()` awaits a child without blocking the loop, and dev
  mode awaits async bodies inline. See [Async tasks](async_tasks.md).
- Retry backoff: `retry_delay_ms`, `retry_max_delay_ms`, `retry_backoff` and
  `retry_jitter` (equal by default; full or none) on `TaskConfig`, on the task
  macros and on Python `@app.task`/`@app.workflow` (seconds). Delayed retries are
  stored durably in the backend on SQLite and PostgreSQL. The in-memory backend
  keeps them only for the life of the process. Redis, MongoDB and RabbitMQ
  declare no support and retry immediately. A worker killed during the backoff
  loses nothing, and the retry fires once when due (kill test).
- Execution deadlines: `timeout_ms` / `timeout` fail an attempt with
  `TaskTimeoutError`. `retry_on_timeout` decides whether the attempt is
  retried. Rust async bodies are aborted, Python `async def` bodies are
  cancelled on their worker event loop (`CancelledError` at the next `await`)
  and process-pool workers are killed. Sync threads are abandoned and their
  late result is discarded.
- Cancellation: new terminal status `CANCELLED`, `RustvelloApp::cancel`,
  Python `Invocation.cancel()`/`App.cancel()` and `rustvello cancel`. Running
  attempts are abandoned within `cancellation_check_interval_seconds`, with
  the same per-body rules as deadlines.
- `AttemptSignal` / `current_attempt_signal()`: a sync task body can check
  whether the runner abandoned its attempt (deadline or cancel) and stop
  cooperatively, or register an `on_abandon` hook.
- The guarantee matrix (`/api/capabilities`, `docs/guarantees.md`) gains a
  _delayed retry_ column: guaranteed on SQLite and PostgreSQL (kill-tested),
  process-local (best effort) in memory, not supported on Redis, MongoDB and
  RabbitMQ. The release gate runs the delayed-retry kill tests
  (`make test-fault`, `make test-fault-postgres`).
- Defaults keep the previous behaviour, and task configs serialized before this
  release deserialize unchanged. See the "Retries, timeouts and cancellation"
  guide for the per-backend guarantees and the side-effect semantics.

## 0.6.0 - 2026-09-25

- Trigger firings can no longer be lost. A firing is claimed into a trigger
  outbox (claim, run record with its planned invocation, and consumed
  conditions, committed together on SQLite, PostgreSQL and memory), then
  published under an invocation id derived from the run id. The atomic
  service re-publishes claimed runs that a crashed process left unpublished,
  and re-publication is idempotent, so every firing yields exactly one logical
  invocation. Proven by process-kill suites at every boundary on SQLite and
  PostgreSQL and by fault tests on the fallback path.
- Trigger-run record errors now propagate instead of being logged and ignored.
  A run whose target task is not registered on the evaluating runner stays
  pending instead of failing the iteration.
- `TriggerStore` gains `claim_trigger_runs_with_records`,
  `get_pending_trigger_runs` and `atomic_trigger_claims` (with defaults);
  `TriggerRunRecord` gains `planned_invocation_id`; `TriggerExecution` gains
  `invocation_id`. Callers of `evaluate_trigger_runs` that publish invocations
  themselves must call `complete_trigger_run`, or the trigger loop publishes
  the run as well.
- Guarantee matrix per backend (atomic publication, trigger atomicity,
  stale-owner recovery, ordering, durability), served by `/api/capabilities`
  under `guarantees` and generated into the docs; a guaranteed cell must name
  its proving tests.
- One release gate, `release-gate.yml`, defines the guarantee-matrix check,
  the fault suites and the backend suites; `release-rust.yml`,
  `release-python.yml` and `backend-and-stress.yml` (weekly and on backend
  pull requests) all call it, so every suite runs once per trigger.
  `make test-fault` now includes the trigger kill and trigger fallback suites;
  `make test-fault-postgres` runs the PostgreSQL gate against an isolated
  database.
- PostgreSQL skips its schema DDL when the schema is already current
  (`rustvello_schema_version`), so a runner starting next to busy runners no
  longer takes table locks that could deadlock them. The compliance suite can
  reuse an existing server through `RUSTVELLO_POSTGRES_DSN`.

## 0.5.3 - 2026-09-25

- The README quick starts run as written: the Python one starts a worker (and
  shows `dev_mode_force_sync` for inline runs), the Rust one starts a runner and
  waits with `wait_timeout()` instead of `result()`. They live in
  `py-rustvello/examples/` and `crates/rustvello/examples/readme_quickstart.rs`;
  CI checks the README copies and runs them against the built wheel and crate.
- `make test` and PR CI run the SQLite fault-injection suites
  (`make test-fault`). The external-backend suite, now including the PostgreSQL
  network and process-kill gates, also runs on pull requests that touch a
  backend and gates every PyPI and crates.io release.
- One documentation host, Read the Docs, in the README, `pyproject.toml`,
  `Cargo.toml` and `rustvello info`; package descriptions, keywords and
  classifiers describe the task queue and workflow runtime. Broken external
  links fixed, and a link checker (`make links`, lychee) runs in CI.
- `docs/workflows.md` documents the standalone Python workflow API
  (`@app.workflow`, `workflow_root()`).

## 0.5.2 - 2026-09-17

- `RUSTVELLO__DEV_MODE_FORCE_SYNC` reaches an `App` built with an explicit
  `AppConfig`. `dev_mode_force_sync` defaults to unset and follows the resolved
  configuration, so a test suite can run every task inline through the environment
  alone. Previously such an app raised `ValueError` whenever the variable was set.
- The published wheel is built with the `dist-release` profile, cutting the
  extension from 56 MB to 35 MB.

## 0.5.1 - 2026-09-15

- Process-pool executor for Python task code (`SubprocessExecutor`,
  `ExecutorKind::Python`): `App.run(num_processes=N, queues=[...])` and the
  `python -m rustvello.worker module:app` launcher run one interpreter per worker
  under the Rust control plane.
- Standalone `App`: `backend="mongo3"`, `broker="rabbitmq"`, Mongo connection
  parts, `retry_for`, `AppConfig.from_env()/from_file()` with settable fields,
  runtime `dev_mode_force_sync`, `purge()`, `queue_depth()`, `get_task()`,
  `current_invocation()`, `wait_results()`, `start_monitor()`, `config`.
- Bindings: `start_monitor`/`MonitorServer`, `set_current_invocation_context`,
  `clear_current_invocation_context`, `get_current_task_key`,
  `TaskConfig.retry_for_errors`, `Rustvello.set_dev_mode_force_sync`, and the
  queue-aware broker methods (`route_invocation_to_queue`, ...).
- Failed invocations report `ErrorType: message` from the stored error.
- Added SQLite atomic publication and idempotent Rust/Python submission,
  explicit FULL/NORMAL synchronization, owner-fenced execution identity, and
  native Python recovery configuration.
- Preserved Python named-queue/priority routing through retries, rejected removed
  ID reuse, and fenced stale-worker concurrency cleanup. Extended crash coverage
  to permanent errors, terminal cleanup and original-carrier submission replay.
- Persisted execution identities and known retry links across Rust/Python worker
  processes; children inherit their parent's actual execution span.
- Bounded OTLP request bytes and exporter teardown, and added adverse per-signal
  delivery accounting tests.
- Added SQLite delivery reservations/atomic claim acknowledgement, stale-owner
  payload protection, strict app IDs and bounded runner shutdown.
- Added bounded native lifecycle capture and `rustvello-otel` OTLP telemetry module.
- Removed the former Prometheus crate, feature, dependencies, and release surface.

## 0.5.0 - 2026-09-04

- Made task language a closed Rust enum and a structural part of `TaskId`, with
  canonical `language::module.name` display and physical language queue isolation.
- Added typed foreign-task declarations for Rust and Python applications, plus
  cross-language calls, waits, triggers, and wrong-worker isolation tests.
- Added standalone Python workflow roots with `@app.workflow` and
  `workflow_root()` deterministic random, time, and UUID helpers, while keeping
  Pynenc as the full Python framework integration.
- Separated the concrete cross-backend `Orchestrator` from the atomic
  `InvocationControlBackend` persistence port, extracted `TaskCatalog`, split
  orchestration modules by use case, and removed the transitional coordinator
  and core-trait compatibility names.
- Unified runner lifecycle in `RunnerControlPlane`, introduced bounded Tokio
  and Rayon executors, and persisted runner language plus executor metadata for
  monitoring. Removed redundant per-invocation and always-blocking runner
  surfaces before the 0.5 release.
- Reworked task occupancy charts to group running work by actual runner
  language, show active-worker lines per runtime, and provide a hover-linked
  Rust-rendered legend table for per-bucket Rust/Python comparison.
- Tightened monitoring timelines with single-line worker labels, denser lane
  spacing, language-coloured lane backgrounds, and stable Rayon worker-slot
  identities so CPU pools render as bounded worker groups instead of one row per
  invocation.
- Modernized the timeline dashboard with collapsed top filters, wider shared
  runner/task label rails, full task names, per-runner colours with language
  badges, synchronized scrolling and time cursors, batched backend reads, and
  one relation path per invocation for substantially lower browser overhead.
- Refined timeline hierarchy and occupancy charts with parent-derived worker
  tones, ranked task colours, readable time ticks and bar spacing, navigable
  runner labels, strict load-fixture provenance, and visible atomic-service
  execution windows correlated with each owning runner group.
- Added failure-injection coverage for retrying caller-owned invocation IDs
  after broker publication failure.
- Added an ignored cross-language monitoring load fixture and `make
monitoring-load` to generate dashboard data with mixed Rust/Python task
  languages, workflows, triggers, logical queues, Tokio workers, and Rayon CPU
  workers, including multiple runner groups and atomic service evidence.
- Expanded event monitoring with matched/triggered page summaries, event and
  trigger-run timeline actions, and JSON trace endpoints for agentic
  investigation.
- Rust crates and Python packaging are version-aligned at `0.5.0`.

## 0.4.0 - 2026-09-01

- Added named logical queues and finite float priorities to every broker
  implementation under one mandatory shared contract.
- Added task queue/priority configuration, wildcard priority rules, multi-queue
  runner selection, Python bindings, and queue-aware lifecycle rerouting.
- RabbitMQ documents and tests its adapter-only normalization from
  `-100.0..100.0` floats to native `0..255` integer priorities.
- Broker monitoring now reports configured queues non-destructively instead of
  dequeueing and re-enqueueing messages for previews.
- MongoDB and MongoDB 3 now coordinate concurrency slots on standalone
  deployments; Redis status CAS no longer retries indefinitely; RabbitMQ
  confirms publishes and synchronizes selective scan requeues before reporting
  task-specific counts.
- Hardened atomic concurrency testing and fixed the cargo-fuzz CI toolchain.
- Rust crates and Python packaging are version-aligned at `0.4.0`.

## 0.3.1 - 2026-08-31

Rustvello is version-aligned with Pynenc `v0.3.1` for the committed sync scope
from Pynenc `v0.2.0` through `v0.3.1`. The release keeps Rustvello's simplified
Rust-first surface while matching the workflow, monitoring, trigger, backend,
and test contracts that matter for current Pynenc behavior.

### Release highlights

- Rust and Python packaging now share version `0.3.1`; the Python wheel derives
  its version from the Cargo workspace through Maturin.
- Architecture documentation now covers crate dependencies, invocation
  lifecycle, backend traits, Python integration, trigger/atomic coordination,
  monitoring flow, and workflow context with static SVG diagrams.
- Backend behavior is documented as required contracts, with backend constraints
  described separately from Rustvello feature switches.

### CLI and compatibility decisions

- Kept `rustvello status <INVOCATION_ID>` as the stable invocation inspector;
  the status FSM remains a checked-in architecture artifact instead of adopting
  Pynenc's unrelated `status render` command tree.
- Kept Rust task discovery compile-time through `inventory`; no runtime Python
  app scanner or module hydration was added.
- Documented that Pynenc's `direct_task` splitter/aggregator is outside the
  simplified runner surface; native Rust and standalone Python use invocation
  handles, with synchronous development mode available for local tests.
- Added a test that the loaded Python extension version matches the Cargo
  workspace version.

### Backend contracts and reliability

- Running concurrency now uses the dedicated `running_concurrency`
  configuration instead of registration concurrency.
- Full orchestrator implementations record atomic-service timelines and
  auto-purge schedules; these are mandatory shared-suite contracts.
- Full trigger stores persist event evidence and trigger-run evidence, support
  filtered monitoring queries, and purge those records with backend data.
- Broker implementations preserve task routing, language routing, global
  fallback, batch delivery, queue counts, and purge behavior under the same
  shared tests.
- SQLite now implements the same local single-node backend behavior as the
  other full backends; RabbitMQ remains a broker-only implementation.
- Worker and runner paths include additional hardening around terminal status,
  recovery, context propagation, and signal-safe shutdown.

### Trigger and event monitoring

- Added durable event and trigger-run DTOs with condition, event, source
  invocation, and produced-invocation attribution.
- All full trigger stores now support filtered monitoring queries and purge
  their monitoring records; monitoring evidence is a required contract.
- Trigger execution now preserves unmatched events and links claimed runs and
  participating events to the invocation produced by the run.
- Added dashboard event list/detail and trigger-run detail views, including
  bounded links into the invocation timeline.
- Kept Pynmon-specific plugins, trigger mutation views, module hydration, and
  provider discovery outside Rustvello's product boundary.

### Workflow migration

- Added explicit Rust workflow roots with `#[rustvello::workflow]`.
- Ordinary top-level tasks no longer receive an implicit workflow identity.
- Replaced `force_new_workflow` with the internal `is_workflow_task` marker.
- Restricted deterministic random, time, and UUID operations to
  `WorkflowRoot::current()` in a workflow-defining invocation; invalid access
  returns typed workflow errors.
- Workflow tasks called from another workflow now define subworkflows, while
  ordinary child tasks inherit the caller's workflow.
- Monitoring labels workflow-defining invocations in lists, details, and JSON.

Rust users should replace `#[rustvello::task(force_new_workflow = true)]` with
`#[rustvello::workflow]`. Standalone Python uses `@app.workflow`, and Pynenc
adapters may set the same low-level workflow marker when translating Pynenc's
explicit workflow decorator.

### Monitoring dashboard

- Added task occupancy histograms to invocation timelines, workflow-run
  comparisons, and the Log Explorer, with aligned SVG buckets, task-colored
  stacks and legends, status selectors, hover context, and filtered invocation
  drill-down links.

- Timeline views include invocation scope, workflow type, and workflow ID
  filters against persisted invocation data.
- Drag-to-zoom links preserve active filters and use explicit UTC bounds from
  the rendered SVG.
- Event and trigger-run pages link into bounded invocation timeline windows.
- The log explorer resolves structured invocation and runner references,
  including shortened IDs from Rustvello's log context format.
- Status badges and timeline status-history rendering match current invocation
  semantics.
- Timeline SVGs use responsive intrinsic height so details appear directly
  below the graph.
- Monitoring integration tests provide a single-server `KEEP_ALIVE=1` browser
  inspection mode.

### Testing and CI

- Added backend and stress CI lanes for shared contracts and contention-heavy
  scenarios.
- Expanded shared backend test coverage for broker, orchestrator, trigger,
  atomic-service, auto-purge, and monitoring evidence behavior.
- Added SQLite stress tests for task routing and contention scenarios.
- Added Python compatibility checks for the declared `>=3.9,<4.0` support
  range, plus version-alignment tests inspired by mature Rust/Python projects.
- Kept Docker-backed Redis, PostgreSQL, MongoDB, MongoDB 3, and RabbitMQ tests
  available for backend-specific contract validation.

## 0.1.0 - 2026-04-05

Initial public release.

### Crates

- **rustvello-proto** - Data transfer objects and wire types
- **rustvello-core** - Trait definitions for broker, invocation control, state backend, runner
- **rustvello-macros** - Derive macros for task registration
- **rustvello-mem** - In-memory backend (testing / single-process)
- **rustvello-sqlite** - SQLite-backed backend
- **rustvello-postgres** - PostgreSQL-backed backend
- **rustvello-redis** - Redis-backed backend
- **rustvello-mongo** - MongoDB-backed backend (driver v3)
- **rustvello-mongo3** - MongoDB-backed backend (driver v2 legacy)
- **rustvello-rabbitmq** - RabbitMQ broker
- **rustvello-prometheus** - Prometheus metrics exporter
- **rustvello** - Main crate: runners, middleware, scheduling
- **rustvello-monitoring** - Web dashboard
- **rustvello-cli** - Command-line interface
- **rustvello-python** - PyO3 FFI bindings
- **py-rustvello** - Python wheel (maturin / PyPI)

### Highlights

- All PyO3 wrappers (`PyMem*`, `PySqlite*`, `PyPostgres*`, `PyRedis*`,
  `PyMongo*`, `PyMongo3*`) expose identical method signatures.
- Native orchestrator mode is the default.
- Per-backend extras in pynenc: `pynenc[mem]`, `pynenc[sqlite]`,
  `pynenc[postgres]`, `pynenc[redis]`, `pynenc[mongo]`, `pynenc[rabbitmq]`,
  `pynenc[all-backends]`.
- 4× test parametrization across `py-mem`, `py-sqlite`, `rust-mem`, and
  `rust-native` variants.
- Error equivalence tests (41 parametrized hierarchy tests).
- Integration test containers for PostgreSQL, Redis, MongoDB, and RabbitMQ.
- Broker per-task and language APIs exposed via PyO3 for all backends.
- Supported runner implementations: `PersistentTokioRunner` and `RayonRunner`.
- Trigger system: status, result, exception, event, and cron conditions.
- Atomic service with crash-recovery loop.
- Cross-language architecture support (Python ↔ Rust workers).
- Monitoring dashboard with SVG timelines, family tree visualization, log explorer.
- Zero clippy warnings, zero unsafe code.
