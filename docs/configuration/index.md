# Configuration

Rustvello supports four configuration sources, applied from highest to lowest priority:

1. **Programmatic** — builder method calls (always wins)
2. **Environment variables** — `RUSTVELLO__*` prefix
3. **TOML config file** — loaded via `.from_file("config.toml")`
4. **Defaults** — compile-time defaults in `AppConfig` / `TaskConfig`

:::{admonition} See also: Pynenc Docs
:class: seealso
If you are configuring Rustvello as the backend for Pynenc, see the top-level [Pynenc Configuration Docs](https://docs.pynenc.org/en/latest/configuration/index.html).
:::

---

## Mode Selection

When rustvello is used through pynenc, the orchestrator class controls whether
orchestration uses Python-coordinated calls (**mixed mode**) or Rust composites
(**native orchestrator**):

| Config Field       | Example Value                  | Mode   |
| ------------------ | ------------------------------ | ------ |
| `orchestrator_cls` | `RustMemOrchestrator`          | Mixed  |
| `orchestrator_cls` | `RustMemNativeOrchestrator`    | Native |
| `orchestrator_cls` | `RustSqliteNativeOrchestrator` | Native |
| `orchestrator_cls` | `RustMongo3NativeOrchestrator` | Native |

The `*NativeOrchestrator` classes enable single-call composite orchestration for
status/result/retry hot paths. See {doc}`../architecture` for details.

```{note}
Runner-loop selection is related but separate: `Pynenc.is_all_rust_native`
checks whether all configured backend class names start with `Rust`
(`orchestrator_cls`, `state_backend_cls`, `broker_cls`, `trigger_cls`,
`client_data_store_cls`).
```

### Available Class Names

| Backend    | Mixed Mode                 | Native Mode                      |
| ---------- | -------------------------- | -------------------------------- |
| In-memory  | `RustMemOrchestrator`      | `RustMemNativeOrchestrator`      |
| SQLite     | `RustSqliteOrchestrator`   | `RustSqliteNativeOrchestrator`   |
| Redis      | `RustRedisOrchestrator`    | `RustRedisNativeOrchestrator`    |
| PostgreSQL | `RustPostgresOrchestrator` | `RustPostgresNativeOrchestrator` |
| MongoDB    | `RustMongoOrchestrator`    | `RustMongoNativeOrchestrator`    |

Set via env var:

```bash
PYNENC__ORCHESTRATOR_CLS=RustSqliteNativeOrchestrator
PYNENC__BROKER_CLS=RustSqliteBroker
PYNENC__STATE_BACKEND_CLS=RustSqliteStateBackend
PYNENC__TRIGGER_CLS=RustSqliteTrigger
PYNENC__CLIENT_DATA_STORE_CLS=RustSqliteClientDataStore
```

---

## AppConfig

Application-level settings that apply to the entire `RustvelloApp`.

| Field                                   | Type                      | Default       | Description                                                                                                                                                                            |
| --------------------------------------- | ------------------------- | ------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `app_id`                                | `String`                  | `"rustvello"` | Unique identifier for the application                                                                                                                                                  |
| `broker_queues`                         | `Vec<String>`             | `["default"]` | Logical queues available for routing; `default` is inserted when omitted                                                                                                               |
| `runner_queues`                         | `Vec<String>`             | `[]`          | Queues consumed by runners; empty consumes every broker queue                                                                                                                          |
| `queue_selection_strategy`              | `enum`                    | `RoundRobin`  | Queue attempt order: `round_robin`, `random`, or `ordered`                                                                                                                             |
| `priority_rules`                        | `Vec<BrokerPriorityRule>` | `[]`          | Task-ID wildcard rules; the highest matching priority overrides task priority                                                                                                          |
| `dev_mode_force_sync`                   | `bool`                    | `false`       | Execute tasks synchronously in-process (for testing)                                                                                                                                   |
| `max_pending_seconds`                   | `u64`                     | `300`         | Max seconds an invocation can stay `Pending` before recovery re-queues it                                                                                                              |
| `heartbeat_interval_seconds`            | `u64`                     | `30`          | How often a runner publishes its heartbeat                                                                                                                                             |
| `runner_dead_after_seconds`             | `u64`                     | `300`         | Heartbeat age after which a runner is considered dead; at least 2 times `heartbeat_interval_seconds`, or the app does not start                                                        |
| `recovery_check_interval_seconds`       | `u64`                     | `60`          | How often the runners look for lost invocations; one of them does it for all                                                                                                           |
| `max_invocation_recoveries`             | `u32`                     | `3`           | Recoveries after which an invocation fails with `RecoveryLimitExceeded` instead of being re-queued again; `0` recovers without limit. Only an attempt that had begun counts            |
| `num_workers`                           | `usize`                   | CPU count     | Number of concurrent async workers per runner                                                                                                                                          |
| `max_lent_slots`                        | `Option<u32>`             | `None`        | Most extra slots a worker lends to tasks that wait for others; `0` lends none. See [below](#tasks-that-wait-for-other-tasks)                                                           |
| `idle_sleep_ms`                         | `u64`                     | `50`          | Longest pause before a worker without work asks its queues again. One of its idle slots asks for all of them. Only for a queue that cannot tell of new work; memory and Celler tell it |
| `logging_level`                         | `String`                  | `"info"`      | Log level for both Rust and Python runtimes (`trace`, `debug`, `info`, `warn`, `error`)                                                                                                |
| `log_format`                            | `LogFormat`               | `Text`        | Log output format: `Text` (human-readable) or `Json` (NDJSON)                                                                                                                          |
| `cancellation_check_interval_seconds`   | `f64`                     | `1.0`         | How often a worker re-reads a running invocation's status to notice a cancel (0 = off)                                                                                                 |
| `atomic_service_check_interval_minutes` | `f64`                     | `0.5`         | How often a runner asks for its turn at the triggers, the purge and other upkeep. The one that has the turn works for all                                                              |
| `auto_final_invocation_purge_hours`     | `f64`                     | `168.0`       | Hours a finished invocation is kept before a worker purges it (7 days); `0` keeps finished invocations forever                                                                         |

See {doc}`../monitoring/logging` for details on the unified logging format.

### Tasks that wait for other tasks

`num_workers` (Python: `num_workers` or `num_processes` of `app.run()`) is how many tasks
run at once. A task that waits for other tasks keeps its place, so its worker lends it
one extra slot, in which only waited-for tasks run (see
[Tasks that wait for other tasks](../workflows.md#tasks-that-wait-for-other-tasks)).
`max_lent_slots` is the most a worker lends at the same time:

| Value            | Meaning                                                                                                                                 |
| ---------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| `None` (default) | 256 with threads, fewer if `num_workers` is above 192; 4 times `num_processes` with processes                                           |
| A number         | That many. Lower it when memory is short: with processes each lent slot is one more Python interpreter                                  |
| `0`              | None. Waiting tasks then keep the slots their children need: start more workers than tasks that wait, or they end only at their timeout |

```bash
RUSTVELLO__MAX_LENT_SLOTS=32
```

From Python: `app.config.max_lent_slots = 32` before `app.run()`. A worker that reaches the
limit says so in its log. Tasks that do not wait cost nothing extra.

### Retention of finished invocations

A worker purges finished invocations (success, failure, cancelled) older than
`auto_final_invocation_purge_hours`. The default
is 168 hours (7 days); Celery's `result_expires` is 1 day. Set it to `0` to
keep them forever:

```bash
RUSTVELLO__AUTO_FINAL_INVOCATION_PURGE_HOURS=0    # keep forever
RUSTVELLO__AUTO_FINAL_INVOCATION_PURGE_HOURS=24   # one day
```

From Python: `config.auto_final_invocation_purge_hours = 24`. `App.health()`,
`/health`, `/api/config` and `python -m rustvello.doctor` show the setting
under `retention` (`"purge": "off"` when it is `0`).

Events and trigger runs go with the same setting, but never within 7 days; `0` keeps them too. A
finished run stays longer while something needs it: a run that waits for it, its parent or workflow,
or an open `when_all` or `then`. The purge removes several runs at once and goes on without a pause
while more are due.

**What a purge removes.** Every stored record of the invocation, on every
backend: its status, history, result and error, its task and call index
entries, retries, concurrency and waiting records, its submission record and
the workflow data it owns. Its call (the arguments) goes too when no other
invocation shares it. A runner's stored context goes once no invocation refers
to that runner. Its holds on large stored values are released; a value nobody
holds any more is deleted by the payload sweep after `sweep_grace_secs` (see
{doc}`../payloads`), so a value another run still uses is kept. What `then` and
`when_all` stored about the steps after it goes too, once the next step has
started or failed; while that step still waits, it is kept.

Events and trigger runs of the same age are removed too, but never before they are 7 days old.

**What it keeps.** An invocation that is not finished, one another invocation
waits on, and one whose parent or workflow root is still running. These are
checked again one retention period later.

**How often and how much.** One worker purges for all, every
`atomic_service_check_interval_minutes` (30 seconds by default), at most 10 batches
of 500 invocations per pass, oldest first. Each pass reads an index of
finished invocations by time, so its cost does not grow with history.

**Workers that are gone** are forgotten about an hour after they count as dead
(`runner_dead_after_seconds`), when no stored invocation names them, also without a retention.

---

## PayloadConfig

Large arguments and results: what stays inline, what is stored, and how large
a value may be. See {doc}`../payloads` for how the payload layer works.

| Field               | Type    | Default               | Description                                                                                  |
| ------------------- | ------- | --------------------- | -------------------------------------------------------------------------------------------- |
| `inline_threshold`  | `usize` | `65536` (64 KiB)      | Values of this many bytes or more go to the payload store; smaller ones stay in their record |
| `max_payload_size`  | `usize` | `1073741824` (1 GiB)  | Largest value accepted; a larger one fails with `PayloadTooLarge` before anything is written |
| `cache_bytes`       | `usize` | `268435456` (256 MiB) | Bytes of opened values each process keeps in memory                                          |
| `compression_level` | `i32`   | `3`                   | zstd (Zstandard) compression level                                                           |
| `sweep_grace_secs`  | `u64`   | `3600` (1 hour)       | An unheld stored value is deleted once it has not been used for this long                    |

Set it with the builder; each field has a `with_*` setter:

```rust
let app = Rustvello::builder()
    .app_id("shop")
    .payload_config(PayloadConfig::default().with_max_payload_size(256 * 1024 * 1024))
    .build().await?;
```

`.payload_store(Arc<dyn PayloadStore>)` replaces the payload store the backend
preset chose. These settings have no environment variable or TOML key; set
them in code.

---

## TaskConfig

Per-task settings. Apply globally via `[task_defaults]` or per-task via `[tasks.<name>]`
in a TOML file, or via env vars.

| Field                  | Type                     | Default            | Description                                                                 |
| ---------------------- | ------------------------ | ------------------ | --------------------------------------------------------------------------- |
| `max_retries`          | `u32`                    | `0`                | Maximum retry attempts on failure                                           |
| `queue`                | `String`                 | `"default"`        | Logical queue used for this task                                            |
| `priority`             | `f64`                    | `0.0`              | Priority within the queue, from `-100.0` through `100.0`                    |
| `concurrency_control`  | `ConcurrencyControlType` | `Unlimited`        | Execution-time concurrency mode                                             |
| `running_concurrency`  | `Option<u32>`            | `None` (unlimited) | Max simultaneous running instances                                          |
| `key_arguments`        | `Vec<String>`            | `[]`               | Arg names used as the concurrency key for `Keys` mode                       |
| `retry_for_errors`     | `Vec<String>`            | `[]`               | Error type names that trigger a retry (exact names)                         |
| `is_workflow_task`     | `bool`                   | `false`            | Internal marker set by `#[rustvello::workflow]` or language adapters        |
| `blocking`             | `bool`                   | `false`            | Run on a blocking (OS) thread rather than Tokio                             |
| `retry_delay_ms`       | `u64`                    | `0`                | First retry delay; `0` retries immediately (previous behaviour)             |
| `retry_max_delay_ms`   | `u64`                    | `300000`           | Cap of the exponential retry delay, before jitter                           |
| `retry_backoff`        | `f64`                    | `2.0`              | Delay growth factor per retry (values below `1.0` act as `1.0`)             |
| `retry_jitter`         | `RetryJitter`            | `equal`            | `equal`, `full` or `none`                                                   |
| `timeout_ms`           | `Option<u64>`            | `None`             | Execution deadline of one attempt; `TaskTimeoutError` is raised in the body |
| `retry_on_timeout`     | `bool`                   | `true`             | Whether a timed-out attempt may be retried                                  |
| `timeout_grace_ms`     | `u64`                    | `10000`            | Time a body may run after its deadline before it is abandoned or killed     |
| `max_recoveries`       | `Option<u32>`            | `None` (app value) | Recoveries after a dead worker; `0` runs the body at most once              |
| `on_concurrency_limit` | `OnConcurrencyLimit`     | `skip`             | A run refused by the limit: `skip` drops it, `wait` parks it                |
| `rate_limit`           | `Option<RateLimit>`      | `None`             | Most starts per period over all workers, for example `"10/m"`               |
| `rate_limit_by`        | `RateLimitBy`            | `task`             | `task`: one limit; `keys`: one per value of `key_arguments`                 |
| `rate_limit_burst`     | `Option<u32>`            | `None`             | Starts at once after a quiet time, 1 to 1000; `None`: one second's worth    |

Retry delays are stored in the backend, not slept in a worker; see
{doc}`../retries-timeouts-cancellation` for the backoff formula, per-backend
durability, deadlines and cancellation.

Use `#[rustvello::workflow]` to define workflow roots. Do not toggle
`is_workflow_task` on an ordinary Rust task; the macro sets the marker and the
required blocking execution mode together. See {doc}`../workflows`.

## Queues and priorities

Queues isolate independent streams of work. Within one queue, the highest
priority is retrieved first and equal priorities retain FIFO order. Priorities
must be finite floats from `-100.0` through `100.0`; every task has the concrete
default `0.0`.

```rust
#[rustvello::task(queue = "payments", priority = 25.5)]
fn capture_payment(order_id: String) {
    // ...
}
```

Declare broker and runner queues in `AppConfig`. An empty `runner_queues` list
means every broker queue. `ordered` always checks queues in declaration order
and can starve later queues; `round_robin` and `random` distribute queue checks. With PostgreSQL the
slots that are free at the same moment share one check, so they can all get runs of one queue, and the
next check begins with another one.

Broker priority rules use shell-style task-ID patterns. Matching rules override
the concrete task priority, and the highest matching rule wins. Environment
configuration represents one rule as `task-pattern=priority`.

```toml
[app]
broker_queues = ["default", "payments", "reports"]
runner_queues = ["payments", "reports"]
queue_selection_strategy = "round_robin"
priority_rules = [
  { task_id = "billing.*", priority = 50.0 },
  { task_id = "reports.*", priority = -10.0 },
]
```

Every logical queue is physically partitioned by `TaskLanguage`, so a Rust
runner cannot consume Python work and a Python runner cannot consume Rust work.
All broker implementations satisfy the same named-queue, float-priority,
task-filtering, language-partition, count, and purge contract. RabbitMQ is the
only representation adapter: AMQP exposes 256 unsigned integer priority levels,
so Rustvello normalizes `-100.0..100.0` to `0..255` and rounds to the nearest
level. Close float priorities may therefore tie on RabbitMQ and fall back to
FIFO; other backends preserve the original float precision.

---

### Retry only for some exceptions

`retry_for_errors` lists exception class names; an attempt is retried only when
the error's type, or for Python one of its parent classes, has exactly one of
those names. A task can also raise `Retry` to ask for a retry itself; see
{doc}`../retries-timeouts-cancellation`. From Python:

```python
@app.task(max_retries=3, retry_for=(ConnectionError, TimeoutError))
def fetch(url: str) -> str: ...
```

## Concurrency Control

`ConcurrencyControlType` controls how concurrent invocations are managed:

| Variant     | Behaviour                                                                        |
| ----------- | -------------------------------------------------------------------------------- |
| `Unlimited` | All invocations run concurrently — no restrictions                               |
| `Task`      | At most `running_concurrency` invocations (default 1) of this task run at a time |
| `Argument`  | The same limit for each set of arguments, or of `key_arguments` if given         |
| `None`      | No concurrent invocations allowed                                                |

`concurrency_control` selects the key (`Task` or arguments), and
`running_concurrency` sets the number of slots for that key.

The limit is about running, not about submitting: every submission creates a new
invocation, also while an equal one waits or runs. To get the same invocation when
a submission is repeated, submit with a key; see {doc}`../idempotency`.

Runners reserve a backend concurrency slot before claiming execution, so multiple runner
instances cannot pass the same limit through a check-then-index race. A
graceful shutdown stops retrieving new work and drains invocations that have
already started; stale pending or running ownership is recovered by the atomic
service after an ungraceful worker loss.

### What counts and when a place frees up

The limit counts the task's own `PENDING` and `RUNNING` runs (per key with
`Argument`). There is no lock to expire: a place is the run's own status, so it
frees up when the run ends (any final status, a retry, a cancellation), when a
hung run reaches its `timeout`, or when recovery takes over the run of a dead
worker (`runner_dead_after_seconds`).

### When the limit refuses a run: `on_concurrency_limit`

| Value  | What a refused run does                                                                        |
| ------ | ---------------------------------------------------------------------------------------------- |
| `skip` | Default. It ends as `CONCURRENCY_CONTROLLED_FINAL` and never runs.                             |
| `wait` | It is set to `CONCURRENCY_CONTROLLED` once and **parked**: out of the queue, nothing polls it. |

A parked run waits under its task and key, in arrival order. When a run of
that task frees its place, the oldest parked run of a key with room gets the
place and goes back to its queue (`REROUTED`, one history entry). So a waiting
run has exactly one `CONCURRENCY_CONTROLLED` and one `REROUTED` entry, however
long it waited. SQLite and PostgreSQL wake in the same transaction that frees
the place, and so does Celler; the other backends wake right after it. The runner's maintenance
pass (with recovery, every `recovery_check_interval_seconds`) wakes any parked
run whose key has room, so a wake lost in a crash is repaired. When you raise a limit, the same pass
gives the new one to the runs that wait, up to 1,000 of each key per pass, and starts as many as there
are new places. When you remove it, all go back to the queue. Each pass looks at 500 keys and the next
one goes on there. Cancelling a parked run removes it from the parked set.

```rust
#[rustvello::task(concurrency = "task", on_concurrency_limit = "wait")]
fn nightly_report() -> String { ... }
```

```python
@app.task(concurrency="task", running_concurrency=1, on_concurrency_limit="wait")
def nightly_report() -> str: ...
```

TOML `on_concurrency_limit = "wait"`, environment
`RUSTVELLO__TASK__<TASK_NAME>__ON_CONCURRENCY_LIMIT=wait`.

### Limit how often a task starts: `rate_limit`

`running_concurrency` caps how many runs are open at once. `rate_limit` caps how many start
per period, counted over all workers; a run over the limit waits in the database. See
{doc}`../rate-limits`.

```python
@app.task(rate_limit="10/m", rate_limit_by="keys", key_arguments=["customer_id"])
def sync_orders(customer_id: int) -> None: ...
```

```bash
RUSTVELLO__TASK__SYNC_ORDERS__RATE_LIMIT=20/m   # empty: no limit
RUSTVELLO__TASK__SYNC_ORDERS__RATE_LIMIT_BURST=5
```

A bad value here stops the worker when it starts, with a message that names the task.

### Skip a trigger firing while the task runs: `skip_if_running`

A cron or interval trigger with `skip_if_running` publishes nothing while its last run
is not over: it runs, waits in a queue or for its retry, or was submitted with a delay.
The trigger run is recorded as skipped (`skipped_reason`).

Every run of the task counts. For a task with a concurrency limit by arguments, only
the runs with the same arguments count; with a limit by key arguments also the running
ones with the same key. With a limit above one, as many as the limit allows may be open.

```python
app.trigger(nightly_report).on_cron("0 3 * * *", skip_if_running=True).register()
app.trigger(nightly_report).on_interval(600, skip_if_running=True).register()
```

```rust
TriggerBuilder::new()
    .on_cron("0 3 * * *")?
    .skip_if_running(true)
    .build_and_register(&task_id, &store)
    .await?;
```

Set with the macro attribute:

```rust
#[rustvello::task(concurrency = "task")]
fn exclusive_task() -> String { ... }

#[rustvello::task(concurrency = "argument")]
fn per_user_task(user_id: u64, data: String) -> String { ... }
```

Or in TOML:

```toml
[task_defaults]
concurrency_control = "task"

[tasks.per_user_task]
concurrency_control = "argument"
on_concurrency_limit = "wait"
```

---

## Environment Variables

All `AppConfig` fields are overridable via `RUSTVELLO__` prefix + field name in
SCREAMING_SNAKE_CASE:

```bash
RUSTVELLO__APP_ID=my-app
RUSTVELLO__MAX_PENDING_SECONDS=600
RUSTVELLO__HEARTBEAT_INTERVAL_SECONDS=15
```

Per-task overrides use the pattern `RUSTVELLO__TASK__<TASK_NAME>__<FIELD>`:

```bash
# Override max_retries for the "send_email" task
RUSTVELLO__TASK__SEND_EMAIL__MAX_RETRIES=5
```

Enable env loading in the builder:

```rust
let app = Rustvello::builder()
    .app_id("my-app")  // programmatic — cannot be overridden by env
    .from_env()         // load remaining fields from RUSTVELLO__* vars
    .build().await?;
```

---

### From Python

The same resolution is available to the standalone Python `App`:

```python
from rustvello import App, AppConfig

config = AppConfig.from_env()  # env + ./pyproject.toml [tool.rustvello.app]
config = AppConfig.from_file("rustvello.toml")  # + a TOML file
config.runner_queues = ["hpa"]  # settable, like broker_queues, logging_level, ...

app = App(app_id="calculation", config=config)
app = App(app_id="calculation")  # same as config=AppConfig.from_env(app_id=...)
```

## TOML Config File

```toml
# config.toml
app_id = "my-app"
max_pending_seconds = 600
heartbeat_interval_seconds = 15
num_workers = 4

# Global task defaults
[task_defaults]
max_retries = 1

# Per-task overrides
[tasks.process_order]
max_retries = 3
concurrency_control = "arguments"

[tasks.send_welcome_email]
concurrency_control = "keys"
key_arguments = ["user_id"]
```

Load with the builder:

```rust
let app = Rustvello::builder()
    .from_file("config.toml")?
    .from_env()   // env vars still win over file for anything in both
    .build().await?;
```

---

## Backend Connection Settings

The program chooses its backend in the builder. There is no environment variable for
it: read the address from wherever you keep it.

````{tab} SQLite
```rust
Rustvello::builder().sqlite("./tasks.db", "my-app").build().await?;
```
````

````{tab} Redis
```rust
let url = std::env::var("REDIS_URL").expect("REDIS_URL is not set");
Rustvello::builder().redis(&url, "my-app").build().await?;
```
````

The second value is the app ID. Every process of one application must use the same one.

---

## CLI Config Inspection

View the effective configuration (merged from all sources) with:

```bash
rustvello config --config ./config.toml --app-id my-app
```

This prints the resolved `AppConfig` as TOML to stdout, showing exactly which values
came from each source.
