# Monitoring Dashboard

Rustvello ships a web monitor in the `rustvello-monitoring` crate. It shows what your app does
now and what it did: which runs failed, which wait and why, and which workers answer. It reads
the backend your app already uses and needs no other service.

---

## The pages

| Menu                                        | What it shows                                                                      |
| ------------------------------------------- | ---------------------------------------------------------------------------------- |
| Overview                                    | What is wrong now, what waits and why, what runs, the workers                      |
| Runs                                        | All runs of a time range, those that need a look first                             |
| Timeline                                    | What each worker did at each moment, and why the other runs waited                 |
| Tasks                                       | Each task: runs by state, how long an attempt takes, how long runs wait            |
| Workflows                                   | Workflow types and their runs, with their children                                 |
| Queues                                      | What is queued in each queue                                                       |
| Rate limits                                 | The line of each [rate limit](#rate-limits)                                        |
| Workers                                     | Worker processes and their slots                                                   |
| Events                                      | [Events and the runs they triggered](#event-investigation)                         |
| Logs                                        | Paste a block of logs; it finds the runs and workers in it ([Logging](logging.md)) |
| Settings                                    | The settings of the app and of each task                                           |
| Store                                       | With Celler: who writes, what its answers stand on, what happened ([more](#store)) |
| Orchestrator, Atomic service, State backend | What these parts of the app store and do now                                       |
| Payloads                                    | Large arguments and results that are stored apart ([more](../payloads.md))         |

The menu at the left shows all pages. **Smaller menu** at its bottom leaves only the icons; on a
narrow window that happens by itself. A monitor can show several apps: switch between them at the
bottom of the menu. The choice belongs to your browser: nobody else's pages change. A script chooses
with the cookie `rustvello_app=<app>`. A request that changes something must also name the app,
`/broker/purge?app=<app>`: without it the answer is 400, and 409 when the browser shows another
app. Other sites cannot show the monitor in a frame. The monitor loads nothing from the internet, so it also works in a closed
network.

### Time range

Overview, Runs, Timeline and Tasks show one time range. Choose it at the top right of the page:
the last minute up to the last week, or two dates. It starts with the last 15 minutes, and it
stays when you go from one of these pages to another. All times are UTC.

An empty page says which range it looked at and offers longer ones.

To see the monitor with a small app that works, fails and waits, run `make monitor-demo` in the
repository ([more](../contributing/monitoring-test-fixtures.md)).

### What a page reads

The monitor reads a part of what is stored, never all of it, however many runs there are:

- **A time range is read once for all open tabs**, and after that only what is new, at most once a
  second. It holds the newest 5,000 changes of status. When there are more, the page says from when
  on it is complete, and the timeline hatches the time before.
- **Open runs are in it even if they began long before**: up to 500 that wait and 500 that run. The
  page says when some are left out.
- **Counts stop at 10,000** and then read `10,000+`.

### Words

The pages name every status as it is stored, in plain words: `ConcurrencyControlledFinal` is
"Refused by concurrency control", the others read the same.

| Status                         | Meaning                                                                                  |
| ------------------------------ | ---------------------------------------------------------------------------------------- |
| Registered                     | Submitted, no worker has it yet                                                          |
| Pending                        | A worker has it and starts it in a moment                                                |
| Running                        | Its body runs                                                                            |
| Success                        | Ended with a result                                                                      |
| Failed                         | Ended with an error, no attempt is left                                                  |
| Retry                          | The attempt failed and another one follows, or the workflow sleeps or waits for a signal |
| Rerouted                       | Back in its queue                                                                        |
| Concurrency controlled         | Its concurrency limit is full, it waits for a place                                      |
| Refused by concurrency control | Dropped by its concurrency limit                                                         |
| Pending recovery               | Taken back from a worker that did not start it in time                                   |
| Running recovery               | Taken back from a worker that died                                                       |
| Paused                         | Suspended in the middle, runs again later                                                |
| Killed                         | Its process was stopped; it can go back in the queue                                     |
| Cancelled                      | Cancelled before it ended                                                                |

A **run** is an invocation, a **worker** is a runner process, and a worker has **slots**: each
runs one task at a time. A run that is **Waiting** says what it waits for: a queue, a rate
limit, a place, a sleep, a signal or its next attempt.

### Overview

The first page answers four questions, and refreshes itself:

- **What is wrong?** Workers that died, and failed runs grouped by task and error.
- **What waits, and why?** One line per reason, with the number of runs, the longest wait and
  when they go on.
- **What runs?** The runs of this moment, longest first, beside the usual time of their task.
- **Who works?** Each worker with its slots, and when it was last heard of.

![Overview: dead workers and failed runs, what waits and why, and what runs](../_static/img/monitor-overview.webp)

### Runs

Runs that need a look stand first: they failed, or their worker died. Then come the running, the
waiting and the finished ones. Many runs of one task that wait for the same thing are one line.

Each line has the arguments, the life of the run as a bar, the number of attempts, the worker,
and the error or the reason to wait. Click a line to open the run at the right of the list, with
its history, arguments and result.

**Older**, below the list, goes on to the runs that were submitted before the shown time. To see the
runs that one run submitted, whenever they ran, open `/invocations?parent=<run id>`; for all runs of a
workflow, `/invocations?workflow=<run id>`. In such an address `after=` is a place in the list, which
the links fill in.

![Runs: a chart of the submitted runs, and the failed runs first in the table](../_static/img/monitor-runs.webp)

### One run

The page of a run shows its whole life as one bar: when it waited, when it ran, when its worker
was silent. Below it stands one line per state, with the time, how long it stayed, the worker
and why, for example "left queue media after 6.62 s". Beside it are the error, the arguments, the
result, the parent and the children, and the options of the task.

A large argument or result shows its size and a preview. The full value is read only when you ask
for it; see [Payloads](../payloads.md).

![One run: its worker died, another one took it back and finished it](../_static/img/monitor-run.webp)

"Why" uses notes in the history that Rustvello writes since 0.20. Older runs show less there.
The options need `task_configs`, see [Running the Dashboard](#running-the-dashboard).

### Waiting Workflows

A workflow that sleeps or waits for a signal holds no worker. Its stored status is `Retry`, but
it uses up no retry. The monitor counts it as **Waiting** and says for what: the name of the
sleep and when it ends, or the name of the signal and its deadline.

In the history, past sleeps and signals keep their names. Runs of versions before 0.20 did not
store them, so there a past wait can look like a retry.

The JSON of an invocation (`/invocations/{id}/api`) and its investigation report
have a `waiting` object, which is `null` when the workflow does not wait:

```json
{
  "kind": "signal",
  "name": "approval",
  "until": null,
  "since": "2026-01-01T14:00:00+00:00"
}
```

`kind` is `sleep` or `signal`. `until` is the end of the sleep or the deadline of
the signal. The dashboard cannot send signals; use
[`rustvello signal`](../cli/index.md) or your application.

### Tasks That Wait for Other Runs

A running task that waits for its children says so on its invocation page: "Waits for 3
runs", with a link to each. The JSON of an invocation has the same as `waits_for`
(`runs` and `complete`; `complete` is `false` when the task has more open children than the
page checks, 50).

The runner pages show the slots a worker lends to such tasks: "2 lent" next to a runner,
and **Lent Slots** for the whole app. They come on top of `num_workers`; see
[Tasks that wait for other tasks](../workflows.md#tasks-that-wait-for-other-tasks). The
orchestrator page lists waited-for runs that no worker has taken yet. A run that stays there
usually has no worker for its queue or language.

### Rate Limits

A task with a [rate limit](../rate-limits.md) can have many runs that wait although workers
are idle. The page **Rate limits** (`/rate-limits`) has one row per task and key, the longest
lines first:

| Column              | Meaning                                                                                  |
| ------------------- | ---------------------------------------------------------------------------------------- |
| State               | "Holds back work", "Ready to start" (the runs wait for a worker), "At its limit", "Free" |
| Quota               | The limit, for example "10 per minute", and the burst                                    |
| Used in this window | Starts in the current period. It can go over the quota by the burst, less one            |
| Remaining           | Runs that may start at this moment                                                       |
| Runs in line        | How many runs wait                                                                       |
| Next start          | When the first run in line can start                                                     |
| Last start          | When the last run in line starts if no more are submitted                                |

Click a task to see its starts in the last 60 periods. A limit appears with the first run of
its task and leaves when it was quiet for an hour or more. The names of the keys are printed
as `argument_print_mode` says, so hidden arguments stay hidden.

The page of a waiting run says so, since when, and when its turn comes. In the timeline each
limit has a row of its own under **Waiting**, one per key.
The **Queues** page counts these runs apart from the queued ones. It waits at most 2 seconds for a
broker to count: after that, `500+` means that the page knows of 500 and there can be more.

As JSON: `/api/rate-limits` (options `task_id`, `limit`, `offset`), `/api/rate-limits/key` for
one key with its starts, and `rate_wait` in the JSON of an invocation.

### Store

This page is in the menu when the state is in [Celler](../celler.md).

![Store: a quarter of an hour with a slow disk, disks that are away, a killed writer and a full memory](../_static/img/monitor-store.webp)

- **The sentence at the top** says what you would lose now, and if one more thing broke. It promises
  that one keeper may go only when no keeper reports trouble. Below it stand the [state
  lines](../celler-operations.md#what-a-state-line-asks-for) of the keepers, each with what to do.
- **The picture** has a line for each keeper: its role, how long its flushes to the disk take, and
  how much is only in memory. Below are the calls per second and the turns of the
  [care](../celler.md#somebody-looks-after-it).
- **Point at the picture** to read one moment, and click to keep it. Click a sign to see its event
  in the list below. **Runs in this time** opens the timeline for the same minutes.
- **When the store does not answer**, the page is still there within two seconds. It shows what each
  keeper says itself, and the menu says since when the store is not known.

The store keeps this history itself, for two days. To look at a store in trouble
without breaking one, run `make store-demo` in a checkout of Rustvello.

### Timeline

The timeline has one row per slot, grouped by worker. A bar is an attempt: green ended well, blue
still runs, red failed, purple failed and is tried again, dark green sleeps or waits and goes on
later. A light bar with red and blue stripes was cut off because its worker died. The slots a
worker lends to waiting tasks stand below its own.

![Timeline: three workers with their slots, and a run open at the right](../_static/img/monitor-timeline.webp)

**Points and lines.** Each point is a change of status, in the colour of that status. Lines join
the changes of one run from row to row, so you can follow it: submitted outside or by its parent,
taken by a worker, cut off, queued again, finished at another worker. Orange lines go from the run
that emitted an event to the event, and to the runs it started. Purple lines go from a run to the
runs that a trigger started because of it. Point at a bar or a point to see the whole way of that
run. With more than 600 runs, only the run you point at or open has lines. The box **Lines** hides
them.

**Click a bar or a point** to open the run in a panel, without leaving the page: its history,
arguments, result, error, options and family tree. The rest of the timeline turns pale, so the run
stands out. Point at a line of the history to see that moment in the rows, or at a run in the family
tree to see that run. The panel stands at the right; drag its edge to make it wider, or move it
below the rows with the button at its top. The browser remembers both. Click an event to open it the
same way, with the runs it started. The address keeps what is open, so a link opens the same view.

With the keyboard: J and K go to the next and the previous run, + and - zoom, the arrows left and
right move in time, Escape closes the panel.

**The status names above the rows** are the legend, with the number of runs in each. Click one to
hide or show it. **?** explains the signs, the mouse and the keys.

These rows at the top explain the rest:

- **Incidents** marks failures, dead workers and recovered runs under the time axis.
- **Events** marks what the app emitted. The row is there when there is an event.
- **Waiting** is one line that says how many runs waited at each moment: the darker, the more.
  Open it to see one line per reason, such as "Rate limit: sync_orders, customer 42" or
  "Queue: media". All lines use the same colours for the same numbers, so dark means the same
  everywhere. The line of busy slots shows whether the workers were full.

- **Store** is there when the state is in [Celler](../celler.md): one line for each keeper. Dark is
  the writer, thin is a copy, stripes mean that its answers stand on memory because its disk is
  slow or away. Such times also have stripes across the runs below.

![Timeline: the disk of the writer gets slow, runs start late and queue up, the writer moves, and the queue empties](../_static/img/monitor-timeline-store.webp)

In this picture the disk of `keeper-1` gets slow at 09:31:39. Runs take longer to start, slots are
empty and the queue grows. At 09:32:35 the atomic service has moved the writer to `keeper-2`, and
the workers catch up. The disk of `keeper-3`, which hangs a little later, costs the runs nothing.

Zoom in and out with the buttons at the top. **Filters** shows only some runs: a task, a workflow
type, one workflow, or a list of run ids. The filters and the range are in the address, so a link
shows the same view.

### Task Occupancy Histograms

The chart counts the runs that were registered, taken or running in each stretch of time, stacked by
task. It stands below the timeline, on the page of a workflow type (the latest three runs, up to
ten) and in **Logs** for the runs of the pasted text. Up to 8 tasks have a colour, always the same
one for a task; the others are "Other". It has the same time axis as the rows above it. Point at a
bar to see its numbers, click it to list its runs.

### Logs

Paste log lines of your workers, as text or JSON. Every id in them becomes a link: the worker and
the run of each line, ids in a message such as `invocation:<id>` or `worker_id=<id>`, events, and
an id on its own. Beside a run stand its status now and its task. An id that the monitor does not
have says "not stored here". Point at a run, a worker or a task to mark it in all lines and in the
small timeline below them. Click a run to open it in the page.

The text is sent to the monitor only and is not stored there. The browser keeps it until you close
the tab.

### Tasks

One line per task, those with failures first: its options, its runs by state, the usual and the
longest time of an attempt (p50: half took less; p95: 95 of 100 took less), and how long runs
waited before a start. Click a task to see its options and its runs.

### Event Investigation

The Events page shows matched and triggered counts for the current page, emitter
attribution, row-level temporal shading, and timeline actions for each event or
trigger run. Details expose machine-readable investigation URLs:

- `/events/{event_id}/api` returns the event, related trigger runs, and useful
  dashboard links.
- `/events/{event_id}/trigger-runs` returns trigger-run evidence for the event. Both have the trigger
  runs in pages: pass `next` as `after`.
- `/events/{event_id}/trace` returns source and generated invocation IDs so a
  human, script, or coding agent can jump directly to the relevant timeline
  scope.

## Running the Dashboard

The monitoring server is started programmatically alongside your application:

```rust
use std::collections::HashMap;
use std::sync::Arc;
use rustvello_monitoring::{start_monitor, AppInstance, MonitorConfig};
use std::net::SocketAddr;

// Build your app normally
let app = Rustvello::builder()
    .app_id("my-app")
    .auto_discover_tasks()
    .build().await?;

// The options of the tasks: queue, retries, limits
let task_ids: Vec<_> = app.task_registry().task_ids().into_iter().cloned().collect();
let task_configs = task_ids
    .iter()
    .filter_map(|id| Some((id.clone(), app.resolve_task_config(id, app.get_task(id)?.config()))))
    .collect();

// Wrap it in an AppInstance for the monitoring server
let instance = AppInstance {
    app_id: "my-app".into(),
    config: app.config.clone(),
    broker: app.broker(),
    orchestrator: app.orchestrator(),
    state_backend: app.state_backend(),
    trigger_store: app.trigger_manager().map(|manager| Arc::clone(manager.store())),
    payloads: Arc::clone(app.payloads()),
    task_ids,
    task_configs,
};

// Start the dashboard (runs until the process exits)
start_monitor(
    HashMap::from([("my-app".into(), instance)]),
    "my-app",
    MonitorConfig {
        bind: SocketAddr::from(([0, 0, 0, 0], 8000)),
        ..MonitorConfig::default()
    },
).await?;
```

Open a browser at `http://localhost:8000` to view the dashboard.

`task_configs` may be empty. The monitor then shows the tasks without their options, and says
"not known here".

### From Python

```python
server = app.start_monitor(host="0.0.0.0", port=8000, read_only=True)  # MonitorServer
print(server.url, server.is_running())
server.stop()
```

`App.start_monitor(block=True)` serves until SIGTERM or Ctrl-C and then
returns, so it can be the body of a monitor process. The launcher does the
same from the command line and exits non-zero when a backend refuses the
monitor's credentials:

```bash
python -m rustvello.monitor package.module:app --host 0.0.0.0 --port 8000 --read-only
```

The dashboard's CSS, JavaScript and logo are compiled into the binary (the
wheel, the CLI), so a monitor runs anywhere without a source checkout. For
front-end work, `RUSTVELLO_MONITORING_STATIC_DIR=crates/rustvello-monitoring/static`
serves the files from disk instead.

### Read-only mode

`read_only=True`, `--read-only` or `RUSTVELLO_MONITORING_READ_ONLY=1` refuses
every request that changes data (purge, sweep and run again answer 403) and hides
their buttons, so the monitor can be exposed to more people safely.
`/api/capabilities` reports `read_only`.

### Start-up check and `/health`

Before serving, the monitor reads every component once; a refused read fails
the start with the backend's own error (Python: `RuntimeError`; Rust:
`check_backends: false` in `MonitorConfig` skips it). `GET /health` (and
`/api/health`) asks each component for one key while serving, all at once, and gives up after
2 seconds: HTTP 200 when every component answered, 503 otherwise, with one JSON body:

```json
{
  "status": "ok",
  "app_id": "shop",
  "components": {
    "broker": { "status": "ok", "implementation": "MongoDB 3.6" },
    "orchestrator": { "status": "ok", "implementation": "MongoDB 3.6" },
    "state_backend": {
      "status": "error",
      "implementation": "MongoDB 3.6",
      "error": "state backend error: not authorized on rustvello_shop ..."
    },
    "payload_store": { "status": "ok", "implementation": "MongoDB 3.6" },
    "trigger_store": { "status": "ok", "implementation": "Trigger store" }
  },
  "runners": { "active": 0, "dead_after_seconds": 300 },
  "retention": { "purge_hours": 168.0, "purge": "after 168 h" },
  "problems": [
    "state_backend: ...",
    "no active runners (no heartbeat in the last 300s)"
  ]
}
```

`retention` shows how long finished invocations are kept
(`auto_final_invocation_purge_hours`, default 168 h = 7 days); `purge` is
`"off"` when it is `0` and they are kept forever.

Having no runners is a `problem`, not an error: a monitor pod stays healthy
while the workers are down. `App.health()` returns the same dictionary
without a server and **with the length of each queue** (`"queues": {"default": 0}`), for which it may
take longer. `python -m rustvello.doctor module:app` prints that and
exits non-zero on a refused read (1) or no runners (2) ([CLI](../cli/index.md)).

### JSON API for scripts and agents

Everything the pages show is available as JSON; `GET /api/capabilities`
lists the routes:

| Route                                                           | Content                                                                                                       |
| --------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| `/api/runners?limit=50&after=...`                               | Active runners: class, language, executor, host, pid, heartbeat age                                           |
| `/api/invocations?status=Failed&task_id=...&limit=50&after=...` | Invocations by status (newest first) with task id, timestamps and the investigation link                      |
| `/invocations/{id}/investigation`                               | One invocation: status, what it waits for, stored error, history, runners, workflow                           |
| `/invocations/{id}/history`                                     | The states of one invocation, oldest first, 200 in a page: `history` and `next`, the address of the next page |
| `/payloads/{digest}?whole=true`                                 | All of a large stored value, as a download. Without `whole`, its first 1 MiB                                  |
| `/api/queues`                                                   | Queued invocations per declared queue; 503 when a number cannot be read, never a zero                         |
| `/api/rate-limits`                                              | Rate limits per task and key: limit, starts used, runs waiting, next and last start                           |
| `/api/config`                                                   | Effective `AppConfig`, backend implementations, registered tasks, `retention`                                 |
| `/api/health`                                                   | The health report above                                                                                       |
| `/metrics`                                                      | Not JSON: waiting and running runs for Prometheus ([Autoscaling](autoscaling.md))                             |

Long lists come in pages of 50, at most 500 with `limit`. `next` is the `after` of the next page, or
`null` on the last one. A page can be short or empty and still have a `next`: the store looked
through many lines that do not fit, and stopped. Go on until `next` is `null`. Only `/api/rate-limits` takes an `offset`.

Of a history with more than 220 states, the investigation has the first 20 and the last 200, and
`history_gap_at` is the place where the others are missing. `/invocations/{id}/history` has them all.

---

## MonitorConfig

| Field            | Type         | Default          | Description                                                                |
| ---------------- | ------------ | ---------------- | -------------------------------------------------------------------------- |
| `bind`           | `SocketAddr` | `127.0.0.1:8000` | Address and port to listen on                                              |
| `log_level`      | `String`     | `"info"`         | Monitoring server log level setting                                        |
| `read_only`      | `bool`       | `false`          | Refuse to purge, sweep or run again; also `RUSTVELLO_MONITORING_READ_ONLY` |
| `check_backends` | `bool`       | `true`           | Probe every backend before serving; a refused read is an error             |

---

## Adding to Cargo.toml

```toml
[dependencies]
rustvello-monitoring = "0.21"
```

The monitoring crate does **not** require `rustvello`'s feature flags — it depends
directly on `rustvello-core` traits and works with any backend combination.

---

## OpenTelemetry Export

Add `rustvello-otel` and attach its `BoundedAsyncEmitter` to the application and
runner lifecycle. Python applications can pass `otlp_endpoint` and
`otlp_bearer_token` to `App`.

```toml
[dependencies]
rustvello = "0.21"
rustvello-otel = "0.21"
rustvello-monitoring = "0.21"
```

The exporter maps retries as sibling execution spans under the persisted W3C parent,
logs survive unsampled or incomplete spans, and completion metrics exclude invocation,
attempt, trace, span, and workflow IDs.

Task and rate limit metrics name the application and the host, not the worker or its process:
those are new at each start and would begin a new time series each time. They are on spans and
logs. Run one worker process per host name when your receiver turns deltas into totals.

### Rate limit metrics

| Metric                                | Kind               | Meaning                                                     |
| ------------------------------------- | ------------------ | ----------------------------------------------------------- |
| `rustvello.rate_limit.delayed_starts` | Counter            | Runs that had to wait for a [rate limit](../rate-limits.md) |
| `rustvello.rate_limit.wait.duration`  | Histogram, seconds | How long they waited                                        |

The only attribute is the task, `rustvello.task.id`. The key is left out, because it would make
one series per customer.

### Queue and worker gauges

| Metric                               | Kind           | Meaning                                                           |
| ------------------------------------ | -------------- | ----------------------------------------------------------------- |
| `rustvello.queue.waiting`            | Gauge          | Runs in a queue that a worker could take now                      |
| `rustvello.queue.oldest_waiting.age` | Gauge, seconds | How long the oldest of them waits; only memory and Celler tell it |
| `rustvello.runs.running`             | Gauge          | Runs that are running                                             |
| `rustvello.runners.active`           | Gauge          | Runners with a recent heartbeat                                   |

One runner sends them for the whole application, about every 15 seconds. With zero workers nobody
does, so read `/metrics` of the monitor to scale from zero: [Autoscaling](autoscaling.md).

### Workflow run events

A workflow run is far fewer things than its tasks, and it is what people alert
on. Rustvello therefore sends two OpenTelemetry events (OTLP log records with an
`eventName`) for each run, beside the task logs:

| `eventName`                   | When                                                            | Attributes                                                                         |
| ----------------------------- | --------------------------------------------------------------- | ---------------------------------------------------------------------------------- |
| `rustvello.workflow.started`  | The workflow's root task starts its first attempt.              | `rustvello.workflow.type`, `rustvello.workflow.id`                                 |
| `rustvello.workflow.finished` | The root invocation reaches `Success`, `Failed` or `Cancelled`. | the same two, and `rustvello.workflow.outcome`: `succeeded`, `failed`, `cancelled` |

- `rustvello.workflow.type` is the workflow's root task (for example
  `rust::shop.checkout`); `rustvello.workflow.id` is the root invocation id.
  A sub-workflow (a workflow task submitted inside another workflow) adds
  `rustvello.workflow.parent.id`. Both events also carry
  `telemetry.mapping.revision`. The finish has severity `ERROR` for `failed`,
  `WARN` for `cancelled` and `INFO` for `succeeded`.
- The events are not task logs: they have no `rustvello.event`, task or
  attempt attribute and no trace identity. The task logs `task.started`,
  `task.succeeded`, `task.failed` and the others are unchanged and still carry
  the workflow attributes of their task.
- **Once per run.** A retry or a recovered attempt of the root (attempt 1 or
  later) is the same run and sends no second start. The finish is sent by the
  one status write that succeeds: the status machine allows one final status
  per invocation, so a late attempt, a repeated cancel or a recovery pass gets
  its write refused and sends nothing (a cancel of a finished run reports
  `AlreadyFinal`). A run cancelled before it ever ran has a finish and no start.
  The exporter also drops a repeat of the same app, workflow id and change
  (counted in `duplicate_events`).
- A task inside a workflow sends no workflow event. A run refused by
  concurrency control (`ConcurrencyControlledFinal`) never started and sends
  none. Delivery is best effort like all telemetry: a process that dies between
  the status write and the event loses that event.
- They work through the same path for Rust and Python applications: the Python
  `App(otlp_endpoint=...)` sends them with no code change. A cancel is reported
  by the process that cancelled (its `rustvello.worker.*` resource attributes).
- Custom sinks: `EventEmitter::on_workflow_lifecycle` receives a
  `WorkflowLifecycleEvent`; return `true` from `wants_workflow_events` so
  Rustvello reads the workflow of a finished invocation for you (it reads
  nothing when no sink asks).

---

## Structured Logging

Rustvello introduces a unified logging format that produces consistent output
from both the Rust engine and Python task code. Text logs carry `[R]` or `[P]`
system tags; JSON logs use `"system": "rust"` or `"system": "python"`.

The dashboard's log explorer reads these structured logs for cross-entity highlighting.

For the full logging guide — unified format specification, JSON output schema,
configuration, and integration with ELK/Datadog/Loki — see {doc}`logging`.

### Quick Setup

For a Rust worker:

```bash
RUST_LOG=info cargo run --bin worker
```

For Python/pynenc:

```bash
PYNENC__LOGGING_LEVEL=info PYNENC__LOG_FORMAT=json pynenc --app=tasks.app runner start
```

The log explorer parses runtime context (`runner_id`, `worker_id`,
`invocation_id`, `task_id`) from either unified text or JSON logs.

---

## Security Notes

The monitoring dashboard is intended for internal/trusted networks. It does not
implement authentication by default. For production deployments:

- Bind to `127.0.0.1` and expose via a reverse proxy (nginx, Caddy) with authentication
- Or restrict network access to the monitoring port at the firewall/VPC level
- Run it read-only (`read_only=True` / `RUSTVELLO_MONITORING_READ_ONLY=1`) when
  more people than the operators can reach it

CSRF origin validation is enforced on all state-mutating routes.

```{toctree}
:hidden:
:maxdepth: 2

autoscaling
logging
triggers
```
