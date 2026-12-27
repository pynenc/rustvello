# Monitoring Dashboard

Rustvello ships a built-in web-based monitoring dashboard in the `rustvello-monitoring`
crate. It provides real-time visibility into invocations, runners, workers, workflows,
and task timelines — with no external dependencies beyond the Axum web server.

---

## Features

:::::{grid} 1 2 2 2
:gutter: 3

::::{grid-item-card} SVG Timeline
Visualizes invocation scheduling across runners and workers. Each runner lane shows
concurrent sub-lanes when tasks overlap, coloured by status (pending = orange, running
= green, success = grey). Workers appear as distinct sub-lanes under their parent runner.
::::

::::{grid-item-card} Log Explorer
Full-text search across structured logs. Cross-highlights related runners, workers, and
invocations when hovering a chip. Supports filtering by runner ID, worker ID,
invocation ID, task key, log level, and time range.
::::

::::{grid-item-card} Invocation Tables
Filterable tables for every invocation status. Drill into individual invocations to
see the full status history, call arguments, result, error, runner assignment, and
workflow parent/child relationships.
::::

::::{grid-item-card} Large Values
A large argument or result shows its size, digest, codec and a preview; the full
value loads only on request (`/payloads/<digest>`). `/payloads` shows what the
payload store holds. See {doc}`../payloads`.
::::

::::{grid-item-card} Workflow View
Parent-child invocation trees rendered as interactive family graphs. Useful for
debugging fan-out patterns and understanding orchestration chains.
::::

::::{grid-item-card} Trigger Evidence
Inspect emitted events, matched conditions, trigger-run participants, and the
invocations produced by a trigger. Event rows and details link into bounded
timeline windows and expose JSON/trace endpoints for script or agent debugging.
::::

::::{grid-item-card} OpenTelemetry
Attach `rustvello-otel` to export correlated task-attempt spans, lifecycle logs,
workflow run events, worker resources, and low-cardinality completion metrics over
OTLP/HTTP-Protobuf.
::::

::::{grid-item-card} Multi-App Support
A single monitoring server can observe multiple `RustvelloApp` instances. Switch between
apps from the navigation bar without restarting.
::::

:::::

---

### Waiting Workflows

A workflow that sleeps or waits for a signal holds no worker. Its stored status
is `Retry`, but it uses up no retry. The invocation page and the workflow page
say next to the status what it waits for:

- `Sleeping until 2026-01-15 14:00:00 UTC ("trial period"), since 2026-01-01 14:00:00 UTC`
- `Waiting for signal "approval", since 2026-01-01 14:00:00 UTC`

When the time is over but no worker has taken the workflow yet, they say
`Sleep "trial period" ended at ...; waiting for a worker`.

In the history, an entry made by a wait reads `Waiting`. If the workflow was also
really retried, past waits read `Retry` like the retries, because the stored
history does not tell them apart. The invocation lists show the stored status.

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

The page of a waiting run says so, since when, and when its turn comes. In the timeline this
wait has its own colour, apart from a run that waits for a worker or for a concurrency place.
The queue page counts these runs apart from the queued ones.

As JSON: `/api/rate-limits` (options `task_id`, `limit`, `offset`), `/api/rate-limits/key` for
one key with its starts, and `rate_wait` in the JSON of an invocation.

### Timeline Controls

The invocation timeline supports bounded time ranges, task filters, workflow type
and workflow ID filters, and an optional comma-separated invocation scope. The
scope is useful when following one workflow or a trigger-related set of
invocations without rendering unrelated history.

Filters live in a collapsed toolbar above the timeline so the plot keeps the
full page width. Runner labels use a dedicated left rail with a language badge,
a stable per-runner colour, and one compact metadata line. Lifecycle relation
paths stay subdued until their invocation is hovered or selected.

Use the zoom button in the timeline header, then drag across the SVG time axis
to open the selected range. The selection is converted to UTC and preserves the
active filters in the URL. Invocation and event detail links can also open a
focused bounded range around their recorded timestamps.

The timeline reads history through the backend's bounded time-range query and
loads complete histories only for invocations that intersect the visible range.
This preserves status transitions that cross the left edge while avoiding an
unbounded scan of old invocation histories.

### Task Occupancy Histograms

The timeline histogram counts invocations that occupied registered, pending,
or running states during each bucket. It is aligned to the timeline's UTC bounds
and plot margins. Its task table occupies the same left rail as the runner
descriptions, and both views share a linked vertical time cursor and synchronized
horizontal scrolling, so each bar sits below the corresponding execution period.
Bars are stacked by task type with a stable task legend shared across selected
workflow runs. Status checkboxes update the URL; hovering shows exact bounds,
category counts, and task counts; selecting a bar opens the invocation list with
matching custom time, status, workflow, task, and invocation filters.

Workflow detail pages render the latest three run histograms by default and
allow up to ten selected runs. The Log Explorer uses the same model for the
invocations resolved from a pasted log block. All three surfaces use complete
status histories and half-open occupancy intervals rather than counting starts
or completions. Bars are width-capped for dense ranges and show up to 12 task
types before aggregating the tail as neutral-grey `Other`.

Rustvello does not expose Pynenc's system-task or atomic-service visibility
toggles in this view because those are not separate invocation categories in
the Rustvello monitoring model. Atomic-service execution has its own dedicated
timeline view, and event/trigger evidence has dedicated list and detail views.

### Event Investigation

The Events page shows matched and triggered counts for the current page, emitter
attribution, row-level temporal shading, and timeline actions for each event or
trigger run. Details expose machine-readable investigation URLs:

- `/events/{event_id}/api` returns the event, related trigger runs, and useful
  dashboard links.
- `/events/{event_id}/trigger-runs` returns trigger-run evidence for the event.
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

// Wrap it in an AppInstance for the monitoring server
let instance = AppInstance {
    app_id: "my-app".into(),
    config: app.config.clone(),
    broker: app.broker(),
    orchestrator: app.orchestrator(),
    state_backend: app.state_backend(),
    trigger_store: app.trigger_manager().map(|manager| Arc::clone(manager.store())),
    payloads: Arc::clone(app.payloads()),
    task_ids: app.registered_task_ids(),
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
every request that changes data (purge, rerun, cancel answer 403) and hides
the purge buttons, so the monitor can be exposed to more people safely.
`/api/capabilities` reports `read_only`.

### Start-up check and `/health`

Before serving, the monitor reads every component once; a refused read fails
the start with the backend's own error (Python: `RuntimeError`; Rust:
`check_backends: false` in `MonitorConfig` skips it). `GET /health` (and
`/api/health`) returns the same report while serving: HTTP 200 when every
component answered, 503 otherwise, with one JSON body:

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
  "queues": { "default": 0, "hpa": 12 },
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
without a server, and `python -m rustvello.doctor module:app` prints it and
exits non-zero on a refused read (1) or no runners (2) ([CLI](../cli/index.md)).

### JSON API for scripts and agents

Everything the pages show is available as JSON; `GET /api/capabilities`
lists the routes:

| Route                                                          | Content                                                                                  |
| -------------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| `/api/runners`                                                 | Active runners: class, language, executor, host, pid, heartbeat age                      |
| `/api/invocations?status=Failed&task_id=...&limit=50&offset=0` | Invocations by status (newest first) with task id, timestamps and the investigation link |
| `/invocations/{id}/investigation`                              | One invocation: status, what it waits for, stored error, history, runners, workflow      |
| `/api/queues`                                                  | Queued invocations per declared queue                                                    |
| `/api/rate-limits`                                             | Rate limits per task and key: limit, starts used, runs waiting, next and last start      |
| `/api/config`                                                  | Effective `AppConfig`, backend implementations, registered tasks, `retention`            |
| `/api/health`                                                  | The health report above                                                                  |

---

## MonitorConfig

| Field            | Type         | Default          | Description                                                           |
| ---------------- | ------------ | ---------------- | --------------------------------------------------------------------- |
| `bind`           | `SocketAddr` | `127.0.0.1:8000` | Address and port to listen on                                         |
| `log_level`      | `String`     | `"info"`         | Monitoring server log level setting                                   |
| `read_only`      | `bool`       | `false`          | Refuse purge, rerun and cancel; also `RUSTVELLO_MONITORING_READ_ONLY` |
| `check_backends` | `bool`       | `true`           | Probe every backend before serving; a refused read is an error        |

---

## Adding to Cargo.toml

```toml
[dependencies]
rustvello-monitoring = "0.18"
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
rustvello = "0.18"
rustvello-otel = "0.18"
rustvello-monitoring = "0.18"
```

The exporter maps retries as sibling execution spans under the persisted W3C parent,
logs survive unsampled or incomplete spans, and completion metrics exclude invocation,
attempt, trace, span, and workflow IDs.

### Rate limit metrics

| Metric                                | Kind               | Meaning                                                     |
| ------------------------------------- | ------------------ | ----------------------------------------------------------- |
| `rustvello.rate_limit.delayed_starts` | Counter            | Runs that had to wait for a [rate limit](../rate-limits.md) |
| `rustvello.rate_limit.wait.duration`  | Histogram, seconds | How long they waited                                        |

The only attribute is the task, `rustvello.task.id`. The key is left out, because it would make
one series per customer.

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

For the Rust CLI:

```bash
RUST_LOG=info rustvello run --app-id my-app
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

logging
triggers
```
