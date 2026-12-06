# Workflows

Rustvello distinguishes ordinary distributed tasks from explicit workflow
roots. A top-level `#[rustvello::task]` has no workflow identity. A
`#[rustvello::workflow]` invocation defines a root whose identity is persisted
with its child invocations and replay data.

## Define a workflow

```rust
use rustvello::prelude::*;

#[rustvello::workflow]
fn prepare_order(order_id: String) -> RustvelloResult<String> {
    let mut root = WorkflowRoot::current()?;
    let run_id = root.uuid()?;
    let started_at = root.utc_now()?;
    Ok(format!("{order_id}:{run_id}:{started_at}"))
}
```

The macro generates `PrepareOrderTask` and `PrepareOrderParams`, as the task
macro does. It also marks the invocation as workflow-defining and guarantees
blocking execution, which allows the synchronous function to use persistent
deterministic operations safely.

## Identity rules

| Submission                    | Result                                          |
| ----------------------------- | ----------------------------------------------- |
| Ordinary task from top level  | No workflow membership                          |
| Workflow task from top level  | New root workflow                               |
| Ordinary task from a workflow | Member of the caller's workflow                 |
| Workflow task from a workflow | New subworkflow linked to the caller's workflow |

Only the defining invocation can obtain `WorkflowRoot`. An ordinary top-level
task receives `WorkflowMembershipRequired`; an ordinary child in a workflow
receives `WorkflowRootRequired`. Calling it outside runner execution receives
`WorkflowContextUnavailable`.

## Deterministic values

Keep one root handle for the ordered sequence of operations:

```rust
let mut root = WorkflowRoot::current()?;
let first = root.random()?;
let second = root.random()?;
let id = root.uuid()?;
```

Rustvello records values by workflow ID, operation type, and sequence. Replaying
the defining invocation in the same order returns the recorded values. Changing
operation order changes the replay contract, so treat that order as persisted
workflow behavior.

The `random_async`, `utc_now_async`, and `uuid_async` variants are for async
workflow bodies (`#[rustvello::workflow] async fn`, see
[Async tasks](async_tasks.md)) and for embedded async runtimes that establish an
invocation context. Synchronous workflow functions use the blocking methods.

## Python

Standalone Python has the same model. `@app.workflow` registers a workflow
root (blocking, like the Rust macro), and `rustvello.workflow_root()` inside its
body returns the `WorkflowRoot` handle with the same deterministic operations:

```python
from rustvello import App, workflow_root

app = App(backend="sqlite", db_path="./tasks.db")


@app.workflow
def prepare_order(order_id: str) -> str:
    root = workflow_root()
    return f"{order_id}:{root.uuid()}:{root.utc_now()}"
```

`random()`, `utc_now()` and `uuid()` are recorded by workflow ID, operation type
and sequence exactly as in Rust, and the identity rules above apply unchanged:
`workflow_root()` raises `RustvelloError` outside the invocation that defines
the workflow, including in an ordinary task the workflow submitted. Tasks
submitted from the workflow body join its workflow, and
`get_current_workflow_info()` returns the workflow ID, workflow type and parent
ID of the running invocation.

Workflows need a runner (`app.run()` or `python -m rustvello.worker`). With
`dev_mode_force_sync=True` the body runs inline without an invocation context,
so `workflow_root()` raises `RustvelloError` ("workflow context is unavailable").

Pynenc integration translates Pynenc's explicit workflow marker at the adapter
boundary. Rustvello does not reintroduce implicit roots or a Python
module-discovery layer to emulate that API.

Monitoring labels a defining invocation as **Workflow root**. Ordinary members
retain the workflow link without that label.

## Group, chain and chord

A workflow body that waits on `app.wait_results([...])` holds a worker slot
until every child finishes. A **join** does the same job without anyone
waiting: Rustvello stores it next to the invocations, and when the last member
reaches a final status (success, failure, cancellation) it submits the
callback once, with the results in member order. A join holds no worker slot.

```python
from rustvello import App

app = App(backend="sqlite", db_path="./tasks.db")


@app.task
def fetch_price(item: int) -> float: ...


@app.task
def total(results: list[float], currency: str) -> str:
    return f"{sum(results)} {currency}"


@app.task
def send_receipt(result: str, email: str) -> None: ...


prices = [fetch_price(item) for item in (1, 2, 3)]
handle = app.chord(
    prices, total, currency="EUR"
)  # = app.group(prices).then(total, currency="EUR")
handle.result(timeout=60)  # "… EUR"

app.chain(fetch_price(1), total, (send_receipt, {"email": "a@example.org"}))
```

- `app.group(invocations).then(callback, *, results_arg="results",
on_member_failure="fail", **extra_kwargs)` and `app.chord(...)` pass the
  member results as `results`.
- `app.chain(first, *steps, result_arg="result")`: each step is a task handle
  or `(handle, extra_kwargs)` and receives the previous result as `result`.
- `on_member_failure="fail"` (the default, as in Celery): a member that does
  not succeed fails the join, the callback never runs, and the handle's
  `result()` raises that member's error. With `"call"` the callback runs and
  receives `{"rustvello_error": {...}}` for that member (`is_member_error()`
  tells them apart).
- The handle has `join_id`, `invocation_id` (the final callback, known before
  it exists), `status` (`PENDING` until the callback is submitted) and
  `result(timeout=...)`.
- Inside a member, `app.current_invocation().group_id` is its join id.

Rust has the same API on the app:

```rust
let handle = app
    .group([a, b, c])
    .then(&total_task_id)
    .on_member_failure(JoinFailurePolicy::Call)
    .submit()
    .await?;
let raw_json = handle.result(&app, Duration::from_secs(60)).await?;
app.chain(first).then(&double_id).then(&send_receipt_id).submit().await?;
```

**When to use which.** Use a join when the callback only needs the results:
fan-out then sum, a pipeline of steps. Use a workflow body when the code
decides what to submit next from intermediate results, or needs the
deterministic `WorkflowRoot` values.

**Durability.** The join keeps the set of finished members, so a repeated
report changes nothing, and the callback's invocation id is derived from the
join id, so a repeated completion submits nothing twice. A member that finished
before the join was stored is counted when the join is stored. If a worker
dies between a member's final status and the callback submission, the
maintenance sweep that runs with recovery (every
`recovery_check_interval_seconds`) submits the callback once; a process kill
test covers each of those boundaries (`make test-fault`).

**Telemetry.** With OpenTelemetry export on, each workflow run (the root task
and everything it submits) sends two events, `rustvello.workflow.started` and
`rustvello.workflow.finished` with the outcome, so an alert can watch the run
and not each task. See [workflow run events](monitoring/index.md#opentelemetry-export).
