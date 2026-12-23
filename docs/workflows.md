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

## Saved steps

A **step** is a named piece of a workflow. Its result is saved when it
finishes. If the workflow is retried, or its worker dies and another one takes
over, the body runs again from the top, and finished steps return their saved
result instead of running.

````{tab} Python
```python
from rustvello import App, current_step, workflow_root

app = App(backend="sqlite", db_path="./tasks.db")


def charge_card(order_id: str, amount: int) -> str:
    return bank.charge(order_id, amount, idempotency_key=current_step().key)


@app.task
def ship_order(order_id: str) -> str: ...


@app.workflow(max_retries=3)
def place_order(order_id: str, amount: int) -> str:
    root = workflow_root()
    payment = root.step("charge", charge_card, order_id, amount)
    parcel = root.submit_step("ship", ship_order, order_id)  # a child task
    return f"{payment}:{parcel.result(timeout=60)}"
```
````

````{tab} Rust
```rust
#[rustvello::workflow(max_retries = 3)]
async fn place_order(order_id: String, amount: u64) -> RustvelloResult<String> {
    let root = WorkflowRoot::current()?;
    let payment: String = root
        .step_async("charge", |step| charge_card(&order_id, amount, step.key()))
        .await?;
    // `APP` is your own handle to the app, as for any child task.
    let app = APP.get().expect("app initialised");
    let params = ShipOrderParams { order_id: order_id.clone() };
    // A child task.
    let parcel = app.submit_step(&root, "ship", &ShipOrderTask::new(), params).await?;
    Ok(format!("{payment}:{}", parcel.wait(Duration::from_millis(50)).await?))
}
```
````

|                            | Python                                 | Rust                                          |
| -------------------------- | -------------------------------------- | --------------------------------------------- |
| Function, normal workflow  | `root.step(name, fn, *args, **kwargs)` | `root.step(name, \|step\| ...)`               |
| Function, `async` workflow | `await root.step_async(name, fn, ...)` | `root.step_async(name, \|step\| ...).await`   |
| Child task                 | `root.submit_step(name, task, ...)`    | `app.submit_step(&root, name, &task, params)` |

What to know:

- **A step can still run twice.** If the worker dies after the step's effect and
  before its save, the step runs again. No system can avoid that. The step's
  key (`current_step().key`, or `step.key()` in Rust) is the same every time, so
  pass it to the outside system as its idempotency key.
- **Steps are matched by order and name.** If the code changed and asks for
  another step than the saved one, the workflow fails with
  `WorkflowStepMismatch` and is not retried. You can add steps after the ones
  running workflows have already saved.
- **Arguments are checked too.** Python compares the arguments given to `step`.
  Rust cannot see inside a closure: use
  `step_with_input("charge", &(order_id, amount), |step| ...)` for the same
  check. Child tasks are always checked.
- **A failed step is not saved.** Its error reaches the body. Calling the step
  again, in the same attempt or in a retry, runs it again with the same key.
  "The same step" means the same name and arguments. Rust knows the arguments
  only with `step_with_input`: use it, or a name per item, for steps in a loop
  that catches errors, so that two items never share a key.
- **Put a fallback inside the step.** A body that catches the error and calls a
  step with another name can stop matching its saved steps later.
- **Steps can run at the same time** (`asyncio.gather`, `tokio::join!`). Create
  them in the same order every time.
- **No steps inside steps.** A step function cannot call `step`, `submit_step`,
  `uuid`, `random` or `utc_now`: they would be skipped once the step is saved.
- **Results** use the task serializer (JSON), and large ones go to the
  [payload store](payloads.md). In Python a result comes back as JSON gives it, on
  the first run too: a tuple is a list.
- A child task has its own retries and timeout. A step function has none.
- An old attempt that is still running, for example a timed-out function in its
  thread, cannot save steps once the next attempt has started.

SQLite and PostgreSQL guarantee this with a process-kill test at every
boundary. Redis and MongoDB are best effort; see the
[guarantee matrix](guarantees.md).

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
fan-out then sum, a pipeline of tasks. Use a workflow body when the code
decides what to submit next from intermediate results, or needs
[saved steps](#saved-steps) or deterministic `WorkflowRoot` values.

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
