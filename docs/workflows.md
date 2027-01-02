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
  `uuid`, `random`, `utc_now`, a sleep or a wait: they would be skipped once the
  step is saved.
- **Results** use the task serializer (JSON), and large ones go to the
  [payload store](payloads.md). In Python a result comes back as JSON gives it, on
  the first run too: a tuple is a list.
- A child task has its own retries and timeout. A step function has none.
- An old attempt that is still running, for example a timed-out function in its
  thread, cannot save steps once the next attempt has started.

SQLite, PostgreSQL, a MongoDB replica set and Redis guarantee this with a process-kill
test at every boundary. The other setups are best effort; see the
[guarantee matrix](guarantees.md).

## Sleep without a worker

A workflow can sleep for minutes or months. It holds no worker while it sleeps,
and the sleep survives restarts and crashes.

````{tab} Python
```python
from datetime import timedelta


@app.workflow
def trial(user_id: str) -> None:
    root = workflow_root()
    root.step("welcome", send_welcome, user_id)
    root.sleep("trial period", timedelta(days=14))
    root.step("reminder", send_reminder, user_id)
```
````

````{tab} Rust
```rust
#[rustvello::workflow]
async fn trial(user_id: String) -> RustvelloResult<()> {
    let root = WorkflowRoot::current()?;
    root.step_async("welcome", |_| send_welcome(&user_id)).await?;
    root.sleep_async("trial period", Duration::from_secs(14 * 86_400)).await?;
    root.step_async("reminder", |_| send_reminder(&user_id)).await
}
```
````

`sleep_until` takes a time instead of a duration. In Python, an `async def`
workflow uses `await root.sleep_async(...)` and `sleep_until_async`.

How it works: the workflow leaves its body at the sleep, and its worker takes other
work. When the time has come, the body runs again from the top: finished steps
return their saved results, the sleep returns at once, and the workflow goes on.

- **The code above a sleep runs again**, so put effects in steps.
- **Let the interruption pass.** The body is left with an exception,
  `WorkflowSuspended`. In Python `except Exception` does not catch it; do not
  use a bare `except:` or `except BaseException` around a sleep. `finally` and
  `with` blocks run each time. In Rust pass the error on with `?`. If a body
  hides it and returns a value, the value is dropped and the workflow waits.
- **The first call fixes the end.** Another duration in a later version of the
  code does not move a sleep that has started.
- **It never ends early.** It ends late when all workers are busy or stopped, or when
  the task's concurrency limit is full: a workflow that wakes up waits for its
  place and is never skipped.
- **It uses up no retry**, and `timeout` counts only the time in the body, from the
  start at each attempt.
- **One wait at a time.** A sleep cannot run beside other steps (`asyncio.gather`,
  `tokio::join!`) or inside one.
- **Status.** The stored status is `RETRY`. The [dashboard](monitoring/index.md) and
  `rustvello status` show "Sleeping until ...". `cancel` works as usual.
- For a short pause of a second or less, a normal `time.sleep` costs less.

## Wait for a signal

A signal is a named message to one workflow: an approval, a payment, an answer.
The workflow waits for it without a worker, and any process with the same backend
can send it.

````{tab} Python
```python
from rustvello import SignalTimeout


@app.workflow
def expense(report_id: str) -> str:
    root = workflow_root()
    root.step("ask", send_approval_request, report_id, root.uuid())
    try:
        answer = root.wait_signal("approval", timeout=timedelta(days=7))
    except SignalTimeout:
        return "expired"
    return "paid" if answer["ok"] else "refused"


workflow = expense("r-1")

# Anywhere else, for example in a web handler that knows the workflow's id:
app.send_signal(workflow.id, "approval", {"ok": True})
```
````

````{tab} Rust
```rust
#[rustvello::workflow]
async fn expense(report_id: String) -> RustvelloResult<String> {
    let root = WorkflowRoot::current()?;
    let week = Duration::from_secs(7 * 86_400);
    let ok: Option<bool> = root.wait_signal_async("approval", Some(week)).await?;
    Ok(match ok {
        Some(true) => "paid",
        Some(false) => "refused",
        None => "expired", // no signal in time
    }
    .into())
}

// Anywhere else:
app.send_signal(&workflow_id, "approval", &true).await?;
```
````

From a shell: `rustvello signal <id> approval '{"ok": true}' --db-path tasks.db`
([CLI](cli/index.md)).

- **A signal sent before the wait is kept.** The wait then returns at once.
- **One name, one signal.** Sending it again changes nothing, so a sender that is not
  sure can always repeat. `send_signal` returns `False` (`AlreadySent` in Rust)
  when the name was used before or the workflow has ended. To receive several,
  give each its own name: `item-1`, `item-2`.
- **The timeout counts from the first call**, and its result is saved: a signal that
  arrives later does not change it. Without a timeout, the wait has no end.
- All the points about [sleeps](#sleep-without-a-worker) apply to a wait too.

SQLite, PostgreSQL and a MongoDB replica set store a wait, or a signal, and the wake-up in
one transaction, and Redis in one script. A test kills the processes at every boundary.
On the other setups no sleeping or waiting workflow is lost, but a signal is best effort; see
the [guarantee matrix](guarantees.md).

**When you upgrade to 0.16**, start the first workflow that sleeps or waits after the
last old worker is gone. An old worker leaves a sleeping workflow alone, but if it
picks one up when it wakes, it fails it, like any task whose code it does not have.
The same is true when you go back to an old release.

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

Workflows need a runner (`app.run()` or `python -m rustvello.worker`). For tests,
`dev_mode_force_sync=True` runs the body once, inside the call: steps run and are
not saved, a sleep ends at once, and `wait_signal` raises `RustvelloError`.

Workflows work the same in threads (`--workers N`) and in worker processes
(`--processes N`), with two things to know about processes:

- They need a database backend. The memory backend cannot be shared between
  processes, so there `workflow_root()` raises `ConfigurationError`.
- A process that dies in the body, for example killed for its memory use, is a
  failed attempt (`WorkerProcessCrashed`). Set `max_retries` so that the workflow
  runs again; its finished steps return their saved results.

[Pydantic AI agents](pydantic_ai.md) can run in a workflow with every model request
and tool call saved as a step.

```{toctree}
:hidden:

pydantic_ai
```

Pynenc integration translates Pynenc's explicit workflow marker at the adapter
boundary. Rustvello does not reintroduce implicit roots or a Python
module-discovery layer to emulate that API.

Monitoring labels a defining invocation as **Workflow root**. Ordinary members
retain the workflow link without that label.

## Tasks that wait for other tasks

To run tasks one after another, write it as plain code: submit, wait, submit the
next one with the result.

```python
from rustvello import App

app = App(backend="sqlite", db_path="./tasks.db")


@app.task
def fetch_price(item: int) -> float: ...


@app.task
def send_receipt(amount: float, email: str) -> str: ...


@app.workflow
def checkout(items: list[int], email: str) -> str:
    prices = app.wait_results([fetch_price(item) for item in items], timeout=60)
    return send_receipt(sum(prices), email).result(timeout=30)
```

This works in any task, not only in a workflow, with `result()`, `result_async()`
and `wait_results()`, and in Rust with `handle.wait(..)`. The store tells the waiting side when the run
ends. `poll_interval` (the value that `wait` takes) is only the longest time between two looks.

**Waiting does not block the children.** `num_workers` (or `num_processes`) says how
many tasks run at once. A task that waits keeps its place, so its worker lends it one
extra slot. The slot runs what the task waits for, or else another run that somebody
waits for, never new work. So a worker with 2 slots finishes 100 parents that all wait
for children.

- A child that waits for its own children gets a lent slot too. With tasks that wait
  for tasks three levels deep, a worker has about 3 times `num_workers` tasks open, but
  only about `num_workers` of them compute.
- `max_lent_slots` is the most a worker lends: 256 with threads, 4 times
  `num_processes` with processes, where each slot is one more Python interpreter. See
  [Configuration](configuration/index.md#tasks-that-wait-for-other-tasks).
- The `timeout` of the parent includes the time it waits. When it ends or the parent is
  cancelled, the wait stops and the children go on.
- A worker that shuts down still runs the children its open tasks wait for.

**What can still wait for ever**, or rather until the `timeout`:

- **No worker serves the child.** A child runs only on a worker of its own queue and
  language, also when somebody waits for it.
- **Parent and child share a `running_concurrency` limit** with
  `on_concurrency_limit="wait"`, for example a task with limit 1 that calls itself. The
  child gets its place when the parent ends. The worker logs a warning.
- **Two tasks wait for each other.** A task that waits for itself gets an error at once.
- **A loop of your own that reads `status`.** The worker cannot see that it waits; use
  one of the calls above.

With RabbitMQ, a child that is retried needs a free normal slot, because RabbitMQ cannot
hand out one chosen message.

## `then` and `when_all`: run a task after others

A task that only needs the results of others does not have to be waited for. Say what comes
next when you submit; Rustvello stores it in the database and starts it when the runs before
it have succeeded. No worker waits in between, not even for hours.

```python
from rustvello import App

app = App(backend="sqlite", db_path="./tasks.db")


@app.task
def fetch_price(item: int) -> float: ...


@app.task
def add_tax(price: float, rate: float = 0.2) -> float: ...


@app.task
def add_up(prices: list[float]) -> float:
    return sum(prices)


@app.task
def send_receipt(amount: float, email: str) -> None: ...


# One after the other: add_tax(<the price>), then send_receipt(<that result>, email=...)
receipt = fetch_price(1).then(add_tax).then(send_receipt, email="a@example.org")
receipt.result(timeout=60)

# After several: add_up([price 1, price 2, price 3])
total = app.when_all([fetch_price(item) for item in (1, 2, 3)]).then(add_up)
```

- **The result goes to the first free parameter** of the next task: the first one you give
  no value. `into="rate"` names another one. After `when_all` it is the list of results, in
  the order of the runs.
- **`then` returns a run like any other**, at once. Its `status` is `PENDING` until it
  starts. You can wait for it, cancel it, give its id to another process, pass it to
  `when_all`, or go on with `then`.
- **Several steps in one call** are stored in one write:
  `price.then(add_tax, (send_receipt, {"email": "a@example.org"}))`. Each separate `.then()`
  is a write of its own, so if your process dies between two of them, the later one is lost.
- **Two steps after the same run** both start: `price.then(add_tax)` and
  `price.then(log_price)`.

**When a run fails**, or is cancelled, nothing after it runs. Those steps end as `FAILED`, and
their `result()` raises the first error, with the name of the task that failed. To call the
task anyway, use `app.when_all(runs, on_failure="call")`: in the place of a missing result it
gets `{"rustvello_error": {...}}`, which `is_run_error(value)` recognises.

**Cancelling a step** that has not started stops that step and what comes after it. The runs
before it go on.

In Rust:

```rust
let receipt = app
    .then(&price, &add_tax_id)
    .then(&send_receipt_id)
    .args(email)
    .submit()
    .await?;
let total = app.when_all(&prices).then(&add_up_id).submit().await?;
let sum: f64 = total.typed::<f64>().wait(Duration::from_millis(50)).await?;
```

The first free parameter is known for tasks written with `#[rustvello::task]`. For others, and
for tasks of another language, name it with `.into_arg("price")`.

**Which one to use.** Start with [plain code](#tasks-that-wait-for-other-tasks). It can decide
what to submit next, and in a workflow it can use [saved steps](#saved-steps), sleeps and
signals. Use `then` and `when_all` when the next task is known from the start and nothing
should wait for it.

**After a crash.** The next step starts once, whatever dies. Its id is known from the start,
so starting it twice changes nothing. If a worker dies between the end of a run and the start
of the next step, the recovery that workers run every `recovery_check_interval_seconds`
starts it. Tests kill a process at each of those points (`make test-fault`).

**Telemetry.** With OpenTelemetry export on, each workflow run (the root task
and everything it submits) sends two events, `rustvello.workflow.started` and
`rustvello.workflow.finished` with the outcome, so an alert can watch the run
and not each task. See [workflow run events](monitoring/index.md#opentelemetry-export).
