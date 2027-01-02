---
name: rustvello
description: Build, run and debug Rustvello task queues from Python (and Rust). Covers setting up an app on SQLite, sync and async tasks with retries, backoff, timeouts and cancellation, concurrency limits, rate limits, tasks that run after others (then, when_all), running workers, submitting and waiting, idempotent (keyed) submission, cron triggers, choosing a backend from the guarantee matrix, and investigating a failed invocation through /api/capabilities and investigation reports. Use when code imports rustvello or the rustvello crate, or when asked to add, run or debug background tasks in a project that uses it.
license: MIT
metadata:
  rustvello-version: "0.21"
---

# Rustvello

Rustvello is a task queue with a Rust core and Python bindings: producers
submit invocations of registered tasks to a shared backend, and workers execute
them. Every example in `examples/` runs in CI against the released wheel, so
the calls shown here exist in the version below.

## Requirements

- `rustvello` **0.21.x** (`pip install "rustvello>=0.21,<0.22"`), CPython 3.12+.
  Check with `python -c "import rustvello; print(rustvello.__version__)"`.
- SQLite needs nothing else. Other backends need their server (PostgreSQL,
  Redis, MongoDB, RabbitMQ).
- Optional: the Rust CLI (`cargo install rustvello-cli`) for `rustvello
investigate|status|list|cancel` against a SQLite file or a Celler store.

## How it fits together

- `App(app_id=..., backend="sqlite", db_path=...)` holds the backend. Every
  process of one application (producers and workers) must use the **same
  `app_id` and the same backend** (for SQLite, the same file path).
- `@app.task` registers a function under `python::<module>.<name>`. A worker
  runs a task only if it imported that module under the same name, so put
  tasks in an importable module (not only in `__main__` when a worker process
  runs them).
- Calling a task submits it and returns an `Invocation` at once.
  `invocation.result(timeout=...)` waits until a worker finishes it.
  Arguments and results are JSON (dicts, lists, str, int, float, bool, None).
  Large values are fine: from 64 KiB they are compressed and stored once in
  the backend, up to `max_payload_size` (1 GiB by default).
- Nothing runs unless a worker runs: `app.run()` in-process, or
  `python -m rustvello.worker module:app` as its own process.
- Execution is **at least once**: a retry re-runs the whole body. Give external
  side effects an idempotency key, for example
  `app.current_invocation().invocation_id` (stable across retries). To make a
  repeated _submission_ (a client retrying a request) create one invocation,
  submit with a key: `task.submit_with_key(request_id, **kwargs)` (section 1).

## 1. Set up an app, define tasks, run a worker, submit and wait

<!-- readme-example: skills/rustvello/examples/quickstart.py -->

```python
"""Set up an app on SQLite, define a sync and an async task, run a worker, submit and wait."""

import asyncio
import os
import tempfile

from rustvello import App

# Producers and workers share one backend. SQLite needs no server; use a file
# path every process can reach (never ":memory:" when a worker runs elsewhere).
DB = os.path.join(tempfile.mkdtemp(), "tasks.db")
app = App(app_id="quickstart", backend="sqlite", db_path=DB)


@app.task
def add(x: int, y: int) -> int:
    return x + y


@app.task(timeout=10)  # an async body is cancelled at its next await on timeout
async def slow_double(x: int) -> int:
    await asyncio.sleep(0.1)
    return 2 * x


if __name__ == "__main__":
    app.run(block=False)  # worker in a background thread; production: its own process
    try:
        invocation = add(1, 2)  # submits and returns at once
        print("invocation id:", invocation.id)
        assert invocation.result(timeout=30) == 3  # blocks until a worker finishes it
        assert slow_double(21).result(timeout=30) == 42
        # submit many, then wait for all of them in one loop
        results = app.wait_results([add(i, i) for i in range(5)], timeout=30)
        assert results == [0, 2, 4, 6, 8]
        print("ok", results)
    finally:
        app.stop()
```

Many tasks at once: `add.submit_many([{"x": 1, "y": 2}, {"x": 3, "y": 4}])`
returns the invocations in order. On SQLite, PostgreSQL and a MongoDB replica set 500 tasks or
fewer are all submitted or none (Rust: `submit_many`, `submit_many_calls`).

Other ways to wait: `await invocation.result_async(timeout=...)` inside async
code; `invocation.status` for a non-blocking check. For unit tests without a
worker, `App(dev_mode_force_sync=True)` (or `RUSTVELLO__DEV_MODE_FORCE_SYNC=true`)
runs tasks inline in the caller.

### Submit at most once per request (idempotency key)

`examples/idempotent_submit.py` runs this with a keyed side effect.

```python
invocation = add.submit_with_key("request-42", x=1, y=2)  # id = InvocationId.from_key(task key, key)
again = add.submit_with_key("request-42", x=1, y=2)  # same key, same arguments: same invocation
assert str(again.id) == str(invocation.id)  # compare ids as strings
```

- Needs SQLite, PostgreSQL, a MongoDB replica set or Redis (others refuse keyed
  submission). The same
  key with other arguments raises.
- Use it from the top-level client (a web handler, a retry loop around the
  submit call). Inside a task, key the side effects with
  `app.current_invocation().invocation_id` instead.
- The key deduplicates submissions only: the body still runs at least once.
- Rust: `app.submit_call_with_key(key, &MyTask::new(), params, None)`;
  `InvocationId::from_key(task_id, key)` derives the same id in both languages.

## 2. Run a worker as its own process

The production shape: an application module (`examples/tasks.py`) imported by
both the worker and the producers, and a worker started with
`python -m rustvello.worker tasks:app`. `examples/worker_process.py` starts
one, submits three invocations from another process and stops the worker with
SIGTERM (running tasks finish first).

```bash
python -m rustvello.worker myproject.tasks:app                 # in-process worker threads
python -m rustvello.worker myproject.tasks:app --processes 8   # CPU-bound Python: one interpreter each
python -m rustvello.worker myproject.tasks:app --queues fast   # only these queues
python -m rustvello.worker myproject.tasks:app --no-triggers   # do not evaluate triggers here
```

## 3. Retries, backoff and timeouts

`examples/retries_timeouts.py` shows a task retried only for
`ConnectionError` with backoff, an async task that exceeds its deadline, and
how failures surface to the producer.

| `@app.task(...)` option            | Default                | Meaning                                                             |
| ---------------------------------- | ---------------------- | ------------------------------------------------------------------- |
| `max_retries`                      | `0`                    | Retries after the first failed attempt                              |
| `retry_for=(ConnectionError, ...)` | `()` = every exception | Exception classes that may retry (the classes and their subclasses) |
| `retry_delay` (s)                  | `0`                    | Delay before the first retry; `0` retries at once                   |
| `retry_backoff`                    | `2.0`                  | Growth factor per retry                                             |
| `retry_max_delay` (s)              | `300`                  | Cap of the delay                                                    |
| `retry_jitter`                     | `"equal"`              | `"equal"`, `"full"` or `"none"`                                     |
| `timeout` (s)                      | `None`                 | Deadline of **one attempt**: raises `TaskTimeoutError` in the body  |
| `timeout_grace` (s)                | `10`                   | Then the attempt is abandoned (threads) or its process killed       |
| `retry_on_timeout`                 | `True`                 | Whether a timed-out attempt may be retried                          |
| `max_recoveries`                   | config (`3`)           | Re-runs after the worker died; `0` never re-runs                    |

- The backoff wait is stored in the backend, not slept in a worker, on every
  built-in backend. On RabbitMQ a delay rounds up to the next step of a √2
  scale (never early, at most about 41 % late).
- On timeout `TaskTimeoutError` is raised
  inside the body, so it can clean up. After `timeout_grace` the attempt is
  abandoned, or its process killed with `--processes N`. In threads the
  exception cannot interrupt a blocking C call: use `--processes N` for work
  that must really stop.
- From the body, `raise rustvello.Retry(delay=..., max_retries=..., carry=..., exc=...)`
  retries this call with its own delay and budget. `carry` is a JSON value the
  next attempt reads as `app.current_invocation().carry`; the arguments never
  change.

### Concurrency limits

```python
@app.task(running_concurrency=1, on_concurrency_limit="wait")  # one at a time, others queue up
def rebuild_index() -> None: ...
```

- `on_concurrency_limit="skip"` (default) drops a run that finds the limit
  full; `"wait"` parks it, and the run that frees the place wakes the next one
  in arrival order.
- The limit counts the task's own PENDING and RUNNING invocations; no lock
  expiry is needed (a hung run frees its place at `timeout`, a dead worker's
  at recovery).

### Rate limits

```python
@app.task(rate_limit="10/m")  # at most 10 starts per minute, all workers together
def call_partner(order_id: str) -> None: ...


@app.task(rate_limit="10/m", rate_limit_by="keys", key_arguments=["customer_id"])
def sync_orders(customer_id: int) -> None: ...  # 10 per minute for each customer
```

- The format is `"<whole number>/<s, m, h or d>"`. A run over the limit waits in the
  database, in order, and holds no worker; it is not dropped.
- `rate_limit_burst` (default: one second's worth, at least 1) is how many may start at once
  after a quiet time. `10/m` with burst 1 starts one run every 6 seconds.
- Every start counts: also a retry, and a run recovered after a crash.
- `result(timeout=...)` includes the wait for the limit: give it enough time.
- `running_concurrency` limits how many run at once, not how often they start. When a
  service answers 429, raise `Retry(delay=...)`; that delays only this run.
- `rate_limit_by="keys"` cannot be combined with `concurrency="task"`.

### Run a task after others: `then` and `when_all`

```python
receipt = fetch_price(1).then(add_tax).then(send_receipt, email="a@example.org")
total = app.when_all([fetch_price(n) for n in range(10)]).then(add_up)
receipt.result(timeout=60)
```

- The next step is stored in the backend; no worker slot waits for it.
- The result goes to the first parameter of the next task without a value, or to
  the one named with `into="price"`. After `when_all` it is a list, in order.
- `then` returns a normal invocation: `result()`, `status`, `cancel()`, `then()`.
- If a run fails, nothing after it runs, and `result()` raises the first error.
  `app.when_all(runs, on_failure="call")` calls the task anyway;
  `rustvello.is_run_error(value)` tells an error from a result.
- `run.then(a, (b, {"rate": 0.2}))` stores several steps in one write.
- Use an `@app.workflow` body instead when the next step depends on the results.

### Test code that calls tasks

With `RUSTVELLO__DEV_MODE_FORCE_SYNC=true` (or `App(dev_mode_force_sync=True)`) a
task runs at once in the test, with no worker. Replace a task that must not run,
or that is written in another language:

```python
with app.mock(fetch_price, returns=42) as calls:
    assert checkout("sku-1") == 42
assert calls == [{"sku": "sku-1"}]
```

`raises=ValueError("no price")` makes it fail; a function as second argument answers
by the arguments. Do not use `unittest.mock` on a task: its return value is a run,
not the result.

### Saved steps in a workflow

```python
from rustvello import current_step, workflow_root


def charge(order_id: str) -> str:
    # current_step().key is the same on every attempt: use it as idempotency key
    return bank.charge(order_id, idempotency_key=current_step().key)


@app.workflow(max_retries=3)
def place_order(order_id: str) -> str:
    root = workflow_root()
    payment = root.step("charge", charge, order_id)  # not run again once saved
    parcel = root.submit_step("ship", ship_order, order_id)  # a child task
    return f"{payment}:{parcel.result(timeout=60)}"
```

In an `async def` workflow use `await root.step_async(...)`. Steps are matched
by order and name: changing them under a running workflow fails it with
`WorkflowStepMismatch`. No steps, waits, `uuid()`, `random()` or `utc_now()`
inside a step function.

### Sleep, or wait for a person

```python
from datetime import timedelta
from rustvello import SignalTimeout, workflow_root


@app.workflow
def expense(report_id: str) -> str:
    root = workflow_root()
    root.step("ask", send_approval_request, report_id)
    try:
        answer = root.wait_signal("approval", timeout=timedelta(days=7))
    except SignalTimeout:
        return "expired"
    root.sleep("cooling-off period", timedelta(hours=1))
    root.step("pay", pay, report_id)
    return f"paid, approved by {answer['by']}"


# From any process with the same backend; the first signal with a name counts:
app.send_signal(workflow_id, "approval", {"by": "ana"})
```

A wait holds no worker, survives crashes and uses up no retry. The body is left
with `WorkflowSuspended` and runs again from the top when the wait is over, so put
every effect in a step and never catch `BaseException` around a wait. In an
`async def` workflow use `await root.sleep_async(...)` and
`await root.wait_signal_async(...)`. With `app.run(num_processes=...)` a workflow
needs a database backend, not memory. The stored status of a waiting workflow is `RETRY`;
`rustvello status <id>` and the dashboard say what it waits for.

### Pydantic AI agents

`pip install "rustvello[pydantic-ai]"`, then
`Agent(model, name="support", capabilities=[RustvelloDurability()])` from
`rustvello.pydantic_ai`. Run it in the body of an `@app.workflow`: finished model
requests and tool calls are saved steps and are not repeated after a crash.

## 4. Cron and interval triggers

`examples/cron_trigger.py`:

```python
app.trigger(write_report).on_cron("*/5 * * * *").register()  # every 5 minutes
app.trigger(write_report).on_cron("0 0 3 * * *").with_args(kind="daily").register()  # 03:00:00
app.trigger(write_report).on_interval(300).register()  # every 300 s
```

- 5 fields = standard minute cron; 6 fields = seconds first.
- `register()` stores the trigger in the backend at once; call it at import
  time of the app module. Registering the same trigger again is a no-op.
- A running worker (not started with `--no-triggers`) evaluates triggers every
  few seconds; each slot fires once even with several workers.
- `on_cron(..., skip_if_running=True)` / `on_interval(..., skip_if_running=True)`
  skips a firing while the previous run of the task is still pending or
  running.
- Triggers target Python tasks of this app; `with_args(...)` values must be
  JSON.

## 5. Cancellation

`examples/cancel.py`:

```python
invocation.cancel()  # True if this call cancelled it, False if already final
app.cancel(invocation)
```

Queued or backing-off invocations never run. A running attempt is abandoned
within about a second (async bodies stop at their next `await`; sync bodies
keep running but their result is discarded). `result()` then raises
`rustvello.InvocationCancelledError`. Work already done is not undone.

## 6. Choose a backend

| Need                                  | Use                                                                                         |
| ------------------------------------- | ------------------------------------------------------------------------------------------- |
| One machine, durable, no server       | `backend="sqlite"` (a file on local disk, WAL)                                              |
| Several machines, durable             | `backend="postgres"`                                                                        |
| Tests, throwaway scripts              | `backend="memory"` (nothing survives the process)                                           |
| MongoDB already in place              | `backend="mongo"`; as a replica set it has every guarantee                                  |
| Redis / RabbitMQ already in place     | allowed; no accepted run is lost there either, but several other guarantees are best effort |
| A store without a server, for a trial | `backend="celler"`, optional and new: not yet used in production, never pick it unasked     |

Only SQLite, PostgreSQL and MongoDB as a replica set carry every guarantee (atomic publication, trigger
atomicity, stale-owner recovery, ordering, durability), each proven by
process-kill tests. Finished invocations are purged after 7 days by default
(`auto_final_invocation_purge_hours`; `0` keeps them). Print the matrix of the installed version, or
filter it by what you need:

```bash
python scripts/guarantees.py
python scripts/guarantees.py --need delayed_retry durability
```

The same data is served by a running monitor at `/api/capabilities`
(`guarantees.active` for the app's backend, `guarantees.matrix` for all).

## 7. Investigate a failed invocation

`examples/investigate_failure.py` runs the whole flow. With an invocation id:

1. If a monitor runs (`app.start_monitor(port=8000)`), start with
   `GET /api/capabilities`: it names the app, the investigation routes, the
   page sizes and the backend's guarantees. Check `schema_version`.
2. `GET /invocations/<id>/investigation`: status, ordered history (every
   `RETRY`, runner handoff and final status), runner contexts, registration
   runner, parent and workflow, and integrity flags.
3. Without a monitor, on SQLite:
   `python scripts/investigate.py <id> --db-path ./app.db --app-id <app_id>`
   (only reads), or `rustvello investigate <id> --app-id <app_id> --db-path ./app.db --format json`.
4. The producer side: `invocation.result()` raises `RuntimeError("Task failed:
<ErrorType>: <message>")`; read `ErrorType` first (table below).

The runner that registered an invocation is not necessarily the worker that ran
it; compare the history rows before concluding. The repository's `AGENTS.md`
has recipes for timelines, workflows and triggers.

## Errors and what to do

| You see                                              | Meaning                                                             | Do                                                                                                                                       |
| ---------------------------------------------------- | ------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `TimeoutError: Invocation … still PENDING after 30s` | No worker picked it up                                              | Start a worker for the same `app_id` and backend; check the worker imported the task's module under the same name and consumes its queue |
| `RuntimeError: Task failed: TaskTimeoutError: …`     | An attempt exceeded `timeout`                                       | Raise `timeout`, make the body `async def` or split the work                                                                             |
| `RuntimeError: Task failed: <YourError>: …`          | The task raised after all allowed retries                           | Fix the cause; add the class to `retry_for` only if a retry can succeed                                                                  |
| `InvocationCancelledError`                           | Someone cancelled it                                                | Not an error of the task; check who cancelled before resubmitting                                                                        |
| `ValueError` from `register()` / `on_cron()`         | Invalid cron expression or a foreign task                           | Fix the expression (5 or 6 fields)                                                                                                       |
| `PayloadTooLargeError`                               | An argument or result is over `max_payload_size` (1 GiB by default) | Pass a reference (a file path, an object key) instead of the data, or raise the limit                                                    |
| Status stays `RETRY`                                 | Waiting for its backoff                                             | Expected; the not-before time is in the backend                                                                                          |
| Status stays `REGISTERED` although workers are idle  | The task may have a `rate_limit` and others are before it           | Look at `app.rate_limits()` or `/api/rate-limits`: `waiting` and `last_start`                                                            |

## Safe to run without asking

- `python examples/*.py` from this skill (temporary SQLite files only)
- `python scripts/guarantees.py`, `python scripts/investigate.py …`
- `GET` requests to a monitor (`/api/capabilities`, `/invocations/<id>/investigation`, `/invocations/<id>/history`)
- `rustvello investigate|status|list … --db-path …`

## Never do without the owner's approval

- `app.purge()` or `rustvello purge`: deletes every queued invocation, state and trigger.
- Delete or overwrite a production database file, or point an example at it.
- `cancel` production invocations, or start a worker against a production backend.
- Print or commit connection strings with passwords (`postgres_url`, `redis_url`, `mongo_url`).

## Rust

The same model in Rust: `#[rustvello::task(max_retries = 3, retry_delay_ms = 500,
timeout_ms = 10_000)]` on a `fn` or `async fn`, `Rustvello::builder().app_id("my-app").sqlite(db, "my-app").auto_discover_tasks().build().await?`,
`app.call(&MyTask::new(), MyTaskParams { … }).await?`, then
`invocation.wait_timeout(...)`, a worker from `.into_runner()`, cancellation
with `app.cancel(&id).await?`, and triggers with
`TriggerBuilder::new().on_cron("*/5 * * * *")?.build_and_register(&task_id, &store)`.
The runnable Rust quick start is `crates/rustvello/examples/readme_quickstart.rs`
in the repository (run in CI with the README examples).
