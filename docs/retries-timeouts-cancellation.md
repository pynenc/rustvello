# Retries, timeouts and cancellation

This page describes how a failed attempt is retried after a delay, how an
attempt that runs too long is stopped, and how a user cancels an invocation.
It also covers what each of these does to side effects your task already
performed.

All three features are off by default. A task configured as before this page
existed behaves the same: failed attempts retry immediately (when
`max_retries` allows), and attempts have no deadline.

## Retry backoff

A task retries a failed attempt when `max_retries` allows it and the error
matches `retry_for_errors` (an empty list matches every error; see
[Which errors retry](#which-errors-retry)). The retry policy decides **when**
the retry runs:

| Option (Rust `TaskConfig` / macro) | Python `@app.task` | Default   | Meaning                                                   |
| ---------------------------------- | ------------------ | --------- | --------------------------------------------------------- |
| `retry_delay_ms`                   | `retry_delay` (s)  | `0`       | Delay before the first retry; `0` retries at once         |
| `retry_max_delay_ms`               | `retry_max_delay`  | `300000`  | Cap of the delay before jitter (5 minutes)                |
| `retry_backoff`                    | `retry_backoff`    | `2.0`     | Growth factor per retry (values below `1.0` act as `1.0`) |
| `retry_jitter`                     | `retry_jitter`     | `"equal"` | `"equal"`, `"full"` or `"none"`                           |

For retry number `n + 1` (after `n` earlier retries) the delay is:

```text
d = min(retry_max_delay, retry_delay * retry_backoff^n)

none:  d
full:  uniform in [0, d]
equal: d/2 + uniform in [0, d/2]      (default)
```

**Why equal jitter is the default.** Full jitter spreads retries best, but it
can pick a delay near zero, so a configured 30-second delay may turn into
an immediate retry. Equal jitter keeps at least half of the computed delay and
still spreads the retries of many invocations that failed together.
"Decorrelated" jitter is not offered: each delay depends on the previous
random delay, so Rustvello would have to store per-invocation state.

````{tab} Rust
```rust
#[rustvello::task(
    max_retries = 5,
    retry_for_errors = ["ConnectionError"],
    retry_delay_ms = 500,
    retry_max_delay_ms = 60_000,
    retry_backoff = 2.0,
    retry_jitter = "equal",
)]
fn fetch(url: String) -> RustvelloResult<String> {
    // ...
}
```
````

````{tab} Python
```python
@app.task(
    max_retries=5,
    retry_for=(ConnectionError,),
    retry_delay=0.5,
    retry_max_delay=60,
    retry_backoff=2.0,
    retry_jitter="equal",
)
def fetch(url: str) -> str: ...
```
````

The same fields can be set in TOML (`[tasks.<name>]`, `[task_defaults]`) and
through environment variables such as `RUSTVELLO__TASK__FETCH__RETRY_DELAY_MS`,
`RETRY_MAX_DELAY_MS`, `RETRY_BACKOFF`, `RETRY_JITTER`, `TIMEOUT_MS`,
`RETRY_ON_TIMEOUT`, `TIMEOUT_GRACE_MS` and `MAX_RECOVERIES`.

### Which errors retry

Names in `retry_for_errors` match **exactly**; `Error` does not match
`ValueError`.

- Python: `retry_for=(ValueError,)` stores each class's `__qualname__`. An
  exception matches when its class or one of its parent classes is listed, so
  a subclass of `ValueError` retries and an unrelated `MyValueErrorish` does
  not. In TOML or environment variables, write the same names (`ValueError`,
  `Outer.Inner` for a nested class).
- Rust: the error's type name (`error_type` of `RustvelloError::TaskExecution`)
  must equal a listed name. A timeout's type is `TaskTimeoutError`.

### Asking for a retry from the task: `Retry`

A task body can ask for a retry itself, with its own delay, budget and a
value for the next attempt. Raising `Retry` always asks for a retry, whatever
`retry_for` says.

````{tab} Python
```python
from rustvello import Retry

@app.task(max_retries=10)
def sync_account(account: str) -> int:
    cursor = (app.current_invocation().carry or {}).get("cursor", 0)
    try:
        cursor = fetch_pages(account, cursor)
    except RateLimited as exc:
        raise Retry(delay=exc.retry_after, carry={"cursor": cursor}, exc=exc) from exc
    return cursor
```
````

````{tab} Rust
```rust
use rustvello::prelude::*;
use rustvello::Retry;

#[rustvello::task(max_retries = 10)]
async fn sync_account(account: String) -> RustvelloResult<u64> {
    let ctx = get_invocation_context().expect("runs in a worker");
    let cursor = ctx.retry_carry().await?.and_then(|c| c["cursor"].as_u64()).unwrap_or(0);
    match fetch_pages(&account, cursor).await {
        Ok(done) => Ok(done),
        Err(Paused { cursor, retry_after }) => Err(Retry::new()
            .delay(retry_after)
            .carry(serde_json::json!({ "cursor": cursor }))
            .into()),
    }
}
```
````

| Python `Retry(...)` | Rust `Retry::new()...` | Meaning                                                                                 |
| ------------------- | ---------------------- | --------------------------------------------------------------------------------------- |
| `delay` (s)         | `.delay(Duration)`     | Wait before the next attempt, instead of the task's backoff                             |
| `max_retries`       | `.max_retries(n)`      | Retry budget for this decision, compared with the retries already made                  |
| `carry`             | `.carry(json)`         | JSON value the next attempt reads                                                       |
| `exc`               | `.failure(type, msg)`  | Error stored when the budget is used up; without it the error is `RetryBudgetExhausted` |

The budget is the task's `max_retries` unless the `Retry` gives its own, so
with the default `max_retries = 0` a `Retry` without `max_retries` fails at
once with `RetryBudgetExhausted`.

**The carry.** The next attempt reads it as `app.current_invocation().carry`
(Python) or `ctx.retry_carry().await` (Rust); it is `None` until a `Retry`
sets one. Each `Retry` replaces it (a `Retry` without carry clears it); an
ordinary failure that retries leaves it as it is. It is stored in the state
backend (all backends) before the retry is recorded, so it survives a crash of
the next attempt's worker. If the worker dies between the two writes, the
recovered run already sees the new carry
(`crates/rustvello/tests/kills/retry_carry_kill.rs`). The monitor's
`/invocations/{id}/investigation` shows it as `retry_carry`.

**A service that answers 429 (too many requests).** `Retry(delay=...)` with the time the
service gives is right for the run that was refused, and it uses up a retry. To stay under
a quota you know, for all runs and all workers, set a [rate limit](rate-limits.md) as well.
Each attempt of a task with a rate limit counts as a start, so a retry that is due may wait
a little longer.

The arguments of a retry never change: they are the invocation's identity
(call id, concurrency and idempotency keys). Pass progress through the carry.

### Durable delayed retries

A worker never sleeps through a backoff. When an attempt fails, the worker
commits the `RETRY` status and a queued entry whose **not-before time is stored
in the backend**, then moves on. The entry stays invisible to every worker, and
to queue counts, until it is due. Then exactly one worker claims it: the
broker's atomic claim delivers it once, and the status machine rejects any
second claim.

If the worker that scheduled the retry dies during the backoff, nothing is
lost and nothing is duplicated. Any worker started later runs the retry once,
at or after the not-before time. The kill test
`crates/rustvello/tests/kills/durable_retry_kill.rs` checks this: it SIGKILLs the
worker during a 3-second backoff and starts two competing replacement workers.
It then asserts that exactly one retry ran, and that it ran no earlier than
3 seconds after the failure.

Every built-in backend stores the delay. They differ in where the
not-before time lives and in how strongly the delay is proven:

| Backend    | Delayed retry | Where the not-before time lives                                                                     |
| ---------- | ------------- | --------------------------------------------------------------------------------------------------- |
| SQLite     | Durable       | Queue row plus an unheld delivery lease, committed in the same transaction as `RETRY` (local clock) |
| Celler     | Durable       | The queued entry, saved together with `RETRY`, on the clock of the store                            |
| PostgreSQL | Durable       | Queue row `reserved_until`, set on the **database clock** in the `RETRY` transaction                |
| Redis      | Durable       | Stored in Redis with the queued entry; survives a restart as far as Redis persistence allows        |
| MongoDB    | Durable       | Queue document field `not_before`, on the clock of the worker that queued the retry                 |
| RabbitMQ   | Durable       | A durable wait queue whose message TTL (time to live) is the delay, rounded up (see below)          |
| Memory     | Process-local | The in-memory queue: survives a runner restart in the same process, not a process exit              |

Notes per backend:

- **MongoDB** (both the current and the 3.6 backend): MongoDB 3.6 has no
  server clock to read in a plain insert, so the not-before time comes from
  the worker's clock. Keep worker clocks in sync with NTP (Network Time
  Protocol): when the worker that claims the retry has a clock ahead of the
  one that queued it, the retry runs early by the difference, and late when
  it is behind.
- **RabbitMQ** needs no plugin. Each target queue gets durable wait queues,
  one per delay bucket, created on first use. A wait queue's message TTL is
  its bucket; an expired message moves into the target queue and keeps its
  priority. All messages in one wait queue live equally long, so a long
  delay never holds back a shorter one.
- **Redis**: see the [guarantee matrix](guarantees.md) for its proving tests.

**RabbitMQ rounds delays up.** Buckets are 2^(k/2) seconds, rounded to
milliseconds, for k = 0 to 40: 1 s, 1.414 s, 2 s, 2.828 s, 4 s, ... up to
2^20 s (about 12 days). A delay waits for the next bucket at or above it, so
a retry is never early and at most about 41 % late; a delay under one second
waits one second. A delay above about 12 days is refused with an error. Keep
`retry_max_delay` under that (the default is 5 minutes).

Brokers report support through `Broker::supports_delayed_delivery()`, and
transactional publications through
`RuntimePublication::supports_delayed_retry()`. A retry delay is never made
immediate in silence. A custom broker that keeps the default
`route_invocation_after` (which refuses) cannot store a delay, so Rustvello's
runners refuse to start with it, naming the broker. The _Delayed retry_
column of the [guarantee matrix](guarantees.md) lists the levels with their
proving tests: SQLite and PostgreSQL are kill-tested; the others are tested
by the shared broker suites but not yet under a process kill.

A worker that picks up a retry early from a blocking-priority shortcut (a
parent waiting on the child) would bypass the delay, so that shortcut skips
`RETRY` invocations. They are only delivered through their queued entry.

## Execution deadlines

`timeout_ms` (Rust) or `timeout` in seconds (Python) sets a deadline for **one
attempt**. It works in two steps, like Kubernetes stopping a pod (SIGTERM,
then SIGKILL after a grace period):

1. **At the deadline**, the timeout is raised **inside** the running body:
   `rustvello.TaskTimeoutError` in Python, so
   `finally` blocks and `except` handlers run. Rust bodies read the deadline
   from their attempt signal.
2. **`timeout_grace` later** (default 10 s; Rust `timeout_grace_ms`, Python
   `timeout_grace` in seconds), a body that is still running is stopped the
   hard way: its worker process is killed, its future dropped, or its thread
   abandoned. The attempt fails with `TaskTimeoutError`.

What the attempt reports:

| The body after the deadline                        | Outcome                                                                |
| -------------------------------------------------- | ---------------------------------------------------------------------- |
| Catches the exception and returns within the grace | Success; its result is kept                                            |
| Lets `TaskTimeoutError` propagate                  | Fails with `TaskTimeoutError`; `retry_on_timeout` applies              |
| Raises another error (for example in cleanup code) | Fails with that error; the normal retry rules apply                    |
| Still runs when the grace ends                     | Fails with `TaskTimeoutError` ("did not stop within its grace period") |

Set `retry_on_timeout = false` to make a timeout final even when
`max_retries` allows more attempts. `TaskTimeoutError` can also be listed in
`retry_for_errors`. Set the grace to `0` to stop the body right at the
deadline.

The deadline starts when the worker begins the attempt. It includes waiting for
a local executor slot and starting a worker process.

How the exception reaches the body depends on where it runs:

| Task body                                           | At the deadline                                                                                                                                                                               | After the grace                                                                        |
| --------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| Python, worker process (`App.run(num_processes=N)`) | **Reliable.** The worker arms `SIGALRM`; its handler raises `TaskTimeoutError` in the body. It interrupts `time.sleep` and blocking reads.                                                    | The process is killed and replaced.                                                    |
| Python sync, worker thread (`App.run()`)            | **Best effort.** `TaskTimeoutError` is raised in the body's thread between Python bytecodes. It cannot interrupt a blocking C call (`time.sleep`, a socket read): it lands when that returns. | The thread keeps running in the background, holding its slot; its result is discarded. |
| Python `async def`                                  | The coroutine's asyncio task is cancelled: the body sees `asyncio.CancelledError` at its next `await` (as with `asyncio.timeout`). If it propagates, the attempt reports `TaskTimeoutError`.  | The coroutine is cancelled again and abandoned.                                        |
| Rust `async fn`                                     | Nothing is raised. The body can `select!` on `signal.deadline_reached()`.                                                                                                                     | The body is aborted at its next `.await`.                                              |
| Rust sync, `blocking = true` (or Rayon)             | Nothing is raised. The body can poll `signal.is_past_deadline()`.                                                                                                                             | The thread keeps running in the background; its result is discarded.                   |
| Rust sync, `blocking = false`                       | It cannot be preempted. Checked when it returns.                                                                                                                                              | A result after deadline plus grace is discarded.                                       |

The exception is armed only while the task body itself runs. A deadline that
passes just after the body returned changes nothing. Task code in worker
processes must not use `signal.alarm` or `ITIMER_REAL` itself. Windows has no
`SIGALRM`: there a worker process is only killed after the grace.

A Python coroutine that never awaits (CPU-bound code, a blocking call) does not
see the cancellation until its next `await`.

````{tab} Python
```python
from rustvello import TaskTimeoutError

@app.task(timeout=60, timeout_grace=10)
def export(batch_id: str) -> int:
    written = 0
    try:
        for row in rows(batch_id):
            write(row)
            written += 1
    except TaskTimeoutError:
        save_checkpoint(batch_id, written)  # runs, then the task succeeds
    return written
```
````

````{tab} Rust
```rust
use rustvello::prelude::*;

#[rustvello::task(blocking = true, timeout_ms = 30_000, timeout_grace_ms = 5_000)]
fn crunch(chunks: Vec<String>) -> RustvelloResult<usize> {
    let signal = current_attempt_signal();
    let mut done = 0;
    for chunk in &chunks {
        if signal.as_ref().is_some_and(AttemptSignal::is_past_deadline) {
            break; // stop at the deadline and keep the partial count
        }
        process(chunk);
        done += 1;
    }
    Ok(done)
}
```

An async body selects on the deadline:

```rust
#[rustvello::task(timeout_ms = 30_000)]
async fn poll_feed(url: String) -> RustvelloResult<u32> {
    let signal = current_attempt_signal().expect("inside a runner");
    tokio::select! {
        n = fetch_all(&url) => n,
        () = signal.deadline_reached() => Ok(0), // clean up, then return
    }
}
```
````

`AttemptSignal` also offers `deadline()`, `is_timed_out()` and `on_timeout`
(a callback at the deadline), plus `is_abandoned()` and `on_abandon` for the
moment the runner gives up on the attempt (end of the grace, or a
cancellation). The Python runtime uses these hooks to deliver the exception
and to cancel `async def` bodies.

Because an abandoned synchronous thread keeps its slot, a task that ignores
its timeout repeatedly can occupy every blocking slot. Stop at the deadline,
or run such work in the process pool.

### Coming from Celery

| Celery                  | Rustvello                 |
| ----------------------- | ------------------------- |
| `soft_time_limit`       | `timeout`                 |
| `SoftTimeLimitExceeded` | `TaskTimeoutError`        |
| `time_limit`            | `timeout + timeout_grace` |

Like Celery's soft limit, the exception is reliable in worker processes. In
worker threads it is best effort, as described above.

## Cancellation

Any client can cancel an invocation that has not finished:

````{tab} Rust
```rust
match app.cancel(&invocation_id).await? {
    CancelOutcome::Cancelled => println!("cancelled"),
    CancelOutcome::AlreadyFinal(status) => println!("already {status}"),
    _ => {}
}
```
````

````{tab} Python
```python
inv = fetch("https://example.org")
inv.cancel()          # True if this call cancelled it
app.cancel(inv)       # same, from the app
```
````

````{tab} CLI
```bash
rustvello cancel <INVOCATION_ID> --app-id my-app --db-path ./tasks.db
```
````

`CANCELLED` is a terminal status. Any non-final status can move to it, and the
move is not limited to the runner that owns the invocation:

| Invocation was                                        | Effect                                                                                                                                                                                                                                                                                                                             |
| ----------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Registered, pending, rerouted, concurrency-controlled | It never runs. Its queued entry is dropped, or skipped when dequeued.                                                                                                                                                                                                                                                              |
| Backing off before a retry (`RETRY`)                  | The retry never runs.                                                                                                                                                                                                                                                                                                              |
| Running                                               | The worker re-reads the status every `cancellation_check_interval_seconds` (default 1 s) and abandons the attempt at once (no exception, no grace). The same rules as after a deadline's grace apply: async bodies (Rust and Python) are stopped at their next await, sync bodies are abandoned, and the late result is discarded. |
| Already finished (success, failure, cancelled)        | Nothing changes. Rust returns `CancelOutcome::AlreadyFinal`, Python returns `False`, and the CLI exits with code 3.                                                                                                                                                                                                                |

Waiters are released, and triggers see the `CANCELLED` status. Reading the
result of a cancelled invocation fails with `RustvelloError::InvocationCancelled`
(Rust) or `rustvello.InvocationCancelledError` (Python).

The behaviour above is covered by `crates/rustvello/tests/it/retry_timeout_cancel.rs`
(memory backend; the async abort cases also on SQLite),
`py-rustvello/tests/test_retry_timeout_cancel.py` and
`py-rustvello/tests/test_timeout_grace.py` (threads, coroutines and worker
processes).

## Recovery after a dead worker

When a worker dies while running an invocation, a recovery pass on another
runner queues it again (see [Guarantees](guarantees.md)). The app option
`max_invocation_recoveries` (default 3, `0` = no limit) caps how often. A task
can set its own limit with `max_recoveries`:

| Rust `TaskConfig` / macro | Python `@app.task` | Default | Meaning                                                  |
| ------------------------- | ------------------ | ------- | -------------------------------------------------------- |
| `max_recoveries`          | `max_recoveries`   | none    | Recoveries allowed; replaces the app value for this task |

Only an attempt that had begun counts. A run whose worker died before it began it is queued again
without counting, as often as needed.

`max_recoveries = 0` never recovers: a run whose worker died fails with
`RecoveryLimitExceeded` instead of running again, so the body runs **at most
once** (like Celery's `acks_late=False`). Use it for work that must not repeat
and cannot be made idempotent. The recovering runner reads the value from its
task catalog (also for tasks it only declares as foreign tasks), with TOML
(`[tasks.<name>] max_recoveries = 0`) and environment
(`RUSTVELLO__TASK__<NAME>__MAX_RECOVERIES`) overrides; for a task it does not
know, the app value applies.

## Side effects and idempotency

Rustvello runs each invocation **at least once**:

- a retry re-runs the whole task body (unless the task sets
  `max_recoveries = 0`, a run whose worker died is run again too);
- a timed-out or cancelled synchronous body may keep running after the invocation
  is already `FAILED`, `RETRY` or `CANCELLED`. It can finish its side effects
  (write a row, send an email) after the status says it stopped. It can even
  overlap a retry of the same invocation;
- cancelling or timing out an async body (Rust or Python) stops it at an
  `.await`, so a side effect split across awaits can be left half done;
- cancellation never undoes work that already happened.

To make this safe, give every external side effect an idempotency key. The
invocation ID stays the same across retries: use
`get_invocation_context().invocation_id` (Rust) or
`app.current_invocation().invocation_id` (Python). Either make a repeated
write a no-op, or check whether the work is already done before doing it
again. Keep side effects late in the task and in as few steps as possible,
and prefer async I/O or the process pool for work that must stop at the
deadline.
