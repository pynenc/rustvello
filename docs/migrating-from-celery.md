# Migrating from Celery

This page maps every Celery feature to Rustvello in one place. Each row gives
the Rustvello equivalent, or says "not needed" (and why), or "not supported".
The complete before/after pair is runnable and checked in CI:

- before: [`py-rustvello/examples/celery_migration/celery_app.py`](../py-rustvello/examples/celery_migration/celery_app.py)
- after: [`py-rustvello/examples/celery_migration/rustvello_app.py`](../py-rustvello/examples/celery_migration/rustvello_app.py)

```bash
make migration-example   # runs both files end to end
```

Read [When to use Rustvello](when-to-use.md) first. Details for each topic are
in [Retries, timeouts and cancellation](retries-timeouts-cancellation.md),
[Workflows](workflows.md) and [Configuration](configuration/index.md).

## Infrastructure

| Celery                                                        | Rustvello                                                                                                                                                      |
| ------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Broker (RabbitMQ, Redis) + result backend (Redis, a database) | One backend holds queue, state and results: SQLite on one host, PostgreSQL across hosts; Redis, MongoDB and RabbitMQ also work ([guarantees](guarantees.md))   |
| `celery -A proj worker -Q a,b -c 4`                           | `python -m rustvello.worker proj:app --queues a b --workers 4` (threads) or `--processes 4`                                                                    |
| `include=["proj.tasks", ...]` (modules every worker imports)  | The `import_path` module (`proj:app`) must import every task module itself; a worker process that registers fewer tasks than the runner is refused at start-up |
| `celery -A proj beat` (one scheduler process)                 | Not needed: runners evaluate cron triggers, and one firing publishes once across all runners                                                                   |
| Liveness probe (`celery inspect ping`)                        | `python -m rustvello.doctor proj:app` (exit 0: backends answer and a runner is alive) or `GET /health` on the monitor                                          |
| Flower                                                        | `python -m rustvello.monitor proj:app --read-only`, JSON under `/api/*` ([Monitoring](monitoring/index.md))                                                    |
| Redis `visibility_timeout`                                    | `runner_dead_after_seconds` (heartbeat based; default 300 s)                                                                                                   |
| `worker_prefetch_multiplier`                                  | Not needed: a worker claims one invocation per free slot, nothing is prefetched                                                                                |
| Pickle serializer                                             | Not supported: arguments and results are JSON, like Celery's default `json` serializer                                                                         |
| Django integration                                            | Not supported                                                                                                                                                  |

```python
# Celery
app = Celery("shop", broker="amqp://...", backend="redis://...")
app.conf.update(task_acks_late=True, task_reject_on_worker_lost=True)

# Rustvello
app = App(app_id="shop", backend="postgres", postgres_url="postgresql://...")
```

## Tasks and calls

| Celery                                                             | Rustvello                                                                                                                                                                        |
| ------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `@app.task`                                                        | `@app.task`                                                                                                                                                                      |
| `add.delay(1, 2)` / `add.apply_async((1, 2))`                      | `add(1, 2)` returns an `Invocation`                                                                                                                                              |
| `apply_async(countdown=60)` / `eta=...`                            | Not supported: a submission runs as soon as a worker is free. Use a trigger, or a task that raises `rustvello.Retry(delay=...)` on its first attempt                             |
| `result.get(timeout=10)`                                           | `invocation.result(timeout=10)`                                                                                                                                                  |
| `result.state`, `result.ready()`                                   | `invocation.status`, `invocation.status.is_terminal()`                                                                                                                           |
| `result.revoke()`                                                  | `invocation.cancel()`                                                                                                                                                            |
| `bind=True`, `self.request.id`, `self.request.retries`             | `app.current_invocation().invocation_id`, `.num_retries`                                                                                                                         |
| `add.s(1, 2)` then `.delay()` later                                | Not needed: call the handle when you want to submit; signatures are not stored or sent                                                                                           |
| `task_always_eager=True` in tests                                  | `App(dev_mode_force_sync=True)` or `RUSTVELLO__DEV_MODE_FORCE_SYNC=true`                                                                                                         |
| `app.send_task("shop.send_receipt", kwargs={...}, queue="emails")` | `app.send_task("shop.send_receipt", {...}, queue="emails")`: submit by name from a process that never imports the task (a cron or CLI image); pass the queue the worker consumes |
| `Task.run()` (call the function) vs `Task.apply()`                 | Call the plain function (`send_receipt.__wrapped__(...)`) vs `App(dev_mode_force_sync=True)` for an inline invocation                                                            |
| `rate_limit="10/m"`                                                | `rate_limit="10/m"`, counted over all workers together, not per worker as in Celery ([Rate limits](rate-limits.md#coming-from-celery))                                           |
| Signals (`task_prerun`, `task_failure`, ...)                       | Not supported: use the invocation history in the monitor or the OpenTelemetry export                                                                                             |

## Retries

| Celery                                              | Rustvello                                                                                                                                   |
| --------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `autoretry_for=(ConnectionError,)`                  | `retry_for=(ConnectionError,)`: the exact classes and their subclasses, like Celery                                                         |
| `max_retries=3`                                     | `max_retries=3`                                                                                                                             |
| `retry_backoff=True`, `retry_backoff_max`           | `retry_delay=1.0`, `retry_backoff=2.0`, `retry_max_delay=600.0`                                                                             |
| `retry_jitter=True`                                 | `retry_jitter="full"` (Rustvello defaults to `"equal"`)                                                                                     |
| `self.retry(exc=e, countdown=30, max_retries=5)`    | `raise rustvello.Retry(exc=e, delay=30, max_retries=5)` from the body                                                                       |
| `self.retry(kwargs={"page": 2})` (change arguments) | `raise rustvello.Retry(carry={"page": 2})`; the next attempt reads `app.current_invocation().carry`. The arguments never change (see below) |
| `default_retry_delay`                               | `retry_delay`                                                                                                                               |

```python
# Celery
@app.task(autoretry_for=(ConnectionError,), max_retries=3, retry_backoff=True)
def fetch_price(sku): ...


# Rustvello
@app.task(
    max_retries=3,
    retry_for=(ConnectionError,),
    retry_delay=1.0,  # Celery's retry_backoff=True starts at 1 s
    retry_backoff=2.0,  # and doubles
    retry_max_delay=600.0,  # retry_backoff_max
    retry_jitter="full",  # retry_jitter=True (Rustvello defaults to "equal")
)
def fetch_price(sku: str) -> int: ...
```

- **Why arguments never change.** An invocation's arguments are its identity:
  they decide its call id, its concurrency key, its idempotency key and what
  the monitor shows. A retry is the same invocation run again, so it keeps
  them. Progress that the next attempt needs (a page number, a cursor) goes
  into `carry`, which is stored with the retry.
- **The delay is stored, not slept.** A retry waits in the backend with its
  not-before time, on every built-in backend. A worker killed during the wait
  loses nothing. On RabbitMQ a delay rounds up to the next step of a √2 scale
  (never early, at most about 41 % late).

## Time limits

| Celery                                      | Rustvello                                                                                                                                   |
| ------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `soft_time_limit` + `SoftTimeLimitExceeded` | `timeout`: `TaskTimeoutError` is raised inside the body first; rename `except SoftTimeLimitExceeded` to `except rustvello.TaskTimeoutError` |
| `time_limit`                                | `timeout` + `timeout_grace` (default 10 s): when the body ignores the exception, the attempt is abandoned (threads) or its process killed   |
| Retry after a time limit                    | `retry_on_timeout=True` (the default)                                                                                                       |

Raising inside the body is reliable with `--processes`. In worker threads it
cannot interrupt a blocking C call (a socket read, a C extension); the grace
then ends the attempt. See
[Execution deadlines](retries-timeouts-cancellation.md#execution-deadlines).

## Delivery and worker loss

| Celery                                              | Rustvello                                                                                                                   |
| --------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| `acks_late=True`, `task_reject_on_worker_lost=True` | The default: an invocation whose worker dies is recovered and re-run (at most `max_invocation_recoveries` times, default 3) |
| `acks_late=False` (never re-run after a crash)      | `@app.task(max_recoveries=0)`: an invocation whose worker died fails instead of running again                               |

Execution stays at least once, so keep side effects idempotent
([Idempotency](idempotency.md)). A retry is published exactly once
([guarantee matrix](guarantees.md)).

## Concurrency: singletons and overlapping runs

| Celery                                                                         | Rustvello                                                                                                            |
| ------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------- |
| A lock with an expiry (`celery-singleton`, `max_concurrent_lock_minutes`, ...) | `running_concurrency=1` + `on_concurrency_limit="skip"` (drop the extra run) or `"wait"` (run it afterwards)         |
| A cron task that must not overlap itself                                       | `app.trigger(task).on_cron(...).register()` with `skip_if_running=True`, or the task's `on_concurrency_limit="skip"` |
| Per-key locks (one run per customer)                                           | `concurrency="keys"`, `key_arguments=["customer_id"]`, `running_concurrency=1`                                       |

```python
@app.task(running_concurrency=1, on_concurrency_limit="wait")
def rebuild_index() -> None: ...
```

**No lock expiry is needed.** The limit is not a lock: it counts the task's
own PENDING and RUNNING invocations in the backend. A hung run frees its
place at `timeout`; a run whose worker died frees it when recovery takes it
over, after `runner_dead_after_seconds`. With `"wait"`, the run that frees the
place wakes the next waiting one, in arrival order.

## Rate limits

```python
# Celery: 10 per minute for each worker, so 50 with 5 workers
@app.task(rate_limit="10/m")
def call_partner(order_id): ...


# Rustvello: 10 per minute for all workers together
@app.task(rate_limit="10/m")
def call_partner(order_id: str) -> None: ...
```

If you divided a limit by the number of workers, write the whole limit now. A bare number
(`"10"`, per second in Celery) is an error; write `"10/s"`. Rustvello adds a limit per
customer or other argument, and bursts: see [Rate limits](rate-limits.md).

## Routing and queues

```python
# Celery
app.conf.task_routes = {"shop.send_receipt": {"queue": "emails"}}

# Rustvello: declare the queues, then route per task
app = App(
    app_id="shop",
    backend="sqlite",
    db_path="shop.db",
    config=AppConfig(app_id="shop", broker_queues=["default", "emails"]),
)


@app.task(queue="emails", priority=5)
def send_receipt(amount: int, order_id: str) -> str: ...
```

A worker consumes the queues given by `--queues` (`app.run(queues=[...])`).
Higher `priority` values are claimed first within a queue.

## Results

| Celery                      | Rustvello                                                                          |
| --------------------------- | ---------------------------------------------------------------------------------- |
| `result_expires` (1 day)    | `auto_final_invocation_purge_hours` (default 168 = 7 days; `0` keeps them forever) |
| `ResultSet` / `GroupResult` | `app.wait_results([...])` waits for several invocations in one polling loop        |
| `ignore_result=True`        | Not needed: the result is stored with the invocation and purged with it            |

Results live in the same backend as the queue, with the invocation's status
history. Set the retention with
`RUSTVELLO__AUTO_FINAL_INVOCATION_PURGE_HOURS=24`; `App.health()` and
`/api/config` show it under `retention`.

## Beat → cron triggers

```python
# Celery
app.conf.beat_schedule = {
    "nightly-report": {
        "task": "shop.nightly_report",
        "schedule": crontab(minute=0, hour=7),
    },
}

# Rustvello (cron with a leading seconds field)
app.trigger(nightly_report).on_cron("0 0 7 * * *").register()
app.trigger(cleanup).on_interval(300).register()  # every 300 s
```

Every runner may evaluate triggers; the atomic service lets one runner at a
time do it, and each firing publishes one invocation even across crashes
(trigger atomicity in the [guarantee matrix](guarantees.md)).

## Canvas → plain code, or joins

In Celery a task must not wait for another task, so the order of tasks is written as a
canvas. In Rustvello a task may wait: submit, wait, submit the next one.

```python
@app.workflow
def checkout(order_id: str, skus: list[str]) -> str:
    prices = app.wait_results([fetch_price(sku) for sku in skus], timeout=60)
    amount = sum(prices)
    return send_receipt(amount, order_id).result(timeout=30)
```

This also covers what a fixed shape cannot express: branches, loops, a variable number
of rounds. The worker lends each waiting task an extra slot for its children, so waiting
tasks do not block them ([Tasks that wait for other
tasks](workflows.md#tasks-that-wait-for-other-tasks)). If the body is retried, it runs
from the top and submits its children again. Submit them as [saved
steps](workflows.md#saved-steps), or key each child's side effect with the workflow's
invocation id ([Idempotency](idempotency.md)).

Where nothing should wait, a stored join replaces the canvas one to one:

| Celery                       | Rustvello                                                                                             |
| ---------------------------- | ----------------------------------------------------------------------------------------------------- |
| `group(...)`                 | `app.group(...)`; members see `app.current_invocation().group_id`                                     |
| `chord(group, callback)`     | `app.group(...).then(callback)` or `app.chord(...)`: the last member to finish submits the callback   |
| `chain(a, b, c)`             | `app.chain(...)`                                                                                      |
| Chord error handling         | `on_member_failure="fail"` (the callback is not called) or `"call"` (the callback gets every outcome) |
| `link` / `link_error`        | `app.chain(...)` for `link`; `on_member_failure="call"` for `link_error`. No per-call callbacks       |
| `map` / `starmap` / `chunks` | Not supported: submit a list of calls in a loop or a workflow body                                    |

Native joins are stored in the backend: no worker slot waits for the members,
and the callback is submitted also when a worker dies ([Durability](workflows.md#group-chain-and-chord)).

```python
# Celery
chord(
    group(fetch_price.s(sku) for sku in skus), total.s(order_id=order_id)
).apply_async()
chain(
    fetch_price.s(sku), apply_discount.s(), send_receipt.s(order_id=order_id)
).apply_async()


# Rustvello: members are submitted invocations; the callback gets their
# results, in member order, in its `results` argument.
@app.task
def total(results: list[int], order_id: str) -> int: ...


job = app.chord([fetch_price(sku) for sku in skus], total, order_id=order_id)
amount = job.result(timeout=60)

# Each step gets the previous result in its `result` argument.
job = app.chain(
    fetch_price(sku), apply_discount, (send_receipt, {"order_id": order_id})
)
```

## Checklist

1. Choose SQLite (one host) or PostgreSQL, and create the `App`.
2. Port task decorators; replace `.delay()`/`.get()` with calls and `.result()`.
3. Port retry options, `self.retry(...)` calls and time limits.
4. Replace singleton locks with `running_concurrency` and `on_concurrency_limit`, and write
   each `rate_limit` for all workers together.
5. Declare queues in `AppConfig(broker_queues=...)`; set `queue=` per task.
6. Replace `beat_schedule` entries with triggers.
7. Rewrite canvas as a workflow body that waits for its tasks, or as a join.
8. Make side effects idempotent ([Idempotency](idempotency.md)).
9. Run workers with `python -m rustvello.worker module:app`.
10. Grant the backend rights from [Storage layout and permissions](storage-and-permissions.md)
    and point the liveness probe at `python -m rustvello.doctor module:app`.
