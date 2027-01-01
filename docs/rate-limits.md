# Rate limits

"Send at most 60 emails per minute", "at most 10 calls per minute for each customer". A
rate limit sets how often runs of a task may **start**. All workers share it: ten workers
together stay under the same limit as one. A run over the limit waits in the database, in
order. It is not dropped, not failed, and holds no worker.

## A first example

````{tab} Python
```python
from rustvello import App

app = App(backend="sqlite", db_path="./tasks.db")


@app.task(rate_limit="60/m")
def send_email(address: str) -> str:
    return f"sent to {address}"


if __name__ == "__main__":
    runs = [send_email(f"user{n}@example.org") for n in range(3)]
    app.run(block=False)
    print(app.wait_results(runs, timeout=30))  # after 2 seconds
    app.stop()
```
````

````{tab} Rust
```rust
#[rustvello::task(rate_limit = "60/m")]
fn send_email(address: String) -> String {
    format!("sent to {address}")
}
```
````

The runs start one second apart, not all at once at the start of each minute.

A limit is `"<whole number>/<period>"`, the format of Celery. The period is `s` (second),
`m` (minute), `h` (hour) or `d` (day). The highest limit is 1000 per second.

## One limit per customer

`rate_limit_by="keys"` gives each value of the `key_arguments` its own limit:

````{tab} Python
```python
@app.task(rate_limit="10/m", rate_limit_by="keys", key_arguments=["customer_id"])
def sync_orders(customer_id: int, page: int) -> None: ...
```
````

````{tab} Rust
```rust
#[rustvello::task(rate_limit = "10/m", rate_limit_by = "keys", key_arguments = ["customer_id"])]
fn sync_orders(customer_id: u64, page: u32) {
    // ...
}
```
````

Customer 1 can have 5,000 runs waiting while a run for customer 2 starts at once. With
several key arguments, each combination of values has its own limit.

## Bursts

After a quiet time, a key may start several runs at once. `rate_limit_burst` says how many:

````{tab} Python
```python
@app.task(rate_limit="10/m", rate_limit_burst=3)
def refresh(page: str) -> None: ...
```
````

````{tab} Rust
```rust
#[rustvello::task(rate_limit = "10/m", rate_limit_burst = 3)]
fn refresh(page: String) {
    // ...
}
```
````

Many runs are submitted at second 0, and nothing ran before:

```text
second          0     6     12    18    24
burst 1         x     x     x     x     x
burst 3         xxx   x     x     x     x
```

The burst fills up again while fewer runs start than the limit allows.

- **Default:** one second's worth of the limit, at least 1. So `10/m` has a burst of 1, and
  `100/s` has a burst of 100. It can be 1 to 1000.
- **A burst comes on top.** In any period at most _limit + burst - 1_ runs start: `10/m` with
  a burst of 3 can start 12 in one minute, and `100/s` with its default burst 199 in one
  second. If the other side counts strictly, set the burst to 1.

## Runs that wait

- **Order:** higher `priority` first, then the oldest.
- **Status:** a waiting run keeps the status it had, usually `REGISTERED`. The
  [monitor](#see-it-in-the-monitor) says why it waits.
- **Waiting for the result:** `result(timeout=...)` counts the waiting time too, so give it
  enough. The `timeout` of the task does not: it begins when the run starts.
- **Cancelling** a waiting run takes it out of the line and uses up no start.
- **A very long line on PostgreSQL or Redis:** the queue of an app holds at most 100,000
  runs, waiting ones included. When it is full, submitting fails for every task of the app.

**What counts as a start:** each time a worker takes a run. A retry, a run taken over from a
dead worker, and a workflow that goes on after a sleep or a signal count again, because each
can call the other service again. A retry goes back in line like a new run.

The limit counts runs, not calls. A task that calls a service five times in one run counts
once.

## After a crash

A crash can cost a start. It never adds one.

If a worker dies after it took a run, that start is spent. The run is
[recovered](retries-timeouts-cancellation.md#recovery-after-a-dead-worker) and takes another
start. If a worker dies in the middle of taking a run, the runs behind it can wait about a
minute longer, until the other workers put the line right.

What you can rely on depends on the backend:

| Backend                          | The limit holds                                | After a crash                                                                     |
| -------------------------------- | ---------------------------------------------- | --------------------------------------------------------------------------------- |
| SQLite, PostgreSQL               | Always                                         | No run is lost. The start and the new status are saved together                   |
| [Celler](celler.md) (new)        | Always                                         | No run is lost. The start and the new status are saved together                   |
| MongoDB, replica set             | Always                                         | No run is lost. A worker that dies while it takes a run can waste one start       |
| Redis                            | While Redis keeps its data                     | As good as the persistence of your Redis: what it loses, runs and counts, is gone |
| MongoDB, standalone              | Always                                         | No run is lost. A worker that dies while it takes a run can waste one start       |
| MongoDB with `broker="rabbitmq"` | Yes, but starts can come late (see below)      | As MongoDB standalone                                                             |
| `mongo3`                         | As exactly as the clocks of your workers agree | As MongoDB standalone                                                             |
| Memory                           | Within one process                             | Everything is gone when the process ends                                          |

- **Clock:** PostgreSQL, Redis and MongoDB use the clock of the server, SQLite that of its
  machine, Celler that of the keeper that writes; it never goes back. `mongo3` uses the clock of each worker, so keep them in sync.
- **RabbitMQ** can only wait for fixed times, from one second up, and rounds up. Starts come up
  to 41 % late, and a run that has to wait waits at least one second. Use another queue for
  limits of more than one start per second.
- **A custom backend** without rate limits: the worker refuses to start if a task has one.

The [guarantee matrix](guarantees.md) lists what is proven for each backend, and by which test.

## See it in the monitor

The [monitor](monitoring/index.md#rate-limits) has a page **Rate limits**, the longest lines
first: how many starts are used, how many runs wait, and when the next and the last of them
start. The page of a run says that it waits for its rate limit, and when its turn comes.

![The Rate limits page: one customer's runs wait in line and start one per second](_static/rate-limits.webp)

The same numbers are at `/api/rate-limits` and in your code:

````{tab} Python
```python
for limit in app.rate_limits():
    print(limit["task_id"], limit["label"], limit["limit"], limit["waiting"], limit["last_start"])
```
````

````{tab} Rust
```rust
use rustvello::core::rate::RateLimitQuery;

for limit in app.rate_limits(&RateLimitQuery::default()).await?.rate_limits {
    println!("{} {} {}", limit.task_id, limit.limit, limit.waiting);
}
```
````

## Rate limit, concurrency limit or `Retry`

|                                      | Use it when                                                 | What it does                                                |
| ------------------------------------ | ----------------------------------------------------------- | ----------------------------------------------------------- |
| `rate_limit="10/m"`                  | You know how often you may call                             | Spreads the starts over time, however long each run takes   |
| `running_concurrency=10`             | Something bears only so many at once: connections, memory   | Limits how many run at the same time, however fast they end |
| `raise Retry(delay=...)` in the task | The service says when to come back (HTTP 429 `Retry-After`) | Tries this one run again later. Uses up a retry             |

A rate limit does not stop slow runs from piling up. If a run takes 5 minutes, `10/m` has
about 50 open at once. Set both limits if you need both.

They also work together with `Retry`. The limit keeps you under the quota you know; the retry
handles the refusal you did not expect:

````{tab} Python
```python
from rustvello import Retry


@app.task(rate_limit="10/m", max_retries=5)
def fetch_invoice(invoice_id: str) -> dict:
    response = client.get(f"/invoices/{invoice_id}")
    if response.status_code == 429:
        raise Retry(delay=float(response.headers.get("Retry-After", 60)))
    return response.json()
```
````

````{tab} Rust
```rust
#[rustvello::task(rate_limit = "10/m", max_retries = 5)]
async fn fetch_invoice(invoice_id: String) -> RustvelloResult<String> {
    match call_service(&invoice_id).await {
        Err(TooManyRequests { retry_after }) => Err(Retry::new().delay(retry_after).into()),
        Ok(body) => Ok(body),
    }
}
```
````

`Retry` delays only the run that was refused. The others go on at the limit you set.

**With a concurrency limit on the same task:** a run that a worker took and that then has to
wait for its rate keeps its concurrency place. With `on_concurrency_limit="skip"` it counts as
running, so new runs can be dropped meanwhile. `rate_limit_by="keys"` does not work with
`concurrency="task"`, because one busy customer could hold all places. Use `concurrency="keys"`
(in Rust `concurrency = "argument"`).

## Options

| Option             | Values                                     | Default                          |
| ------------------ | ------------------------------------------ | -------------------------------- |
| `rate_limit`       | `"<whole number>/<s, m, h or d>"`          | No limit                         |
| `rate_limit_by`    | `"task"`, or `"keys"` with `key_arguments` | `"task"`: one limit for all runs |
| `rate_limit_burst` | 1 to 1000                                  | One second's worth, at least 1   |

The environment can change them without touching the code. In Rust, a
[TOML file](configuration/index.md#toml-config-file) can too:

```bash
RUSTVELLO__TASK__SEND_EMAIL__RATE_LIMIT=100/m
RUSTVELLO__TASK__SEND_EMAIL__RATE_LIMIT=      # empty: no limit
```

Set them for every process of the app and restart the workers. After a limit is removed, the
waiting runs go back to the queue within about a minute.

**Mistakes are errors.** `"0/m"`, `"10/min"`, a bare `"10"` (Celery reads it as "per second";
write `"10/s"`), or `"keys"` without `key_arguments`: a `ValueError` in Python, a compile error
in Rust. A bad value in the environment or a TOML file stops the worker when it starts.

`dev_mode_force_sync` runs tasks at once and ignores the limit.

## Coming from Celery

`rate_limit="10/m"` can stay as it is, but it means something else. **Celery counts per
worker:** with 5 workers, `10/m` allows 50 starts per minute. **Rustvello counts all workers
together:** 10 per minute, however many workers run. If you divided a limit by the number of
workers, write the whole limit now.

## Upgrading, and going back

Workers older than 0.17.0 do not know rate limits: they start runs without asking, and those
starts are not counted. The limit holds once every worker is new.

An older worker also never sees the runs that wait in line. Before you go back to an older
version, remove the limits, restart the workers, and wait until the page **Rate limits** shows
no waiting runs.
