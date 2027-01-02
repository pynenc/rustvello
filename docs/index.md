:::{image} \_static/logo.png
:alt: rustvello
:align: center
:height: 90px
:class: hero-logo
:::

```{toctree}
:hidden:
:maxdepth: 2
:caption: User Guide

installation
when-to-use
getting_started
architecture
async_tasks
workflows
python_and_rust
testing
retries-timeouts-cancellation
rate-limits
idempotency
configuration/index
storage-and-permissions
celler
celler-operations
payloads
monitoring/index
guarantees
migrating-from-celery
benchmarks
migration-0.2
agents
```

```{toctree}
:hidden:
:maxdepth: 2
:caption: Reference

cli/index
api/index
faq
changelog
license
```

```{toctree}
:hidden:
:maxdepth: 2
:caption: Development

contributing/index
```

# Rustvello

**Background tasks for Python and Rust that survive a crash, and workflows when
you need them. Start with one SQLite file, then use the database you already run:
PostgreSQL, MongoDB or Redis, with RabbitMQ for the queue next to MongoDB.**

````{tab} Python
```bash
pip install rustvello
```

```python
"""A first task with Rustvello."""

from rustvello import App

app = App(backend="sqlite", db_path="./tasks.db")


@app.task(max_retries=3)
def ship_order(order_id: str) -> str:
    """Run in a worker, up to four times if it fails."""
    return f"{order_id} shipped"


if __name__ == "__main__":
    app.run(block=False)  # a worker in this process, enough for a first try
    print(ship_order("order-1").result(timeout=30))
    app.stop()
```

Save it as `shop.py` and run `python shop.py`. In production the worker is its
own process: `python -m rustvello.worker shop:app`.
````

````{tab} Rust
```bash
cargo add rustvello --features sqlite   # needs Rust 1.99 or later
```

```rust
use rustvello::prelude::*;

#[rustvello::task]
fn add(x: i32, y: i32) -> i32 {
    x + y
}

#[tokio::main]
async fn main() -> RustvelloResult<()> {
    let app = Rustvello::builder()
        .app_id("my-app")
        .dev_mode(true) // run inline for a local try; drop it to use workers
        .auto_discover_tasks()
        .build().await?;

    let result = app.call(&AddTask::new(), AddParams { x: 1, y: 2 }).await?.result().await?;
    println!("{result}");  // 3
    Ok(())
}
```
````

Next: {doc}`getting_started`, {doc}`when-to-use` (and when not), or
{doc}`migrating-from-celery`.

## Kill a worker and see

:::{image} \_static/img/crash-demo.gif
:alt: worker-1 is killed with kill -9 while it runs two orders; worker-2 runs both again and all four results arrive
:width: 100%
:::

`kill -9` stops the first worker in the middle of two orders. The second worker
notices, runs those two again, and all four results arrive.
{download}`Download the demo <_static/examples/crash_demo.py>` and run
`python crash_demo.py`. It treats a worker as dead after 3 silent seconds; the
default is 5 minutes ({doc}`configuration/index`).

## What is guaranteed

On **SQLite**, **PostgreSQL** and a **MongoDB** replica set, tests kill the process at
each step of submitting, retrying and finishing a task, and a release does not ship
unless they pass. An accepted task is not lost, and it has one final result. In a
workflow, a saved step does not run again, and a sleep or a signal is not lost.

A task can run more than once: a worker may die after a side effect and before
it saved the result. {doc}`idempotency` shows how to make that safe. On Redis, on a single
MongoDB server and with RabbitMQ no accepted task is lost either, but some of the other
promises are weaker; {doc}`guarantees` lists each backend and the test behind each guarantee.

## See what happened

:::{image} \_static/img/dashboard-timeline.png
:alt: Timeline of the monitor with three workers, one of them killed; one of its runs is open at the right and a line follows it to the workers that finished it
:width: 100%
:::

`python -m rustvello.monitor shop:app --read-only` serves the monitor. The striped runs were
on a worker that was stopped with `kill -9`; the one at the right was taken back and finished by
other workers. Other pages say what is wrong now, what waits and why: {doc}`monitoring/index`.

## What you get

:::::{grid} 1 2 2 3
:gutter: 3

::::{grid-item-card} Retries, timeouts, cancellation
Backoff with jitter, a deadline per attempt, and cancellation of queued or
running tasks.

{doc}`retries-timeouts-cancellation`
::::

::::{grid-item-card} Schedules and triggers
Start a task from cron, an event or the result of another task. No separate
scheduler process.

{doc}`getting_started`
::::

::::{grid-item-card} Limits
One run at a time per task or per customer, or 60 starts a minute. Both count over all
workers together.

{doc}`rate-limits`, {doc}`configuration/index`
::::

::::{grid-item-card} Workflows when you need them
Sleep for two weeks or wait for a person, and hold no worker meanwhile. After a
wait or a retry the body runs again from the start, and its finished steps return
their saved result instead of running again.

{doc}`workflows`
::::

::::{grid-item-card} AI agents
Each model request and tool call of a Pydantic AI agent is a saved step, so a
crash does not make you pay again for the finished ones.

{doc}`pydantic_ai`
::::

::::{grid-item-card} Large values
Arguments and results up to 1 GiB by default, stored once in the same database.

{doc}`payloads`
::::

::::{grid-item-card} Python and Rust together
Workers in both languages share one queue and call each other's tasks.

{doc}`python_and_rust`
::::

:::::

## Samples

Each one runs with one command and needs no server:

- [An AI agent that survives `kill -9`](https://github.com/pynenc/samples/tree/main/agent_survives_kill)
- [A Celery app, before and after](https://github.com/pynenc/samples/tree/main/celery_before_after)
- [A Python web app with one Rust task](https://github.com/pynenc/samples/tree/main/web_app_rust_task)

## Backends

| Backend       | Rust feature    | Use it for                                    |
| ------------- | --------------- | --------------------------------------------- |
| SQLite        | `sqlite`        | One machine; the file holds queue and results |
| PostgreSQL    | `postgres`      | Several machines                              |
| Memory        | `mem` (default) | Tests and local tries                         |
| Redis         | `redis`         | Where Redis is already required (weaker)      |
| MongoDB       | `mongodb`       | A replica set; a single server is weaker      |
| RabbitMQ      | `rabbitmq`      | The queue only, together with MongoDB         |
| {doc}`celler` | `celler`        | Optional and new, not yet used in production  |

The Python package includes all of them. "Weaker" is explained in
{doc}`guarantees`.

## Pynenc

[Pynenc](https://docs.pynenc.org) applications can run on Rustvello's backends
through [`pynenc-rustvello`](https://github.com/pynenc/pynenc_rustvello).

## License

[MIT](license.md). Source and issues:
[pynenc/rustvello](https://github.com/pynenc/rustvello).
