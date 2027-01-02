<p align="center">
  <img src="https://raw.githubusercontent.com/pynenc/rustvello/main/docs/_static/logo.png" alt="Rustvello" width="220">
</p>
<h1 align="center">Rustvello</h1>
<p align="center">
    <strong>Background tasks for Python and Rust that survive a crash, and workflows when you need them.</strong><br>
    Start with one SQLite file, then use the database you already run:<br>
    PostgreSQL, MongoDB or Redis, with RabbitMQ for the queue next to MongoDB.
</p>
<p align="center">
    <a href="https://github.com/pynenc/rustvello/actions/workflows/main.yml">
        <img src="https://img.shields.io/github/actions/workflow/status/pynenc/rustvello/main.yml?branch=main" alt="CI">
    </a>
    <a href="https://pypi.org/project/rustvello/">
        <img src="https://img.shields.io/pypi/v/rustvello.svg?color=%2334D058" alt="PyPI">
    </a>
    <a href="https://crates.io/crates/rustvello">
        <img src="https://img.shields.io/crates/v/rustvello.svg" alt="crates.io">
    </a>
    <a href="https://rustvello.readthedocs.io">
        <img src="https://img.shields.io/readthedocs/rustvello" alt="docs">
    </a>
    <a href="https://github.com/pynenc/rustvello/blob/main/LICENSE">
        <img src="https://img.shields.io/github/license/pynenc/rustvello" alt="License">
    </a>
</p>

```bash
pip install rustvello
```

<!-- readme-example: docs/_static/examples/quickstart.py -->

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

Save it as `shop.py` and run `python shop.py`: it prints `order-1 shipped`. The
queue, the state of every task and the results are in one SQLite file, so there
is no broker to install.

In production the worker is its own process. Start as many as you need:

```bash
python -m rustvello.worker shop:app
```

[Documentation](https://rustvello.readthedocs.io) ·
[When to use Rustvello, and when not](docs/when-to-use.md) ·
[Migrating from Celery](docs/migrating-from-celery.md)

## Kill a worker and see

<p align="center">
  <img src="https://raw.githubusercontent.com/pynenc/rustvello/main/docs/_static/img/crash-demo.gif" alt="Terminal: worker-1 is killed with kill -9 while it runs order-3 and order-4; worker-2 starts, runs both again and all four results arrive" width="800">
</p>

`kill -9` stops the first worker in the middle of two orders. The second worker
notices, runs those two again, and all four results arrive. Try it:

```bash
curl -O https://raw.githubusercontent.com/pynenc/rustvello/main/docs/_static/examples/crash_demo.py
python crash_demo.py
```

The demo treats a worker as dead after 3 silent seconds. The default is 5
minutes; set it with
[`RUSTVELLO__RUNNER_DEAD_AFTER_SECONDS`](docs/configuration/index.md).

## What is guaranteed

On **SQLite** (one machine), **PostgreSQL** (many machines) and **MongoDB** (as a
replica set), tests kill the process at each step of submitting, retrying and
finishing a task. A release does not ship unless they pass. They check that:

- an accepted task is not lost;
- a task has one final result, even if a stalled worker comes back later;
- a retry that waits for its delay survives a crash, and so does a trigger that
  is firing;
- in a workflow, a saved step does not run again, and a sleep or a signal is not
  lost.

**A task can run more than once.** A worker may die after it charged a card and
before it saved the result, and then the whole task runs again. The invocation
id stays the same, so you can use it as an idempotency key:
[how to make side effects safe](docs/idempotency.md).

On Redis, on a single MongoDB server, and with RabbitMQ as the queue of an app on MongoDB, no
accepted task is lost either, but some of the other promises are weaker. The [guarantee matrix](docs/guarantees.md) lists each backend, and
the test behind each guarantee.

## Work that takes days

A workflow is one function that can wait for a person, or sleep for two weeks:

<!-- readme-example: docs/_static/examples/approval.py -->

```python
"""A refund that waits for a person, and holds no worker while it waits."""

from datetime import timedelta

from rustvello import App, workflow_root

app = App(backend="sqlite", db_path="./tasks.db")


def ask_manager(order_id: str) -> None:
    """Send your mail or chat message here."""
    print(f"refund {order_id}?")


@app.workflow
def refund(order_id: str) -> str:
    """Ask once, then wait for up to a week."""
    root = workflow_root()
    root.step("ask", ask_manager, order_id)
    answer = root.wait_signal("approval", timeout=timedelta(days=7))
    return f"{order_id} {'refunded' if answer['ok'] else 'refused'}"


if __name__ == "__main__":
    app.run(block=False)
    workflow = refund("order-1")
    # From your web app, days later:
    app.send_signal(workflow, "approval", {"ok": True})
    print(workflow.result(timeout=30))
    app.stop()
```

It prints `refund order-1?` and `order-1 refunded`. While a workflow waits it holds
no worker, and the wait survives a crash. `root.sleep("trial", timedelta(days=14))`
works the same way. After a wait, a retry or a dead worker, the body runs again from
the start, and a finished step returns its saved result instead of running again
([guide](docs/workflows.md#saved-steps)).

**AI agents.** With `pip install "rustvello[pydantic-ai]"`, each model request and
each tool call of a [Pydantic AI](https://pydantic.dev/docs/ai/) agent is a saved step,
so a crash does not make you pay again for the finished ones.
[This demo](docs/_static/examples/pydantic_ai_agent.py) needs no API key. It kills the
worker inside the `book` tool, and lists what ran:

```text
model …:step:1
weather …:step:2
book …:step:3
book …:step:3
model …:step:4
```

`book` was interrupted, so it ran again, with the same key for the hotel's system
([guide](docs/pydantic_ai.md)).

## See what happened

<p align="center">
  <img src="https://raw.githubusercontent.com/pynenc/rustvello/main/docs/_static/img/dashboard-timeline.png" alt="Rustvello monitor: a timeline with three workers; the second was killed and its bars end in stripes. One of its runs is open at the right, and a line follows it to the workers that finished it" width="900">
</p>

```bash
python -m rustvello.monitor shop:app --read-only
```

The monitor comes with the package. Here the second of three workers was
stopped with `kill -9`: the striped runs were on it. One of them is open at the
right. After four seconds of silence another worker took it back, and it went
on until it succeeded. Other pages say [what is wrong now, what waits and
why](docs/monitoring/index.md). The same data is available as JSON and through
[OpenTelemetry](docs/monitoring/index.md#opentelemetry-export).

## What you get

- **Retries, timeouts and cancellation**, with backoff and jitter
  ([guide](docs/retries-timeouts-cancellation.md)).
- **Schedules and triggers**: cron, events, or the result of another task. No
  separate scheduler process.
- **Concurrency limits** per task, per argument or per key, such as one call at
  a time for each customer.
- **Rate limits**, such as 60 starts a minute, counted over all workers together
  ([guide](docs/rate-limits.md)).
- **Tasks that wait for other tasks**, in plain code. Waiting tasks do not block a
  worker.
- **Queues and priorities**, and idempotency keys for repeated submissions.
- **Normal and `async` functions**, in Python and in Rust.
- **Workflows when you need them**: saved steps, sleeps and signals. A workflow
  holds no worker while it sleeps or waits for a signal
  ([guide](docs/workflows.md)).
- **Large arguments and results**, up to 1 GiB by default, stored once in the
  same database ([guide](docs/payloads.md)).

For tests, `App(dev_mode_force_sync=True)` runs tasks inline, without a worker.
[Testing](docs/testing.md) shows how to replace a task.

## Samples

Each one runs with one command and needs no server:

- [An AI agent that survives `kill -9`](https://github.com/pynenc/samples/tree/main/agent_survives_kill):
  its worker is killed twice, and it waits for a person while no worker runs.
- [A Celery app, before and after](https://github.com/pynenc/samples/tree/main/celery_before_after):
  one small shop, written both ways.
- [A Python web app with one Rust task](https://github.com/pynenc/samples/tree/main/web_app_rust_task):
  FastAPI calls the Rust task like a Python one.

## Rust

The same engine, with typed tasks. It needs Rust 1.99 or later; with an older
version, `cargo add` picks an old release of Rustvello.

```bash
cargo add rustvello --features sqlite
cargo add tokio --features macros,rt-multi-thread
```

<!-- readme-example: crates/rustvello/examples/readme_quickstart.rs -->

```rust
use std::time::Duration;

use rustvello::prelude::*;

// Define a task with the proc macro
#[rustvello::task(max_retries = 2, concurrency = "task", priority = 25.5)]
fn process_order(order_id: String) -> String {
    format!("processed {order_id}")
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Producers and workers share the same backend; here a local SQLite file
    let db = std::env::temp_dir().join(format!("rustvello-quickstart-{}.db", std::process::id()));
    let db = db.to_str().ok_or("temp path is not UTF-8")?;
    let builder = || {
        Rustvello::builder()
            .app_id("my-app")
            .sqlite(db, "my-app")
            .auto_discover_tasks()
    };

    // Start a worker. In production it is its own process (a binary of yours
    // calling `into_runner()`); here it runs in the background.
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let worker = tokio::spawn(
        builder()
            .build()
            .await?
            .into_runner()
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            }),
    );

    // Submit the task, then wait for the worker to finish it
    let app = builder().build().await?;
    let invocation = app
        .call(
            &ProcessOrderTask::new(),
            ProcessOrderParams {
                order_id: "123".into(),
            },
        )
        .await?;
    let result: String = invocation
        .wait_timeout(Duration::from_secs(30), Duration::from_millis(50))
        .await?;
    println!("Result: {result}");
    assert_eq!(result, "processed 123");

    let _ = stop.send(());
    worker.await??;
    Ok(())
}
```

Python and Rust workers can share one queue and call each other's tasks
([guide](docs/python_and_rust.md)).

Other features: `postgres`, `redis`, `mongodb`, `rabbitmq` (together with MongoDB),
[`celler`](docs/celler.md) (optional and new, not yet used in production), or `full` for all
of them. `cargo install rustvello-cli` adds a command line tool to inspect a SQLite database
or a Celler store.

## How it is built

A Rust workspace: one crate per backend, the engine, the dashboard and the
Python bindings. [ARCHITECTURE.md](ARCHITECTURE.md) maps the crates and the
rules between them.

[Pynenc](https://github.com/pynenc/pynenc) users can run on Rustvello's backends
through [`pynenc-rustvello`](https://github.com/pynenc/pynenc_rustvello).

## Using Rustvello from an agent

[`skills/rustvello`](skills/rustvello/SKILL.md) is an agent skill (the common
`SKILL.md` format, no MCP server needed): setting up an app, workers, retries,
timeouts, triggers, cancellation, choosing a backend and investigating a failed
invocation, with examples that CI runs against the built wheel.
[`llms.txt`](llms.txt) indexes the documentation, and [`evals/`](evals/README.md)
measures how well models install, use and recommend Rustvello.

## Development

Prerequisites: Rust 1.99+, Python 3.12+, [uv](https://docs.astral.sh/uv/), [maturin](https://www.maturin.rs/)

```bash
# Install dependencies and pre-commit hooks
make install

# Run all checks (Rust + Python + pre-commit)
make check

# Run all tests (Rust + Python)
make test

# Build the Python wheel
make build

# Build and serve docs locally
make docs-serve
```

Run `make help` for the full list of targets.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines on reporting bugs, submitting PRs, commit conventions, and the development workflow.

## Contact or Support

- **[GitHub Issues](https://github.com/pynenc/rustvello/issues)**: Bug reports and feature requests

## License

Rustvello is released under the [MIT License](LICENSE).
