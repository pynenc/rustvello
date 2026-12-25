# Python and Rust together

Workers in Python and in Rust can share one queue. A typical use is a Python app with one
task that keeps a processor busy: write that task in Rust, and leave the rest as it is.

To see it run, try
[the web app sample](https://github.com/pynenc/samples/tree/main/web_app_rust_task): a
FastAPI app with one Rust task, whose worker is killed.

## Call a Rust task from Python

Write the task in Rust, and give it a module name:

```rust
use rustvello::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Stop {
    name: String,
    x: i32,
    y: i32,
}

#[rustvello::task(module = "planner", max_retries = 2, blocking = true)]
fn plan_trip(stops: Vec<Stop>) -> Vec<String> {
    stops.into_iter().map(|stop| stop.name).collect() // your slow code
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let app = Rustvello::builder()
        .from_env()
        .app_id("deliveries")
        .sqlite("./deliveries.db", "deliveries")
        .auto_discover_tasks()
        .build()
        .await?;
    app.into_runner().run().await?;
    Ok(())
}
```

`blocking = true` is for work that keeps a processor busy or waits without `async`. The
worker then stays free for its other duties, such as its heartbeat.

Declare it in Python, with the same app id, database, module and name. The body is never
used:

```python
from typing import Any

from rustvello import App, TaskLanguage

app = App("deliveries", backend="sqlite", db_path="./deliveries.db")


@app.foreign_task(TaskLanguage.Rust, module="planner")
def plan_trip(stops: list[dict[str, Any]]) -> list[str]: ...
```

Call it like a Python task:

```python
trip = plan_trip([{"name": "park", "x": 9, "y": 2}])
print(trip.result(timeout=30))
```

It also works as a step of a workflow: `root.submit_step("plan", plan_trip, stops)`.

## Call a Python task from Rust

Python has a normal task, here in `tasks.py`:

```python
@app.task
def greet(name: str) -> str:
    return f"hello {name}, from Python"
```

Rust describes its arguments and its result, and submits it:

```rust
/// The arguments of the Python task `greet`.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Greet {
    name: String,
}
impl CrossLanguageSafe for Greet {}

// `app` is a `let mut app = Rustvello::builder()...`, as above
let greet = ForeignTaskProxy::<Greet, String>::new(TaskId::for_language(
    TaskLanguage::Python,
    "tasks",
    "greet",
));
app.register_foreign(greet.clone())?;

let answer: String = app
    .submit_foreign_call(&greet, Greet { name: "Ana".into() })
    .await?
    .wait_timeout(Duration::from_secs(30), Duration::from_millis(50))
    .await?;
```

The module is the name that the Python worker imports: `tasks` for
`python -m rustvello.worker tasks:app`.

## Which side decides

| Setting                                    | Set it on                                                                                                         |
| ------------------------------------------ | ----------------------------------------------------------------------------------------------------------------- |
| Retries, delays, timeouts                  | the function with the code. `max_retries` in `foreign_task(...)` does not change how often it is retried          |
| Queue and priority                         | the declaration on the side that submits. The workers with the code must serve that queue                         |
| Heartbeat, recovery and other app settings | both workers. Both read the same [`RUSTVELLO__...` variables](configuration/index.md); in Rust call `.from_env()` |

## Arguments and results

They travel as JSON.

| Python            | Rust                                                                 |
| ----------------- | -------------------------------------------------------------------- |
| `str`, `bool`     | `String`, `bool`                                                     |
| `int`             | `i64`, `u32` and the like. A number that does not fit fails the task |
| `float`           | `f64`                                                                |
| `list`            | `Vec`                                                                |
| `dict`            | a struct with the same field names, or a map                         |
| `None` or a value | `Option`                                                             |

Turn a dataclass or a Pydantic model into a `dict` first, for example with `model_dump()`.
A missing field or a wrong type fails the task when it starts, and the error names it:

```text
Task failed: TaskExecutionError: serialization error: invalid type: string "one", expected i32
```

## Good to know

- **A worker takes only the tasks of its own language.** If no Rust worker runs, a Rust task
  waits in the queue.
- **A task that the other side does not have** fails with `TaskNotRegistered`. Check the
  module and the name first.
- **A crash is handled as always:** the task of a dead worker runs again from the start, in
  another worker of its language. See [the guarantees](guarantees.md).
- **Inline mode does not run the other language.** With `dev_mode_force_sync=True` a call
  to a foreign task fails at once. In a unit test replace it with [`app.mock`](testing.md)
  (`app.mock_foreign` in Rust), or start its worker.
- **Use the same Rustvello version** on both sides: `rustvello==X` from PyPI and
  `rustvello = "=X"` from crates.io.
