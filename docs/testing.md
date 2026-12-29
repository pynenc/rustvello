# Testing code that calls tasks

A unit test needs no worker and no database. Turn on synchronous dev mode and every task runs
at once, in the test itself:

```bash
RUSTVELLO__DEV_MODE_FORCE_SYNC=true pytest
RUSTVELLO__DEV_MODE_FORCE_SYNC=true cargo test    # with .from_env() on the builder
```

`App(dev_mode_force_sync=True)` in Python and `.dev_mode(true)` in Rust do the same for one app.

## Replace a task

`app.mock` replaces a task that you do not want to run in a test: it is slow, it charges a
card, or it is **written in another language**, so its code is not here.

````{tab} Python
```python
from rustvello import App, TaskLanguage

app = App("shop", dev_mode_force_sync=True)


@app.foreign_task(TaskLanguage.Rust, module="shop")
def price(sku: str) -> int: ...


def checkout(sku: str) -> int:
    return price(sku).result() + 5


def test_checkout() -> None:
    with app.mock(price, returns=42) as calls:
        assert checkout("sku-1") == 47
    assert calls == [{"sku": "sku-1"}]
```
````

````{tab} Rust
```rust
#[tokio::test]
async fn test_checkout() -> RustvelloResult<()> {
    let mut app = Rustvello::builder().app_id("shop").dev_mode(true).build().await?;
    app.register(PriceTask::new())?;
    let calls = app.mock(&PriceTask::new(), |_| Ok(42))?;

    assert_eq!(checkout(&app, "sku-1").await?, 47);
    assert_eq!(calls.all(), [serde_json::json!({"sku": "sku-1"})]);
    Ok(())
}
```
````

The mock is found by the task, not by an import, so it works wherever the task is called from.

What a mocked task can do:

| Wanted                     | Python                                           | Rust                                            |
| -------------------------- | ------------------------------------------------ | ----------------------------------------------- |
| Return a value             | `app.mock(price, returns=42)`                    | `app.mock(&task, \|_\| Ok(42))`                 |
| Fail                       | `app.mock(price, raises=ValueError("no price"))` | `app.mock(&task, \|_\| Err(error))`             |
| Answer by arguments        | `app.mock(price, lambda sku: len(sku))`          | `app.mock(&task, \|p\| Ok(p.sku.len() as i64))` |
| A task of another language | The same                                         | `app.mock_foreign(&proxy, \|p\| Ok(42))`        |
| A task known only by name  | `app.mock("rust::shop.price", returns=42)`       | Register a proxy for it                         |
| How long it lasts          | The `with` block                                 | As long as the app: use one app per test        |

## What a mocked task checks

A call to a mocked task gives a normal run that has ended, so these work as with a worker:

- `result()`, `status`, `wait_results`, [`then` and `when_all`](workflows.md#then-and-when_all-run-a-task-after-others).
- **Failures.** The call itself does not fail; `result()` raises, and the steps after it never run.
- **Wrong arguments** are an error, so a typo does not hide behind the mock.
- **JSON.** Arguments and results pass through JSON: a value that a worker could not store fails here too.

## Limits

- A mock works in synchronous dev mode only, so it cannot reach production by accident.
- It works inside the test process. A worker in another process runs the real task.
- Retries, time limits, rate limits and concurrency limits belong to the worker. To test them, use
  the in-memory or SQLite backend with a real worker.
- In Python, a workflow runs once and nothing is saved: a sleep ends at once, and `wait_signal` is an
  error, because nobody can send the signal while the workflow runs inside the call.
- In Rust, a workflow that uses `WorkflowRoot::current()` needs a worker. Code that calls the workflow
  can mock it.
- In Python, a real task that raises in synchronous dev mode raises at the call, with its own error.
  A mocked one fails like in a worker: `result()` raises `RuntimeError`.
