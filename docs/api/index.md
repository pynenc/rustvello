# API Reference

```{toctree}
:maxdepth: 1

python
```

For Python, see the [Python API](python.md). For Rust, see the crates below.

## Rust API (docs.rs)

All public Rust APIs are documented with `cargo doc` and published to docs.rs.

| Crate                  | docs.rs                                                              | Description                                                |
| ---------------------- | -------------------------------------------------------------------- | ---------------------------------------------------------- |
| `rustvello`            | [docs.rs/rustvello](https://docs.rs/rustvello)                       | Application layer, builder, runner                         |
| `rustvello-proto`      | [docs.rs/rustvello-proto](https://docs.rs/rustvello-proto)           | DTOs, identifiers, status FSM, config                      |
| `rustvello-core`       | [docs.rs/rustvello-core](https://docs.rs/rustvello-core)             | Core ports: Broker, InvocationControlBackend, StateBackend |
| `rustvello-macros`     | [docs.rs/rustvello-macros](https://docs.rs/rustvello-macros)         | `#[rustvello::task]` proc macro                            |
| `rustvello-mem`        | [docs.rs/rustvello-mem](https://docs.rs/rustvello-mem)               | In-memory backend implementations                          |
| `rustvello-sqlite`     | [docs.rs/rustvello-sqlite](https://docs.rs/rustvello-sqlite)         | SQLite backend implementations                             |
| `rustvello-redis`      | [docs.rs/rustvello-redis](https://docs.rs/rustvello-redis)           | Redis backend implementations                              |
| `rustvello-mongo`      | [docs.rs/rustvello-mongo](https://docs.rs/rustvello-mongo)           | MongoDB backend implementations                            |
| `rustvello-rabbitmq`   | [docs.rs/rustvello-rabbitmq](https://docs.rs/rustvello-rabbitmq)     | RabbitMQ broker                                            |
| `rustvello-postgres`   | [docs.rs/rustvello-postgres](https://docs.rs/rustvello-postgres)     | PostgreSQL trigger store                                   |
| `rustvello-celler`     | [docs.rs/rustvello-celler](https://docs.rs/rustvello-celler)         | Celler store, optional and new                             |
| `rustvello-otel`       | [docs.rs/rustvello-otel](https://docs.rs/rustvello-otel)             | OTLP lifecycle exporter                                    |
| `rustvello-monitoring` | [docs.rs/rustvello-monitoring](https://docs.rs/rustvello-monitoring) | Web dashboard                                              |
| `rustvello-cli`        | [docs.rs/rustvello-cli](https://docs.rs/rustvello-cli)               | CLI binary                                                 |
| `rustvello-test-suite` | [docs.rs/rustvello-test-suite](https://docs.rs/rustvello-test-suite) | Backend compliance tests                                   |

To generate the full API docs locally:

```bash
cargo doc --workspace --no-deps --open
```

---

## PyO3-Exposed Methods

The `rustvello-python` crate exposes Rust APIs to Python via PyO3.
The methods below are the operational surface used by the pynenc adapters.

### Composite Methods (Rustvello App)

These methods execute multi-step orchestration flows in Rust (single FFI boundary)
and are used by pynenc's native orchestrator path.

| Method                                                               | Description                                                                                                    |
| -------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------- |
| `set_invocation_status(inv_id, status, runner_id)`                   | Status transition + history + trigger + waiter side-effects                                                    |
| `register_invocations(batch, runner_id)`                             | Batch registration + broker routing + history                                                                  |
| `set_invocation_result(inv_id, serialized_result, runner_id)`        | Persist result + success transition + downstream updates                                                       |
| `set_invocation_exception(inv_id, error_type, error_msg, runner_id)` | Persist error + failure/retry transition                                                                       |
| `set_invocation_retry(inv_id, runner_id)`                            | Retry transition + re-enqueue                                                                                  |
| `get_invocations_to_run(max_num, runner_id)`                         | Pull runnable invocations for execution                                                                        |
| `route_call(call)`                                                   | Task submission in one call                                                                                    |
| `reroute_invocations(inv_ids, runner_id)`                            | Requeue invocations for execution                                                                              |
| `trigger_loop_iteration(runner_id)`                                  | Evaluate all trigger conditions                                                                                |
| `check_atomic_services(runner_id)`                                   | One round of the atomic service: triggers and the care for the store. `None` when another process has the turn |

### Query Methods

Methods exposed for querying invocation and runner state. Lists come in pages: `limit` is 100 by
default and at most 1,000, and the answer is `(lines, next)`. Pass `next` as `after` for the next page;
`None` means that this was the last one.

| Method                                                                    | Description                                                            |
| ------------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| `get_invocation_status(inv_id)`                                           | Get current status record                                              |
| `list_runs(task_module?, task_name?, statuses?, call_id?, limit, after?)` | The runs that fit, the last submitted first                            |
| `count_runs(task_module?, task_name?, statuses?, call_id?, most)`         | How many fit, as `(number, exact)`; the count stops at `most` (10,000) |
| `find_existing(task_module, task_name, statuses, cc_args?)`               | The run submitted first that fits, or `None`                           |
| `get_blocking_invocations(max_num)`                                       | Fetch invocations currently blocked on dependencies                    |
| `filter_by_status(inv_ids, statuses)`                                     | Filter a set of invocation IDs by status                               |

The state stores have `list_history`, `history_page`, `list_child_invocations`,
`list_workflow_invocations`, `workflow_types`, `list_workflow_runs`, `list_runner_contexts` and
`list_attempts` (the runs that a worker had), with the same `limit` and `after`.

### Lifecycle Methods

| Method                                                                             | Description                                                                                    |
| ---------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| `init_logging(...)`                                                                | Initialize Rust logging subscriber from Python                                                 |
| `list_active_runners(seen_within_seconds, can_run_atomic_service?, limit, after?)` | Runners with a recent sign of life                                                             |
| `stale_runs(status, older_seconds, limit, after?)`                                 | Runs that have to be taken back: `PENDING` for too long, or `RUNNING` on a runner that is dead |
| `service_turns(runner_id?, limit, after?)`                                         | The last rounds of the atomic service                                                          |
| `record_atomic_service_execution(runner_id, start_ts, end_ts)`                     | Persist one round of the atomic service                                                        |
| `run_auto_purge(max_age_secs)`                                                     | Purge finalized invocations past retention window                                              |
| `register_heartbeat(runner_id, can_run_atomic_service)`                            | Publish runner heartbeat                                                                       |

---

## Exception Classes

PyO3-exposed exceptions that map from `RustvelloError` variants:

| Python Exception           | Rust Variant                              | Raised When                                    |
| -------------------------- | ----------------------------------------- | ---------------------------------------------- |
| `RetryError`               | `Retry`                                   | Task explicitly requests retry                 |
| `ConcurrencyRetryError`    | `ConcurrencyRetry`                        | Concurrency policy triggers retry              |
| `InvocationNotFoundError`  | `InvocationNotFound`                      | Invocation ID does not exist in the backend    |
| `StatusTransitionError`    | `InvalidStatusTransition`                 | Status transition violates FSM rules           |
| `StatusOwnershipError`     | `OwnershipViolation`                      | Runner ownership rules are violated            |
| `StatusRaceConditionError` | `StatusRaceCondition`                     | Optimistic status update raced                 |
| `SerializationError`       | `Serialization`                           | JSON serialization/deserialization failed      |
| `TaskNotFoundError`        | `TaskNotFound`                            | Task ID does not exist                         |
| `TaskNotRegisteredError`   | `TaskNotRegistered`                       | Task exists but not registered in this app     |
| `ConfigurationError`       | `Configuration`                           | Configuration parsing or validation failed     |
| `StateBackendError`        | `Infrastructure`                          | Infrastructure/backend error (non-runner kind) |
| `RunnerError`              | `TaskExecution` / `Infrastructure(Other)` | Task callback or runner-side failure           |
| `InternalError`            | `Internal`                                | Internal engine error                          |

Exceptions in the `rustvello` module inherit from `RustvelloError`.
In pynenc-facing adapters, status exceptions are translated to pynenc
exceptions (`InvocationStatusTransitionError`, `InvocationStatusOwnershipError`) with
structured fields preserved.

---

## Python API

:::{admonition} Two Python surfaces
:class: seealso
Use `rustvello` directly for the lightweight standalone Python queue. Use
`pynenc-rustvello` when you want the full Pynenc framework, including its CLI,
plugins, import discovery, and Pynmon views.
:::

The `rustvello` wheel exposes a small Python API over the Rust engine:

- `App.task(...)` registers synchronous Python callables as tasks.
- `App.workflow(...)` registers explicit workflow roots.
- `workflow_root()` is available inside a workflow invocation for deterministic
  `random()`, `utc_now()`, and `uuid()` operations.
- `TaskConfig(is_workflow_task=True)` remains available for lower-level
  adapters that translate another framework's workflow decorator.

- **[py-rustvello on PyPI](https://pypi.org/project/rustvello/)** — standalone Python wheel
- **[pynenc Python API](https://docs.pynenc.org)** — decorators, builder, configuration

---

## crates.io

| Crate                  | Link                                                                                   |
| ---------------------- | -------------------------------------------------------------------------------------- |
| `rustvello`            | [crates.io/crates/rustvello](https://crates.io/crates/rustvello)                       |
| `rustvello-proto`      | [crates.io/crates/rustvello-proto](https://crates.io/crates/rustvello-proto)           |
| `rustvello-core`       | [crates.io/crates/rustvello-core](https://crates.io/crates/rustvello-core)             |
| `rustvello-macros`     | [crates.io/crates/rustvello-macros](https://crates.io/crates/rustvello-macros)         |
| `rustvello-mem`        | [crates.io/crates/rustvello-mem](https://crates.io/crates/rustvello-mem)               |
| `rustvello-sqlite`     | [crates.io/crates/rustvello-sqlite](https://crates.io/crates/rustvello-sqlite)         |
| `rustvello-redis`      | [crates.io/crates/rustvello-redis](https://crates.io/crates/rustvello-redis)           |
| `rustvello-monitoring` | [crates.io/crates/rustvello-monitoring](https://crates.io/crates/rustvello-monitoring) |
| `rustvello-cli`        | [crates.io/crates/rustvello-cli](https://crates.io/crates/rustvello-cli)               |
