# Architecture

Rustvello is organized as a Rust workspace of 16 crates with focused responsibilities.
This page describes how they fit together, the data model, core trait signatures,
the invocation state machine, and the cross-language design.

---

## Pynenc Integration

Rustvello also integrates with [Pynenc](https://docs.pynenc.org) as an optional high-performance
backend plugin. While this page documents Rustvello's internal Rust design, Python users who access
Rustvello through Pynenc can refer to the [Pynenc overview](https://docs.pynenc.org/en/latest/overview.html)
for the Python perspective.

The Pynenc-specific adapter is an external consumer of Rustvello's Python and
wire contracts; it is not a crate or Python package in this repository.

## Architecture Maps

These static maps summarize the ownership and data-flow boundaries described
in the sections below. They are maintained as documentation assets rather than
generated from runtime code.

![Rustvello workspace crate dependency map](_static/architecture-crates.svg)

Workspace dependency direction.

![Invocation lifecycle and component ownership flow](_static/architecture-invocation-lifecycle.svg)

Submission, execution, persistence, and recovery ownership.

![Backend traits, implementations, and compliance suites](_static/architecture-backend-traits.svg)

Backend contracts and deployment boundaries.

![Standalone Python, PyO3, Rust engine, and external Pynenc adapter flow](_static/architecture-python.svg)

Python and external Pynenc integration boundaries.

![Trigger and atomic-service coordination flow](_static/architecture-atomic-trigger.svg)

Recovery, trigger evaluation, and who does them. The store gives out the turns, one for each service
(`take_turn`, [below](#invocationcontrolbackend)).

![Monitoring data flow from backend traits to browser views](_static/architecture-monitoring.svg)

Monitoring reads and operator actions.

![Workflow context and deterministic replay data flow](_static/architecture-workflow.svg)

Explicit workflow identity and root-scoped deterministic data behavior.

![Rustvello orchestration module and responsibility boundaries](_static/architecture-orchestration.svg)

Concrete orchestration, backend ports, task catalog, and runner control plane after the 0.5 refactor.

## Crate Dependency Graph

```text
rustvello-proto              Pure data types — DTOs, identifiers, config, status FSM
    │
rustvello-core               Trait definitions + business logic managers
    │                        Broker, InvocationControlBackend, StateBackend, TriggerStore,
    │                        PayloadStore, PayloadManager, Task, DynTask,
    │                        InvocationHandle, TriggerManager, Context system
    │
    ├── rustvello-mem         In-memory implementations (dev/testing)
    ├── rustvello-sqlite      SQLite implementations (single-host production)
    ├── rustvello-redis       Redis implementations (distributed)
    ├── rustvello-postgres    PostgreSQL trigger store
    ├── rustvello-mongo       MongoDB implementations (driver v3)
    ├── rustvello-mongo3      MongoDB implementations (driver v2 — legacy)
    ├── rustvello-rabbitmq    RabbitMQ broker
    ├── rustvello-celler      Celler, an optional store of our own (new)
    │   ├── rustvello-celler-log   its log and files on one disk
    │   └── rustvello-celler-repl  how several keepers agree
    │
rustvello-macros              #[rustvello::task] proc-macro — zero-cost compile-time
    │                         task registration via inventory crate
    │
rustvello                     Application layer — RustvelloApp, RustvelloBuilder,
    │                         TaskRunner, TriggerBuilder, TaskRegistry,
    │                         auto-discover via inventory::collect!
    │
    ├── rustvello-monitoring  Web dashboard (Axum + Askama + SVG)
    ├── rustvello-otel        OTLP lifecycle EventEmitter adapter
    ├── rustvello-test-suite  Macro-generated backend compliance tests
    │
    ├── rustvello-python      PyO3 #[pyclass] wrappers (Rust → Python bridge)
    │
    └── rustvello-cli         CLI binary (rustvello status / list / purge / info / config)

py-rustvello/ (Python wheel — cdylib built with maturin)
    └── rustvello Python package — exposes PyO3-wrapped Rust backends

external Pynenc adapter (separate distribution/repository)
    └── consumes py-rustvello and maps Pynenc interfaces to Rustvello contracts
```

---

## Python Integration Architecture

Rustvello powers Python applications through a three-layer architecture.
Each layer has a single responsibility:

```text
┌─────────────────────────────────────────────┐
│            User Python Code                 │
│   app = PynencBuilder().rustvello_redis()   │
│                    .build()                 │
└──────────────────┬──────────────────────────┘
                   │ pynenc ABC interface
┌──────────────────▼──────────────────────────┐
│          pynenc-rustvello                   │
│   Python adapters (broker.py, orchestrator. │
│   py, state_backend.py, trigger.py, ...)    │
│   Stateless bridges: type conversion only   │
└──────────────────┬──────────────────────────┘
                   │ PyO3 bindings
┌──────────────────▼──────────────────────────┐
│          py-rustvello (rustvello wheel)      │
│   PyO3-exposed Rust structs:                │
│   RustMemBroker, RustRedisBroker, ...       │
└──────────────────┬──────────────────────────┘
                   │ Rust trait calls
┌──────────────────▼──────────────────────────┐
│          rustvello-core / rustvello-mem /    │
│          rustvello-redis / ...              │
│   Pure Rust implementations                 │
└─────────────────────────────────────────────┘
```

| Layer           | Package                                                          | Knows about pynenc?         | Contains logic?       |
| --------------- | ---------------------------------------------------------------- | --------------------------- | --------------------- |
| Rust core       | `rustvello` (crates)                                             | No                          | All logic lives here  |
| PyO3 bindings   | `rustvello` (wheel)                                              | No                          | Type conversion only  |
| Python adapters | [`pynenc-rustvello`](https://github.com/pynenc/pynenc_rustvello) | Yes — satisfies pynenc ABCs | No — stateless bridge |
| Framework       | `pynenc`                                                         | No rustvello knowledge      | Plugin discovery only |

---

## Data Model (`rustvello-proto`)

### Identifiers

| Type                  | Structure                                  | Purpose                                                                 |
| --------------------- | ------------------------------------------ | ----------------------------------------------------------------------- |
| `TaskId`              | `{ language: TaskLanguage, module, name }` | Uniquely identifies an executable definition as `language::module.name` |
| `CallId`              | `{ task_id: TaskId, args_id: String }`     | Deterministic identity for task + args (SHA-256 of serialized args)     |
| `InvocationId`        | newtype `String` (UUID v4)                 | Unique execution instance                                               |
| `RunnerId`            | newtype `String` (UUID v4)                 | Identifies a runner process                                             |
| `ConditionId`         | newtype `String` (SHA-256)                 | Identifies a trigger condition                                          |
| `TriggerDefinitionId` | newtype `String` (SHA-256)                 | Identifies a trigger definition                                         |

### Invocation Status — Finite State Machine

```{mermaid}
graph TD
    Start(( )) -->|init| Registered

    Registered -->|schedule| Pending
    Registered -->|limit reached, wait| CC[ConcurrencyControlled]
    Registered -->|limit reached, skip| CCFinal[ConcurrencyControlledFinal]

    CC -->|place freed: woken| Rerouted
    Rerouted -->|schedule| Pending
    Rerouted -->|still controlled| CC

    Pending -->|run| Running
    Pending -->|crash / OOM| Killed
    Pending -->|re-route| Rerouted
    Pending -->|timeout| PR[PendingRecovery]

    PR -->|re-queue| Rerouted

    Running -->|complete| Success
    Running -->|error| Failed
    Running -->|crash / OOM| Killed
    Running -->|retry| Retry
    Running -->|suspend| Paused
    Running -->|timeout| RR[RunningRecovery]

    RR -->|re-queue| Rerouted

    Paused -->|continue| Running
    Paused -->|crash / OOM| Killed

    Killed -->|re-queue| Rerouted

    Retry -->|schedule when due| Pending
    Retry -->|limit reached, wait| CC
    Retry -->|limit reached, skip| CCFinal

    Live[any non-final status] -->|user cancel| Cancelled

    Success --> End(( ))
    Failed --> End
    CCFinal --> End
    Cancelled --> End

    classDef available fill:#22863a,color:#fff,stroke:#1a6e2e,stroke-width:2px
    classDef execution fill:#6f42c1,color:#fff,stroke:#5a32a3,stroke-width:2px
    classDef recovery fill:#e36209,color:#fff,stroke:#c55404,stroke-width:2px
    classDef queue fill:#0366d6,color:#fff,stroke:#025ab5,stroke-width:2px
    classDef termFail fill:#cb2431,color:#fff,stroke:#a91d28,stroke-width:2px
    classDef termSuccess fill:#28a745,color:#fff,stroke:#1e7e34,stroke-width:2px
    classDef point fill:#586069,color:#fff,stroke:#586069

    class Registered,Rerouted,Retry available
    class Running,Paused execution
    class PR,RR,Killed recovery
    class Pending,CC queue
    class Failed,CCFinal,Cancelled termFail
    class Success termSuccess
    class Start,End point
```

**Colour legend** —
🟢 Green: available for run (Registered, Rerouted, Retry) ·
🟣 Purple: execution (Running, Paused) ·
🟠 Orange: recovery / kill (PendingRecovery, RunningRecovery, Killed) ·
🔵 Blue: queued (Pending, ConcurrencyControlled) ·
🔴 Red: terminal failure (Failed, ConcurrencyControlledFinal, Cancelled) ·
✅ Green: terminal success (Success)

14 states. Terminal states: `Success`, `Failed`, `Cancelled`, `ConcurrencyControlledFinal`.
`Cancelled` is reachable from every non-final status and bypasses runner
ownership; see {doc}`retries-timeouts-cancellation`.
`Killed` and `Rerouted` are **not** terminal — they re-enter the lifecycle via `Rerouted` → `Pending`.
Transitions are validated by `InvocationStatus::valid_transitions()` at runtime.

Mermaid source: [`_static/invocation-status-fsm.mmd`](_static/invocation-status-fsm.mmd)

### Configuration

| Struct          | Key Fields                                                                                                                                           |
| --------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `AppConfig`     | `app_id`, `dev_mode_force_sync`, `max_pending_seconds`, `heartbeat_interval_seconds`, `runner_dead_after_seconds`, `recovery_check_interval_seconds` |
| `TaskConfig`    | `max_retries`, `concurrency_control`, `running_concurrency`, `key_arguments`, `is_workflow_task`, `on_concurrency_limit`, `rate_limit`               |
| `PayloadConfig` | `inline_threshold`, `max_payload_size`, `cache_bytes`, `compression_level`, `sweep_grace_secs` (see {doc}`payloads`)                                 |

---

## Core Traits (`rustvello-core`)

All core traits are `Send + Sync` and use `#[async_trait]` for object safety with
`Arc<dyn Trait>` dispatch. The code blocks below show the main methods of each, not all.

### Lists come in pages

No call to a store returns a list that grows with the number of runs. `rustvello_core::page` has the
types for it:

- **`PageSize`** is 1 to 1,000 lines, whatever was asked for.
- **`Page { items, next }`**: `next` is a cursor, the place of the last line. The next page begins
  behind it, not at a number of lines to skip (an offset), so nothing is shown twice or missed when
  runs come in between, and the last page costs what the first one costs.
- **Order**: by a time that never changes, then by id. Runs are listed with the last submitted first.
- **`Count`** stops at a limit: `Exact(n)`, or `AtLeast(n)` when there are more.
- A call that gets a list of ids, such as `get_invocations`, takes at most 500 of them.

```rust
let failed = RunFilter { statuses: vec![InvocationStatus::Failed], ..RunFilter::default() };
let mut after = None;
loop {
    let page = backend.list_runs(&failed, after.as_ref(), PageSize::new(200)).await?;
    for run in &page.items { /* ... */ }
    after = page.next;
    if after.is_none() { break; }
}
```

### Broker

Routes invocations into queues and retrieves the next one for a worker.

```rust
pub trait Broker: Send + Sync {
    async fn route_invocation_with_options(
        &self, id: &InvocationId, task_id: Option<&TaskId>, queue: &str, priority: f64
    ) -> RustvelloResult<()>;
    async fn retrieve_invocation_for_language_from_queue(
        &self, language: TaskLanguage, queue: &str
    ) -> RustvelloResult<Option<InvocationId>>;
    async fn count_invocations_in_queues(
        &self, queues: &[String], task_id: Option<&TaskId>
    ) -> RustvelloResult<usize>;
    async fn purge(&self, task_id: Option<&TaskId>) -> RustvelloResult<()>;

    // Optional, each with a default
    async fn next_delivery(
        &self, language: TaskLanguage, queues: &[String]
    ) -> RustvelloResult<Option<Delivery>>;                  // works when picks_next()
    async fn next_deliveries(
        &self, language: TaskLanguage, queues: &[String], most: usize
    ) -> RustvelloResult<Vec<Delivery>>;                     // shared by slots when delivers_many()
    async fn wait_for_work(
        &self, wants: &WorkWants<'_>, cancel: &CancellationToken
    ) -> bool;                                               // ends by itself when tells_of_work()
    async fn oldest_waiting(&self, queue: &str) -> RustvelloResult<Option<Duration>>;
}
```

- **`next_delivery`** is one question for the next run: one that somebody waits for, else the first of
  the queues. Where the store has the run too, the answer brings it along with its call and its
  number of retries. SQLite, PostgreSQL, Redis, Celler and memory have it.
- **`next_deliveries`** is the same question for many runs. PostgreSQL answers it with one statement
  and one commit, so the slots of a process that are free at the same time share one question
  (`orchestration/fetching.rs`). A run that no slot took in the end goes back with `give_back`.
- **`wait_for_work`** is told what the worker looks for. Memory and Celler end it when such work comes;
  with the others one of the worker's idle slots asks again after `idle_sleep_ms`, for all of them
  (`runner/lookout.rs`).

### InvocationControlBackend

Persists atomic invocation control decisions: lifecycle transitions, execution
ownership, concurrency indexes, wait graphs, heartbeats, and recovery claims.
It does not publish work or persist calls, results, or history.

```rust
pub trait InvocationControlBackend: Send + Sync {
    // Lifecycle
    async fn register_invocation_with_id(
        &self, id: &InvocationId, call: &CallDTO, runner_id: Option<&RunnerId>
    ) -> RustvelloResult<InvocationStatusRecord>;
    async fn set_invocation_status(
        &self, id: &InvocationId, status: InvocationStatus, runner_id: Option<&RunnerId>
    ) -> RustvelloResult<InvocationStatusRecord>;
    async fn get_invocation_status(&self, id: &InvocationId) -> RustvelloResult<InvocationStatusRecord>;

    // Concurrency control
    async fn check_running_concurrency(
        &self, task_id: &TaskId, config: &TaskConfig, cc_args: Option<&SerializedArguments>
    ) -> RustvelloResult<bool>;

    // Queries
    async fn list_runs(
        &self, filter: &RunFilter, after: Option<&RunCursor>, size: PageSize
    ) -> RustvelloResult<Page<RunRow, RunCursor>>;
    async fn count_runs(&self, filter: &RunFilter, most: u64) -> RustvelloResult<Count>;
    async fn wait_for_end(&self, ids: &[InvocationId], at_most: Duration) -> RustvelloResult<()>;

    // Runners and recovery
    async fn register_heartbeat(
        &self, runner_id: &RunnerId, can_run_atomic_service: bool
    ) -> RustvelloResult<()>;
    async fn leave(&self, runner_ids: &[RunnerId]) -> RustvelloResult<()>;
    async fn take_turn(
        &self, service: &str, runner_id: &RunnerId, hold: Duration
    ) -> RustvelloResult<bool>;
    async fn stale_runs(
        &self, status: InvocationStatus, older: Duration, after: Option<&SinceCursor>, size: PageSize
    ) -> RustvelloResult<Page<StaleRun, SinceCursor>>;
}
```

The trait is made of smaller ones: `OrchestratorStatus`, `OrchestratorConcurrency`,
`OrchestratorBlocking`, `OrchestratorQuery` and `OrchestratorRecovery`.

- **`wait_for_end`** returns when one of the runs may have ended. Whoever waits for a result uses it
  instead of asking again and again.
- **`take_turn`** says "I do this service for so long, unless somebody else has it". One process then
  does recovery, triggers, purge and the like for all. **`leave`** gives the turns back at an orderly
  stop, and the runner is no longer counted as alive.

### StateBackend

Stores and retrieves calls, task results, errors and history (simplified).

```rust
pub trait StateBackendCore: Send + Sync {
    async fn store_result(&self, id: &InvocationId, result: &Payload) -> RustvelloResult<()>;
    async fn get_result(&self, id: &InvocationId) -> RustvelloResult<Option<Payload>>;
    async fn store_error(&self, id: &InvocationId, error: &TaskError) -> RustvelloResult<()>;
    async fn get_error(&self, id: &InvocationId) -> RustvelloResult<Option<TaskError>>;
    async fn list_history(
        &self, id: &InvocationId, after: Option<&HistoryCursor>, size: PageSize, order: Order
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>>;
}
```

`StateBackendQuery` adds the lists of children and of workflows (`list_related`,
`list_workflow_runs`), `StateBackendRunner` the contexts of the runners and the history of a time range
(`history_page`), and `StateBackendJoin` what `then` and `when_all` store.

A `Payload` is either inline text or a reference to a stored value. The
payload layer seals values before the state backend sees them, so a backend
never stores a large value in a record.

### PayloadStore

Keeps large values (64 KiB or more by default) in chunks of 1 MiB, named by
the SHA-256 digest of their text, with the invocations that hold them. One
implementation per backend, in the same database as the state. Chunks are
written first and the manifest last; a stored value is never rewritten; a
read checks the chunk count and length; the sweep deletes values nobody holds
after a grace period. `PayloadManager` sits on top: size routing, zstd
(Zstandard) compression, a cache bounded in bytes, holds and the sweep. See
{doc}`payloads`.

### TriggerStore

Stores trigger definitions, condition matches, execution claims, and durable
monitoring evidence. All trigger methods are required for every full trigger
backend. `EventRecord` and `TriggerRunRecord` are persisted and queried through
the backend's native storage primitives; the shared evidence contract has no
unsupported implementation path. RabbitMQ is a broker-only component and does
not expose a trigger store.

Trigger firings go through an outbox. `claim_trigger_runs_with_records` claims a
run, stores its record with the planned invocation id and consumes its valid
conditions; stores that commit these together report
`atomic_trigger_claims() == true`, the others use the trait's ordered default,
which the next evaluator repairs. `get_pending_trigger_runs` lists claimed runs
without an attached invocation, and the orchestrator's trigger loop publishes
them under the run-derived invocation id, through the atomic publication port
when the backend has one and through ordered idempotent writes otherwise. See
{doc}`guarantees` for which backends are proven under process death.

The stable monitoring DTOs live in `rustvello-proto`. Events retain payload,
emitter, matched-condition, and produced-invocation links. Trigger runs retain
arguments, timestamps, the produced invocation, and one participant entry per
condition source.

---

## Application Layer (`rustvello`)

### Orchestration Boundaries

The concrete `Orchestrator` is the application service that sequences complete
invocation use cases. `InvocationControlBackend` is the replaceable persistence
port for authoritative control state. The names now describe their boundaries:
the backend controls atomic invocation state, while the concrete orchestrator
orders multi-port application operations.

| Component                  | Owns                                                                                                 | Must not own                                                        |
| -------------------------- | ---------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------- |
| `InvocationControlBackend` | Status FSM, execution ownership, concurrency indexes, wait graph, runner heartbeats, recovery claims | Invocation payloads/results/history, broker delivery, task registry |
| `StateBackend`             | Calls, invocation DTOs, results, exceptions, history, workflow data                                  | Status-transition authority, queue delivery                         |
| `Broker`                   | Pending delivery and queue/priority ordering                                                         | Invocation lifecycle or result state                                |
| concrete `Orchestrator`    | Ordering and error propagation for cross-backend use cases                                           | Durable state of its own, task definitions, backend-specific policy |
| `TaskCatalog`              | Registration, foreign declarations, executable lookup, effective task configuration                  | Invocation lifecycle and worker scheduling                          |
| `RustvelloApp`             | Configuration, task catalog, public application API, composition                                     | Backend implementation details                                      |

```text
RustvelloApp (public facade and composition root)
    |-- TaskCatalog (definitions, language, config, executable lookup)
    `-- Orchestrator (cross-backend use cases; owns no durable state)
          |-- InvocationControlBackend  atomic control-state operations
          |-- StateBackend              calls, outcomes, and history
          |-- Broker                    language/queue work delivery
          |-- PayloadManager            large arguments, results, carries
          `-- TriggerManager            trigger evidence and evaluation

Runner process
    `-- RunnerControlPlane (language, dispatch, heartbeat, recovery, shutdown)
          |-- Orchestrator (claim and invocation lifecycle use cases)
          |-- TaskCatalog (local executable lookup)
          `-- TaskExecutor
                |-- TokioExecutor (direct or bounded spawn_blocking)
                `-- RayonExecutor (bounded dedicated pool)
```

The concrete orchestrator modules are split by use case:

| Module                        | Responsibility                                                                            |
| ----------------------------- | ----------------------------------------------------------------------------------------- |
| `backends.rs`                 | Private `RuntimeBackends` bundle of shared backend ports                                  |
| `submission.rs`               | Submit/register use cases, workflow identity, runner-context history                      |
| `routing.rs`                  | Caller-owned routing and explicit rerouting                                               |
| `queueing.rs`                 | Runs reach their queue also when a process dies on the way                                |
| `dispatch.rs`, `retrieval.rs` | Which run a worker gets next, and query helpers                                           |
| `taking.rs`                   | How a worker takes the run that its queue handed out, and begins it                       |
| `control.rs`                  | Retry delays and cancellation                                                             |
| `suspension.rs`               | Workflows that sleep or wait for a signal                                                 |
| `joins.rs`                    | What `then` and `when_all` start, with no worker waiting                                  |
| `parking.rs`, `rate.rs`       | Runs that wait for a concurrency limit or a rate limit                                    |
| `turns.rs`                    | Work that one process does for all: which service, how often, who has the turn            |
| `maintenance.rs`              | Recovery of lost runs, and the repair of joins and parked runs                            |
| `at_once.rs`                  | The same upkeep for many runs, 16 at a time, or fewer where the store has few connections |
| `retention.rs`                | The purge of old runs, events and runners                                                 |
| `outbox.rs`                   | Claimed trigger runs that are not submitted yet                                           |
| `triggers.rs`                 | Trigger-loop execution and the rounds of the atomic service                               |
| `care.rs`                     | The part of the atomic service that looks after a store such as Celler                    |
| `workflow_events.rs`          | One event for the start and one for the end of a workflow run                             |

For example, `InvocationControlBackend::set_invocation_status` atomically
validates and stores one control-state transition. The concrete orchestrator's
corresponding operation also records history, releases waiters, schedules
auto-purge, and reports the transition to triggers. Those effects do not belong
inside a persistence adapter because they span several ports.

The concrete orchestrator is therefore the use-case boundary, while the
control backend remains an atomic persistence boundary. `RustvelloApp` methods
are thin facade methods on one Rust type, even though their `impl` blocks are
split across focused source files.

Orchestration operations are not distributed transactions. Only operations
explicitly guaranteed by an individual backend are atomic. A composite may
partially complete if a later backend call fails, so its steps must remain
retryable and idempotent where practical.

Broker delivery is at least once. `route_call`, which accepts a caller-owned
`InvocationId`, can be retried with the same ID after a publication failure;
control and state writes are upserts. A broker acknowledgement lost after a
successful publish can still produce duplicate messages, so atomic execution
ownership is the final duplicate-execution guard. A transactional outbox would
be required to make persistence and publication one atomic operation.

### `RustvelloApp`

The central public facade and composition root. It owns configuration and the
task catalog, constructs the runtime services, and exposes ergonomic submission
and execution methods. Analogous to pynenc's `Pynenc` class.

```rust
let app = Rustvello::builder()
    .app_id("my-app")
    .from_env()          // RUSTVELLO__* env vars
    .from_file("config.toml")
    .auto_discover_tasks()  // collects all #[rustvello::task] via inventory
    .build().await?;
```

### `#[rustvello::task]` Macro

The `#[rustvello::task]` attribute macro transforms a plain function into a typed,
serializable task with compile-time registration:

```rust
#[rustvello::task(max_retries = 3, concurrency = "arguments")]
fn process(data: String) -> String {
    data.to_uppercase()
}
// Generates: ProcessParams { data: String }, ProcessTask (impl Task)
```

Supported attributes:

| Attribute              | Type     | Description                                                          |
| ---------------------- | -------- | -------------------------------------------------------------------- |
| `max_retries`          | `u32`    | Retry attempts on failure                                            |
| `module`               | `&str`   | Module in the `TaskId`; default: `shop::orders` as `shop.orders`     |
| `concurrency`          | `&str`   | `"unlimited"` \| `"task"` \| `"argument"` \| `"none"`                |
| `key_arguments`        | `[&str]` | Argument names used as concurrency key                               |
| `is_workflow_task`     | `bool`   | Workflow marker set by the workflow macro or adapters                |
| `blocking`             | `bool`   | Move potentially blocking synchronous work off Tokio runtime threads |
| `on_concurrency_limit` | `&str`   | `"skip"` (default) or `"wait"`; see {doc}`configuration/index`       |
| `rate_limit`           | `&str`   | Most starts per period, for example `"10/m"`; see {doc}`rate-limits` |
| `rate_limit_by`        | `&str`   | `"task"` (default) or `"keys"`                                       |
| `rate_limit_burst`     | `u32`    | Starts allowed at once after a quiet time                            |

### Runner Control Plane and Executors

Every runner has an immutable `TaskLanguage` and `ExecutorKind`. Shared process
behavior lives in `RunnerControlPlane`: language/queue polling, concurrency
admission, heartbeat, stale-work recovery, trigger evaluation, cancellation,
and graceful shutdown. A `TaskExecutor` implementation owns only bounded local
execution of task code.

```text
PersistentTokioRunner (default)       RayonRunner (dedicated CPU fleet)
             |                                      |
             +---------- RunnerControlPlane --------+
                              |
                    Orchestrator::claim_next
                              |
             physical <language, logical queue>
                              |
                    admitted invocation
                              |
                 +------------+------------+------------------+
                 |                         |                  |
          TokioExecutor              RayonExecutor     SubprocessExecutor
       direct / spawn_blocking       bounded Rayon pool   worker processes
```

`PersistentTokioRunner` is the general-purpose default. Its executor runs short
synchronous callbacks directly and sends tasks configured with `blocking = true`
to Tokio's bounded blocking pool. `RayonRunner` remains an explicit deployment
choice for CPU-focused logical queues. Rayon schedules independent invocation
closures; it does not split one invocation's input unless task code itself uses
Rayon parallel iterators, `join`, or `scope`.

`SubprocessExecutor` (`ExecutorKind::Python`) is the executor for Python task
code that must not share one interpreter. `PersistentTokioRunner::with_subprocess_executor`
turns the worker slots into a bounded pool of child processes started from a
`SubprocessSpec { command, env, kind }`. Each child prints a `{"ready": true}`
line once it has imported the application, then answers one JSON request per
line (`invocation_id`, task identity, serialized `args`, `num_retries`, parent
id, trace carrier, workflow context) with `{"ok": true, "result": ...}` or
`{"ok": false, ...}` carrying the error report (`error_type`, `message`,
`traceback`, the class names in `error_types`, and the request of a `Retry` in
`retry`). The same report is read for in-process Python tasks
(`task_error_from_report`), so `retry_for_errors` matching and `Retry` work
exactly as for in-process execution; a child that dies mid-task is reported as
`WorkerProcessCrashed` and replaced. Before its answer, a child whose task waits for
other runs writes `{"event": "wait", "on": [ids]}`, and `{"event": "resume"}` when the wait is
over; each `wait` replaces the one before. A workflow body saves its steps through the
child's own connection to the backend, fenced by the attempt the runner stored; when it
sleeps or waits for a signal, the child answers `{"ok": false, "suspended": {...}}` and the
runner suspends the workflow. `py-rustvello` uses this executor for
`App.run(num_processes=N)` with `python -m rustvello.worker --child` as the
child command, so N CPU-bound Python tasks run on N cores while claiming,
heartbeats, recovery and trigger evaluation stay in the Rust control plane.

#### Lent slots

A task body that waits for other runs keeps its worker slot. So that those runs can
start, the runner lends the body one extra slot from its first wait until its attempt
ends:

- The body says what it waits for through the `WaitHandle` of its attempt
  (`rustvello_core::waiting`). `result()`, `wait_results()` and `InvocationHandle::wait` do
  this; a worker process sends the lines above.
- The lent slot takes the runs its own body waits for, else another run that somebody
  waits for, and never new work. A child that waits gets a lent slot too, so the chain
  goes on down to a run that waits for nothing.
- A body can wait for a step of `then` or `when_all` that does not exist as a run yet. The
  lent slot then takes the unfinished runs before it, found in the stored joins.
- It takes a run through its queue entry (`Broker::deliver_waited`), so the queue, the
  language and the delay of a retry count as for any other run. RabbitMQ cannot hand out
  one chosen message: there a run that never started is taken by its id.
- It is a worker of its own, with an id, a heartbeat and the class `LentWorker`, so
  recovery works as for the others. `max_lent_slots` limits how many a runner has.

#### Rate limits

{doc}`rate-limits` is the guide for users. Inside (`rustvello_core::rate`):

- **One time per key.** The algorithm is GCRA (generic cell rate algorithm), a token bucket
  stored as the time of the next free start. Checking and using up a start is one atomic
  update of the key's record, when a worker takes a run.
- **A line per key.** A submitted run of a limited task joins the line of its key. Only the
  first runs of the line, as many as the burst, are in their queue, with a not-before time.
  Workers are never offered the others, so a long line does not slow their polls. Every start
  and every cancelled run calls the next one.
- **Repair.** The maintenance pass (`recovery_check_interval_seconds`, 60 seconds by default)
  counts the lines again. This makes up for a worker that died, or an older one that took a
  run without calling the next.
- **Two ways to take a start.** `RuntimePublication::claim_rated` does it together with the
  status, where a backend can (`limits_rates()`). Elsewhere the engine takes the start from
  the `RateLimitStore` first and sets the status after it, so a crash in between wastes a
  start but never adds one.

At most `num_workers` times the depth of the waits are open, and about `num_workers` of
them compute.

The public runner set is intentionally small. `PersistentTokioRunner` is the
default and covers general workloads, including `blocking = true` tasks through
Tokio's blocking pool. `RayonRunner` is available for dedicated CPU-focused
logical queues. The previous per-invocation Tokio and always-blocking runner
surfaces were removed before 0.5 because they did not add a clear execution
model beyond those two supported choices.

---

## Cross-Language Architecture

Rustvello supports multi-language deployments where Python ([pynenc](https://docs.pynenc.org))
and Rust workers share the same broker and orchestrator under one `app_id`.

### Language-Qualified TaskId

Each `TaskId` carries a `language` field:

```text
rust::my_crate.add       ← Rust task (handled by Rust workers)
python::my_module.add    ← Python task (handled by Python workers)
```

### Routing

The broker maintains a separate physical execution lane for each language and
logical queue. Each worker fetches only work of its own language: every call that
hands out a run takes the language. Native queue brokers such as RabbitMQ use
separate physical queues; database-backed brokers may use indexed partitions.
This keeps Rust workers and Python workers isolated while sharing lifecycle and
result state.

### Wire Format

Cross-language calls use a canonical `BTreeMap<String, Payload>` format (JSON-encoded
values, deterministic key order) that both languages produce and consume identically.
A value of 64 KiB or more is a reference to the payload store; task code always
receives the whole value. The SHA-256 `args_id` hashes the digests of the
values, so it is identical in both runtimes and the same whether a value is
inline or stored.

---

## Crate Descriptions

### `rustvello-mem`

In-memory implementations using `tokio::sync::Mutex<HashMap>` and `VecDeque`.
Suitable for development, testing, and single-process use. Zero external dependencies.

### `rustvello-sqlite`

SQLite-backed implementations via `rusqlite`. Suitable for single-host deployments
where data must outlive the process. Compiles `libsqlite3` statically — no system
library required.

### `rustvello-redis`

Redis-backed broker, orchestrator, and state backend via `redis-rs`. Atomic
publication prevents partially visible submissions, dequeue uses expiring delivery
leases, and bounded connections recover after restart. Each list that a page or a service reads is a
sorted set, changed in the same script as the run, and only `purge()` looks through all keys. Work that
grows with the number of runs is cut in scripts of about 1,000 lines. An end wakes the parked runs of
all keys of its task when they are at most 16, otherwise only those of its own key; the maintenance
pass looks at the others. The optional durable profile
requires non-eviction plus AOF or RDB; private-CA TLS retains hostname validation.
See {doc}`contributing/redis-runtime-profile`. Deployment still owns Redis backup,
resource isolation and HA policy.

### `rustvello-mongo`

MongoDB 4.4 or newer. `MongoPool::connect` asks the server what it is. On a replica set it
uses transactions for submissions, the end of an attempt, retries, recovery, triggers and
signals. Taking a run is not a transaction but one atomic update of its status document,
so a worker that dies while it takes a run blocks nobody; recovery completes what is
missing. On a standalone server it writes in separate, ordered steps. The
{doc}`guarantees` page has one row for each of the two.

Every list reads one page from an index that already has its order, and recovery reads only what is
due. Lines that an older version wrote have no date and count as the oldest.

`rustvello-mongo3` is for servers from 3.6 and never uses transactions. It recovers the runs of dead
workers like the other one, in separate writes.

### `rustvello-celler`

Celler, an optional store of our own, new and not yet used in production. One thread decides
on rows in memory. The changes of each step go as one frame into a log, and the caller gets
its answer when the frame is on the disk of every keeper. `rustvello-celler-log` owns the
files, `rustvello-celler-repl` the agreement between several keepers. Both run in simulations with
random crashes. See {doc}`celler` and {doc}`celler-operations`.

### `rustvello-monitoring`

Axum web server with Askama HTML templates, plain CSS and plain JavaScript. All of it is compiled
in, and the pages load nothing from other servers. Features:

- **Overview** — what is wrong now, what waits and why, what runs, which workers answer
- **Timeline** — every change of status of every run, on the worker that made it
- **Runs** — filterable by status, task, worker and time range, those that need a look first
- **Logs** — turns the ids in pasted log lines into links
- **Workflows** — runs of a workflow side by side, with their children
- **Trigger evidence** — event list/detail and trigger-run participants
- **OTLP correlation** — timeline identities link to exported task-attempt records

### `rustvello-otel`

Maps versioned native lifecycle events to OpenTelemetry OTLP traces, logs,
worker resources, and completion sums. Transport executes behind the core bounded
asynchronous emitter, never on task paths.

### `rustvello-test-suite`

A single macro call generates the full compliance test suite for any backend:

```rust
rustvello_test_suite::suite_all!(MyBroker, MyOrchestrator, MyStateBackend);
```

Covers broker routing, orchestrator FSM, concurrency control, recovery, and
cross-language queue routing.

### `py-rustvello`

The maturin-built cdylib that produces the actual `rustvello` Python module. It depends on `rustvello-python` and enables the `extension-module` feature.

## Pynenc Framework

The pure-Python [pynenc](https://github.com/pynenc/pynenc) framework is a
separate repository and provides:

- Task decorators (`@app.task`)
- Builder API (`PynencBuilder`)
- Triggers and scheduling
- Monitoring (pynmon)

Pynenc can use Rustvello through an external adapter package. That adapter maps
the Rust-backed `Broker`, `Orchestrator`, and `StateBackend` to Pynenc's abstract
interfaces; no Pynenc-specific bridge classes live under `py-rustvello`.

## Composite Operations

:::{admonition} See also: Pynenc Docs
:class: seealso
To see how these composites are used by the native Python orchestrator, see the [Pynenc plugin reference](https://docs.pynenc.org/en/latest/reference/plugins.html).
:::

Composite operations bundle multiple trait calls (orchestrator, state backend,
history, trigger store, waiter, autopurge) into a single method. They are
implemented by the concrete `Orchestrator` application service and
are the mechanism that enables native-mode orchestration in the pynenc Python
binding.

### Why Composites?

Without composites, each orchestration step requires a separate FFI call from
Python → Rust, each acquiring and releasing the GIL. Composites reduce this to
a single FFI call per orchestration operation:

```text
Without composites (mixed mode):
  Python ──FFI──▶ check_concurrency()
  Python ──FFI──▶ set_status()
  Python ──FFI──▶ update_history()
  Python ──FFI──▶ evaluate_triggers()
  Python ──FFI──▶ notify_waiters()

With composites (native mode):
  Python ──FFI──▶ set_invocation_status_full()  ← all 5 steps in one call
```

### Coordinator Hot-Path Composites

The 5 hot-path composites cover the most frequently executed orchestration paths:

| Method                          | Description                                                                    |
| ------------------------------- | ------------------------------------------------------------------------------ |
| `register_invocations_full`     | Register invocation + concurrency check + route to broker + record history     |
| `set_invocation_status_full`    | Status change + history + trigger evaluation + waiter notification + autopurge |
| `get_invocations_to_run_full`   | Retrieve from broker + set to Running + record history                         |
| `set_invocation_result_full`    | Store result + set Success + history + triggers + waiters                      |
| `set_invocation_exception_full` | Store error + set Failed/Retry + history + triggers                            |

### Extended Composites

Additional composites for less frequent but still critical operations:

| Method                     | Description                                                                                                                |
| -------------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| `route_call()`             | Task submission: register + concurrency check + broker route in one call                                                   |
| `set_invocation_retry()`   | Retry handling: update status + re-enqueue + history                                                                       |
| `check_atomic_services()`  | One round of the atomic service: triggers, care for the store, a record of both. Nothing when another process has the turn |
| `trigger_loop_iteration()` | Evaluate all pending trigger conditions in one pass                                                                        |

---

## Dual-Mode Architecture

:::{admonition} See also: Pynenc Docs
:class: seealso
For details from the Python perspective, see the [Pynenc plugin reference](https://docs.pynenc.org/en/latest/reference/plugins.html).
:::

Rustvello supports two orchestration modes when used from Python (pynenc):

### Mixed Mode

Python's `BaseOrchestrator` drives coordination. Each orchestration step is a
separate FFI call into the Rust engine. Use when mixing Python and Rust backends.

### Native Mode

A single FFI call executes the entire coordination operation inside Rust using
composites. The GIL is released for the entire duration. Use for production.

### Mode Selection

Mode selection is configuration-driven:

- Choosing a `*NativeOrchestrator` class (for example `RustSqliteNativeOrchestrator`)
  enables composite orchestration calls for hot paths.
- Runner-loop delegation uses `Pynenc.is_all_rust_native`, which checks that
  all configured backend class names start with `Rust`
  (`orchestrator_cls`, `state_backend_cls`, `broker_cls`, `trigger_cls`,
  `client_data_store_cls`).

See the [Pynenc plugin reference](https://docs.pynenc.org/en/latest/reference/plugins.html) for details.

### Class Hierarchy (Python side)

```text
BaseOrchestrator (ABC)
  └── _RustvelloOrchestrator (mixed mode — multiple FFI calls per operation)
        └── _RustvelloNativeOrchestrator (native mode — single composite FFI call)
```

---

## Trigger Condition Model

The trigger system supports 6 condition types, all evaluated natively in Rust:

### Condition Types

| Type        | Description                               | Example                          |
| ----------- | ----------------------------------------- | -------------------------------- |
| `Cron`      | Time-based schedule                       | `"0 9 * * MON-FRI"`              |
| `Status`    | Fires when an invocation reaches a status | `{InvocationStatus::Success}`    |
| `Event`     | Fires on a named application event        | `"order.created"`                |
| `Result`    | JSON match against a task result          | `{"status": "done"}`             |
| `Exception` | Fires on one or more exception type names | `"TimeoutError"`                 |
| `Composite` | AND/OR combination of other conditions    | `CompositeCondition::All([...])` |

### Argument and Result Filters

All filters are JSON-only — no callables, no pickle, no lambdas. This restriction
enables Rust-native evaluation without Python callbacks:

- **`argument_filter`** — static JSON values provided at trigger definition time
- **`result_filter`** — JSON object matched against the task result

Filters compare inline values only: a stored (large) argument or result never
matches a filter.

### `CompositeCondition`

Composite conditions combine multiple conditions with boolean logic:

```rust
CompositeCondition::All(vec![
    Condition::Status(task_a, InvocationStatus::Success),
    Condition::Status(task_b, InvocationStatus::Success),
])

CompositeCondition::Any(vec![
    Condition::Status(task_a, InvocationStatus::Failed),
    Condition::Event("manual_override".into()),
])
```

### Evaluation Flow

1. The runner that has the turn calls `trigger_loop_iteration()`.
2. It looks at the cron conditions, and at the conditions that events and runs have met since the last
   time. Those are read in rounds of a limited size. One that waits for the other half of a trigger
   stays, and does not hold up other triggers.
3. Each condition is checked against current state.
4. A deterministic execution claim prevents duplicate runs across runners.
5. Supporting stores persist the run and its condition participants.
6. Matching triggers create new invocations with the specified static arguments.
7. The run and participating events are linked to the created invocation.

Custom events are persisted before matching, so unmatched events remain
observable. Monitoring writes are part of the trigger-store contract and use
backend-native persistence. See
{doc}`monitoring/triggers` for record fields, filters, and dashboard behavior.

---

## Error Hierarchy

### `RustvelloError` Enum

The `RustvelloError` enum defines all error variants in the Rust engine:

| Variant                                                    | Description                                                             |
| ---------------------------------------------------------- | ----------------------------------------------------------------------- |
| `Retry`                                                    | Explicit retry requested                                                |
| `ConcurrencyRetry`                                         | Concurrency control requested a retry                                   |
| `TaskNotFound` / `TaskNotRegistered` / `TaskClassNotFound` | Task resolution and registry errors                                     |
| `InvocationNotFound`                                       | Invocation ID does not exist                                            |
| `InvocationCancelled`                                      | The invocation was cancelled by a user request                          |
| `InvalidStatusTransition`                                  | Status transition violates the FSM                                      |
| `OwnershipViolation`                                       | Runner ownership rules were violated                                    |
| `StatusRaceCondition`                                      | Optimistic status write detected a race                                 |
| `Serialization`                                            | JSON serialization/deserialization failed                               |
| `PayloadTooLarge`                                          | A value is over `max_payload_size`; raised before anything is written   |
| `Infrastructure`                                           | Backend/infrastructure failure (`connection`, `timeout`, `query`, etc.) |
| `Configuration`                                            | Configuration parsing or validation error                               |
| `Internal`                                                 | Internal engine error                                                   |

### PyO3 Exception Mapping

The PyO3 layer maps `RustvelloError` to typed Python exceptions in the
`rustvello` module (`crates/rustvello-python/src/error.rs`):

```text
RustvelloError::ConcurrencyRetry       → ConcurrencyRetryError
RustvelloError::InvocationNotFound     → InvocationNotFoundError
RustvelloError::InvocationCancelled    → InvocationCancelledError
RustvelloError::InvalidStatusTransition→ StatusTransitionError
RustvelloError::OwnershipViolation     → StatusOwnershipError
RustvelloError::StatusRaceCondition    → StatusRaceConditionError
RustvelloError::Serialization          → SerializationError
RustvelloError::PayloadTooLarge        → PayloadTooLargeError
RustvelloError::Infrastructure         → StateBackendError or RunnerError
RustvelloError::Configuration          → ConfigurationError
RustvelloError::Internal               → InternalError
```

### Adapter Error Translation

Backend adapters translate backend-specific errors (e.g., `rusqlite::Error`,
`redis::RedisError`) into `RustvelloError` variants. In pynenc-facing adapters,
status exceptions are further translated to pynenc's exception classes (for example
`InvocationStatusTransitionError` / `InvocationStatusOwnershipError`) while preserving
structured fields such as `invocation_id` and `allowed_statuses`.

---

## Rust-Driven Runner Architecture

:::{admonition} See also: Pynenc Docs
:class: seealso
To learn how runners are configured and deployed in Python, see [Pynenc runner reference](https://docs.pynenc.org/en/latest/reference/runners.html).
:::

In native mode, the Rust engine drives the runner loop:

```text
┌─────────────────────────────────────────────┐
│          RunnerControlPlane + Executor       │
│                                              │
│  poll broker → set RUNNING → callback Python │
│       ↑                         ↓            │
│       └── set result ← task.func(*args)      │
│                                              │
│  management loop: heartbeats, recovery,      │
│                   trigger evaluation          │
└─────────────────────────────────────────────┘
```

The GIL is only held during `task.func()` execution. All coordination
(broker polling, status updates, heartbeats, recovery) runs GIL-free.

### Signal Handling Across FFI

| Signal  | First Time                                       | Second Time    |
| ------- | ------------------------------------------------ | -------------- |
| SIGINT  | Graceful shutdown — current invocation completes | Immediate exit |
| SIGTERM | Graceful shutdown — current invocation completes | Immediate exit |

Rust installs signal handlers that set an atomic flag. The runner loop checks this
flag between iterations. Python's `signal.signal()` cooperates via registration at init.

---

## Adding a New Backend

To add a new backend (e.g., Redis):

1. Create a new crate `crates/rustvello-redis/`
2. Implement the `Broker`, `InvocationControlBackend`, `StateBackend` and `PayloadStore` traits from `rustvello-core`
3. Add its dependency to the workspace and wire it into `App` construction
4. Run the whole suite of `rustvello-test-suite` on it: it also checks the order and the cursors of the
   pages
5. Keep any build-time feature flags separate from the required trait contract

What to know before you write the lists:

- Ask your database for `PageSize::and_one()` lines and let `Page::of` make the page: the extra line
  only says whether there is a next one. Compare ids byte by byte, not by the rules of a language.
- Give each list an index that has its order. A list that reads all rows and sorts them passes the
  tests, and stops the process of somebody with a million runs.
- A new method of a trait that answers with a list takes a `PageSize`, a limit or the ids that are
  asked for. A test in `rustvello-core/src/list_rule.rs` fails otherwise.
- Methods with a default work without your code, but often with one call per id, or by asking again
  and again. Write your own for `next_delivery`, `wait_for_end`, `register_heartbeats`, `leave`,
  `forget_runners`, and the reads of many ids (`get_histories`, `get_errors`).
