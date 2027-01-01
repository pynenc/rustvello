# Test Architecture

This document describes the design and architecture of the rustvello test suite,
covering the shared test library, macro system, test completeness validator, and
how different testing layers fit together.

## Design Principles

The test architecture follows these principles inspired by major Rust projects
(tokio, serde, diesel):

- **Backend-agnostic test logic**: Test functions are written once against trait
  interfaces (`dyn Broker`, `dyn InvocationControlBackend`, etc.), not concrete types.
- **Macro-driven instantiation**: Each backend uses a single macro call to
  generate the full test suite, eliminating copy-paste boilerplate.
- **Compile-time completeness guarantee**: A validator test ensures every shared
  test function is consumed by at least one backend or macro.
- **Layered coverage**: Unit tests inside source files, compliance suites at the
  trait level, integration tests at the application level, and property/fuzz
  tests for robustness.

## The `rustvello-test-suite` Crate

The `rustvello-test-suite` crate (`crates/rustvello-test-suite/`) is a
**dev-dependency-only** library that holds all shared test functions and macros.
It is never published or used at runtime.

### Module Structure

```text
rustvello-test-suite/src/
├── lib.rs                  # Module declarations
├── helpers.rs              # Utility functions (ID generation, test task IDs)
├── broker.rs               # broker_suite!, waited_delivery_suite!
├── next_delivery.rs        # next_delivery_suite!: one call finds the next run
├── orchestrator.rs         # orchestrator_suite!, waiting_suite!
├── recovery.rs             # Signs of life, turns, lost runs; part of orchestrator_suite!
├── pages.rs                # Lists in pages; part of the orchestrator, state backend and trigger suites
├── state_backend.rs        # state_backend_suite!
├── publication.rs          # publication_suite!: several writes as one
├── concurrency.rs          # concurrency_suite!
├── rate.rs                 # rate_store_suite!, rate_publication_suite!
├── join.rs                 # join_suite!
├── suspension.rs           # suspension_suite!: workflows that sleep or wait for a signal
├── queue_intent.rs         # queue_intent_suite!: runs that are about to be queued
├── purge.rs                # purge_suite!
├── isolation.rs            # async_isolation_suite!: two apps in one store
├── trigger.rs              # trigger_suite!
├── payload_store.rs        # payload_store_suite! (also payload_store_suite!(ignored: ..))
├── lifecycle.rs            # lifecycle_suite!
├── whole.rs                # Whole lists for tests, which have few rows
└── wiring.rs               # Every backend runs every suite
```

### Shared Test Functions

Each module exports `pub async fn test_*()` functions that accept a trait object
reference and exercise one specific behavior:

```rust
// In rustvello-test-suite/src/broker.rs
pub async fn test_route_and_retrieve(broker: &dyn Broker) {
    // Setup: route an invocation
    let id = InvocationId::new("test_task", "inv_1");
    broker.route_invocation(&id).await.unwrap();

    // Verify: retrieve it back
    let retrieved = broker.retrieve_invocation(None).await.unwrap();
    assert_eq!(retrieved, Some(id));
}
```

This pattern means the test logic is written **exactly once** and reused across
all backend implementations (mem, sqlite, celler, redis, mongo, postgres, rabbitmq).

### Test Suite Macros

Each module provides two macro variants:

| Macro                         | Use case                                           | Test annotation                                    |
| ----------------------------- | -------------------------------------------------- | -------------------------------------------------- |
| `broker_suite!($setup)`       | In-process backends (mem, sqlite, celler)          | `#[tokio::test]`                                   |
| `async_broker_suite!($setup)` | Docker backends (redis, mongo, postgres, rabbitmq) | `#[tokio::test]` + `#[ignore = "requires Docker"]` |

**Sync macros** expect `$setup` to be a synchronous expression that returns the
backend directly:

```rust
// mem/tests/suite.rs
mod broker_suite {
    use rustvello_mem::broker::MemBroker;
    rustvello_test_suite::broker_suite!(MemBroker::new());
}
```

**Async macros** expect `$setup` to be an async expression that returns
`(guard, backend)` — the guard (typically `ContainerAsync<T>`) keeps the Docker
container alive via RAII:

```rust
// redis/tests/suite.rs
mod broker_suite {
    use super::*;
    rustvello_test_suite::async_broker_suite!(make_broker());
}
```

### Macro Expansion Example

The `async_broker_suite!` macro expands to:

```rust
#[tokio::test]
#[ignore = "requires Docker"]
async fn suite_broker_route_and_retrieve() {
    let (_c, broker) = make_broker().await;
    $crate::broker::test_route_and_retrieve(&broker).await;
}

#[tokio::test]
#[ignore = "requires Docker"]
async fn suite_broker_retrieve_empty() {
    let (_c, broker) = make_broker().await;
    $crate::broker::test_retrieve_empty(&broker).await;
}
// ... and the others
```

The `_c` binding is critical — dropping the container guard would stop the
Docker container mid-test.

## Every Backend Runs Every Suite

The test `every_backend_runs_every_suite` in `crates/rustvello-test-suite/src/wiring.rs`
reads the source files, so it needs no server and no backend. It fails when a shared
function is in no suite, and when a backend neither runs a suite nor stands in the list
of exceptions, each with its reason.

## No List Without a Limit

Two tests keep a store or a page from reading everything that is stored:

- `every_list_of_a_backend_is_bounded` in `crates/rustvello-core/src/list_rule.rs` reads the traits.
  A method that answers with a list takes a page, a limit or the ids that are asked for.
- `crates/rustvello-monitoring/tests/pages/bounds.rs` says how many calls and rows each page of the
  monitor may read, and asks every address with 2,000 and with 4,000 of everything. A new route needs a
  line there.

## Test Layers

### Layer 1: Inline Unit Tests

```text
53 #[cfg(test)] modules across all crates
```

These test internal module logic: serialization, connection handling, query
building, etc. They live alongside the code they test:

```rust
// In rustvello-proto/src/status.rs
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_statuses_have_no_transitions() {
        // ...
    }
}
```

### Layer 2: Backend Compliance Suites

```text
51 shared test functions × 6 backends = up to 306 test instances
```

The `rustvello-test-suite` crate ensures every backend implementation correctly
implements the trait contracts. This is the Rust equivalent of parameterized
fixtures in pytest.

### Layer 3: Integration Tests

The main `rustvello` crate has 9 integration test files (3,985 lines) testing
cross-component behavior:

One folder is one program. A program costs a link, so a new test file is a new
module of one of these, not a new program:

| Program (`crates/rustvello/tests/`) | What is in it                                                                                      |
| ----------------------------------- | -------------------------------------------------------------------------------------------------- |
| `it/`                               | Tasks, triggers, joins, workflows, retries, the runner and its context, in memory                  |
| `stores/`                           | What needs SQLite, a file or another process: saved steps, waits, large payloads, lent slots       |
| `spans/`                            | Tracing spans. A process decides once which spans are wanted, so these tests have one of their own |
| `kills/`                            | A worker is killed at each boundary, on every backend                                              |
| `celler_kill`                       | Workers and keepers of a Celler store are killed at random; a storm of workers and keepers         |

### Layer 4: Property & Fuzz Tests

- **proptest** (`rustvello-proto/tests/proptest_roundtrips.rs`): Verifies serde
  roundtrip invariants and status transition graph properties
- **libfuzzer** (`fuzz/fuzz_targets/`): Fuzzes JSON trigger parsing and TOML
  config parsing for panic-freedom

### Layer 5: Benchmarks

- **criterion** (`rustvello/benches/`): Micro-benchmarks for broker and
  orchestrator operations using in-memory backends

## Test Isolation

- **In-memory backends**: Each test creates a fresh `MemBroker::new()` — no
  shared state between tests.
- **SQLite**: Uses `Database::in_memory()` — each test gets a separate in-memory
  database.
- **Docker backends**: The tests of a make target share a server and each takes an
  app id, prefix or database of its own. See {doc}`docker-tests`.
- **OTLP tests**: Use bounded lifecycle fixtures and unit test assertions —
  no global state leakage.
- **Monitoring tests**: Bind to port 0 (OS-assigned random port) to avoid
  conflicts.

## CI Integration

`.github/workflows/main.yml` runs `make test-rust` and the Python tests for every pull
request. `.github/workflows/backend-and-stress.yml` runs the targets that need Docker for a
pull request that changes their backend. {doc}`index` has the whole table.

## 4× Test Parametrization (Python Integration)

The pynenc test suite uses a **4× parametrization strategy** to ensure behavioral
equivalence across all orchestration modes. Every integration test runs in four
configurations:

| Configuration     | Orchestration | Backend        | Tests                   |
| ----------------- | ------------- | -------------- | ----------------------- |
| Pure-Python       | Python-only   | Python Mem     | Baseline behavior       |
| Rust Mixed Mem    | Mixed mode    | Rust in-memory | FFI correctness         |
| Rust Mixed SQLite | Mixed mode    | Rust SQLite    | Persistence correctness |
| Rust Native Mem   | Native mode   | Rust in-memory | Composite correctness   |

### How It Works

Tests are parametrized using pytest fixtures that configure the app with different
backend and mode combinations:

```python
@pytest.fixture(
    params=["pure_python", "rust_mixed_mem", "rust_mixed_sqlite", "rust_native_mem"]
)
def app(request):
    if request.param == "pure_python":
        return PynencBuilder().memory().build()
    elif request.param == "rust_mixed_mem":
        return PynencBuilder().rustvello(backend="mem", native=False).build()
    elif request.param == "rust_mixed_sqlite":
        return PynencBuilder().rustvello(backend="sqlite", native=False).build()
    elif request.param == "rust_native_mem":
        return PynencBuilder().rustvello(backend="mem", native=True).build()
```

### Behavioral Equivalence Principle

All four configurations must produce **identical observable behavior**. If a test
passes in pure-Python mode but fails in Rust native mode, that indicates a bug in
the composite implementation or FFI bridge — not a test issue.

### Error Equivalence

Exception types and error messages must be equivalent across all modes. The same
invalid operation should raise the same exception class with the same level of
detail regardless of whether the error originates in Python or Rust.
