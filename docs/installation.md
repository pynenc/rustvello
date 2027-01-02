# Installation

Rustvello is available as a Rust crate, a Python package (`pip install rustvello`), and a CLI binary.

---

## Rust Crate

It needs Rust 1.99 or newer; with an older version, `cargo add` picks an old release of
Rustvello. Add the main library crate to your `Cargo.toml`:

```toml
[dependencies]
rustvello = "0.21"
```

Or via Cargo:

```bash
cargo add rustvello
```

The default build includes only the in-memory backend. Enable production backends with
feature flags (see below).

### Feature Flags

| Feature    | Description                                                              | Default |
| ---------- | ------------------------------------------------------------------------ | ------- |
| `mem`      | In-memory backend (dev/testing)                                          | **Yes** |
| `sqlite`   | SQLite-backed persistent backend                                         | No      |
| `redis`    | Redis-backed distributed backend                                         | No      |
| `mongodb`  | MongoDB-backed backend (driver v3)                                       | No      |
| `mongodb3` | MongoDB-backed backend (driver v2 — legacy)                              | No      |
| `rabbitmq` | RabbitMQ as the queue; needs `mongodb`, `mongodb3` or `mem` for the rest | No      |
| `postgres` | PostgreSQL-backed distributed backend                                    | No      |
| `celler`   | [Celler](celler.md), a store without a server; optional and new          | No      |
| `rayon`    | Rayon thread-pool runner for CPU-bound tasks                             | No      |
| `full`     | All backends enabled                                                     | No      |

Examples:

```toml
# SQLite for single-host persistence
rustvello = { version = "0.21", features = ["sqlite"] }

# Redis for distributed production
rustvello = { version = "0.21", features = ["redis"] }

# Everything
rustvello = { version = "0.21", features = ["full"] }
```

---

## Individual Crates

For finer-grained control, depend on individual crates directly:

| Crate                  | Description                                                       |
| ---------------------- | ----------------------------------------------------------------- |
| `rustvello-proto`      | DTOs, identifiers, status FSM, config types                       |
| `rustvello-core`       | Core ports (`Broker`, `InvocationControlBackend`, `StateBackend`) |
| `rustvello-macros`     | `#[rustvello::task]` proc macro                                   |
| `rustvello-mem`        | In-memory backend implementations                                 |
| `rustvello-sqlite`     | SQLite backend implementations                                    |
| `rustvello-redis`      | Redis backend implementations                                     |
| `rustvello-mongo`      | MongoDB backend implementations (driver v3)                       |
| `rustvello-mongo3`     | MongoDB backend implementations (driver v2 — legacy)              |
| `rustvello-rabbitmq`   | RabbitMQ broker implementation                                    |
| `rustvello-postgres`   | PostgreSQL backend implementations                                |
| `rustvello-celler`     | Celler store, optional and new                                    |
| `rustvello-otel`       | Bounded OTLP lifecycle exporter                                   |
| `rustvello-monitoring` | Axum web dashboard (timeline, runs, log explorer)                 |
| `rustvello-test-suite` | Macro-generated backend compliance test suite                     |
| `rustvello-python`     | PyO3 `#[pyclass]` wrappers (Rust → Python bridge)                 |
| `rustvello-cli`        | CLI binary (`rustvello` command)                                  |

---

## Python (`rustvello` wheel)

The `rustvello` Python package ships one pre-compiled wheel per platform for CPython 3.12 and newer (stable ABI) and exposes
the Rust backends to Python. It can be used standalone or as a backend for
[pynenc](https://docs.pynenc.org).

Pynenc does **not** depend on rustvello automatically. The base install is pure Python:

```bash
pip install pynenc
```

Add rustvello to get the Rust-powered backends (mem, sqlite, redis, postgres, mongo,
mongo3, rabbitmq, and the new celler, which only `rustvello.App` uses so far — all in one
wheel):

```bash
pip install pynenc pynenc-rustvello
```

Then select a backend with `PynencBuilder`:

```python
from pynenc import PynencBuilder

# In-memory (dev / testing)
app = PynencBuilder().app_id("my-app").rustvello(backend="mem").build()

# SQLite (single-node persistent)
app = PynencBuilder().app_id("my-app").rustvello(backend="sqlite").build()

# Redis (distributed)
app = (
    PynencBuilder()
    .app_id("my-app")
    .rustvello(backend="redis", redis_url="redis://localhost:6379")
    .build()
)
```

### Backend Selection Matrix

| Use Case               | `backend=`                | Persistence | Distributed |
| ---------------------- | ------------------------- | ----------- | ----------- |
| Development            | `"mem"` (default)         | No          | No          |
| Single-host persistent | `"sqlite"`                | Yes         | No          |
| Distributed production | `"redis"` or `"postgres"` | Yes         | Yes         |
| Document-oriented      | `"mongo"`                 | Yes         | Yes         |
| Document-oriented (v2) | `"mongo3"`                | Yes         | Yes         |

### Direct rustvello Install

If you need the Rust bindings without the pynenc SDK:

```bash
pip install rustvello
```

### Building from source

If pre-built wheels are unavailable for your platform (a release may come without
the one for Intel Macs), `pip install rustvello` compiles it, which needs
[Rust](https://rustup.rs) 1.99 or newer. From a checkout:

```bash
# Install maturin
pip install maturin

# Build and install from source
cd py-rustvello
maturin develop --release
```

---

## CLI

The `rustvello` CLI is installed separately:

```bash
cargo install rustvello-cli   # needs Rust 1.99 or newer
```

This places the `rustvello` binary on your `PATH`. See {doc}`cli/index` for usage.

---

## Monitoring Dashboard

The monitoring dashboard is part of `rustvello-monitoring` and is embedded in binaries
that include it. No separate installation is needed — enable the `monitoring` feature
or depend on `rustvello-monitoring` directly, then call `start_monitor()` from your
application code. See {doc}`monitoring/index` for details.

---

## Development Setup

For contributing or building from source, see the {doc}`contributing/index` guide.

```bash
git clone https://github.com/pynenc/rustvello.git
cd rustvello
make install
```
