# Testing

```{toctree}
:hidden:
:maxdepth: 2

architecture
backend-testing
backend-constraints
docker-tests
advanced
inventory
```

## Quick Reference

| Command                              | What it runs                                                               |
| ------------------------------------ | -------------------------------------------------------------------------- |
| `make test`                          | All tests that need no server (Rust + Python)                              |
| `make test-rust`                     | All Rust tests that need no server, process kills included                 |
| `make test-fault`                    | Of these, only the process kills, failpoints, crashes and disk troubles    |
| `make test-python`                   | Python binding tests, after building the extension                         |
| `make test-docker`                   | The four targets below, one after the other                                |
| `make test-fault-postgres`           | PostgreSQL suites and process kills                                        |
| `make test-fault-mongo`              | MongoDB suites (replica set, standalone, 3.6) and process kills            |
| `make test-fault-redis`              | Redis suites and process kills                                             |
| `make test-fault-rabbitmq`           | RabbitMQ suite                                                             |
| `make test-stress`                   | Contention tests of the runner in memory                                   |
| `make test-soak`                     | Slow contention tests of SQLite                                            |
| `make test-celler-long`              | Long random tests of Celler                                                |
| `make store-chaos`                   | Random troubles on three Celler keepers, `STEPS=1000`                      |
| `make store-storm`                   | Hundreds of Celler workers come, stop and die in steps, `WORKERS=300`      |
| `make test-compile-fail`             | What the compiler says about a wrong task macro                            |
| `cargo test -p rustvello --test it`  | One test program of one crate                                              |
| `cargo test -p rustvello-core --lib` | The unit tests of one crate                                                |
| `cargo test -p rustvello-sqlite`     | One backend that needs no server: also `rustvello-mem`, `rustvello-celler` |
| `cargo test -p rustvello-monitoring` | Monitoring dashboard tests                                                 |

## Running Tests

### All Rust Tests

```bash
make test-rust                  # everything that needs no server
make test-rust TEST_FEATURES=   # the same without failpoints: the build that users get
```

`make test-rust` compiles the failpoints and troubles in, so one build runs every test. Targets
that name the same packages and features (`RUST_TESTS` in the Makefile) reuse that build: after
`make test-rust`, `make test-fault` or `make store-demo` compile next to nothing. A plain
`cargo test -p <crate>` has other features and compiles more.

### Tests That Need a Server

Tests on real PostgreSQL, MongoDB, Redis and RabbitMQ need Docker. They are marked `#[ignore]` and
skipped by default. The make targets start the servers, run the tests and remove the servers:

```bash
make test-fault-redis   # one backend
make test-docker        # all of them
```

{doc}`docker-tests` says how to run a single one.

### Feature-Gated Tests

```bash
# Rayon runner tests
cargo test -p rustvello --features rayon

# Full feature set
cargo test -p rustvello --features full
```

### Python Tests

```bash
make test-python       # build the extension, then run all tests in parallel
make test-python-only  # the same without building; COVERAGE= leaves out the coverage
```

### Python Compatibility

The supported Python versions are declared in `py-rustvello/pyproject.toml`.
The compatibility CI matrix and release wheel interpreters are derived from
the Python classifiers in that file, so adding or removing a supported minor
version updates both checks together:

```bash
make python-versions
```

Rustvello builds one `abi3` wheel per platform: Python's stable ABI, so the
same wheel loads on every CPython from 3.12 up. CI builds the extension once and
tests it on every declared version.

## Test Categories And CI Lanes

Rustvello organizes tests into these categories:

1. **Inline unit tests** (`#[cfg(test)] mod tests`) — 53 modules across all crates, testing internal logic in isolation
2. **Backend compliance suites** — shared test functions in `rustvello-test-suite` exercised against every backend implementation
3. **Integration tests** — `crates/*/tests/*.rs` files testing cross-component behavior
4. **Property-based tests** — `proptest` for serde roundtrips and state machine invariants
5. **Fuzz tests** — `libfuzzer-sys` targets for deserialization robustness
6. **Benchmarks** — `criterion` micro-benchmarks for broker and orchestrator hot paths

`scripts/ci_matrix.py` chooses what CI runs for an event and the files of a pull request:

| When               | What runs                                                                                                     |
| ------------------ | ------------------------------------------------------------------------------------------------------------- |
| Every pull request | `main.yml`: lint, `make test-rust`, the Python tests on every version, docs, README examples, 30 s of fuzzing |
| ... of only text   | Of these: lint of the text, docs, links, README examples and the Python tests that read the docs              |
| ... on macOS       | `mac-tests.yml`: the Rust tests without failpoints and the Python tests on the newest version                 |
| ... on Windows     | `windows-tests.yml`: the tests of the three Celler crates, without failpoints                                 |
| ... for a backend  | `backend-and-stress.yml`: the target of that backend; of all four when core or the runner changes             |
| ... for the macros | `make test-compile-fail`                                                                                      |
| Every night        | `make test-celler-long` with new seeds                                                                        |
| Monday night       | The whole release gate, and 10 minutes for each fuzz target                                                   |
| Before a release   | The whole release gate                                                                                        |

The release gate (`.github/workflows/release-gate.yml`) proves the guarantees in
{doc}`../../guarantees`: all Rust tests with their process kills, the suites and process kills on
every backend with a server, the soak tests and the long random tests. `release-rust.yml` and
`release-python.yml` require it before publishing. See {doc}`backend-constraints` for backend
facts and the required contract rule.

```bash
make test-fault           # SQLite and Celler
make test-fault-postgres  # a PostgreSQL server of its own in Docker, or an isolated database:
RUSTVELLO_POSTGRES_DSN="host=127.0.0.1 port=5432 user=postgres password=... dbname=..." \
  make test-fault-postgres
```

A failing random test prints its seed. `CELLER_SEED=<seed> make test-celler-long` plays the Celler
tests from that seed on, `CELLER_SEED=new` plays seeds that nobody played. The kills at random in
`make test-fault` play one fixed seed and a new one each time; `CELLER_SEED=<seed>` (`celler_kill`)
or `RATE_SEED=<seed>` (`rate_limit_kill`) plays one again. `make store-chaos` and `make store-storm`
take `SEED=<seed>`.

The guarantee matrix page is generated from `rustvello_core::guarantees`; a
test fails when it is stale or when a guaranteed cell names a test that does
not exist. Regenerate it with
`RUSTVELLO_WRITE_GUARANTEES=1 cargo test -p rustvello-core --lib guarantees`.

## What may change after the first release

A Celler store outlives the program that wrote it, and in an update the workers and keepers of two
versions work together. So four things are held by tests. When one of these fails, change the code,
not what the test holds. The paths are in `crates/rustvello-celler`.

- **Rows**, what is on the disk. The bytes stay. Any change is a new format, in the steps at the top
  of `src/rows/mod.rs`, and the new program still reads the old one. Held by `src/rows/pinned.rs`,
  `src/rows/pinned/files.rs` and `tests/store/old.rs`, which opens a whole store of version 1.
- **Messages**, the head of each one. The bytes stay. A new message goes at the end of its enum, with
  its version in `Head::since`; one between keepers also needs a new number in `KEEPERS`. Held by
  `each_message_has_the_same_bytes_for_ever` in `src/net/wire.rs`, and in `src/message.rs` of
  `crates/rustvello-celler-repl`.
- **Bodies**, the arguments and answers of the calls, sent with the names of their fields. A new field
  has `#[serde(default)]` or is an `Option`. What is there keeps its name and its type, used or not.
  A new variant of an enum may never reach an older program, which cannot read it. Held by
  `src/calls/shapes.rs`, which compares the code with `src/calls/shapes/v1.txt`.
- **Records**, what a group of keepers agrees on, and the note by which the programs of a machine find
  its keeper: JSON, where a new field needs a default. What a seat keeps and says: the bytes stay. Held
  by `a_record_has_the_same_text_for_ever` and
  `what_a_seat_keeps_and_says_has_the_same_bytes_for_ever` in `crates/rustvello-celler-repl`, and in
  `src/auto/tests.rs`.

A field or a call may go only when no version that is still allowed knows it (`CLIENTS` and `KEEPERS`
in `src/net/wire.rs`). Then change `v1.txt` by hand.

New calls and types are fine. This adds them to the file:

```bash
CELLER_WRITE_SHAPES=1 cargo test -p rustvello-celler --lib shapes
```

The old store in `tests/old/v1` is never written again after the first release.
`make test-mixed-versions` runs a worker of the last release with a keeper of this one, and the
other way round.

See {doc}`architecture` for the design rationale, {doc}`backend-testing` for writing backend tests, and {doc}`advanced` for property tests, fuzzing, and benchmarks.
