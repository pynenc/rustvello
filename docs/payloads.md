# Large arguments and results

A task can take and return large values: a list of 100,000 records, a 50 MB
report. Rustvello stores them the same way on every backend, so the size of a
value never decides whether a task can run, up to a limit you set (1 GiB, a
gibibyte, by default).

## What stays inline and what is stored

Every value Rustvello keeps for a task goes through one place, the
**payload layer**, before a backend sees it: arguments (including the extra
arguments of a join step: a group, chain or chord callback), results, retry
carries and workflow data.

| Size of the value (its JSON (JavaScript Object Notation) text) | What happens                                                         |
| --------------------------------------------------------------- | -------------------------------------------------------------------- |
| Under 64 KiB (kibibytes, 1,024 bytes each)                       | Kept **inline**, inside the record (the call, the result row).        |
| 64 KiB or more                                                  | **Stored** in the payload store; the record keeps a small reference. |
| Over `max_payload_size` (1 GiB by default)                      | Refused before anything is written (see [Size limit](#size-limit)).   |

A reference holds the value's digest, its size, its stored size and its codec.
Reading a result or running a task opens references for you: task code always
sees the whole value.

Errors are not stored values: a task error's message and traceback are each
cut to 64 KiB (the cut is marked with how many bytes were left out), so a huge
exception text can never make a record too large.

## Compression

A stored value is compressed with zstd (Zstandard), level 3 by default, and
the compressed form is kept only when it saves at least a tenth of the size.
Otherwise the value is stored as it is. The codec (`zstd` or `none`) is
recorded in the reference. JSON lists of records usually shrink several times.

## Content addressing

A stored value is named by the SHA-256 (Secure Hash Algorithm, 256 bits)
digest of its text. So:

- the same value passed to 1,000 tasks is stored **once**; later submits find
  it already there and only write the reference;
- a call id hashes the digests of its arguments, so it is the same whether a
  value is inline or stored, and a change of threshold never changes it;
- a value read back is checked against its digest.

## Chunks first, manifest last

The payload store splits a stored value into **chunks** of 1 MiB (mebibyte),
so no single record or command moves a whole large value. It writes:

1. the chunks;
2. the **manifest** (digest, sizes, codec, number of chunks), last.

A value exists only once its manifest exists, so a reader never sees half a
value. A value that already exists is never written again (no delete and
rewrite). A read checks the chunk count and the total length; a mismatch is a
clear "stored payload ... corrupt" error, not garbage.

## Holders, the sweep and the grace period

A stored value is kept while something **holds** it:

- an invocation holds its arguments, its result and its retry carry;
- a workflow root holds its workflow data;
- a keyed value (below) is pinned.

The order of writes makes a crash harmless: store the value, write the record
that refers to it, then add the hold.

- When a finished invocation is purged (`auto_final_invocation_purge_hours`,
  see {doc}`configuration/index`), its holds are released.
- The **sweep** deletes values that nobody holds and that nobody used for
  `sweep_grace_secs` (one hour by default). Workers run it in their
  maintenance slot, also when retention is off.

The grace period covers a value stored just before the record that holds it,
and the chunks of an upload that crashed. A value shared by a run still in
progress is never deleted. `app.purge()` deletes every stored value.

## Keyed values

Some clients choose their own key for a value. pynenc's client data store
does: from Python, the `Rust*ClientDataStore` classes (for example
`RustSqliteClientDataStore`) keep `store(key, value)`, `retrieve(key)` and
`purge()`, and keep their values in the same payload store (in Rust,
`PayloadManager::put_keyed` and `get_keyed`). A keyed value is pinned: the
sweep never removes it, only a full purge does.

## The cache

Each process keeps the values it opened in memory, bounded in bytes
(`cache_bytes`, 256 MiB by default), so a worker that runs 1,000 tasks with
the same large argument downloads it once.

## Size limit

A value larger than `max_payload_size` (1 GiB by default) is refused **before
anything is written**:

- at submit, the submit fails and nothing is stored;
- for a result, the invocation fails with that error.

Rust returns `RustvelloError::PayloadTooLarge { what, size, limit }`; Python
raises `PayloadTooLargeError`. The message names the value (for example
`argument "rows" of task app.load`), its size and the limit.

Trigger conditions that filter on argument or result values compare only
inline values: a filter never matches a stored value. Filter on small
arguments (an id, a type), not on large ones.

## Configuration

All settings live in `PayloadConfig` (crate `rustvello-proto`):

| Field               | Default         | Meaning                                                           |
| ------------------- | --------------- | ----------------------------------------------------------------- |
| `inline_threshold`  | 65,536 (64 KiB) | Values of this many bytes or more are stored                      |
| `max_payload_size`  | 1 GiB           | Largest value accepted, in bytes                                  |
| `cache_bytes`       | 256 MiB         | Bytes of opened values each process keeps in memory               |
| `compression_level` | 3               | zstd level                                                        |
| `sweep_grace_secs`  | 3,600 (1 hour)  | How long an unheld value is kept after its last use before sweep  |

```rust
use rustvello::prelude::*; // includes PayloadConfig

let app = Rustvello::builder()
    .app_id("shop")
    .payload_config(
        PayloadConfig::default()
            .with_max_payload_size(256 * 1024 * 1024) // 256 MiB
            .with_sweep_grace_secs(2 * 3600),
    )
    .build()
    .await?;
```

The backend presets (`.sqlite(..)`, `.postgres(..)`, `.redis(..)`,
`.mongodb(..)`, `.mongo3(..)`) pick that backend's payload store. `.payload_store(Arc<dyn PayloadStore>)`
sets another one. `app.payloads()` returns the app's `PayloadManager`.

From Python, the state backend classes take the two size settings as
keywords, for example
`RustSqliteStateBackend(db, inline_threshold=..., max_payload_size=...)`.

## Where stored values live

In the same database as the rest of the application's state, created at
start-up with the other tables. What each backend creates:

| Backend               | Payload store                                                                                                                                                                                       |
| --------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| SQLite                | Tables `payloads` (manifests), `payload_chunks`, `payload_holders`, in the same file                                                                                                                 |
| PostgreSQL            | Tables `payloads` (manifests), `payload_chunks`, `payload_holders`, in the application's schema                                                                                                      |
| MongoDB and MongoDB 3 | Collections `payloads` (manifests, with their holders) and `payload_chunks`, in the application's database                                                                                           |
| Redis                 | Keys under `rustvello:<app_id>:payload:` (`m:<digest>` manifest, `c:<digest>:<n>` chunks, `h:<digest>` holders, `by_holder:<holder>`, `used`, `count`, `stored_bytes`)                                |
| Memory                | In the process                                                                                                                                                                                      |

Rights needed: the same as for the other tables or collections; see
{doc}`storage-and-permissions`. The largest payload per backend is in the
{doc}`guarantees`.
