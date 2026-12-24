# Benchmark: Rustvello, Celery and DBOS

A small comparison of Rustvello with [Celery](https://docs.celeryq.dev) (a task
queue) and [DBOS](https://docs.dbos.dev) (a durable workflow library on
PostgreSQL), with **the same disk safety**: every accepted task and every result is
written to storage that fsyncs (forces the write to the disk) before it is
acknowledged, and a task whose worker is killed runs again. It measures the
overhead of each runtime on one machine at a modest scale. It does **not**
show how any of them behaves at production scale, on dedicated hardware,
or with real task bodies.

The harness, its pinned versions and its Docker Compose file are in
[`benchmarks/`](https://github.com/pynenc/rustvello/blob/main/benchmarks/README.md). The raw result files of the runs below
are in `benchmarks/results/`.

## Setup

| System               | Queue and results                                                 | Durability settings                                                                                     |
| -------------------- | ----------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| `rustvello-sqlite`   | one SQLite file on the host                                       | WAL, `synchronous=FULL`                                                                                 |
| `rustvello-postgres` | PostgreSQL 16 (container)                                         | `fsync=on`, `synchronous_commit=on` (defaults)                                                          |
| `rustvello-redis`    | Redis 7.4 (container)                                             | as `celery-redis`: AOF with `appendfsync always`                                                        |
| `rustvello-mongo`    | MongoDB 8.0 (container)                                           | `w=1`, `journal=true`: a write is confirmed once it is in the journal on disk                           |
| `rustvello-rabbitmq` | RabbitMQ 3.13 (container) for the queue, MongoDB 8.0 for the rest | durable queue, persistent messages, publisher confirms; MongoDB as above                                |
| `celery-redis`       | Redis 7.4 (container), broker and results                         | AOF with `appendfsync always`; `task_acks_late`, `task_reject_on_worker_lost`, `visibility_timeout=5`   |
| `celery-rabbitmq`    | RabbitMQ 3.13 (container) + PostgreSQL 16 results (SQLAlchemy)    | durable queues, persistent messages, publisher confirms; `task_acks_late`, `task_reject_on_worker_lost` |
| `dbos-postgres`      | PostgreSQL 16 (container)                                         | `fsync=on`, `synchronous_commit=on` (defaults); every enqueue, start and result is a committed row      |

**Not all promises are equal.** Every system here writes to disk before it confirms a
task. But only Rustvello on SQLite and PostgreSQL changes queue, state and result in one
transaction, with tests that kill the process at each step. On Redis, MongoDB and
RabbitMQ most of Rustvello's promises are "best effort": see the
[guarantee matrix](guarantees.md) before you compare or choose. RabbitMQ carries only
the queue, and works with MongoDB (or memory) for the rest, not with SQLite, PostgreSQL
or Redis.

All systems use 4 worker slots and a trivial task that returns a timestamp:

- **Rustvello**: one worker process with 4 threads, installed from PyPI. A worker
  counts as dead after 5 s without a heartbeat (`runner_dead_after_seconds=5`,
  heartbeat every 1 s), matching Celery's 5 s visibility timeout on Redis.
- **Celery** 5.6.3 (kombu 5.6.2, redis-py 8.1.0, SQLAlchemy 2.1.1, psycopg 3.3.6):
  prefork with 4 children, `worker_prefetch_multiplier=1`.
- **DBOS** 3.9.0: one worker process and a queue with `worker_concurrency=4`; a task
  is a workflow without steps, enqueued with `DBOSClient`. This follows DBOS's
  [queue worker example](https://docs.dbos.dev/python/examples/queue-worker).

Arguments and results are JSON, except for DBOS, which keeps its default format
(Python's pickle).

### What to know about DBOS

- **It polls once per second by default**, and takes as many workflows as it has free
  slots. With 4 slots that is about 4 tasks per second, however short they are. The
  default suits long workflows, not a burst of empty ones. DBOS is therefore measured
  with its default, with the 50 ms a Rustvello worker uses by default, and in the
  second table with 5 ms and without a slot limit (DBOS's own default).
- **Its recovery number means something else.** For production, DBOS recommends
  [Conductor](https://docs.dbos.dev/production/workflow-recovery), a separate service
  that notices a dead worker (after 60 s by default) and hands its workflows to
  another one. Conductor needs an account or a licence key and is not measured here.
  Without it, a worker recovers its own workflows when it is started again with the
  same `executor_id`; the harness does that at once. So the number is the time to
  restart, not the time to notice a death, and nothing takes over the task if
  that worker never comes back.

## Method

- **End-to-end**: 200 tasks, one in flight at a time and at most 20 per second; time
  from the submit call to the result returned by the client's blocking wait
  (Rustvello `result()`, Celery `get()`, DBOS `get_result()`, all polling every 5 ms
  where the API polls; Celery's Redis backend pushes results). Where the workers poll,
  each submit first waits a random time of up to one poll interval, so that submits do
  not line up with the polls.
- **Submit to executed**: the same tasks, until the end of the task body.
- **Burst throughput**: 300 tasks submitted at once, one call per task; 300 divided by
  the time from the first submit to the last task body finishing.
- **Bulk submit**: the same burst through each system's own call for many tasks,
  reported separately because the calls are not equal. Rustvello's `submit_many`
  (since 0.14.0) saves up to 500 tasks in one transaction; DBOS documents
  `enqueue_in_transaction`, one transaction with one insert per task; Celery's
  `group` sends one message per task and can stop halfway. On Redis, MongoDB and
  RabbitMQ, `submit_many` also sends one task after another.
- **CPU**: CPU seconds of the client process, the worker process tree and the
  storage containers (cgroup counters) during the burst, and of the worker
  and storage during 10 idle seconds.
- **Memory**: peak RSS (resident set size) of the worker's processes. It counts memory
  that several processes share once for each, which overstates Celery's 5 processes,
  so on Linux the total with shared memory counted once is measured as well.
- **Recovery**: a 2-second task starts, the worker's process group is SIGKILLed
  0.3 s later and a replacement worker starts at once; time from the kill to the
  result being available.

The harness refuses to run on a busy machine and measures every system 5 times. Each
figure below is the median. It records the CPU, kernel, load,
package versions and the time of one fsync next to the results.

## Results

**Rustvello 0.16.0, measured on 2026-12-24.** AMD Ryzen 7 5700G, 8 cores (16 threads),
67 GB, Debian 12, Linux 6.18, Docker Engine 29.9, Python 3.12.12. Other programs used
2 to 10% of the CPU before each measurement. One fsync takes about 2.8 ms, both for
SQLite's file and in the containers. Of the 65 measurements, 5 were refused at first
because the machine was busy, and were repeated the same day.

The [full tables with the ranges](https://github.com/pynenc/rustvello/blob/main/benchmarks/results/20261224-summary.md)
show how much the 5 runs differ. Most figures are close together; the widest are the
submit rates of SQLite and of DBOS with its default, and Rustvello on RabbitMQ (54 to
76 tasks/s).

Speed:

| System                          | One task, p50 (ms) | p95 (ms) | p99 (ms) | Burst (tasks/s) | Bulk submit (tasks/s) |
| ------------------------------- | ------------------ | -------- | -------- | --------------- | --------------------- |
| Rustvello, SQLite               | 34.6               | 55.4     | 60.3     | 51              | 8,520                 |
| Rustvello, PostgreSQL           | 29.8               | 51.9     | 56.8     | 294             | 9,373                 |
| Rustvello, Redis                | 32.3               | 59.2     | 66.1     | 47              | 148                   |
| Rustvello, MongoDB              | 32.5               | 56.7     | 62.2     | 90              | 92                    |
| Rustvello, RabbitMQ + MongoDB   | 32.9               | 57.8     | 63.6     | 75              | 77                    |
| Celery, Redis                   | 11.8               | 13.1     | 18.2     | 87              | 173                   |
| Celery, RabbitMQ + PostgreSQL   | 16.9               | 18.7     | 21.0     | 265             | 257                   |
| DBOS, default (polls every 1 s) | 543                | 995      | 1,036    | 3.9             | 509                   |
| DBOS, polls every 50 ms         | 40.0               | 65.2     | 69.2     | 67              | 1,305                 |

"Bulk submit" is how fast the tasks are saved, not how fast they run. p50, p95 and p99
are end-to-end times: 50, 95 and 99% of the tasks were at least this fast.

Cost and recovery:

| System                          | CPU for the burst (s) | Idle CPU per 10 s (s) | Worker memory (MB) | Recovery after a kill (s) | Services to operate   |
| ------------------------------- | --------------------- | --------------------- | ------------------ | ------------------------- | --------------------- |
| Rustvello, SQLite               | 1.16                  | 0.25                  | 33                 | 7.5                       | none                  |
| Rustvello, PostgreSQL           | 1.94                  | 0.62                  | 31                 | 7.5                       | PostgreSQL            |
| Rustvello, Redis                | 1.79                  | 1.88                  | 34                 | 7.8                       | Redis                 |
| Rustvello, MongoDB              | 2.93                  | 0.91                  | 38                 | 7.5                       | MongoDB               |
| Rustvello, RabbitMQ + MongoDB   | 3.53                  | 0.85                  | 46                 | 7.5                       | RabbitMQ + MongoDB    |
| Celery, Redis                   | 1.41                  | 0.07                  | 135                | 103                       | Redis                 |
| Celery, RabbitMQ + PostgreSQL   | 5.60                  | 0.08                  | 208                | 3.4                       | RabbitMQ + PostgreSQL |
| DBOS, default (polls every 1 s) | 27.6                  | 0.23                  | 63                 | 4.7                       | PostgreSQL            |
| DBOS, polls every 50 ms         | 2.30                  | 0.54                  | 63                 | 3.0                       | PostgreSQL            |

Memory counts shared memory once. The DBOS recovery is a restart of the same worker, not
the discovery of a dead one (see [Setup](#setup)).

Other settings:

| System                                  | One task, p50 (ms) | p95 (ms) | Burst (tasks/s) | Idle CPU per 10 s (s) |
| --------------------------------------- | ------------------ | -------- | --------------- | --------------------- |
| Rustvello, SQLite, polls every 5 ms     | 24.4               | 34.3     | 48              | 1.37                  |
| Rustvello, PostgreSQL, polls every 5 ms | 19.1               | 19.6     | 292             | 3.40                  |
| DBOS, polls every 5 ms                  | 16.3               | 22.8     | 272             | 2.44                  |
| DBOS, polls every 1 s, no slot limit    | 539                | 1,001    | 262             | 0.14                  |

## Reading the results

- **One task at a time: Celery is faster.** It pushes work to idle workers; Rustvello
  and DBOS poll. Celery answers in 12 to 17 ms, and Rustvello with its default
  poll of 50 ms in 30 to 35 ms. Polling every 5 ms brings Rustvello on PostgreSQL to 19 ms, for about
  five times the idle CPU.
- **Many tasks at once: it depends on the storage.** Rustvello on PostgreSQL (294 tasks/s)
  and Celery on RabbitMQ (265) are close. Rustvello on SQLite runs about 50 per second:
  SQLite has one writer at a time and waits for the disk at every commit. On Redis,
  Rustvello is slower than Celery on the same Redis (47 against 87).
- **DBOS needs a setting for this kind of work.** Its default of one poll per second,
  with 4 slots, limits it to about 4 tasks per second. With a 5 ms poll or without the
  slot limit it reaches 262 to 272.
- **Bulk submit** is where Rustvello on SQLite and PostgreSQL gains most: over 6 times
  the rate of DBOS and more than 30 times that of Celery. On Redis, MongoDB and RabbitMQ
  it gains little or nothing.
- **Idle CPU.** Celery uses the least. Rustvello on Redis uses the most: about 19% of one
  core while it has nothing to do.
- **Memory.** A Rustvello worker with 4 threads uses 31 to 46 MB, DBOS 63 MB, Celery's
  parent and 4 children 135 to 208 MB.
- **Recovery** follows each system's way to detect a dead worker, not its speed. RabbitMQ
  gives a Celery task back as soon as the connection drops. Rustvello waits until the last
  heartbeat is 5 s old. Celery on Redis restores tasks when a worker starts (only those
  already older than the visibility timeout) and otherwise on every tenth 10-second
  check, so about 100 s even with a 5 s timeout. With default settings Rustvello waits
  5 minutes and Celery on Redis one hour.
- **At-least-once** is the common contract: every system ran the killed task's body
  twice. See [Idempotency](idempotency.md).

## Caveats

- One machine; client, workers and storage compete for CPU. Compare systems within
  this page, not with numbers from other hardware, and rerun on your own before
  deciding.
- The disk decides much of the burst rate: a drive with a faster fsync changes the
  numbers and can change the order. On macOS SQLite's commits do not reach the drive in
  the same way, so results from a Mac favour SQLite.
- Trivial tasks measure overhead only. With tasks that take tens of milliseconds
  or more, the differences in dispatch overhead matter less.
- A few runs of 200 + 300 tasks and 3 kills per system are enough to see differences
  of the size shown, not to establish tail latencies precisely.
- DBOS and Rustvello also run workflows with saved steps, which Celery does not. This
  page measures single tasks only.

## Reproduce

On a quiet Linux machine with Docker Engine 25 or later and
[uv](https://docs.astral.sh/uv/), from a checkout of the repository:

```bash
uv run --script benchmarks/run_all.py
```

This installs the latest Rustvello from PyPI (`--rustvello-version 0.16.0` picks
another one), starts the containers, measures everything, writes the results and these
tables to `benchmarks/results/`, and removes what it started. It takes about 2 hours.
[`benchmarks/README.md`](https://github.com/pynenc/rustvello/blob/main/benchmarks/README.md) explains the options and how each
system is set up.
