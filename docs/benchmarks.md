# Benchmark: Rustvello, Celery and DBOS

A small comparison of Rustvello with [Celery](https://docs.celeryq.dev) (a task
queue) and [DBOS](https://docs.dbos.dev) (a durable workflow library on
PostgreSQL), with **equal durability**: every accepted task and every result is
written to storage that fsyncs (forces the write to the disk) before it is
acknowledged, and a task whose worker is killed runs again. It measures the
overhead of each runtime on one machine at a modest scale. It does **not**
show how any of them behaves at production scale, on dedicated hardware,
or with real task bodies.

The harness, its pinned versions and its Docker Compose file are in
[`benchmarks/`](../benchmarks/README.md). The raw result files of the runs below
are in `benchmarks/results/`.

> **The numbers on this page are old.** They were measured with Rustvello 0.7.0 on a
> busy laptop, before DBOS was added. [Setup](#setup) and [Method](#method) describe
> the harness as it is now; [what was different](#results-for-rustvello-070) in the
> 0.7.0 runs is listed above their tables.

## Setup

| System               | Queue and results                                              | Durability settings                                                                                     |
| -------------------- | -------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| `rustvello-sqlite`   | one SQLite file on the host                                    | WAL, `synchronous=FULL`                                                                                 |
| `rustvello-postgres` | PostgreSQL 16 (container)                                      | `fsync=on`, `synchronous_commit=on` (defaults)                                                          |
| `celery-redis`       | Redis 7.4 (container), broker and results                      | AOF with `appendfsync always`; `task_acks_late`, `task_reject_on_worker_lost`, `visibility_timeout=5`   |
| `celery-rabbitmq`    | RabbitMQ 3.13 (container) + PostgreSQL 16 results (SQLAlchemy) | durable queues, persistent messages, publisher confirms; `task_acks_late`, `task_reject_on_worker_lost` |
| `dbos-postgres`      | PostgreSQL 16 (container)                                      | `fsync=on`, `synchronous_commit=on` (defaults); every enqueue, start and result is a committed row      |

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
  `group` sends one message per task and can stop halfway.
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
figure is the median, with the range in parentheses. It records the CPU, kernel, load,
package versions and the time of one fsync next to the results.

## Results for Rustvello 0.7.0

**Machine**: Apple M3 Pro, 11 cores, 19 GB, macOS 26.6, Docker Desktop, Python
3.12.10. The machine was **shared with other workloads**: its 1-minute load
average was between 4.5 and 25 during the runs (recorded in each result file).
Every figure below is the median of 3 runs, with the range in parentheses.

**Different from the setup and method above**: Rustvello 0.7.0 was built from the
repository; DBOS and bulk submits were not measured; tasks started on a fixed
schedule of 20 per second, without the random pause; and the CPU of the storage
containers includes Docker's health checks, which ran every 2 to 3 s and cost the
most for RabbitMQ.

Before 0.7.0, `idle_sleep_ms` had no effect (idle workers always waited 100 ms). The
numbers below were measured with the fix.

| Metric                                  | rustvello-sqlite | rustvello-postgres | celery-redis        | celery-rabbitmq       |
| --------------------------------------- | ---------------- | ------------------ | ------------------- | --------------------- |
| End-to-end p50 (ms)                     | 38.9 (31.3-41.4) | 60 (57.6-62.4)     | 11.1 (10.2-11.6)    | 28.7 (27.6-31)        |
| End-to-end p95 (ms)                     | 56.9 (55.7-57.2) | 84.4 (75.3-92.7)   | 24.8 (18-27.9)      | 41.3 (39.8-51.7)      |
| End-to-end p99 (ms)                     | 60.2 (58.3-83.9) | 107.5 (82.1-108.9) | 35.1 (26.9-49.4)    | 58.2 (54.7-89)        |
| Submit to executed p50 (ms)             | 36.6 (28.8-37.8) | 49.1 (46.3-50.5)   | 7.4 (6.6-8.1)       | 1.5 (1.4-1.6)         |
| Burst throughput (tasks/s)              | 1269 (607-1380)  | 78.7 (66.1-80.9)   | 280 (201-316)       | 154 (146-187)         |
| Burst CPU s (client + worker + storage) | 0.27 (0.25-0.38) | 4.23 (3.98-4.71)   | 0.61 (0.58-0.95)    | 8.81 (7.07-8.92)      |
| Idle CPU s per 10 s (worker + storage)  | 0.15 (0.15-0.26) | 1.6 (1.53-1.86)    | 0.11 (0.07-0.12)    | 1.95 (1.78-2.31)      |
| Worker peak RSS (MB)                    | 23.4 (23.3-32.6) | 21.5 (21.5-36)     | 143 (137-231)       | 323 (312-356)         |
| Recovery after SIGKILL (s)              | 7.15 (3.12-7.16) | 7.24 (3.2-7.31)    | 102.6 (102.4-102.8) | 2.85 (2.75-3.22)      |
| Task body runs per recovered task       | 2                | 2                  | 2                   | 2                     |
| Services to operate                     | none             | PostgreSQL         | Redis               | RabbitMQ + PostgreSQL |

Rustvello with `idle_sleep_ms=5` (the default above is the Python worker's
50 ms):

| Metric                                 | rustvello-sqlite, 5 ms | rustvello-postgres, 5 ms |
| -------------------------------------- | ---------------------- | ------------------------ |
| End-to-end p50 / p95 / p99 (ms)        | 7.6 / 15.1 / 29.4      | 40.4 / 73.2 / 95.1       |
| Submit to executed p50 (ms)            | 5.2                    | 29.5                     |
| Burst throughput (tasks/s)             | 1207 (1156-1400)       | 74.6 (65.4-90.4)         |
| Idle CPU s per 10 s (worker + storage) | 1.4 (0.78-1.63)        | 3.88 (3.81-4.26)         |

## Reading the 0.7.0 results

- **Dispatch latency.** Celery pushes work to idle workers (Redis `BRPOP`,
  RabbitMQ consumers); Rustvello workers poll the database. With the default
  poll interval, Rustvello's end-to-end latency is several times Celery on Redis.
  A 5 ms poll brings SQLite below Celery on Redis in this setup, at the cost of
  idle CPU (about 14% of one core for 4 idle SQLite worker slots).
- **Throughput.** SQLite has the highest burst rate here, but see the fsync
  caveat below: on macOS, SQLite's commits are much cheaper than a full flush to
  the drive. Rustvello on PostgreSQL has the lowest throughput of the four in
  this setup, and costs more CPU per task than Celery on Redis (but less than
  Celery on RabbitMQ with PostgreSQL results).
- **Memory.** A Rustvello worker process with 4 threads used about 20-35 MB;
  Celery's prefork worker (a parent and 4 children) used about 135-360 MB.
- **Recovery** follows each system's detection mechanism, not its speed:
  RabbitMQ re-queues as soon as the consumer's connection drops; Rustvello
  waits until the dead worker's last heartbeat is 5 s old (3-7 s after the kill,
  depending on when that heartbeat was sent); kombu's Redis transport restores
  unacknowledged messages when a worker starts (only those already older than the
  visibility timeout) and otherwise on every tenth 10-second check, so about
  100 s even with a 5 s timeout. With the default settings, Rustvello waits
  300 s and Celery on Redis one hour.
- **At-least-once** is the common contract: every system ran the killed task's
  body twice. See [Idempotency](idempotency.md).

## Caveats

- One machine; client, workers and storage compete for CPU. Compare systems within
  this page, not with numbers from other hardware, and rerun on your own before
  deciding.
- fsync is not equal. In the 0.7.0 runs SQLite ran on the macOS host, where `fsync()`
  does not force the drive cache (`F_FULLFSYNC`) unless `PRAGMA fullfsync` is set; the
  containers wrote through Docker Desktop's Linux VM and its virtual disk. On a
  Linux host with local disks all systems fsync to the device, and SQLite's
  advantage is expected to shrink.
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
[`benchmarks/README.md`](../benchmarks/README.md) explains the options and how each
system is set up.
