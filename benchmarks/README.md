# Rustvello, Celery and DBOS benchmark

A small, reproducible comparison of Rustvello with [Celery](https://docs.celeryq.dev)
(a task queue) and [DBOS](https://docs.dbos.dev) (a durable workflow library on
PostgreSQL) with **the same durability**: every accepted task and every result is
written to storage that fsyncs (forces the write to the disk) before it is
acknowledged, and a worker killed mid-task has its task run again. Published
results and their limits: [docs/benchmarks.md](../docs/benchmarks.md).

## Run it

On a quiet Linux x86_64 machine, from a checkout of this repository:

```bash
uv run --script benchmarks/run_all.py --smoke   # about 7 minutes: does the setup work?
uv run --script benchmarks/run_all.py           # about 2 hours: 5 repetitions of everything
```

It needs [uv](https://docs.astral.sh/uv/) and Docker Engine 25 or later with
Compose v2, usable without `sudo`. It needs no Rust toolchain and builds nothing:
`rustvello` is installed from PyPI into a temporary environment, like a user would.

| Option                       | Meaning                                                               |
| ---------------------------- | --------------------------------------------------------------------- |
| `--rustvello-version 0.16.0` | the version to install from PyPI (default: the latest release)        |
| `--repetitions 5`            | how often every system is measured                                    |
| `--systems dbos-postgres`    | only these systems                                                    |
| `--dry-run`                  | check the machine and print the plan; starts nothing                  |
| `--allow-busy`               | warn instead of refusing on a busy machine; not for published numbers |
| `--cleanup`                  | remove what a crashed run left behind                                 |

What it does:

- **Refuses to start** (exit code 2) when the CPU is more than 10% busy, the load
  average is high, disk or memory is short, or the checkout is on a file system in
  memory. It waits for a quiet machine again before every single measurement, up to
  4 hours; after that the measurement is skipped and the run ends with an error.
- **Records** CPU model, cores, memory, kernel, operating system, CPU governor,
  virtualization, file system, the time of one fsync on both sides, Docker and
  package versions, load at the start and end, and CPU use before each system. It
  records no host name, user name or path.
- **Writes** `benchmarks/results/<stamp>-r<n>.json` after each repetition and
  `<stamp>-summary.md`, which has the tables of the published page.
- **Exits with 1** when anything failed. The other systems are still measured.
- **Removes** its containers, volumes, processes and temporary files at the end:
  after a success, a failure, Ctrl-C or a termination signal. Only a crash of the
  script itself (SIGKILL, power loss) needs `--cleanup`. Docker images and uv's
  download cache stay. The containers belong to the Compose project `rvbench`; no
  other container is touched.

The run stops when its terminal closes. Over SSH, use `tmux` or
`nohup uv run --script benchmarks/run_all.py > bench.log 2>&1 &`.

Combine result files again, for example of two runs:

```bash
python3 benchmarks/summarize.py benchmarks/results/<stamp>-r*.json
```

### A checkout instead of a release

To try a change, measure the code of this checkout. This needs a Rust toolchain:

```bash
make install        # once: dev environment and the Rustvello extension
make bench-up       # Redis, RabbitMQ, PostgreSQL on 127.0.0.1:56379/55673/55433
make bench BENCH_ARGS="--systems rustvello-sqlite dbos-postgres --idle-sleep-ms 5"
make bench-down     # remove the containers and their volumes
```

`make bench` measures each system once and does not check whether the machine is
quiet. Options: `uv run --no-project --with psutil python benchmarks/run.py --help`. Ports can be moved
with `RVBENCH_REDIS_PORT`, `RVBENCH_AMQP_PORT`, `RVBENCH_POSTGRES_PORT` and
`RVBENCH_MONGO_PORT`.

Versions are pinned in [`requirements.txt`](requirements.txt) (Python packages) and
[`docker-compose.yml`](docker-compose.yml) (images).

### What a rate limit costs

```bash
make bench-rate-limits                                          # five databases
make bench-rate-limits BENCH_ARGS="--databases sqlite postgres"
```

This compares Rustvello with itself: starts per second of a task without a limit, with
one limit for all runs, with a limit for each of 100 keys, and without a limit while
98,000 runs of another task wait for theirs. It takes about a minute per database, needs
Docker and a Rust toolchain, starts its own servers one after the other, prints one table
and removes everything it started. One worker with 4 slots runs tasks that do nothing.
Where the 98,000 runs cannot be submitted in 30 seconds the backlog is smaller, and the
table says how large it was; `--fill-seconds 600` gives it more time. Details:
[`rate_limits.py`](rate_limits.py).

## What is compared

| System               | Queue                                     | Results                    | Durability settings                                                                                                          |
| -------------------- | ----------------------------------------- | -------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `rustvello-sqlite`   | SQLite file (host disk)                   | same SQLite file           | WAL, `synchronous=FULL`; queue, state and result change in one transaction                                                   |
| `rustvello-postgres` | PostgreSQL 16 (container)                 | same database              | PostgreSQL defaults: `fsync=on`, `synchronous_commit=on`                                                                     |
| `rustvello-redis`    | Redis 7.4 (container)                     | same Redis                 | as `celery-redis`: `appendonly yes`, `appendfsync always`                                                                    |
| `rustvello-mongo`    | MongoDB 8.0 (container)                   | same database              | `w=1`, `journal=true`: a write is confirmed once it is in the journal on disk                                                |
| `rustvello-rabbitmq` | RabbitMQ 3.13 (container), durable queues | MongoDB 8.0 (container)    | persistent messages, publisher confirms; MongoDB as above                                                                    |
| `celery-redis`       | Redis 7.4 (container)                     | same Redis                 | `appendonly yes`, `appendfsync always`; `task_acks_late`, `task_reject_on_worker_lost`, `visibility_timeout`                 |
| `celery-rabbitmq`    | RabbitMQ 3.13 (container), durable queues | PostgreSQL 16 (SQLAlchemy) | persistent messages (Celery default), publisher confirms (`confirm_publish`), `task_acks_late`, `task_reject_on_worker_lost` |
| `dbos-postgres`      | PostgreSQL 16 (container)                 | same database              | PostgreSQL defaults, as above; every enqueue, start and result is a committed row                                            |

**Not all promises are equal.** Every system writes to disk before it confirms a task.
But only Rustvello on SQLite and PostgreSQL changes queue, state and result in one
transaction, with tests that kill the process at each step. On Redis, MongoDB and
RabbitMQ most promises are "best effort"
([guarantee matrix](../docs/guarantees.md)): compare their numbers with that in mind.
RabbitMQ carries only the queue, and works with MongoDB (or memory) for the rest, not
with SQLite, PostgreSQL or Redis.

Common settings: 4 worker slots (Rustvello: 4 threads in one worker process;
Celery: prefork pool with 4 children; DBOS: a queue with `worker_concurrency=4`
in one worker process), `worker_prefetch_multiplier=1` for Celery, one client
process on the same host. Arguments and results are JSON, except for DBOS, which
keeps its own default format (Python's pickle).

A dead worker is noticed after the same time in the systems that wait for a
timeout: Rustvello `runner_dead_after_seconds=5` (heartbeat 1 s, recovery check
1 s) and Celery on Redis `visibility_timeout=5`. RabbitMQ re-queues an
unacknowledged message as soon as the consumer's connection closes. DBOS: see
below.

### How DBOS is set up

It follows DBOS's own documentation, version 3.9.0 of the Python package:

- **Two processes**, as in the
  [queue worker example](https://docs.dbos.dev/python/examples/queue-worker): a worker
  that registers the queue, and a client that enqueues with `DBOSClient`.
- **A task is a workflow without steps.** Its input and its result are saved, and
  its body runs again after a crash, like a task of the other systems. A step inside
  it would cost DBOS one more write per task.
- **4 slots** are `worker_concurrency=4`, the
  [limit DBOS recommends](https://docs.dbos.dev/python/tutorials/queue-tutorial#managing-concurrency).
  A DBOS queue has no limit by default, so it is also measured without one.
- **Polling.** A DBOS worker looks at its queue
  [once per second by default](https://docs.dbos.dev/python/tutorials/queue-tutorial#waking-queues)
  and takes as many workflows as it has free slots. With 4 slots that is about 4
  tasks per second, however short the tasks are. That default suits long workflows,
  not a burst of empty ones, so DBOS is measured three times: with its default, with
  50 ms (the default of a Rustvello worker) and with 5 ms.
  [`DBOS.wake_queue`](https://docs.dbos.dev/python/reference/contexts#wake_queue)
  avoids the wait only inside the process that enqueues, so it does not apply here.
- **Recovery** does not map cleanly. DBOS offers
  [two ways](https://docs.dbos.dev/production/workflow-recovery): DBOS Conductor, a
  separate service that notices a dead worker (after 60 s by default) and hands its
  workflows to another one; or, without it, a worker recovers its own workflows when
  it starts again with the same `executor_id`. DBOS recommends Conductor in
  production, but it needs an account or a licence key, so the second way is
  measured. The number is therefore the time to
  **restart** the same worker, not to **notice** that it died: if nothing restarted
  it, no other worker would take over its task by itself. In the other systems any
  worker does.

## Phases

1. **Latency**: 200 tasks, one in flight at a time, at most 20 per second. The
   task returns its finish time. _End-to-end_ = submit call to result returned by the
   client's blocking wait (Rustvello `result()`, Celery `get()`, DBOS `get_result()`;
   all poll every 5 ms where the API polls, and Celery's Redis backend pushes results
   through pub/sub). _Executed_ = submit call to the end of the task body. Where the
   workers poll, each submit first waits a random time of up to one poll interval.
   Without it, every submit would follow the previous result at once, always just
   after a poll, and the wait would come out too long.
2. **Throughput**: 300 tasks submitted at once, one call per task. _Burst tasks/s_ =
   300 divided by the time from the first submit to the last task body finishing;
   every result is then read back. CPU seconds of the client process, the worker
   process tree and the storage containers (cgroup counters) are measured over the
   phase, and the worker's peak RSS (resident set size: memory in use) is sampled
   every 200 ms. RSS counts a page that several processes share once for each of them,
   which overstates Celery's 5 processes, so on Linux the memory with shared pages
   split between them (PSS, proportional set size) is recorded too.
3. **Bulk throughput**: the same 300 tasks through the system's own call for many
   tasks. These calls are **not equal**, so the figure is reported separately:

   | System    | Call                               | What it does                                        |
   | --------- | ---------------------------------- | --------------------------------------------------- |
   | Rustvello | `task.submit_many([...])` (0.14.0) | one transaction per 500 tasks: all or none          |
   | Celery    | `group(...).apply_async()`         | one message per task; a failure can leave some sent |
   | DBOS      | `client.enqueue_in_transaction`    | one transaction, one insert per task: all or none   |

   DBOS has no call that takes a list of workflows to enqueue; one transaction
   around the single calls is the closest it documents.

4. **Idle**: CPU used by the worker and storage in 10 s without work (workers
   that poll pay for it).
5. **Recovery**: a task that sleeps 2 s starts; 0.3 s later the worker's
   process group is SIGKILLed and a replacement worker starts at once.
   _Recovery_ = kill to result available to the client. The task records every
   execution, so the table shows that the body ran twice (at-least-once).

Each system starts from empty storage and runs in its own interpreter. Every
second repetition measures the systems in reverse order.

## Setup steps compared

| System               | Services to run and operate           | Worker command                                                |
| -------------------- | ------------------------------------- | ------------------------------------------------------------- |
| `rustvello-sqlite`   | none (a file)                         | `python -m rustvello.worker bench_tasks:app --workers 4`      |
| `rustvello-postgres` | PostgreSQL                            | same                                                          |
| `rustvello-redis`    | Redis with AOF `appendfsync always`   | same                                                          |
| `rustvello-mongo`    | MongoDB                               | same                                                          |
| `rustvello-rabbitmq` | RabbitMQ, plus MongoDB for the rest   | same                                                          |
| `celery-redis`       | Redis with AOF `appendfsync always`   | `celery -A bench_tasks worker --concurrency 4 --pool prefork` |
| `celery-rabbitmq`    | RabbitMQ, plus PostgreSQL for results | same                                                          |
| `dbos-postgres`      | PostgreSQL                            | a script that calls `DBOS.launch()`: `python dbos_worker.py`  |

Cron schedules add a `celery beat` process on the Celery side; Rustvello and DBOS
workers run schedules themselves.

## Known caveats

- **One machine.** Client, workers and storage share the CPU. Absolute numbers
  depend heavily on the host; compare systems within one run.
- **fsync is not equal everywhere.** SQLite writes to the host's file system, the
  containers to Docker's volumes. On Linux both normally end on the same disk; the
  results record how long one fsync takes on each side. On macOS the containers run
  inside a virtual machine whose disk decides when a write is final, and SQLite's
  `fsync()` does not use `F_FULLFSYNC` unless `PRAGMA fullfsync` is set: numbers from
  macOS favour SQLite.
- **Tiny tasks.** The tasks do almost nothing, so the numbers measure the
  runtime's overhead: queueing, storage round trips and polling. Real tasks add
  their own time.
- **Polling.** Rustvello workers poll the database. `idle_sleep_ms` bounds
  how long an idle worker waits before polling again (the Python worker's
  default is 50 ms; SQLite and PostgreSQL never wait more than 100 ms), which
  trades dispatch delay for idle CPU. DBOS polls too (see above). Celery on Redis
  blocks on `BRPOP` and receives results through pub/sub; on RabbitMQ messages are
  pushed.
- **Recovery depends on configuration.** Defaults are much slower: Rustvello
  recovers after `runner_dead_after_seconds=300`; Celery on Redis after the
  visibility timeout (1 hour by default), and kombu 5.6 only restores
  unacknowledged messages at worker start (for messages already older than the
  timeout) and on every tenth 10-second check, so recovery can take about
  100 s even with a 5 s timeout.
- **Health checks.** Docker runs a container's health check inside it, so it counts
  as storage CPU. The checks now stop once the containers are up. The results
  for Rustvello 0.7.0 include them (every 2 to 3 s), most of all for RabbitMQ, whose
  check starts a whole Erlang process.
- **macOS workaround.** Celery 5.6 prefork children on macOS failed every task
  with `not enough values to unpack (expected 3, got 0)` until
  `FORKED_BY_MULTIPROCESSING=1` was set; the harness sets it on macOS only.
