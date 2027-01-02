# When to use Rustvello

Rustvello is a **task runtime**: you submit function calls, workers run them,
and a database records their status and results. Its workflows save their steps,
sleep and wait for signals, but it is not a full workflow engine like Temporal
or Restate. This page is meant to help you decide quickly, including when to pick
something else.

## Use Rustvello when

- **You want durable background tasks without a separate broker.** On SQLite
  (one host) or PostgreSQL (many hosts), the queue, the invocation state and
  the results live in one database and change in one transaction. A process
  that dies mid-publication loses nothing, which the
  [guarantee matrix](guarantees.md) ties to process-kill tests.
- **Your code is Python, Rust, or both.** Python tasks (`@app.task`, `async def`
  included) and Rust tasks (`#[rustvello::task]`, `async fn` included) share one
  queue and call each other through language-qualified task ids.
- **You need the task-queue basics with clear semantics**: retries with
  backoff and jitter, durable delayed retries (SQLite, PostgreSQL), execution
  deadlines, cancellation, named queues with priorities, cron and event
  triggers, concurrency limits per task, argument or key
  ([Retries, timeouts and cancellation](retries-timeouts-cancellation.md)).
- **You have a few long processes among your tasks**: a trial that ends in 14
  days, an order that waits for an approval, an AI agent whose finished model
  calls must not be paid twice. [Workflows](workflows.md) do this in the same
  database, without a worker while they wait.
- **You want to inspect what happened.** A built-in dashboard, a JSON
  investigation API (`/api/capabilities`) and a CLI answer "who registered
  this, which worker ran it, why did it retry" from the same backend.
- **You can make side effects idempotent.** Rustvello runs a task body at least
  once; see [Idempotency](idempotency.md).
- **You are migrating from Celery** and want the same task model with fewer
  moving parts: see [Migrating from Celery](migrating-from-celery.md).

## Use something else when

| You need                                                                                         | Consider                                                 | Why                                                                                                                                                                                                                                                                  |
| ------------------------------------------------------------------------------------------------ | -------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Very large numbers of long workflows, replay tools, or a hosted service                          | Temporal, Restate                                        | Rustvello [saves steps](workflows.md#saved-steps), [sleeps and waits for signals](workflows.md#sleep-without-a-worker) without a worker, in your own database. It has no event history to replay and debug, no queries to a running workflow, and no hosted service. |
| Safe upgrades of in-flight workflow code (versioning)                                            | Temporal                                                 | Rustvello refuses a workflow whose steps no longer match the saved ones, but cannot run old and new code side by side.                                                                                                                                               |
| Exactly-once side effects                                                                        | Nobody offers this for external effects                  | Every system here, Rustvello included, is at-least-once for code that touches the outside world. Use idempotency keys ([Idempotency](idempotency.md)).                                                                                                               |
| A large, mature ecosystem: Django integration, Flower, many brokers, years of production reports | Celery                                                   | Rustvello is young (0.x). Its PostgreSQL and SQLite backends are kill-tested; there is no public record of large production deployments yet.                                                                                                                         |
| Every guarantee on Redis, RabbitMQ or a MongoDB without a replica set                            | Rustvello on SQLite, PostgreSQL or a MongoDB replica set | No accepted run is lost there either, but some other guarantees are best effort ([guarantee matrix](guarantees.md)).                                                                                                                                                 |
| Very high throughput with proven numbers at scale                                                | Measure first                                            | The [benchmark](benchmarks.md) runs at modest scale on one machine. It does not establish behaviour at thousands of tasks per second.                                                                                                                                |
| Languages other than Python and Rust                                                             | Temporal (many SDKs), a broker with many clients         | Rustvello runs Python and Rust tasks only.                                                                                                                                                                                                                           |
| Sub-millisecond dispatch latency                                                                 | An in-process queue or a message broker                  | An idle worker polls the database every `idle_sleep_ms` (50 ms by default), which adds up to that much latency on an idle system. Memory and Celler tell a worker of new work at once.                                                                               |

## Deciding between SQLite and PostgreSQL

| Situation                                                   | Backend                                                           |
| ----------------------------------------------------------- | ----------------------------------------------------------------- |
| One host (a VM, one container with a volume, a desktop app) | SQLite, file database, `synchronous=FULL`                         |
| Several worker hosts, or managed database operations wanted | PostgreSQL                                                        |
| Tests and local development                                 | Memory backend or `dev_mode_force_sync`                           |
| Redis, MongoDB or RabbitMQ already mandated                 | Possible, with the best-effort levels in the matrix               |
| A store without a server, for a trial                       | [Celler](celler.md): optional and new, not yet used in production |

## What "evaluated" means today

Rustvello's durability claims are those in the [guarantee matrix](guarantees.md),
each tied to tests that run in the release gate. Nothing else is claimed: no
production-scale qualification, no multi-region setup, no formal verification.
If your decision depends on a property that is not in the matrix, test it or
ask in an issue before relying on it.
