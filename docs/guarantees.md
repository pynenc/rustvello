# Guarantee matrix

<!-- Generated from rustvello_core::guarantees; do not edit. Regenerate with
     RUSTVELLO_WRITE_GUARANTEES=1 cargo test -p rustvello-core --lib guarantees -->

What each backend promises when a process dies. The same data is served by
the monitoring API at `/api/capabilities` (`guarantees`). A backend may only
claim *guaranteed* when the listed tests prove it; those tests run in the
release gate (`make test-rust`, `make test-fault-postgres`,
`make test-fault-mongo`, `make test-fault-redis` and `make test-fault-rabbitmq`), which
also runs on pull requests that touch a backend, so a failing one blocks the
release.

| Backend | No lost run | Atomic publication | Trigger atomicity | Stale-owner recovery | Ordering | Durability | Delayed retry | Saved steps | Sleeps and signals | Rate limits | Largest payload |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| sqlite | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | 1 GiB |
| postgres | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | 1 GiB |
| redis | guaranteed | best effort | best effort | best effort | guaranteed | best effort | guaranteed | guaranteed | guaranteed | best effort | 1 GiB |
| mongodb | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | 1 GiB |
| mongodb-standalone | guaranteed | not supported | best effort | best effort | guaranteed | best effort | best effort | best effort | best effort | best effort | 1 GiB |
| mongodb3 | guaranteed | not supported | best effort | best effort | guaranteed | best effort | best effort | best effort | best effort | best effort | 1 GiB |
| rabbitmq | guaranteed | not supported | n/a | n/a | guaranteed | best effort | best effort | n/a | best effort | n/a | n/a |
| memory | n/a | not supported | guaranteed | n/a | guaranteed | not supported | best effort | best effort | best effort | best effort | 1 GiB |
| celler | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | guaranteed | 1 GiB |
| celler-memory | n/a | best effort | best effort | n/a | guaranteed | not supported | best effort | best effort | best effort | best effort | 1 GiB |

*No lost run*: once a submission has returned, its run is started and finished,
whichever worker or client dies and at whatever moment. It can start more than
once. This holds as long as the database keeps what it stored (*Durability*).

*Mixed backends* (for example a RabbitMQ broker with another control
backend) never qualify for atomic publication: every port must share one
database transaction domain. *MongoDB* has transactions only as a replica set
(one node is enough), where the row `mongodb` applies. A standalone server, and
a replica set with another broker, have the row `mongodb-standalone`; the
server decides, there is no setting. *Delayed retry* follows the component that
queues the retry: the transactional publication when the backend has one,
otherwise the broker; see
[Retries, timeouts and cancellation](retries-timeouts-cancellation.md).

*Saved steps*: a workflow step that was saved never runs again. A step
killed after its effect and before its save does, on every backend; see
[Saved steps](workflows.md#saved-steps).

*Sleeps and signals*: a workflow that sleeps or waits is not lost, its sleep
never ends early, and a signal is kept and counts once; see
[Sleeps and signals](workflows.md#sleep-without-a-worker).

*Rate limits*: a period of a limit `N` with a burst `B` never has more than
`N + B - 1` starts, and no run in the line is lost. A crash costs at most a start
that nobody used, never one too many; see [Rate limits](rate-limits.md).

*Largest payload* is the default `max_payload_size` (`PayloadConfig`): a
larger value is refused before anything is written. The databases keep
large values in 1 MiB chunks and Celler keeps each in a file, so the limit is
the same everywhere and can be raised; see
[Large arguments and results](payloads.md).

*Celler* is optional and new: it is not yet used in production. `celler` is a
store in a folder, in the process of the app or of one keeper, and
`celler-memory` one that lives in memory only. No row holds for a group of
keepers. What is tested is a group of three on one machine, with a file as the
referee: no run is lost when workers are killed at random, keepers one at a time,
and in a storm where tens of workers and several keepers come, stop, freeze and die in
steps (`celler_kill.rs`, `celler_kill/storm.rs`). Everything else about groups is best effort. See
[Celler](celler.md).

## sqlite

- **no lost run**: guaranteed. the status and the queue change in one transaction; kill-tested at every boundary.
  - `crates/rustvello/tests/kills/publication_crash_acceptance.rs::submission_kill_at_every_boundary_and_lost_ack_replay`
  - `crates/rustvello/tests/kills/publication_crash_acceptance.rs::retry_and_claim_publication_survive_every_kill_boundary`
  - `crates/rustvello/tests/kills/publication_crash_acceptance.rs::terminal_payload_and_cleanup_survive_every_kill_boundary`
  - `crates/rustvello/tests/kills/wait_kill.rs::sqlite_waits_survive_kill_at_every_boundary`
- **atomic publication**: guaranteed. one SQLite transaction per publication; kill-tested at every boundary.
  - `crates/rustvello/tests/kills/publication_crash_acceptance.rs::submission_kill_at_every_boundary_and_lost_ack_replay`
  - `crates/rustvello/tests/kills/publication_crash_acceptance.rs::retry_and_claim_publication_survive_every_kill_boundary`
  - `crates/rustvello/tests/kills/publication_crash_acceptance.rs::terminal_payload_and_cleanup_survive_every_kill_boundary`
  - `crates/rustvello-sqlite/src/publication_tests/boundaries.rs::nobody_sees_a_change_before_its_commit`
- **trigger atomicity**: guaranteed. claim, run record and condition clear in one transaction; publication idempotent by the run-derived invocation id.
  - `crates/rustvello/tests/kills/trigger_crash_acceptance.rs::sqlite_trigger_firing_survives_kill_at_every_boundary`
  - `crates/rustvello/tests/kills/trigger_crash_acceptance.rs::sqlite_concurrent_trigger_recoverers_publish_once`
- **stale owner recovery**: guaranteed. ownership-fenced recovery; a resumed stale worker cannot publish.
  - `crates/rustvello/tests/kills/publication_crash_acceptance.rs::recovery_of_crashed_recovery_and_competing_recoverers_preserves_lineage`
  - `crates/rustvello/tests/kills/publication_crash_acceptance.rs::resumed_stale_worker_cannot_publish_after_replacement`
  - `crates/rustvello/tests/kills/stale_owner_concurrency.rs::duplicate_pending_claim_preserves_winner_slot`
- **ordering**: guaranteed. priority, then FIFO, per queue.
  - `crates/rustvello-test-suite/src/broker.rs::test_fifo_ordering`
  - `crates/rustvello-test-suite/src/broker.rs::test_named_queues_and_priorities`
- **durability**: guaranteed. file databases only (WAL); an in-memory database is not durable.
  - `crates/rustvello/tests/kills/publication_crash_acceptance.rs::terminal_payload_and_cleanup_survive_every_kill_boundary`
- **delayed retry**: guaranteed. queue row with its not-before time committed with RETRY in one transaction (local clock); kill-tested during the backoff.
  - `crates/rustvello/tests/kills/durable_retry_kill.rs::sqlite_retry_survives_worker_kill_during_backoff_and_fires_once`
  - `crates/rustvello-test-suite/src/broker.rs::test_delayed_delivery_once_due`
- **saved steps**: guaranteed. written in one statement, only while the attempt is the current one; kill-tested at every boundary.
  - `crates/rustvello/tests/kills/step_kill.rs::sqlite_saved_steps_survive_kill_at_every_boundary`
  - `crates/rustvello/tests/stores/saved_steps.rs::sqlite_replaced_attempt_cannot_save`
- **sleeps and signals**: guaranteed. a wait commits its status and its wake-up in one transaction, a signal its value and the wake-up; kill-tested at every boundary.
  - `crates/rustvello/tests/kills/wait_kill.rs::sqlite_waits_survive_kill_at_every_boundary`
- **rate limits**: guaranteed. the start is spent and the run taken in one transaction, on the clock of the machine; a crash wastes no start and never adds one; a run whose worker died starts again, and that start counts; kill-tested at every step and at random.
  - `crates/rustvello/tests/kills/rate_limit_kill.rs::sqlite_rate_limit_holds_while_workers_are_killed_at_random`
  - `crates/rustvello/tests/kills/rate_limit_kill.rs::sqlite_rate_limit_holds_and_no_run_is_lost_at_every_step`

## postgres

- **no lost run**: guaranteed. the status and the queue change in one transaction; kill-tested at every boundary.
  - `crates/rustvello-postgres/src/acceptance.rs::process_kills_at_every_publication_boundary`
  - `crates/rustvello/tests/kills/wait_kill.rs::postgres_waits_survive_kill_at_every_boundary`
- **atomic publication**: guaranteed. one PostgreSQL transaction per publication; kill-tested at every boundary.
  - `crates/rustvello-postgres/src/acceptance.rs::process_kills_at_every_publication_boundary`
- **trigger atomicity**: guaranteed. claim, run record and condition clear in one transaction; publication idempotent by the run-derived invocation id.
  - `crates/rustvello/tests/kills/trigger_crash_acceptance.rs::postgres_trigger_firing_survives_kill_at_every_boundary`
  - `crates/rustvello/tests/kills/trigger_crash_acceptance.rs::postgres_concurrent_trigger_recoverers_publish_once`
- **stale owner recovery**: guaranteed. delivery leases and ownership-fenced completion.
  - `crates/rustvello-postgres/src/acceptance.rs::leases_competing_recovery_completion_fencing_and_identity`
- **ordering**: guaranteed. priority, then FIFO, per queue.
  - `crates/rustvello-test-suite/src/broker.rs::test_fifo_ordering`
  - `crates/rustvello-test-suite/src/broker.rs::test_named_queues_and_priorities`
- **durability**: guaranteed. committed transactions; relies on the server's fsync settings.
  - `crates/rustvello-postgres/src/acceptance.rs::process_kills_at_every_publication_boundary`
- **delayed retry**: guaranteed. queue row reserved until the not-before time on the database clock, committed with RETRY; kill-tested during the backoff.
  - `crates/rustvello/tests/kills/durable_retry_kill.rs::postgres_retry_survives_worker_kill_during_backoff_and_fires_once`
  - `crates/rustvello-test-suite/src/broker.rs::test_delayed_delivery_once_due`
- **saved steps**: guaranteed. written in one statement, only while the attempt is the current one; kill-tested at every boundary.
  - `crates/rustvello/tests/kills/step_kill.rs::postgres_saved_steps_survive_kill_at_every_boundary`
- **sleeps and signals**: guaranteed. a wait commits its status and its wake-up in one transaction, a signal its value and the wake-up; kill-tested at every boundary.
  - `crates/rustvello/tests/kills/wait_kill.rs::postgres_waits_survive_kill_at_every_boundary`
- **rate limits**: guaranteed. the start is spent and the run taken in one transaction, on the database clock; a crash wastes no start and never adds one; a run whose worker died starts again, and that start counts; kill-tested at every step and at random.
  - `crates/rustvello/tests/kills/rate_limit_kill.rs::postgres_rate_limit_holds_while_workers_are_killed_at_random`
  - `crates/rustvello/tests/kills/rate_limit_kill.rs::postgres_rate_limit_holds_and_no_run_is_lost_at_every_step`

## redis

- **no lost run**: guaranteed. the status and the queue change in one script, and a run stays queued until a worker has it; kill-tested. What a crash of Redis itself forgets depends on its persistence.
  - `crates/rustvello/tests/kills/lost_run_kill.rs::redis_loses_no_run_that_a_worker_got`
  - `crates/rustvello/tests/kills/wait_kill.rs::redis_waits_survive_kill_at_every_boundary`
  - `crates/rustvello/tests/kills/durable_retry_kill.rs::redis_retry_survives_worker_kill_during_backoff_and_fires_once`
- **atomic publication**: best effort. co-located publication is implemented; no process-kill suite yet.
- **trigger atomicity**: best effort. trigger outbox: claim, run record and condition clear are separate writes that the next evaluator repairs; publication is idempotent by the run-derived invocation id; no process-kill suite for this backend yet.
- **stale owner recovery**: best effort. heartbeat-based recovery; not kill-tested.
- **ordering**: guaranteed. priority, then FIFO, per queue.
  - `crates/rustvello-test-suite/src/broker.rs::test_fifo_ordering`
  - `crates/rustvello-test-suite/src/broker.rs::test_named_queues_and_priorities`
- **durability**: best effort. depends on Redis persistence (AOF with appendfsync).
- **delayed retry**: guaranteed. one script writes the status and the queue entry with its not-before time, on the clock of Redis; kill-tested; what a crash of Redis itself forgets depends on its persistence.
  - `crates/rustvello/tests/kills/durable_retry_kill.rs::redis_retry_survives_worker_kill_during_backoff_and_fires_once`
- **saved steps**: guaranteed. one script checks that the attempt is still the current one and saves the step; kill-tested; what a crash of Redis itself forgets depends on its persistence.
  - `crates/rustvello/tests/kills/step_kill.rs::redis_saved_steps_survive_kill_at_every_boundary`
- **sleeps and signals**: guaranteed. one script writes the wait or the signal, the status and the queue; kill-tested; what a crash of Redis itself forgets depends on its persistence.
  - `crates/rustvello/tests/kills/wait_kill.rs::redis_waits_survive_kill_at_every_boundary`
- **rate limits**: best effort. one script checks and spends the start, on the Redis clock; what a crash of Redis forgets depends on its persistence, and can allow starts again; no kill test yet.
  - `crates/rustvello-test-suite/src/rate.rs::test_no_period_exceeds_the_bound`
  - `crates/rustvello-test-suite/src/rate.rs::test_twenty_claims_at_once`
  - `crates/rustvello-test-suite/src/rate.rs::test_no_run_is_lost`

## mongodb

- **no lost run**: guaranteed. the status and the queue change in one transaction; kill-tested at every boundary.
  - `crates/rustvello-mongo/src/acceptance/kills.rs::a_change_is_all_or_nothing_at_every_step`
  - `crates/rustvello-mongo/src/acceptance/kills.rs::a_kill_between_two_steps_of_a_claim_loses_nothing`
  - `crates/rustvello/tests/kills/wait_kill.rs::mongodb_waits_survive_kill_at_every_boundary`
- **atomic publication**: guaranteed. submission, retry, recovery and completion are one transaction each; taking a run is one atomic update, and recovery makes up for a kill after it; kill-tested at every boundary.
  - `crates/rustvello-mongo/src/acceptance/kills.rs::a_change_is_all_or_nothing_at_every_step`
  - `crates/rustvello-mongo/src/acceptance/kills.rs::a_kill_between_two_steps_of_a_claim_loses_nothing`
- **trigger atomicity**: guaranteed. claim, run record and condition clear in one transaction; publication idempotent by the run-derived invocation id; kill-tested at every boundary.
  - `crates/rustvello/tests/kills/trigger_crash_acceptance.rs::mongodb_trigger_firing_survives_kill_at_every_boundary`
  - `crates/rustvello/tests/kills/trigger_crash_acceptance.rs::mongodb_concurrent_trigger_recoverers_publish_once`
- **stale owner recovery**: guaranteed. delivery leases and ownership-fenced completion; a dead worker's open transaction is ended after a few seconds.
  - `crates/rustvello-mongo/src/acceptance.rs::a_replaced_worker_can_change_nothing`
  - `crates/rustvello-mongo/src/acceptance/abandoned.rs::a_dead_workers_transaction_stops_no_other_run_and_ends_within_ten_seconds`
- **ordering**: guaranteed. priority, then FIFO, per queue.
  - `crates/rustvello-test-suite/src/broker.rs::test_fifo_ordering`
  - `crates/rustvello-test-suite/src/broker.rs::test_named_queues_and_priorities`
- **durability**: guaranteed. transactions and payloads are written to the journal of a majority of the replica set; with one node, as durable as its disk.
  - `crates/rustvello-mongo/src/acceptance/kills.rs::a_change_is_all_or_nothing_at_every_step`
- **delayed retry**: guaranteed. queue document with its not-before time committed with RETRY in one transaction; kill-tested during the backoff.
  - `crates/rustvello/tests/kills/durable_retry_kill.rs::mongodb_retry_survives_worker_kill_during_backoff_and_fires_once`
  - `crates/rustvello-test-suite/src/broker.rs::test_delayed_delivery_once_due`
- **saved steps**: guaranteed. written in one transaction, only while the attempt is the current one; kill-tested at every boundary.
  - `crates/rustvello/tests/kills/step_kill.rs::mongodb_saved_steps_survive_kill_at_every_boundary`
  - `crates/rustvello/tests/stores/saved_steps.rs::mongodb_replaced_attempt_cannot_save`
- **sleeps and signals**: guaranteed. a wait commits its status and its wake-up in one transaction, a signal its value and the wake-up; kill-tested at every boundary.
  - `crates/rustvello/tests/kills/wait_kill.rs::mongodb_waits_survive_kill_at_every_boundary`
- **rate limits**: guaranteed. the start is spent in one atomic update on the server clock, before the run is taken; a crash in between wastes that start and never adds one, and the next maintenance pass moves the line on; kill-tested at every step and at random.
  - `crates/rustvello/tests/kills/rate_limit_kill.rs::mongodb_rate_limit_holds_while_workers_are_killed_at_random`
  - `crates/rustvello/tests/kills/rate_limit_kill.rs::mongodb_rate_limit_holds_and_no_run_is_lost_at_every_step`

## mongodb-standalone

- **no lost run**: guaranteed. a run is noted before its status says that it is queued, and maintenance queues it after a minute if its process died; an entry stays until a worker has the run; kill-tested at every point.
  - `crates/rustvello/tests/kills/lost_run_kill.rs::mongodb_standalone_loses_no_run_at_any_point`
- **atomic publication**: not supported. no co-located transaction; publication uses the ordered fallback path.
- **trigger atomicity**: best effort. trigger outbox: claim, run record and condition clear are separate writes that the next evaluator repairs; publication is idempotent by the run-derived invocation id; no process-kill suite for this backend yet.
- **stale owner recovery**: best effort. heartbeat-based recovery; a worker that was replaced can change neither the status nor the result; no kill test of the late worker yet.
- **ordering**: guaranteed. priority, then FIFO, per queue.
  - `crates/rustvello-test-suite/src/broker.rs::test_fifo_ordering`
  - `crates/rustvello-test-suite/src/broker.rs::test_named_queues_and_priorities`
- **durability**: best effort. depends on the write concern.
- **delayed retry**: best effort. queue document with a not-before time on the routing worker's clock; clock skew between workers shifts the delivery time; no kill test yet.
  - `crates/rustvello-test-suite/src/broker.rs::test_delayed_delivery_invisible_until_due`
  - `crates/rustvello-test-suite/src/broker.rs::test_delayed_delivery_once_due`
- **saved steps**: best effort. the check that the attempt is still the current one and the save are two operations; no kill test yet.
  - `crates/rustvello-test-suite/src/state_backend.rs::test_stored_payload_references_round_trip`
- **sleeps and signals**: best effort. the wait or signal is written first and the state is read again after it, in place of one transaction; no kill test yet.
- **rate limits**: best effort. the start is spent in one atomic update on the server clock, before the run is taken; a crash in between wastes that start; no kill test yet.
  - `crates/rustvello-test-suite/src/rate.rs::test_no_period_exceeds_the_bound`
  - `crates/rustvello-test-suite/src/rate.rs::test_twenty_claims_at_once`
  - `crates/rustvello-test-suite/src/rate.rs::test_no_run_is_lost`

## mongodb3

- **no lost run**: guaranteed. a run is noted before its status says that it is queued, and maintenance queues it after a minute if its process died; an entry stays until a worker has the run; kill-tested at every point.
  - `crates/rustvello/tests/kills/lost_run_kill.rs::mongodb_36_loses_no_run_at_any_point`
- **atomic publication**: not supported. no co-located transaction; publication uses the ordered fallback path.
- **trigger atomicity**: best effort. trigger outbox: claim, run record and condition clear are separate writes that the next evaluator repairs; publication is idempotent by the run-derived invocation id; no process-kill suite for this backend yet.
- **stale owner recovery**: best effort. heartbeat-based recovery; a worker that was replaced can change neither the status nor the result; no kill test of the late worker yet.
- **ordering**: guaranteed. priority, then FIFO, per queue.
  - `crates/rustvello-test-suite/src/broker.rs::test_fifo_ordering`
  - `crates/rustvello-test-suite/src/broker.rs::test_named_queues_and_priorities`
- **durability**: best effort. depends on the write concern.
- **delayed retry**: best effort. queue document with a not-before time on the routing worker's clock; clock skew between workers shifts the delivery time; no kill test yet.
  - `crates/rustvello-test-suite/src/broker.rs::test_delayed_delivery_invisible_until_due`
  - `crates/rustvello-test-suite/src/broker.rs::test_delayed_delivery_once_due`
- **saved steps**: best effort. the check that the attempt is still the current one and the save are two operations; no kill test yet.
  - `crates/rustvello-test-suite/src/state_backend.rs::test_stored_payload_references_round_trip`
- **sleeps and signals**: best effort. the wait or signal is written first and the state is read again after it, in place of one transaction; no kill test yet.
- **rate limits**: best effort. as on a standalone server, but on the clock of the worker: clock differences between workers shift the limit; no kill test yet.
  - `crates/rustvello-test-suite/src/rate.rs::test_no_period_exceeds_the_bound`
  - `crates/rustvello-test-suite/src/rate.rs::test_twenty_claims_at_once`
  - `crates/rustvello-test-suite/src/rate.rs::test_no_run_is_lost`

## rabbitmq

- **no lost run**: guaranteed. with MongoDB for the statuses: a message is confirmed only when a worker has the run, a refused message is an error, and a run that did not reach its queue is queued by maintenance after a minute; kill-tested at every point.
  - `crates/rustvello/tests/kills/lost_run_kill.rs::mongodb_with_rabbitmq_loses_no_run_at_any_point`
  - `crates/rustvello/tests/kills/lost_run_kill.rs::mongodb_36_with_rabbitmq_loses_no_run_at_any_point`
  - `crates/rustvello-rabbitmq/tests/suite.rs::a_delivery_that_is_not_settled_comes_back`
- **atomic publication**: not supported. broker only; a mixed deployment is not qualified for atomic publication.
- **trigger atomicity**: n/a. broker only; triggers live in the paired store.
- **stale owner recovery**: n/a. broker only; recovery lives in the paired control backend.
- **ordering**: guaranteed. priority, then FIFO, per queue.
  - `crates/rustvello-test-suite/src/broker.rs::test_fifo_ordering`
  - `crates/rustvello-test-suite/src/broker.rs::test_named_queues_and_priorities`
- **durability**: best effort. durable queues; depends on the broker configuration.
- **delayed retry**: best effort. durable wait queue per delay bucket whose message TTL dead-letters into the target queue; delays are rounded up to the next bucket (at most about 41 % late); no kill test yet.
  - `crates/rustvello-test-suite/src/broker.rs::test_delayed_delivery_invisible_until_due`
  - `crates/rustvello-test-suite/src/broker.rs::test_delayed_delivery_once_due`
- **saved steps**: n/a. broker only; steps are kept by the state backend.
- **sleeps and signals**: best effort. uses the wait queues of delayed retry; a wait longer than 8 days is delivered in several hops.
- **rate limits**: n/a. broker only; the paired control backend counts the starts and keeps the line.

## memory

- **no lost run**: n/a. single process; nothing outlives it.
- **atomic publication**: not supported. in-process only; uses the ordered fallback path.
- **trigger atomicity**: guaranteed. within one process: claim, record and clear under one lock; fallback publication is exactly-once across failures at every boundary.
  - `crates/rustvello/tests/kills/trigger_fallback_faults.rs::fallback_trigger_publication_is_exactly_once_after_failure_at_every_boundary`
- **stale owner recovery**: n/a. single process; nothing outlives the runner.
- **ordering**: guaranteed. priority, then FIFO, per queue.
  - `crates/rustvello-test-suite/src/broker.rs::test_fifo_ordering`
  - `crates/rustvello-test-suite/src/broker.rs::test_named_queues_and_priorities`
- **durability**: not supported. all state is lost when the process exits.
- **delayed retry**: best effort. process-local: the delay is honoured and survives a runner restart in the same process, not a process exit.
  - `crates/rustvello-mem/src/broker.rs::delayed_delivery_is_invisible_until_due_and_delivered_once`
  - `crates/rustvello-test-suite/src/broker.rs::test_delayed_delivery_once_due`
- **saved steps**: best effort. process-local: steps survive a retry, not a process exit.
  - `crates/rustvello/tests/stores/saved_steps.rs::a_saved_step_is_not_run_again`
- **sleeps and signals**: best effort. process-local: a wait survives a runner restart in the same process, not a process exit.
  - `crates/rustvello/tests/stores/waits.rs::a_signal_before_the_wait_is_kept`
- **rate limits**: best effort. process-local: the limit holds within one process and is forgotten when it exits.
  - `crates/rustvello-test-suite/src/rate.rs::test_no_period_exceeds_the_bound`
  - `crates/rustvello-test-suite/src/rate.rs::test_twenty_claims_at_once`
  - `crates/rustvello-test-suite/src/rate.rs::test_no_run_is_lost`

## celler

- **no lost run**: guaranteed. the status and the queue change in one step, which is on the disk before it is answered, or in the memory of the machine while the disk does not answer (see durability); the store is stopped at every disk call, and a keeper and its workers are killed at random in the same run while submits go on.
  - `crates/rustvello-celler/tests/store/crash.rs::no_step_of_a_run_is_lost_or_half_done`
  - `crates/rustvello-celler/tests/keepers/kill.rs::a_store_in_a_folder_keeps_what_it_answered_when_its_process_is_killed`
  - `crates/rustvello-celler/tests/keepers/kill.rs::clients_see_nothing_of_a_keeper_that_is_killed_and_started_again`
  - `crates/rustvello/tests/kills/rate_limit_kill.rs::celler_rate_limit_holds_and_no_run_is_lost_before_and_after_a_claim`
  - `crates/rustvello/tests/celler_kill.rs::celler_no_run_is_lost_when_its_keeper_and_its_workers_are_killed`
- **atomic publication**: guaranteed. submission, claim, retry, recovery and completion are one step each, on the disk as a whole or not at all; stopped at every disk call.
  - `crates/rustvello-celler/tests/store/crash.rs::no_step_of_a_run_is_lost_or_half_done`
  - `crates/rustvello-celler/tests/store/crash.rs::a_block_of_submits_is_there_whole_or_not_at_all`
- **trigger atomicity**: guaranteed. claim, run record and condition clear in one step; publication idempotent by the run-derived invocation id; stopped at every disk call.
  - `crates/rustvello-celler/tests/store/crash.rs::a_trigger_fires_once`
  - `crates/rustvello/tests/kills/trigger_crash_acceptance.rs::celler_trigger_firing_survives_kill_between_any_two_changes`
  - `crates/rustvello/tests/kills/trigger_crash_acceptance.rs::celler_concurrent_trigger_recoverers_publish_once`
- **stale owner recovery**: guaranteed. delivery leases and ownership-fenced recovery; a late worker cannot publish: one stands still until others have its runs and then goes on, while the keeper and the other workers are killed at random.
  - `crates/rustvello-celler/tests/store/crash.rs::a_late_worker_changes_nothing_after_the_run_was_given_to_another`
  - `crates/rustvello/tests/kills/step_kill.rs::celler_saved_steps_survive_kill_at_every_boundary`
  - `crates/rustvello/tests/celler_kill.rs::celler_no_run_is_lost_when_its_keeper_and_its_workers_are_killed`
- **ordering**: guaranteed. priority, then FIFO, per queue.
  - `crates/rustvello-test-suite/src/broker.rs::test_fifo_ordering`
  - `crates/rustvello-test-suite/src/broker.rs::test_named_queues_and_priorities`
- **durability**: guaranteed. an answered change is synced to the one disk of the store; while that disk is slow or away it is in the memory of the machine only, which `saved_on` of the submitted run and the status say; when that disk is lost, everything is lost; shown with a simulated disk and with killed processes, not yet by cutting the power of a machine.
  - `crates/rustvello-celler/tests/store/saved_on.rs::a_submit_says_memory_while_the_disk_hangs`
  - `crates/rustvello-celler/tests/store/crash.rs::a_payload_that_a_row_names_is_there`
  - `crates/rustvello-celler/tests/keepers/kill.rs::a_store_in_a_folder_keeps_what_it_answered_when_its_process_is_killed`
- **delayed retry**: guaranteed. the queue entry with its not-before time and RETRY are one step, on the clock of the store; stopped at every disk call, and workers are killed during the backoff.
  - `crates/rustvello-celler/tests/store/crash.rs::a_delayed_retry_is_queued_once_and_for_its_time`
  - `crates/rustvello/tests/kills/durable_retry_kill.rs::celler_retry_survives_worker_kill_during_backoff_and_fires_once`
- **saved steps**: guaranteed. one step checks that the attempt is still the current one and saves; workers are killed at every boundary.
  - `crates/rustvello-celler/tests/store/crash.rs::a_saved_step_of_a_workflow_is_there`
  - `crates/rustvello/tests/kills/step_kill.rs::celler_saved_steps_survive_kill_at_every_boundary`
  - `crates/rustvello/tests/stores/saved_steps.rs::celler_replaced_attempt_cannot_save`
- **sleeps and signals**: guaranteed. a wait stores its status and its wake-up in one step, a signal its value and the wake-up; stopped at every disk call, and workers are killed between two steps.
  - `crates/rustvello-celler/tests/store/crash.rs::a_sleep_of_a_workflow_ends_once_and_not_before_its_time`
  - `crates/rustvello-celler/tests/store/crash.rs::a_signal_is_stored_and_wakes_its_wait_or_neither`
  - `crates/rustvello/tests/kills/wait_kill.rs::celler_waits_survive_kill_between_any_two_changes`
- **rate limits**: guaranteed. the start is spent and the run taken in one step, on the clock of the store; a crash wastes no start and never adds one; stopped at every disk call, and workers are killed at random.
  - `crates/rustvello-celler/tests/store/crash.rs::a_rate_limit_counts_every_start_and_loses_no_run`
  - `crates/rustvello/tests/kills/rate_limit_kill.rs::celler_rate_limit_holds_while_workers_are_killed_at_random`

## celler-memory

- **no lost run**: n/a. single process; nothing outlives it.
- **atomic publication**: best effort. submission, claim, retry, recovery and completion are one step each, within one process.
- **trigger atomicity**: best effort. claim, run record and condition clear in one step, within one process.
- **stale owner recovery**: n/a. single process; nothing outlives the runner.
- **ordering**: guaranteed. priority, then FIFO, per queue.
  - `crates/rustvello-test-suite/src/broker.rs::test_fifo_ordering`
  - `crates/rustvello-test-suite/src/broker.rs::test_named_queues_and_priorities`
- **durability**: not supported. all state is lost when the process exits.
- **delayed retry**: best effort. process-local: the delay is honoured and survives a runner restart in the same process, not a process exit.
  - `crates/rustvello-test-suite/src/broker.rs::test_delayed_delivery_invisible_until_due`
  - `crates/rustvello-test-suite/src/broker.rs::test_delayed_delivery_once_due`
- **saved steps**: best effort. process-local: steps survive a retry, not a process exit.
  - `crates/rustvello-test-suite/src/state_backend.rs::test_stored_payload_references_round_trip`
- **sleeps and signals**: best effort. process-local: a wait survives a runner restart in the same process, not a process exit.
- **rate limits**: best effort. process-local: the limit holds within one process and is forgotten when it exits.
  - `crates/rustvello-test-suite/src/rate.rs::test_no_period_exceeds_the_bound`
  - `crates/rustvello-test-suite/src/rate.rs::test_twenty_claims_at_once`
  - `crates/rustvello-test-suite/src/rate.rs::test_no_run_is_lost`
