//! Declared durability guarantees per backend.
//!
//! This is the single source for the guarantee matrix: `/api/capabilities`
//! serves it, `docs/guarantees.md` is generated from it, and a test checks
//! that every guaranteed cell names evidence tests that exist in the
//! repository. The release gate runs those tests, so a backend cannot claim a
//! guarantee whose fault test is not passing.

use serde::Serialize;

/// Profile of MongoDB on a replica set, where it has transactions.
pub const MONGODB: &str = "mongodb";

/// Profile of a standalone MongoDB server, which has no transactions. It also
/// describes a replica set whose queue is in another broker.
pub const MONGODB_STANDALONE: &str = "mongodb-standalone";

/// How strongly a backend provides one property.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum GuaranteeLevel {
    /// Provided and proven by the named fault or compliance tests, which gate releases.
    Guaranteed,
    /// Implemented, but not proven under process death, or dependent on server configuration.
    BestEffort,
    /// Not provided.
    NotSupported,
    /// The backend has no such component.
    NotApplicable,
}

impl GuaranteeLevel {
    fn label(self) -> &'static str {
        match self {
            Self::Guaranteed => "guaranteed",
            Self::BestEffort => "best effort",
            Self::NotSupported => "not supported",
            Self::NotApplicable => "n/a",
        }
    }
}

/// One property of one backend.
#[derive(Debug, Clone, Serialize)]
pub struct Guarantee {
    pub level: GuaranteeLevel,
    pub note: &'static str,
    /// Tests that prove the claim, as `path/to/file.rs::test_fn`.
    pub evidence: &'static [&'static str],
}

const fn g(
    level: GuaranteeLevel,
    note: &'static str,
    evidence: &'static [&'static str],
) -> Guarantee {
    Guarantee {
        level,
        note,
        evidence,
    }
}

/// Declared guarantees of one backend.
#[derive(Debug, Clone, Serialize)]
pub struct BackendGuarantees {
    /// Backend profile name, matching `OrchestratorStatus::guarantee_profile`.
    pub backend: &'static str,
    /// An accepted run is started and finished, whichever worker or client dies and
    /// whenever, as long as the database keeps what it stored.
    pub no_lost_run: Guarantee,
    /// Submission, status, retry and completion effects commit in one transaction.
    pub atomic_publication: Guarantee,
    /// Each trigger firing yields exactly one logical invocation after a crash.
    pub trigger_atomicity: Guarantee,
    /// Work owned by a dead runner is recovered without a stale owner publishing over it.
    pub stale_owner_recovery: Guarantee,
    /// Priority, then FIFO, within one queue.
    pub ordering: Guarantee,
    /// Committed state survives process death.
    pub durability: Guarantee,
    /// A retry backoff is stored in the backend, so a worker killed during
    /// the delay neither loses nor duplicates the retry.
    pub delayed_retry: Guarantee,
    /// A finished workflow step is not run again after a crash, and an
    /// attempt that was replaced cannot save one.
    pub saved_steps: Guarantee,
    /// A sleeping or waiting workflow and the signals sent to it survive a
    /// crash; a sleep ends once and a signal counts once.
    pub sleeps_and_signals: Guarantee,
    /// A task with a rate limit never starts more often than it allows, over all
    /// workers and after a crash, and no run that waits for its turn is lost.
    pub rate_limits: Guarantee,
}

impl BackendGuarantees {
    /// The properties in matrix column order.
    pub fn properties(&self) -> [(&'static str, &Guarantee); 10] {
        [
            ("no_lost_run", &self.no_lost_run),
            ("atomic_publication", &self.atomic_publication),
            ("trigger_atomicity", &self.trigger_atomicity),
            ("stale_owner_recovery", &self.stale_owner_recovery),
            ("ordering", &self.ordering),
            ("durability", &self.durability),
            ("delayed_retry", &self.delayed_retry),
            ("saved_steps", &self.saved_steps),
            ("sleeps_and_signals", &self.sleeps_and_signals),
            ("rate_limits", &self.rate_limits),
        ]
    }
}

use GuaranteeLevel::{BestEffort, Guaranteed, NotApplicable, NotSupported};

const ORDERING_SUITE: &[&str] = &[
    "crates/rustvello-test-suite/src/broker.rs::suite_broker_fifo_ordering",
    "crates/rustvello-test-suite/src/broker.rs::suite_broker_named_queues_and_priorities",
];
const FALLBACK_TRIGGER_FAULTS: &[&str] = &[
    "crates/rustvello/tests/trigger_fallback_faults.rs::fallback_trigger_publication_is_exactly_once_after_failure_at_every_boundary",
];
const DELAYED_DELIVERY_SUITE: &[&str] = &[
    "crates/rustvello-test-suite/src/broker.rs::suite_broker_delayed_delivery_capability",
    "crates/rustvello-test-suite/src/broker.rs::suite_broker_delayed_delivery_invisible_until_due",
    "crates/rustvello-test-suite/src/broker.rs::suite_broker_delayed_delivery_language_routing",
    "crates/rustvello-test-suite/src/broker.rs::suite_broker_delayed_delivery_counts_exclude_delayed",
    "crates/rustvello-test-suite/src/broker.rs::suite_broker_delayed_delivery_purge_removes_delayed",
    "crates/rustvello-test-suite/src/broker.rs::suite_broker_delayed_delivery_due_entries_respect_priority",
];
const UNGUARDED_STEPS_NOTE: &str =
    "the check that the attempt is still the current one and the save are two operations; no kill test yet";
const STEP_SUITE: &[&str] = &[
    "crates/rustvello-test-suite/src/state_backend.rs::test_stored_payload_references_round_trip",
];
const UNGUARDED_WAITS_NOTE: &str =
    "the wait or signal is written first and the state is read again after it, in place of one transaction; no kill test yet";
const WAIT_SUITE: &[&str] = &["crates/rustvello/tests/waits.rs::a_signal_before_the_wait_is_kept"];
const RATE_LIMIT_SUITE: &[&str] = &[
    "crates/rustvello-test-suite/src/rate.rs::test_no_period_exceeds_the_bound",
    "crates/rustvello-test-suite/src/rate.rs::test_twenty_claims_at_once",
    "crates/rustvello-test-suite/src/rate.rs::test_no_run_is_lost",
];
const MONGO_DELAYED_RETRY_NOTE: &str =
    "queue document with a not-before time on the routing worker's clock; clock skew between \
     workers shifts the delivery time; no kill test yet";
const OUTBOX_NOTE: &str =
    "trigger outbox: claim, run record and condition clear are separate writes \
     that the next evaluator repairs; publication is idempotent by the run-derived invocation id; \
     no process-kill suite for this backend yet";

/// `rate_limits`: the note of that property; the two servers use different clocks.
fn mongo_without_transactions(
    backend: &'static str,
    kill_test: &'static [&'static str],
    rate_limits: &'static str,
) -> BackendGuarantees {
    BackendGuarantees {
        backend,
        no_lost_run: g(
            Guaranteed,
            "a run is noted before its status says that it is queued, and maintenance queues it after a minute if its process died; an entry stays until a worker has the run; kill-tested at every point",
            kill_test,
        ),
        atomic_publication: g(
            NotSupported,
            "no co-located transaction; publication uses the ordered fallback path",
            &[],
        ),
        trigger_atomicity: g(BestEffort, OUTBOX_NOTE, &[]),
        stale_owner_recovery: g(BestEffort, "heartbeat-based recovery; a worker that was replaced can change neither the status nor the result; no kill test of the late worker yet", &[]),
        ordering: g(Guaranteed, "priority, then FIFO, per queue", ORDERING_SUITE),
        durability: g(BestEffort, "depends on the write concern", &[]),
        delayed_retry: g(BestEffort, MONGO_DELAYED_RETRY_NOTE, DELAYED_DELIVERY_SUITE),
        saved_steps: g(BestEffort, UNGUARDED_STEPS_NOTE, STEP_SUITE),
        sleeps_and_signals: g(BestEffort, UNGUARDED_WAITS_NOTE, &[]),
        rate_limits: g(BestEffort, rate_limits, RATE_LIMIT_SUITE),
    }
}

/// The declared matrix, one row per backend profile.
pub fn guarantee_matrix() -> Vec<BackendGuarantees> {
    vec![
        BackendGuarantees {
            backend: "sqlite",
            no_lost_run: g(
                Guaranteed,
                "the status and the queue change in one transaction; kill-tested at every boundary",
                &[
                    "crates/rustvello/tests/publication_crash_acceptance.rs::submission_kill_at_every_boundary_and_lost_ack_replay",
                    "crates/rustvello/tests/publication_crash_acceptance.rs::retry_and_terminal_publication_survive_every_kill_boundary",
                    "crates/rustvello/tests/wait_kill.rs::sqlite_waits_survive_kill_at_every_boundary",
                ],
            ),
            atomic_publication: g(
                Guaranteed,
                "one SQLite transaction per publication; kill-tested at every boundary",
                &[
                    "crates/rustvello/tests/publication_crash_acceptance.rs::submission_kill_at_every_boundary_and_lost_ack_replay",
                    "crates/rustvello/tests/publication_crash_acceptance.rs::retry_and_terminal_publication_survive_every_kill_boundary",
                ],
            ),
            trigger_atomicity: g(
                Guaranteed,
                "claim, run record and condition clear in one transaction; publication idempotent by the run-derived invocation id",
                &[
                    "crates/rustvello/tests/trigger_crash_acceptance.rs::sqlite_trigger_firing_survives_kill_at_every_boundary",
                    "crates/rustvello/tests/trigger_crash_acceptance.rs::sqlite_concurrent_trigger_recoverers_publish_once",
                ],
            ),
            stale_owner_recovery: g(
                Guaranteed,
                "ownership-fenced recovery; a resumed stale worker cannot publish",
                &[
                    "crates/rustvello/tests/publication_crash_acceptance.rs::recovery_of_crashed_recovery_and_competing_recoverers_preserves_lineage",
                    "crates/rustvello/tests/publication_crash_acceptance.rs::resumed_stale_worker_cannot_publish_after_replacement",
                    "crates/rustvello/tests/stale_owner_concurrency.rs::duplicate_pending_claim_preserves_winner_slot",
                ],
            ),
            ordering: g(Guaranteed, "priority, then FIFO, per queue", ORDERING_SUITE),
            durability: g(
                Guaranteed,
                "file databases only (WAL); an in-memory database is not durable",
                &["crates/rustvello/tests/publication_crash_acceptance.rs::terminal_payload_and_cleanup_survive_every_kill_boundary"],
            ),
            delayed_retry: g(
                Guaranteed,
                "queue row with its not-before time committed with RETRY in one transaction (local clock); kill-tested during the backoff",
                &[
                    "crates/rustvello/tests/durable_retry_kill.rs::sqlite_retry_survives_worker_kill_during_backoff_and_fires_once",
                    "crates/rustvello-test-suite/src/broker.rs::suite_broker_delayed_delivery_capability",
                ],
            ),
            saved_steps: g(
                Guaranteed,
                "written in one statement, only while the attempt is the current one; kill-tested at every boundary",
                &["crates/rustvello/tests/step_kill.rs::sqlite_saved_steps_survive_kill_at_every_boundary",
                  "crates/rustvello/tests/saved_steps.rs::sqlite_replaced_attempt_cannot_save"],
            ),
            sleeps_and_signals: g(
                Guaranteed,
                "a wait commits its status and its wake-up in one transaction, a signal its value and the wake-up; kill-tested at every boundary",
                &["crates/rustvello/tests/wait_kill.rs::sqlite_waits_survive_kill_at_every_boundary"],
            ),
            rate_limits: g(
                Guaranteed,
                "the start is spent and the run taken in one transaction, on the clock of the machine; a crash wastes no start and never adds one; a run whose worker died starts again, and that start counts; kill-tested at every step and at random",
                &[
                    "crates/rustvello/tests/rate_limit_kill.rs::sqlite_rate_limit_holds_while_workers_are_killed_at_random",
                    "crates/rustvello/tests/rate_limit_kill.rs::sqlite_rate_limit_holds_and_no_run_is_lost_at_every_step",
                ],
            ),
        },
        BackendGuarantees {
            backend: "postgres",
            no_lost_run: g(
                Guaranteed,
                "the status and the queue change in one transaction; kill-tested at every boundary",
                &[
                    "crates/rustvello-postgres/src/acceptance.rs::process_kills_at_every_publication_boundary",
                    "crates/rustvello/tests/wait_kill.rs::postgres_waits_survive_kill_at_every_boundary",
                ],
            ),
            atomic_publication: g(
                Guaranteed,
                "one PostgreSQL transaction per publication; kill-tested at every boundary",
                &["crates/rustvello-postgres/src/acceptance.rs::process_kills_at_every_publication_boundary"],
            ),
            trigger_atomicity: g(
                Guaranteed,
                "claim, run record and condition clear in one transaction; publication idempotent by the run-derived invocation id",
                &[
                    "crates/rustvello/tests/trigger_crash_acceptance.rs::postgres_trigger_firing_survives_kill_at_every_boundary",
                    "crates/rustvello/tests/trigger_crash_acceptance.rs::postgres_concurrent_trigger_recoverers_publish_once",
                ],
            ),
            stale_owner_recovery: g(
                Guaranteed,
                "delivery leases and ownership-fenced completion",
                &["crates/rustvello-postgres/src/acceptance.rs::leases_competing_recovery_completion_fencing_and_identity"],
            ),
            ordering: g(Guaranteed, "priority, then FIFO, per queue", ORDERING_SUITE),
            durability: g(
                Guaranteed,
                "committed transactions; relies on the server's fsync settings",
                &["crates/rustvello-postgres/src/acceptance.rs::process_kills_at_every_publication_boundary"],
            ),
            delayed_retry: g(
                Guaranteed,
                "queue row reserved until the not-before time on the database clock, committed with RETRY; kill-tested during the backoff",
                &[
                    "crates/rustvello/tests/durable_retry_kill.rs::postgres_retry_survives_worker_kill_during_backoff_and_fires_once",
                    "crates/rustvello-test-suite/src/broker.rs::suite_broker_delayed_delivery_capability",
                ],
            ),
            saved_steps: g(
                Guaranteed,
                "written in one statement, only while the attempt is the current one; kill-tested at every boundary",
                &["crates/rustvello/tests/step_kill.rs::postgres_saved_steps_survive_kill_at_every_boundary"],
            ),
            sleeps_and_signals: g(
                Guaranteed,
                "a wait commits its status and its wake-up in one transaction, a signal its value and the wake-up; kill-tested at every boundary",
                &["crates/rustvello/tests/wait_kill.rs::postgres_waits_survive_kill_at_every_boundary"],
            ),
            rate_limits: g(
                Guaranteed,
                "the start is spent and the run taken in one transaction, on the database clock; a crash wastes no start and never adds one; a run whose worker died starts again, and that start counts; kill-tested at every step and at random",
                &[
                    "crates/rustvello/tests/rate_limit_kill.rs::postgres_rate_limit_holds_while_workers_are_killed_at_random",
                    "crates/rustvello/tests/rate_limit_kill.rs::postgres_rate_limit_holds_and_no_run_is_lost_at_every_step",
                ],
            ),
        },
        BackendGuarantees {
            backend: "redis",
            no_lost_run: g(
                Guaranteed,
                "the status and the queue change in one script, and a run stays queued until a worker has it; kill-tested. What a crash of Redis itself forgets depends on its persistence",
                &[
                    "crates/rustvello/tests/lost_run_kill.rs::redis_loses_no_run_that_a_worker_got",
                    "crates/rustvello/tests/wait_kill.rs::redis_waits_survive_kill_at_every_boundary",
                    "crates/rustvello/tests/durable_retry_kill.rs::redis_retry_survives_worker_kill_during_backoff_and_fires_once",
                ],
            ),
            atomic_publication: g(
                BestEffort,
                "co-located publication is implemented; no process-kill suite yet",
                &[],
            ),
            trigger_atomicity: g(BestEffort, OUTBOX_NOTE, &[]),
            stale_owner_recovery: g(BestEffort, "heartbeat-based recovery; not kill-tested", &[]),
            ordering: g(Guaranteed, "priority, then FIFO, per queue", ORDERING_SUITE),
            durability: g(
                BestEffort,
                "depends on Redis persistence (AOF with appendfsync)",
                &[],
            ),
            delayed_retry: g(
                Guaranteed,
                "one script writes the status and the queue entry with its not-before time, on the clock of the worker; kill-tested; what a crash of Redis itself forgets depends on its persistence",
                &["crates/rustvello/tests/durable_retry_kill.rs::redis_retry_survives_worker_kill_during_backoff_and_fires_once"],
            ),
            saved_steps: g(
                Guaranteed,
                "one script checks that the attempt is still the current one and saves the step; kill-tested; what a crash of Redis itself forgets depends on its persistence",
                &["crates/rustvello/tests/step_kill.rs::redis_saved_steps_survive_kill_at_every_boundary"],
            ),
            sleeps_and_signals: g(
                Guaranteed,
                "one script writes the wait or the signal, the status and the queue; kill-tested; what a crash of Redis itself forgets depends on its persistence",
                &["crates/rustvello/tests/wait_kill.rs::redis_waits_survive_kill_at_every_boundary"],
            ),
            rate_limits: g(
                BestEffort,
                "one script checks and spends the start, on the Redis clock; what a crash of Redis forgets depends on its persistence, and can allow starts again; no kill test yet",
                RATE_LIMIT_SUITE,
            ),
        },
        BackendGuarantees {
            backend: MONGODB,
            no_lost_run: g(
                Guaranteed,
                "the status and the queue change in one transaction; kill-tested at every boundary",
                &[
                    "crates/rustvello-mongo/src/acceptance/kills.rs::a_change_is_all_or_nothing_at_every_step",
                    "crates/rustvello-mongo/src/acceptance/kills.rs::a_kill_between_two_steps_of_a_claim_loses_nothing",
                    "crates/rustvello/tests/wait_kill.rs::mongodb_waits_survive_kill_at_every_boundary",
                ],
            ),
            atomic_publication: g(
                Guaranteed,
                "submission, retry, recovery and completion are one transaction each; taking a run is one atomic update, and recovery makes up for a kill after it; kill-tested at every boundary",
                &[
                    "crates/rustvello-mongo/src/acceptance/kills.rs::a_change_is_all_or_nothing_at_every_step",
                    "crates/rustvello-mongo/src/acceptance/kills.rs::a_kill_between_two_steps_of_a_claim_loses_nothing",
                ],
            ),
            trigger_atomicity: g(
                Guaranteed,
                "claim, run record and condition clear in one transaction; publication idempotent by the run-derived invocation id; kill-tested at every boundary",
                &[
                    "crates/rustvello/tests/trigger_crash_acceptance.rs::mongodb_trigger_firing_survives_kill_at_every_boundary",
                    "crates/rustvello/tests/trigger_crash_acceptance.rs::mongodb_concurrent_trigger_recoverers_publish_once",
                ],
            ),
            stale_owner_recovery: g(
                Guaranteed,
                "delivery leases and ownership-fenced completion; a dead worker's open transaction is ended after a few seconds",
                &[
                    "crates/rustvello-mongo/src/acceptance.rs::a_replaced_worker_can_change_nothing",
                    "crates/rustvello-mongo/src/acceptance/abandoned.rs::a_dead_workers_transaction_stops_no_other_run_and_ends_within_ten_seconds",
                ],
            ),
            ordering: g(Guaranteed, "priority, then FIFO, per queue", ORDERING_SUITE),
            durability: g(
                Guaranteed,
                "transactions and payloads are written to the journal of a majority of the replica set; with one node, as durable as its disk",
                &[
                    "crates/rustvello-mongo/src/acceptance/kills.rs::a_change_is_all_or_nothing_at_every_step",
                ],
            ),
            delayed_retry: g(
                Guaranteed,
                "queue document with its not-before time committed with RETRY in one transaction; kill-tested during the backoff",
                &[
                    "crates/rustvello/tests/durable_retry_kill.rs::mongodb_retry_survives_worker_kill_during_backoff_and_fires_once",
                    "crates/rustvello-test-suite/src/broker.rs::suite_broker_delayed_delivery_capability",
                ],
            ),
            saved_steps: g(
                Guaranteed,
                "written in one transaction, only while the attempt is the current one; kill-tested at every boundary",
                &[
                    "crates/rustvello/tests/step_kill.rs::mongodb_saved_steps_survive_kill_at_every_boundary",
                    "crates/rustvello/tests/saved_steps.rs::mongodb_replaced_attempt_cannot_save",
                ],
            ),
            sleeps_and_signals: g(
                Guaranteed,
                "a wait commits its status and its wake-up in one transaction, a signal its value and the wake-up; kill-tested at every boundary",
                &[
                    "crates/rustvello/tests/wait_kill.rs::mongodb_waits_survive_kill_at_every_boundary",
                ],
            ),
            rate_limits: g(
                Guaranteed,
                "the start is spent in one atomic update on the server clock, before the run is taken; a crash in between wastes that start and never adds one, and the next maintenance pass moves the line on; kill-tested at every step and at random",
                &[
                    "crates/rustvello/tests/rate_limit_kill.rs::mongodb_rate_limit_holds_while_workers_are_killed_at_random",
                    "crates/rustvello/tests/rate_limit_kill.rs::mongodb_rate_limit_holds_and_no_run_is_lost_at_every_step",
                ],
            ),
        },
        mongo_without_transactions(
            MONGODB_STANDALONE,
            &["crates/rustvello/tests/lost_run_kill.rs::mongodb_standalone_loses_no_run_at_any_point"],
            "the start is spent in one atomic update on the server clock, before the run is taken; a crash in between wastes that start; no kill test yet",
        ),
        mongo_without_transactions(
            "mongodb3",
            &["crates/rustvello/tests/lost_run_kill.rs::mongodb_36_loses_no_run_at_any_point"],
            "as on a standalone server, but on the clock of the worker: clock differences between workers shift the limit; no kill test yet",
        ),
        BackendGuarantees {
            backend: "rabbitmq",
            no_lost_run: g(
                Guaranteed,
                "with MongoDB for the statuses: a message is confirmed only when a worker has the run, a refused message is an error, and a run that did not reach its queue is queued by maintenance after a minute; kill-tested at every point",
                &[
                    "crates/rustvello/tests/lost_run_kill.rs::mongodb_with_rabbitmq_loses_no_run_at_any_point",
                    "crates/rustvello/tests/lost_run_kill.rs::mongodb_36_with_rabbitmq_loses_no_run_at_any_point",
                    "crates/rustvello-rabbitmq/tests/suite.rs::a_delivery_that_is_not_settled_comes_back",
                ],
            ),
            atomic_publication: g(
                NotSupported,
                "broker only; a mixed deployment is not qualified for atomic publication",
                &[],
            ),
            trigger_atomicity: g(NotApplicable, "broker only; triggers live in the paired store", &[]),
            stale_owner_recovery: g(NotApplicable, "broker only; recovery lives in the paired control backend", &[]),
            ordering: g(Guaranteed, "priority, then FIFO, per queue", ORDERING_SUITE),
            durability: g(BestEffort, "durable queues; depends on the broker configuration", &[]),
            delayed_retry: g(
                BestEffort,
                "durable wait queue per delay bucket whose message TTL dead-letters into the target queue; delays are rounded up to the next bucket (at most about 41 % late); no kill test yet",
                DELAYED_DELIVERY_SUITE,
            ),
            saved_steps: g(NotApplicable, "broker only; steps are kept by the state backend", &[]),
            sleeps_and_signals: g(
                BestEffort,
                "uses the wait queues of delayed retry; a wait longer than 8 days is delivered in several hops",
                &[],
            ),
            rate_limits: g(NotApplicable, "broker only; the paired control backend counts the starts and keeps the line", &[]),
        },
        BackendGuarantees {
            backend: "memory",
            no_lost_run: g(
                NotApplicable,
                "single process; nothing outlives it",
                &[],
            ),
            atomic_publication: g(NotSupported, "in-process only; uses the ordered fallback path", &[]),
            trigger_atomicity: g(
                Guaranteed,
                "within one process: claim, record and clear under one lock; fallback publication is exactly-once across failures at every boundary",
                FALLBACK_TRIGGER_FAULTS,
            ),
            stale_owner_recovery: g(NotApplicable, "single process; nothing outlives the runner", &[]),
            ordering: g(Guaranteed, "priority, then FIFO, per queue", ORDERING_SUITE),
            durability: g(NotSupported, "all state is lost when the process exits", &[]),
            delayed_retry: g(
                BestEffort,
                "process-local: the delay is honoured and survives a runner restart in the same process, not a process exit",
                &[
                    "crates/rustvello-mem/src/broker.rs::delayed_delivery_is_invisible_until_due_and_delivered_once",
                    "crates/rustvello-test-suite/src/broker.rs::suite_broker_delayed_delivery_capability",
                ],
            ),
            saved_steps: g(
                BestEffort,
                "process-local: steps survive a retry, not a process exit",
                &["crates/rustvello/tests/saved_steps.rs::a_saved_step_is_not_run_again"],
            ),
            sleeps_and_signals: g(
                BestEffort,
                "process-local: a wait survives a runner restart in the same process, not a process exit",
                WAIT_SUITE,
            ),
            rate_limits: g(
                BestEffort,
                "process-local: the limit holds within one process and is forgotten when it exits",
                RATE_LIMIT_SUITE,
            ),
        },
    ]
}

/// Declared guarantees for one backend profile.
pub fn backend_guarantees(profile: &str) -> Option<BackendGuarantees> {
    guarantee_matrix()
        .into_iter()
        .find(|row| row.backend == profile)
}

/// Render the matrix as the `docs/guarantees.md` page.
pub fn render_markdown() -> String {
    let matrix = guarantee_matrix();
    let mut out = String::new();
    out.push_str("# Guarantee matrix\n\n");
    out.push_str(
        "<!-- Generated from rustvello_core::guarantees; do not edit. Regenerate with\n     \
         RUSTVELLO_WRITE_GUARANTEES=1 cargo test -p rustvello-core --lib guarantees -->\n\n",
    );
    out.push_str(
        "What each backend promises when a process dies. The same data is served by\n\
         the monitoring API at `/api/capabilities` (`guarantees`). A backend may only\n\
         claim *guaranteed* when the listed tests prove it; those tests run in the\n\
         release gate (`make test-fault`, `make test-fault-postgres`,\n\
         `make test-fault-mongo`, `make test-fault-redis` and the backend suites in `release-gate.yml`), which\n\
         also runs on pull requests that touch a backend, so a failing one blocks the\n\
         release.\n\n",
    );
    out.push_str("| Backend | No lost run | Atomic publication | Trigger atomicity | Stale-owner recovery | Ordering | Durability | Delayed retry | Saved steps | Sleeps and signals | Rate limits | Largest payload |\n");
    out.push_str("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n");
    for row in &matrix {
        out.push_str(&format!("| {} ", row.backend));
        for (_, guarantee) in row.properties() {
            out.push_str(&format!("| {} ", guarantee.level.label()));
        }
        // A broker stores no payloads; every other backend keeps them in
        // chunks, so the default `max_payload_size` holds everywhere.
        let largest = if row.backend == "rabbitmq" {
            "n/a"
        } else {
            "1 GiB"
        };
        out.push_str(&format!("| {largest} |\n"));
    }
    out.push_str(
        "\n*No lost run*: once a submission has returned, its run is started and finished,\n\
         whichever worker or client dies and at whatever moment. It can start more than\n\
         once. This holds as long as the database keeps what it stored (*Durability*).\n",
    );
    out.push_str(
        "\n*Mixed backends* (for example a RabbitMQ broker with another control\n\
         backend) never qualify for atomic publication: every port must share one\n\
         database transaction domain. *MongoDB* has transactions only as a replica set\n\
         (one node is enough), where the row `mongodb` applies. A standalone server, and\n\
         a replica set with another broker, have the row `mongodb-standalone`; the\n\
         server decides, there is no setting. *Delayed retry* follows the component that\n\
         queues the retry: the transactional publication when the backend has one,\n\
         otherwise the broker; see\n\
         [Retries, timeouts and cancellation](retries-timeouts-cancellation.md).\n",
    );
    out.push_str(
        "\n*Saved steps*: a workflow step that was saved never runs again. A step\n\
         killed after its effect and before its save does, on every backend; see\n\
         [Saved steps](workflows.md#saved-steps).\n",
    );
    out.push_str(
        "\n*Sleeps and signals*: a workflow that sleeps or waits is not lost, its sleep\n\
         never ends early, and a signal is kept and counts once; see\n\
         [Sleeps and signals](workflows.md#sleep-without-a-worker).\n",
    );
    out.push_str(
        "\n*Rate limits*: a period of a limit `N` with a burst `B` never has more than\n\
         `N + B - 1` starts, and no run in the line is lost. A crash costs at most a start\n\
         that nobody used, never one too many; see [Rate limits](rate-limits.md).\n",
    );
    out.push_str(
        "\n*Largest payload* is the default `max_payload_size` (`PayloadConfig`): a\n\
         larger value is refused before anything is written. Every backend keeps\n\
         large values in 1 MiB chunks, so the limit is the same everywhere and can be\n\
         raised; see [Large arguments and results](payloads.md).\n",
    );
    for row in &matrix {
        out.push_str(&format!("\n## {}\n\n", row.backend));
        for (name, guarantee) in row.properties() {
            out.push_str(&format!(
                "- **{}**: {}. {}.\n",
                name.replace('_', " "),
                guarantee.level.label(),
                guarantee.note
            ));
            for evidence in guarantee.evidence {
                out.push_str(&format!("  - `{evidence}`\n"));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn repository_root() -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
    }

    #[test]
    fn every_guaranteed_claim_names_existing_tests() {
        let root = repository_root();
        for row in guarantee_matrix() {
            for (name, guarantee) in row.properties() {
                if guarantee.level == GuaranteeLevel::Guaranteed {
                    assert!(
                        !guarantee.evidence.is_empty(),
                        "{} claims {name} without a proving test",
                        row.backend
                    );
                }
                for evidence in guarantee.evidence {
                    let (file, test) = evidence.split_once("::").expect("file::test");
                    let source = std::fs::read_to_string(root.join(file)).unwrap_or_else(|_| {
                        panic!("{}: missing evidence file {file}", row.backend)
                    });
                    assert!(
                        source.contains(&format!("fn {test}(")),
                        "{}: {name} evidence {evidence} does not exist",
                        row.backend
                    );
                }
            }
        }
    }

    #[test]
    fn backend_profiles_are_unique() {
        let matrix = guarantee_matrix();
        for row in &matrix {
            assert_eq!(
                matrix
                    .iter()
                    .filter(|other| other.backend == row.backend)
                    .count(),
                1
            );
            assert!(backend_guarantees(row.backend).is_some());
        }
    }

    #[test]
    fn docs_page_matches_declarations() {
        let path = repository_root().join("docs/guarantees.md");
        let rendered = render_markdown();
        if std::env::var_os("RUSTVELLO_WRITE_GUARANTEES").is_some() {
            std::fs::write(&path, &rendered).unwrap();
        }
        let current = std::fs::read_to_string(&path).unwrap_or_default();
        assert!(
            current == rendered,
            "docs/guarantees.md is stale; regenerate with \
             RUSTVELLO_WRITE_GUARANTEES=1 cargo test -p rustvello-core --lib guarantees"
        );
    }
}
