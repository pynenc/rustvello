//! Rate limits: plans, dues, faults and concurrent changes of one line.
use super::{connect, dsn, options, runner, submission, Fixture};
use crate::{
    broker::DELIVER_WAITED,
    db::PostgresOptions,
    orchestrator::{
        query::WAITED_FOR,
        rate::{
            BRING_FORWARD, CALL_NEXT, CLAIM, DROP_ENDED, FORGET_IDLE, LINES, LIST, OWN_ENTRY,
            RELEASE, WAITS,
        },
    },
};
use rustvello_core::{
    broker::Broker,
    error::{RustvelloError, RustvelloResult},
    orchestrator::OrchestratorStatus,
    publication::{PublicationChange, SubmissionPublication},
    rate::{RateKey, RateLimitStore, RateRequest, RateState, RatedClaim},
};
use rustvello_proto::{
    identifiers::{InvocationId, RunnerId, TaskLanguage},
    rate::RatePolicy,
    status::InvocationStatus as Status,
};
use std::sync::Arc;
use tokio_postgres::types::ToSql;

pub(super) const KEY: &str = "customer-1";
const CANCEL: PublicationChange = PublicationChange::Status(Status::Cancelled);

fn policy(limit: &str, burst: u32) -> RatePolicy {
    RatePolicy::new(limit.parse().unwrap(), Some(burst)).unwrap()
}

fn with_policy(id: &InvocationId, key: &str, policy: RatePolicy) -> SubmissionPublication {
    let mut submission = submission(id);
    submission.rate = Some(RateRequest::new(
        RateKey::new(submission.call.task_id.clone(), key),
        key,
        policy,
        submission.route.clone(),
    ));
    submission
}

/// One start an hour.
pub(super) fn limited(id: &InvocationId, key: &str) -> SubmissionPublication {
    with_policy(id, key, policy("1/h", 1))
}

impl Fixture {
    fn rates(&self) -> Arc<dyn RateLimitStore> {
        self.control().rate_limits().unwrap()
    }

    pub(super) async fn claim_rated(&self, id: &InvocationId) -> RustvelloResult<RatedClaim> {
        let rate = limited(id, KEY).rate.unwrap();
        let claim = self
            .publication()
            .claim_rated(id, &runner(), None, &rate)
            .await?;
        Ok(claim.unwrap())
    }

    /// Submit `count` more runs of one key, the fixture's own one first.
    async fn submit_line(&self, count: usize) -> Vec<InvocationId> {
        let mut ids = vec![self.id.clone()];
        ids.resize_with(count, InvocationId::new);
        let block = ids.iter().map(|id| limited(id, KEY)).collect();
        self.publication().submit_block(block).await.unwrap();
        ids
    }

    /// Every row a claim, a cancel or a submit of a limited run may write.
    #[cfg(feature = "fault-injection")]
    async fn rated_rows(&self) -> Vec<String> {
        let client = self.db.conn().await.unwrap();
        let mut found = Vec::new();
        for table in [
            "status_records",
            "invocations",
            "history",
            "broker_queue",
            "rate_limits",
            "rate_starts",
        ] {
            let sql = format!(
                "SELECT COALESCE(string_agg(t::text, ';' ORDER BY t::text), '') FROM {table} t"
            );
            let rows: String = client.query_one(&sql, &[]).await.unwrap().get(0);
            found.push(format!("{table}: {rows}"));
        }
        found
    }

    /// Of each key: called and waiting runs as counted, then as queued.
    async fn counters(&self) -> Vec<[i64; 4]> {
        let client = self.db.conn().await.unwrap();
        let rows = client
            .query(
                "SELECT r.called, r.waiting, count(*) FILTER (WHERE q.queue_name <> '~rate'), \
                   count(*) FILTER (WHERE q.queue_name = '~rate') \
                 FROM rate_limits r LEFT JOIN broker_queue q \
                   ON q.task_id = r.task_id AND q.rate_key = r.rate_key \
                 GROUP BY r.task_id, r.rate_key ORDER BY r.rate_key",
                &[],
            )
            .await
            .unwrap();
        rows.iter()
            .map(|row| [row.get(0), row.get(1), row.get(2), row.get(3)])
            .collect()
    }
}

async fn roomy(max_pool_size: usize) -> Fixture {
    let app = format!("rate_{}", RunnerId::new());
    let policy = PostgresOptions {
        max_pool_size,
        operation_timeout_ms: 30_000,
        ..options()
    };
    Fixture {
        db: connect(&dsn(), &app, policy).await,
        app,
        id: InvocationId::new(),
    }
}

/// The plan of `sql` for these parameters.
async fn plan(f: &Fixture, sql: &str, params: &[&(dyn ToSql + Sync)]) -> String {
    let client = f.db.conn().await.unwrap();
    let rows = client
        .query(&format!("EXPLAIN (COSTS OFF) {sql}"), params)
        .await
        .unwrap();
    let lines: Vec<&str> = rows.iter().map(|row| row.get(0)).collect();
    lines.join("\n")
}

/// With 100,000 waiting runs, in one line or in 1,000, no statement reads them
/// all, before and after the server has statistics of the tables.
#[tokio::test]
#[ignore = "isolated network gate"]
async fn no_statement_reads_the_whole_line() {
    for keys in [1_i64, 1_000] {
        let f = roomy(2).await;
        let client = f.db.conn().await.unwrap();
        client
            .execute(
                "INSERT INTO broker_queue \
                   (invocation_id,task_id,queue_name,priority,rate_key,rate_queue,rate_since) \
                 SELECT 'run-' || n, 'rust::shop.send', '~rate', 0, 'k' || n % $1::bigint, 'default', 0 \
                 FROM generate_series(1,100000) AS n",
                &[&keys],
            )
            .await
            .unwrap();
        client
            .execute(
                "INSERT INTO rate_limits \
                   (task_id,rate_key,label,rate_limit,burst,gap_us,window_us,next_at,called,waiting) \
                 SELECT 'rust::shop.send', 'k' || n, '', '1/h', 1, 3600000000, 3600000000, 0, 0, 100000/$1::bigint \
                 FROM generate_series(0,$1::bigint-1) AS n",
                &[&keys],
            )
            .await
            .unwrap();
        // One run that waits for all of them.
        client
            .batch_execute(
                "INSERT INTO status_records SELECT 'run-' || n, 'REGISTERED', NULL, now() \
                   FROM generate_series(1,100000) AS n; \
                 INSERT INTO waiting_for SELECT 'parent', 'run-' || n FROM generate_series(1,100000) AS n",
            )
            .await
            .unwrap();
        drop(client);

        let (task, key) = ("rust::shop.send", "k0");
        let (tasks, one_key) = (vec![task], vec![key]);
        let ids: Vec<String> = (1..=500).map(|n| format!("run-{n}")).collect();
        let queues = vec!["default"];
        let statuses = vec!["REGISTERED", "REROUTED", "RETRY"];
        let (label, limit, message) = ("", "1/h", None::<&str>);
        let (run, worker) = ("run-1", "worker");
        let (burst, hour, kept) = (1_i32, 3_600_000_000_i64, 61_i64);
        let (few, most, zero, lease) = (64_i64, 1_000_i64, 0_i64, 200_i64);
        let (yes, no, priority, lease_ms) = (true, false, 0.0_f64, 200.0_f64);
        let claim: [&(dyn ToSql + Sync); 15] = [
            &run, &task, &key, &label, &limit, &burst, &hour, &hour, &no, &yes, &worker, &message,
            &"default", &priority, &kept,
        ];
        let line_index = "idx_broker_queue_rate";
        let by_run = "idx_broker_queue_invocation";
        let statements: [(&str, &str, &[&(dyn ToSql + Sync)], &str); 12] = [
            ("call next", CALL_NEXT, &[&tasks, &one_key], line_index),
            ("claim", CLAIM, &claim, by_run),
            ("own entry", OWN_ENTRY, &[&run], by_run),
            ("drop ended", DROP_ENDED, &[&task, &key, &most], line_index),
            ("release", RELEASE, &[&task, &key, &most], line_index),
            (
                "waited for",
                WAITED_FOR,
                &[&statuses, &few],
                "idx_waiting_for_waiters",
            ),
            (
                "deliver waited",
                DELIVER_WAITED,
                &[&ids, &queues, &"rust", &"rust::%", &lease_ms],
                by_run,
            ),
            ("waits", WAITS, &[&ids], by_run),
            ("lines", LINES, &[&"", &"", &few], ""),
            ("list", LIST, &[&None::<&str>, &few, &zero], ""),
            ("forget idle", FORGET_IDLE, &[&hour, &most], ""),
            ("bring forward", BRING_FORWARD, &[&task, &key, &lease], ""),
        ];
        let mut wrong = Vec::new();
        for analyzed in [false, true] {
            if analyzed {
                // Its own tables only: other tests may use the same server.
                let client = f.db.conn().await.unwrap();
                let analyze: String = client
                    .query_one(
                        "SELECT string_agg('ANALYZE ' || quote_ident(tablename), '; ') \
                         FROM pg_tables WHERE schemaname = current_schema()",
                        &[],
                    )
                    .await
                    .unwrap()
                    .get(0);
                client.batch_execute(&analyze).await.unwrap();
            }
            for (name, sql, params, index) in &statements {
                let plan = plan(&f, sql, params).await;
                // Called runs are looked for among all runs of the key.
                let reads_a_table = *name != "bring forward"
                    && ["broker_queue", "status_records", "waiting_for"]
                        .iter()
                        .any(|table| plan.contains(&format!("Seq Scan on {table}")));
                if reads_a_table || !plan.contains(index) {
                    wrong.push(format!("{name}, {keys} keys, analyzed: {analyzed}\n{plan}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
    }
}

/// The SQL calls runs for the same times as the shared algorithm.
#[tokio::test]
#[ignore = "isolated network gate"]
async fn the_calls_are_those_of_the_algorithm() {
    let f = Fixture::new().await;
    let policy = policy("1/h", 3);
    let submit = |count: usize| {
        let block = (0..count)
            .map(|_| with_policy(&InvocationId::new(), KEY, policy))
            .collect();
        let publication = f.publication();
        async move { publication.submit_block(block).await.unwrap() }
    };
    submit(1).await;
    let now = chrono::Utc::now().timestamp_micros();
    let next_at = now + 5 * policy.gap_us() / 2;
    let client = f.db.conn().await.unwrap();
    client
        .execute("UPDATE rate_limits SET next_at=$1", &[&next_at])
        .await
        .unwrap();
    submit(4).await;
    let state = RateState {
        next_at,
        called: 1,
        waiting: 4,
    };
    let rows = client
        .query(
            "SELECT reserved_until FROM broker_queue WHERE queue_name <> '~rate' ORDER BY id OFFSET 1",
            &[],
        )
        .await
        .unwrap();
    let due: Vec<i64> = rows
        .iter()
        .map(|row| row.get::<_, chrono::DateTime<chrono::Utc>>(0))
        .map(|due| due.timestamp_micros())
        .collect();
    assert_eq!(due, state.next_calls(policy, now));
    assert_eq!(due.len(), 2);
    drop(client);
    assert_eq!(f.counters().await, [[3, 2, 3, 2]]);
}

/// A claim for another language shows a run that is due, and leaves it. The run keeps its
/// turn: the one behind it does not move up.
#[tokio::test]
#[ignore = "isolated network gate"]
async fn a_shown_run_keeps_its_turn() {
    let f = Fixture::new().await;
    let policy = policy("1/h", 2);
    let key = limited(&f.id, KEY).rate.unwrap().key;
    let submit = |id: InvocationId| {
        let publication = f.publication();
        async move { publication.submit(with_policy(&id, KEY, policy)).await }
    };
    submit(f.id.clone()).await.unwrap();
    // The next one is due in an hour.
    let next_at = chrono::Utc::now().timestamp_micros() + policy.gap_us();
    let client = f.db.conn().await.unwrap();
    client
        .execute("UPDATE rate_limits SET next_at=$1", &[&next_at])
        .await
        .unwrap();
    drop(client);
    submit(InvocationId::new()).await.unwrap();

    let queues = ["critical".to_owned()];
    let next = f
        .broker()
        .next_delivery(TaskLanguage::Python, &queues)
        .await;
    assert!(next.unwrap().is_none());
    let shown = "broker_queue WHERE reserved_until IS NULL";
    assert_eq!(f.count(shown).await, 1);
    f.rates().repair_line(&key, Some(policy)).await.unwrap();
    let asleep = "broker_queue WHERE reserved_until > clock_timestamp()";
    assert_eq!(f.count(asleep).await, 1);
}

/// A worker of an older version deletes the entry it was called for and nothing
/// else; the repair goes on with the line.
#[tokio::test]
#[ignore = "isolated network gate"]
async fn a_repair_goes_on_after_an_entry_was_only_deleted() {
    let f = Fixture::new().await;
    f.submit_line(3).await;
    let client = f.db.conn().await.unwrap();
    client
        .execute(
            "DELETE FROM broker_queue WHERE invocation_id=$1",
            &[&f.id.as_str()],
        )
        .await
        .unwrap();
    drop(client);
    assert_eq!(f.counters().await, [[1, 2, 0, 2]]);
    let rate = limited(&f.id, KEY).rate.unwrap();
    for _ in 0..2 {
        f.rates()
            .repair_line(&rate.key, Some(rate.policy))
            .await
            .unwrap();
        assert_eq!(f.counters().await, [[1, 1, 1, 1]]);
    }
}

/// The key of a run can change between its submit and its start: it leaves the
/// old line, and both lines go on.
#[tokio::test]
#[ignore = "isolated network gate"]
async fn a_run_called_in_another_line_changes_to_its_own() {
    for old in ["a-before", "z-after"] {
        let f = Fixture::new().await;
        let block = vec![
            limited(&f.id, old),
            limited(&InvocationId::new(), old),
            limited(&InvocationId::new(), KEY),
        ];
        f.publication().submit_block(block).await.unwrap();
        // The other line has a run: this one goes behind it.
        let claim = f.claim_rated(&f.id).await.unwrap();
        assert!(matches!(claim, RatedClaim::Waiting { due: None, .. }));
        let (old_line, own_line) = ([1, 0, 1, 0], [1, 1, 1, 1]);
        let expected = if old < KEY {
            [old_line, own_line]
        } else {
            [own_line, old_line]
        };
        assert_eq!(f.counters().await, expected, "{old}");
    }
}

/// Everything at once on two keys: nothing deadlocks, and afterwards the counters
/// are right and the first runs of each line are called.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "isolated network gate"]
async fn submits_claims_cancels_and_ends_of_one_key_do_not_deadlock() {
    const BURST: u32 = 3;
    let f = Arc::new(roomy(16).await);
    let policy = policy("200/s", BURST);
    let mut running = tokio::task::JoinSet::new();
    for worker in 0..4_usize {
        let f = Arc::clone(&f);
        running.spawn(async move {
            for round in 0..15 {
                // The keys in both orders, in one block.
                let ids: Vec<_> = (0..6).map(|_| InvocationId::new()).collect();
                let block = ids
                    .iter()
                    .enumerate()
                    .map(|(n, id)| {
                        let key = ["a", "b"][(worker + n) % 2];
                        with_policy(id, key, policy)
                    })
                    .collect();
                f.publication().submit_block(block).await.unwrap();
                let id = &ids[round % ids.len()];
                let cancelled = f.publication().change(id, &runner(), CANCEL, false).await;
                assert!(is_done_or_lost(&cancelled), "{cancelled:?}");
            }
        });
    }
    for _ in 0..6 {
        let f = Arc::clone(&f);
        running.spawn(async move {
            let (broker, publication) = (f.broker(), f.publication());
            for _ in 0..60 {
                let delivery = broker
                    .deliver_for_language_from_queue(TaskLanguage::Rust, "critical")
                    .await
                    .unwrap();
                let Some(delivery) = delivery else {
                    tokio::task::yield_now().await;
                    continue;
                };
                let id = &delivery.invocation_id;
                let waits = f
                    .rates()
                    .rate_waits(std::slice::from_ref(id))
                    .await
                    .unwrap();
                let Some(wait) = waits.first() else {
                    continue; // cancelled meanwhile
                };
                let rate = with_policy(id, &wait.key.key, policy).rate.unwrap();
                let claim = publication
                    .claim_rated(id, &runner(), delivery.entry, &rate)
                    .await;
                assert!(is_done_or_lost(&claim), "{claim:?}");
                if matches!(claim, Ok(Some(RatedClaim::Started { .. }))) {
                    for change in [
                        PublicationChange::Status(Status::Running),
                        PublicationChange::Success("1".into()),
                    ] {
                        let changed = publication.change(id, &runner(), change, false).await;
                        if !matches!(changed, Err(RustvelloError::OwnershipViolation { .. })) {
                            assert!(is_done_or_lost(&changed), "{changed:?}");
                        }
                    }
                }
            }
        });
    }
    while let Some(done) = running.join_next().await {
        done.unwrap();
    }
    for [called, waiting, queued_called, queued_waiting] in f.counters().await {
        assert_eq!((called, waiting), (queued_called, queued_waiting));
        assert_eq!(called, i64::from(BURST).min(called + waiting), "not called");
    }
}

/// Another task ended or took the run first: the only error allowed here.
fn is_done_or_lost<T>(result: &RustvelloResult<T>) -> bool {
    matches!(
        result,
        Ok(_) | Err(RustvelloError::InvalidStatusTransition { .. })
    )
}

/// A process killed anywhere in a claim, a cancel or a submit leaves all of it or
/// nothing, and the line goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "isolated process-kill gate"]
#[cfg(feature = "fault-injection")]
async fn a_kill_at_each_failpoint_leaves_a_line_that_goes_on() {
    use super::{DEADLINE, POLL};
    let points = [
        ("claim_rated", "claim_rated.before_begin"),
        ("claim_rated", "claim_rated.checked"),
        ("claim_rated", "claim_rated.decided"),
        ("claim_rated", "claim_rated.before_commit"),
        ("claim_rated", "claim_rated.after_commit"),
        ("cancel", "status.CANCELLED.status_history"),
        ("cancel", "rate.left"),
        ("cancel", "rate.called"),
        ("cancel", "status.CANCELLED.before_commit"),
        ("cancel", "status.CANCELLED.after_commit"),
        ("submit_rated", "submit.queue"),
        ("submit_rated", "submit.rate"),
        ("submit_rated", "submit.before_commit"),
        ("submit_rated", "submit.after_commit"),
    ];
    for (role, point) in points {
        let f = Fixture::new().await;
        if role != "submit_rated" {
            f.submit_line(3).await;
        }
        let before = f.rated_rows().await;
        let temp = tempfile::tempdir().unwrap();
        let marker = temp.path().join("barrier");
        let mut child = super::Process(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "acceptance::publication_child", "--nocapture"])
                .env("NETWORK_CHILD_ROLE", role)
                .env("NETWORK_CHILD_APP", &f.app)
                .env("NETWORK_CHILD_ID", f.id.as_str())
                .env("RUSTVELLO_POSTGRES_FAILPOINT", point)
                .env("RUSTVELLO_POSTGRES_BARRIER_FILE", &marker)
                .stdout(std::process::Stdio::null())
                .spawn()
                .unwrap(),
        );
        let started = std::time::Instant::now();
        while !marker.exists() {
            assert!(child.0.try_wait().unwrap().is_none(), "exited at {point}");
            assert!(started.elapsed() < DEADLINE, "{point}");
            tokio::time::sleep(POLL).await;
        }
        // Kills it at the barrier.
        drop(child);

        let committed = point.ends_with("after_commit");
        assert_eq!(f.rated_rows().await != before, committed, "{point}");
        // Whoever repeats it finds it done, or does it now.
        let expected = match role {
            "claim_rated" => {
                let again = f.claim_rated(&f.id).await;
                assert_eq!(again.is_err(), committed, "{point}");
                assert_eq!(f.count("rate_starts").await, 1, "{point}");
                [1, 1, 1, 1]
            }
            "cancel" => {
                if !committed {
                    f.change(CANCEL).await;
                }
                assert_eq!(f.count("rate_starts").await, 0, "{point}");
                [1, 1, 1, 1]
            }
            _ => {
                let new = limited(&f.id, KEY);
                let created = f.publication().submit(new).await.unwrap();
                assert_eq!(created, !committed, "{point}");
                [1, 0, 1, 0]
            }
        };
        assert_eq!(f.counters().await, [expected], "{point}");
    }
}
