use std::sync::Arc;

use rustvello_core::orchestrator::{OrchestratorRecovery, OrchestratorStatus};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{RunnerId, TaskId};
use rustvello_proto::status::InvocationStatus;
use rustvello_test_suite::whole::WholeControl;

use crate::db::Database;

use super::SqliteOrchestrator;

fn make_orchestrator() -> SqliteOrchestrator {
    let db = Arc::new(Database::in_memory().unwrap());
    SqliteOrchestrator::new(db)
}

fn make_call() -> CallDTO {
    let task_id = TaskId::new("test", "my_task");
    let mut args = SerializedArguments::new();
    args.insert("x", "42");
    CallDTO::new(task_id, args)
}

#[tokio::test]
async fn test_register_heartbeat() {
    let orch = make_orchestrator();
    let runner_id = RunnerId::from_string("runner-1");

    orch.register_heartbeat(&runner_id, false).await.unwrap();

    // Verify heartbeat was stored
    let conn = orch.db.conn.lock().unwrap();
    let ts: String = conn
        .query_row(
            "SELECT last_heartbeat FROM runner_heartbeats WHERE runner_id = ?1",
            [runner_id.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!ts.is_empty());
}

#[tokio::test]
async fn test_stale_pending_invocations() {
    let orch = make_orchestrator();
    let call = make_call();
    let runner_id = RunnerId::from_string("stale-runner");

    let inv_id = orch.register_invocation(&call).await.unwrap();
    orch.set_invocation_status(&inv_id, InvocationStatus::Pending, Some(&runner_id))
        .await
        .unwrap();

    // With a large threshold, nothing is stale
    let stale = orch.get_stale_pending_invocations(3600).await.unwrap();
    assert!(stale.is_empty());

    // Backdate the status record timestamp
    {
        let old_time = (chrono::Utc::now() - chrono::Duration::seconds(120)).to_rfc3339();
        let conn = orch.db.conn.lock().unwrap();
        conn.execute(
            "UPDATE status_records SET timestamp = ?1 WHERE invocation_id = ?2",
            rusqlite::params![&old_time, inv_id.as_str()],
        )
        .unwrap();
    }

    // With 60s threshold, the invocation is stale
    let stale = orch.get_stale_pending_invocations(60).await.unwrap();
    assert_eq!(stale.len(), 1);
    assert_eq!(stale[0], inv_id);
}

#[tokio::test]
async fn test_stale_running_with_recent_heartbeat() {
    let orch = make_orchestrator();
    let call = make_call();
    let runner_id = RunnerId::from_string("alive-runner");

    let inv_id = orch.register_invocation(&call).await.unwrap();
    orch.set_invocation_status(&inv_id, InvocationStatus::Pending, Some(&runner_id))
        .await
        .unwrap();
    orch.set_invocation_status(&inv_id, InvocationStatus::Running, Some(&runner_id))
        .await
        .unwrap();

    // Runner sends heartbeat
    orch.register_heartbeat(&runner_id, false).await.unwrap();

    // Should NOT be stale (heartbeat is recent)
    let stale = orch.get_stale_running_invocations(60).await.unwrap();
    assert!(stale.is_empty());
}

#[tokio::test]
async fn test_stale_running_with_old_heartbeat() {
    let orch = make_orchestrator();
    let call = make_call();
    let runner_id = RunnerId::from_string("dying-runner");

    let inv_id = orch.register_invocation(&call).await.unwrap();
    orch.set_invocation_status(&inv_id, InvocationStatus::Pending, Some(&runner_id))
        .await
        .unwrap();
    orch.set_invocation_status(&inv_id, InvocationStatus::Running, Some(&runner_id))
        .await
        .unwrap();

    // Backdate the heartbeat to simulate a dead runner
    {
        let old_time = (chrono::Utc::now() - chrono::Duration::seconds(600)).to_rfc3339();
        let creation_time = (chrono::Utc::now() - chrono::Duration::seconds(700)).to_rfc3339();
        let conn = orch.db.conn.lock().unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO runner_heartbeats (runner_id, creation_time, last_heartbeat) VALUES (?1, ?2, ?3)",
            rusqlite::params![runner_id.as_str(), &creation_time, &old_time],
        )
        .unwrap();
    }

    // With 300s threshold, the runner is dead
    let stale = orch.get_stale_running_invocations(300).await.unwrap();
    assert_eq!(stale.len(), 1);
    assert_eq!(stale[0], inv_id);
}

/// The one statement that checks and spends a start does what
/// [`RateState::decide`](rustvello_core::rate::RateState::decide) says.
#[test]
fn a_start_is_decided_as_by_the_contract() {
    use rustvello_core::publication::PublicationRoute;
    use rustvello_core::rate::{RateDecision, RateKey, RateRequest, RateState};
    use rustvello_proto::rate::RatePolicy;

    let db = Database::in_memory().unwrap();
    let conn = db.conn.lock().unwrap();
    let now = 1_800_000_000_000_000_i64;
    for (limit, burst) in [("10/m", 1), ("7/s", 3), ("1/d", 5)] {
        let policy = RatePolicy::new(limit.parse().unwrap(), Some(burst)).unwrap();
        let route = PublicationRoute {
            queue: "default".into(),
            priority: 0.0,
        };
        let key = RateKey::new(TaskId::new("test", "rate"), "k");
        let task = key.task_id.to_string();
        let request = RateRequest::new(key, "", policy, route);
        let mut offsets = vec![-now, i64::MAX - now];
        for gaps in -1..=i64::from(burst) + 2 {
            offsets.extend([-1, 0, 1].map(|us| gaps * policy.gap_us() + us));
        }
        for offset in offsets {
            for (called, waiting) in [(0, 0), (1, 0), (0, 2), (3, 7)] {
                let state = RateState {
                    next_at: now + offset,
                    called,
                    waiting,
                };
                for was_called in [false, true] {
                    conn.execute(
                        "INSERT OR REPLACE INTO rate_limits VALUES (?1, 'k', '', '1/s', 1, ?2, ?3, ?4)",
                        rusqlite::params![task, state.next_at, called, waiting],
                    )
                    .unwrap();
                    let spent =
                        super::rate::spend(&conn, &task, &request, was_called, now).unwrap();
                    let expected = match state.decide(policy, now, was_called) {
                        RateDecision::Start { next_at } => Some(RateState {
                            next_at,
                            called: called.saturating_sub(u32::from(was_called)),
                            waiting,
                        }),
                        RateDecision::Wait { .. } => None,
                    };
                    assert_eq!(spent, expected, "{limit} {burst} {state:?} {was_called}");
                }
            }
        }
    }
}
