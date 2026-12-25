//! Shared tests for stored joins ([`StateBackendJoin`]).

use std::collections::BTreeMap;

use rustvello_core::state_backend::StateBackend;
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::join::{JoinFailurePolicy, JoinId, JoinRecord, JoinState, JoinStep};

use crate::helpers::test_task_id;

fn step(name: &str) -> JoinStep {
    JoinStep {
        task_id: test_task_id(name),
        kwargs: BTreeMap::from([(
            "currency".to_owned(),
            rustvello_proto::payload::Payload::inline("\"EUR\""),
        )]),
        arg_name: "results".into(),
        queue: "default".into(),
        priority: 1.5,
        workflow_root: false,
        single_result: false,
    }
}

fn join(members: Vec<InvocationId>) -> JoinRecord {
    JoinRecord::new(
        JoinId::new(),
        members,
        step("total"),
        JoinFailurePolicy::Call,
        vec![step("send_receipt")],
    )
}

/// A join round-trips; creating the same id again changes nothing.
pub async fn test_create_and_get(sb: &dyn StateBackend) {
    let members = vec![InvocationId::new(), InvocationId::new()];
    let record = join(members.clone());
    assert!(sb.create_join(&record).await.unwrap());
    let mut other = record.clone();
    other.members = vec![InvocationId::new()];
    assert!(!sb.create_join(&other).await.unwrap(), "same id: no-op");

    let got = sb.get_join(&record.join_id).await.unwrap().unwrap();
    assert_eq!(got.members, members);
    assert_eq!(got.callback, record.callback);
    assert_eq!(got.remaining_steps, record.remaining_steps);
    assert_eq!(got.on_member_failure, JoinFailurePolicy::Call);
    assert_eq!(got.state, JoinState::Waiting);
    assert!(got.finished.is_empty());
    assert!(sb.get_join(&JoinId::new()).await.unwrap().is_none());
}

/// Members find their joins, oldest first.
pub async fn test_member_index(sb: &dyn StateBackend) {
    let shared = InvocationId::new();
    let first = join(vec![shared.clone(), InvocationId::new()]);
    sb.create_join(&first).await.unwrap();
    let mut second = join(vec![shared.clone()]);
    second.created_at = first.created_at + chrono::Duration::milliseconds(5);
    sb.create_join(&second).await.unwrap();

    assert_eq!(
        sb.get_member_joins(&shared).await.unwrap(),
        vec![first.join_id.clone(), second.join_id.clone()]
    );
    assert_eq!(
        sb.get_member_joins(&first.members[1]).await.unwrap(),
        vec![first.join_id]
    );
    assert!(sb
        .get_member_joins(&InvocationId::new())
        .await
        .unwrap()
        .is_empty());
}

/// The finished set is a set: repeated reports and non-members change nothing.
pub async fn test_record_member_final_is_a_set(sb: &dyn StateBackend) {
    let a = InvocationId::new();
    let b = InvocationId::new();
    let record = join(vec![a.clone(), b.clone()]);
    sb.create_join(&record).await.unwrap();

    let after_b = sb
        .record_join_member_final(&record.join_id, &b)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_b.finished, vec![b.clone()]);
    assert!(!after_b.all_finished());
    let again = sb
        .record_join_member_final(&record.join_id, &b)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(again.finished, vec![b.clone()]);
    let stranger = sb
        .record_join_member_final(&record.join_id, &InvocationId::new())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stranger.finished, vec![b.clone()]);
    let all = sb
        .record_join_member_final(&record.join_id, &a)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(all.finished, vec![a, b], "member order");
    assert!(all.all_finished());
    assert!(sb
        .record_join_member_final(&JoinId::new(), &InvocationId::new())
        .await
        .unwrap()
        .is_none());
}

/// One claim wins until it goes stale; a finished join cannot be claimed.
pub async fn test_claim_and_finish(sb: &dyn StateBackend) {
    let member = InvocationId::new();
    let record = join(vec![member.clone()]);
    sb.create_join(&record).await.unwrap();

    let claimed = sb.claim_join(&record.join_id, 3600).await.unwrap().unwrap();
    assert_eq!(claimed.state, JoinState::Claimed);
    assert!(claimed.claimed_at.is_some());
    assert!(
        sb.claim_join(&record.join_id, 3600)
            .await
            .unwrap()
            .is_none(),
        "a fresh claim holds"
    );
    assert!(
        sb.claim_join(&record.join_id, 0).await.unwrap().is_some(),
        "a stale claim is taken over"
    );
    assert_eq!(
        sb.get_open_joins(100).await.unwrap(),
        vec![record.join_id.clone()]
    );

    sb.finish_join(&record.join_id, JoinState::Failed, Some(&member))
        .await
        .unwrap();
    sb.finish_join(&record.join_id, JoinState::Completed, None)
        .await
        .unwrap();
    let got = sb.get_join(&record.join_id).await.unwrap().unwrap();
    assert_eq!(got.state, JoinState::Failed, "the first outcome stays");
    assert_eq!(got.failed_member, Some(member));
    assert!(sb.claim_join(&record.join_id, 0).await.unwrap().is_none());
    assert!(sb.get_open_joins(100).await.unwrap().is_empty());
    assert!(sb.claim_join(&JoinId::new(), 0).await.unwrap().is_none());
}

/// Open joins are listed (bounded) and purge removes every join.
pub async fn test_open_joins_and_purge(sb: &dyn StateBackend) {
    let first = join(vec![InvocationId::new()]);
    let mut second = join(vec![InvocationId::new()]);
    second.created_at = first.created_at + chrono::Duration::milliseconds(5);
    sb.create_join(&first).await.unwrap();
    sb.create_join(&second).await.unwrap();
    assert_eq!(
        sb.get_open_joins(100).await.unwrap(),
        vec![first.join_id.clone(), second.join_id.clone()]
    );
    assert_eq!(
        sb.get_open_joins(1).await.unwrap(),
        vec![first.join_id.clone()]
    );
    sb.finish_join(&first.join_id, JoinState::Completed, None)
        .await
        .unwrap();
    assert_eq!(
        sb.get_open_joins(100).await.unwrap(),
        vec![second.join_id.clone()]
    );

    sb.purge().await.unwrap();
    assert!(sb.get_join(&second.join_id).await.unwrap().is_none());
    assert!(sb.get_open_joins(100).await.unwrap().is_empty());
    assert!(sb
        .get_member_joins(&second.members[0])
        .await
        .unwrap()
        .is_empty());
}

/// Removing a member's finished joins takes their member rows too; open
/// joins and joins of other members stay.
pub async fn test_remove_finished_joins_of(sb: &dyn StateBackend) {
    let member = InvocationId::new();
    let partner = InvocationId::new();
    let waiting_partner = InvocationId::new();
    let other = InvocationId::new();
    let start = chrono::Utc::now();
    let mut created = Vec::new();
    for (i, members) in [
        vec![member.clone(), partner.clone()],         // completed
        vec![member.clone()],                          // failed
        vec![member.clone(), waiting_partner.clone()], // waiting
        vec![member.clone()],                          // claimed
        vec![other.clone()],                           // completed, other member
    ]
    .into_iter()
    .enumerate()
    {
        let mut record = join(members);
        record.created_at = start + chrono::Duration::milliseconds(5 * i64::try_from(i).unwrap());
        assert!(sb.create_join(&record).await.unwrap());
        created.push(record.join_id);
    }
    let [completed, failed, waiting, claimed, others] = <[JoinId; 5]>::try_from(created).unwrap();
    sb.finish_join(&completed, JoinState::Completed, None)
        .await
        .unwrap();
    sb.finish_join(&failed, JoinState::Failed, Some(&member))
        .await
        .unwrap();
    sb.claim_join(&claimed, 3600).await.unwrap().unwrap();
    sb.finish_join(&others, JoinState::Completed, None)
        .await
        .unwrap();

    assert_eq!(sb.remove_finished_joins_of(&member).await.unwrap(), 2);
    assert!(sb.get_join(&completed).await.unwrap().is_none());
    assert!(sb.get_join(&failed).await.unwrap().is_none());
    assert!(sb.get_member_joins(&partner).await.unwrap().is_empty());
    assert_eq!(
        sb.get_member_joins(&member).await.unwrap(),
        vec![waiting.clone(), claimed.clone()],
        "open joins keep their member rows"
    );
    assert_eq!(
        sb.get_member_joins(&waiting_partner).await.unwrap(),
        vec![waiting.clone()]
    );
    assert_eq!(
        sb.get_join(&waiting).await.unwrap().unwrap().state,
        JoinState::Waiting
    );
    assert_eq!(
        sb.get_join(&claimed).await.unwrap().unwrap().state,
        JoinState::Claimed
    );
    assert!(sb.get_join(&others).await.unwrap().is_some());
    assert_eq!(sb.get_member_joins(&other).await.unwrap(), vec![others]);
    assert_eq!(sb.remove_finished_joins_of(&member).await.unwrap(), 0);
    assert_eq!(
        sb.remove_finished_joins_of(&InvocationId::new())
            .await
            .unwrap(),
        0
    );
}

/// A join is found by the steps it will start, before any of them exists.
pub async fn test_steps_are_indexed(sb: &dyn StateBackend) {
    let member = InvocationId::new();
    let record = join(vec![member.clone()]);
    sb.create_join(&record).await.unwrap();
    let steps = record.steps();
    assert_eq!(steps.len(), 2);
    for (step, _) in &steps {
        assert_eq!(
            sb.get_member_joins(&JoinRecord::step_key(step))
                .await
                .unwrap(),
            vec![record.join_id.clone()]
        );
        assert!(
            sb.get_member_joins(step).await.unwrap().is_empty(),
            "a step is not a member"
        );
    }
    let got = sb.get_join(&record.join_id).await.unwrap().unwrap();
    assert_eq!(got.members, vec![member.clone()]);

    sb.finish_join(&record.join_id, JoinState::Completed, None)
        .await
        .unwrap();
    assert_eq!(sb.remove_finished_joins_of(&member).await.unwrap(), 1);
    for (step, _) in &steps {
        assert!(sb
            .get_member_joins(&JoinRecord::step_key(step))
            .await
            .unwrap()
            .is_empty());
    }
}

/// A step can be cancelled until somebody claims the join, and the claim sees it.
pub async fn test_cancel_step(sb: &dyn StateBackend) {
    let mut record = join(vec![InvocationId::new()]);
    let inherited = InvocationId::new();
    record.cancelled_steps = vec![inherited.clone()];
    sb.create_join(&record).await.unwrap();
    let last = record.steps()[1].0.clone();

    assert!(sb.cancel_join_step(&record.join_id, &last).await.unwrap());
    assert!(
        sb.cancel_join_step(&record.join_id, &last).await.unwrap(),
        "a repeat changes nothing"
    );
    let claimed = sb.claim_join(&record.join_id, 3600).await.unwrap().unwrap();
    assert_eq!(claimed.cancelled_steps, vec![inherited, last]);

    let first = record.steps()[0].0.clone();
    assert!(
        !sb.cancel_join_step(&record.join_id, &first).await.unwrap(),
        "claimed: its owner decides"
    );
    sb.finish_join(&record.join_id, JoinState::Completed, None)
        .await
        .unwrap();
    assert!(!sb.cancel_join_step(&record.join_id, &first).await.unwrap());
    let got = sb.get_join(&record.join_id).await.unwrap().unwrap();
    assert_eq!(got.cancelled_steps.len(), 2);
    assert!(!sb.cancel_join_step(&JoinId::new(), &first).await.unwrap());
}

/// Generate the join tests for a backend constructed synchronously.
#[macro_export]
macro_rules! join_suite {
    ($setup:expr) => {
        #[tokio::test]
        async fn suite_join_create_and_get() {
            let sb = $setup;
            $crate::join::test_create_and_get(&sb).await;
        }

        #[tokio::test]
        async fn suite_join_member_index() {
            let sb = $setup;
            $crate::join::test_member_index(&sb).await;
        }

        #[tokio::test]
        async fn suite_join_record_member_final_is_a_set() {
            let sb = $setup;
            $crate::join::test_record_member_final_is_a_set(&sb).await;
        }

        #[tokio::test]
        async fn suite_join_claim_and_finish() {
            let sb = $setup;
            $crate::join::test_claim_and_finish(&sb).await;
        }

        #[tokio::test]
        async fn suite_join_open_joins_and_purge() {
            let sb = $setup;
            $crate::join::test_open_joins_and_purge(&sb).await;
        }

        #[tokio::test]
        async fn suite_join_remove_finished_joins_of() {
            let sb = $setup;
            $crate::join::test_remove_finished_joins_of(&sb).await;
        }

        #[tokio::test]
        async fn suite_join_steps_are_indexed() {
            let sb = $setup;
            $crate::join::test_steps_are_indexed(&sb).await;
        }

        #[tokio::test]
        async fn suite_join_cancel_step() {
            let sb = $setup;
            $crate::join::test_cancel_step(&sb).await;
        }
    };
}

/// Async-setup variant of [`join_suite!`] for testcontainers backends.
///
/// `$setup` is an async expression returning `(_guard, state_backend)`.
#[macro_export]
macro_rules! async_join_suite {
    ($setup:expr) => {
        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_join_create_and_get() {
            let (_c, sb) = $setup.await;
            $crate::join::test_create_and_get(&sb).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_join_member_index() {
            let (_c, sb) = $setup.await;
            $crate::join::test_member_index(&sb).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_join_record_member_final_is_a_set() {
            let (_c, sb) = $setup.await;
            $crate::join::test_record_member_final_is_a_set(&sb).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_join_claim_and_finish() {
            let (_c, sb) = $setup.await;
            $crate::join::test_claim_and_finish(&sb).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_join_open_joins_and_purge() {
            let (_c, sb) = $setup.await;
            $crate::join::test_open_joins_and_purge(&sb).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_join_remove_finished_joins_of() {
            let (_c, sb) = $setup.await;
            $crate::join::test_remove_finished_joins_of(&sb).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_join_steps_are_indexed() {
            let (_c, sb) = $setup.await;
            $crate::join::test_steps_are_indexed(&sb).await;
        }

        #[tokio::test]
        #[ignore = "requires Docker"]
        async fn suite_join_cancel_step() {
            let (_c, sb) = $setup.await;
            $crate::join::test_cancel_step(&sb).await;
        }
    };
}
