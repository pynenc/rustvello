//! Claims beside runs that sleep: these cost nothing, fill no place of the queue, and are
//! shown in steps when they come due.
use super::{limited, pages::patient, submission, Fixture};
use rustvello_core::broker::Broker;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskLanguage};
use std::time::Duration;

/// 300 runs come due, the one with the largest number first. Workers of all kinds show
/// them, and each run goes to one worker.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "isolated network gate"]
async fn a_claim_shows_what_came_due_in_steps() {
    let f = patient().await;
    let client = f.db.conn().await.unwrap();
    let many = "
        INSERT INTO broker_queue (invocation_id, task_id, queue_name, priority, reserved_until)
          SELECT 'run-' || n, 'rust::shop.pay', 'default', 1, now() - n * interval '1 second'
          FROM generate_series(1, 300) AS n;
        INSERT INTO broker_queue (invocation_id, task_id, queue_name, priority, reserved_until)
          SELECT 'sleeper-' || n, 'rust::shop.pay', 'default', 9, now() + interval '1 hour'
          FROM generate_series(1, 300) AS n;";
    client.batch_execute(many).await.unwrap();
    drop(client);
    let late = "broker_queue WHERE reserved_until <= now()";
    let (broker, queues) = (f.broker(), ["default".to_owned()]);
    let next = broker.next_delivery(TaskLanguage::Rust, &queues).await;
    let mut taken = vec![next.unwrap().unwrap().invocation_id.to_string()];
    assert_eq!(taken[0], "run-173");
    assert_eq!(f.count(late).await, 300 - 128);
    // A worker that has nothing to do there shows all of them.
    let next = broker.next_delivery(TaskLanguage::Python, &queues).await;
    assert!(next.unwrap().is_none());
    assert_eq!(f.count(late).await, 0);

    let workers: Vec<_> = (0..4)
        .map(|_| {
            let (broker, queues) = (f.broker(), queues.clone());
            tokio::spawn(async move {
                let mut taken = Vec::new();
                while let Some(next) = broker
                    .next_delivery(TaskLanguage::Rust, &queues)
                    .await
                    .unwrap()
                {
                    taken.push(next.invocation_id.to_string());
                }
                taken
            })
        })
        .collect();
    for worker in workers {
        taken.extend(worker.await.unwrap());
    }
    taken.sort_unstable();
    taken.dedup();
    assert_eq!(taken.len(), 300);
    assert!(taken.iter().all(|id| id.starts_with("run-")));
    assert_eq!(
        f.count("broker_queue WHERE reserved_until > now()").await,
        600
    );
}

/// Runs that sleep are no work that waits. One that came due is, before any claim saw it.
#[tokio::test]
#[ignore = "isolated network gate"]
async fn sleeping_runs_leave_room_in_the_queue() {
    const ROOM: u32 = 10;
    let app = format!("asleep_{}", RunnerId::new());
    let f = limited(&app, ROOM).await;
    for _ in 0..ROOM {
        let (id, hour) = (InvocationId::new(), Duration::from_secs(3600));
        f.broker()
            .route_invocation_after(&id, None, "critical", 0.0, hour)
            .await
            .unwrap();
    }
    // Another process, which has not counted yet.
    let submit = |f: Fixture| async move { f.publication().submit(submission(&f.id)).await };
    assert!(submit(limited(&app, ROOM).await).await.unwrap());
    assert_eq!(f.broker().count_invocations(None).await.unwrap(), 1);

    let client = f.db.conn().await.unwrap();
    let wake = "UPDATE broker_queue SET reserved_until = now() WHERE reserved_until IS NOT NULL";
    client.batch_execute(wake).await.unwrap();
    drop(client);
    assert_eq!(f.broker().count_invocations(None).await.unwrap(), 11);
    let refused = submit(limited(&app, ROOM).await).await.unwrap_err();
    assert!(refused.to_string().contains("capacity"), "{refused}");
}
