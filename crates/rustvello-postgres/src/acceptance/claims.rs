//! Claims beside runs that sleep: these cost nothing, fill no place of the queue, and are
//! shown in steps when they come due. And claims of many runs at once.
use super::{limited, pages::patient, submission, Fixture};
use rustvello_core::broker::Broker;
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskLanguage};
use std::{sync::Arc, time::Duration};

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

/// The next runs for a Rust worker that takes from "default" and "reports", each with its
/// entry.
async fn take(f: &Fixture, most: usize) -> Vec<(InvocationId, i64)> {
    let queues = ["default".to_owned(), "reports".to_owned()];
    let next = f
        .broker()
        .next_deliveries(TaskLanguage::Rust, &queues, most)
        .await;
    next.unwrap()
        .into_iter()
        .map(|delivery| (delivery.invocation_id, delivery.entry.unwrap()))
        .collect()
}

async fn give_back(f: &Fixture, taken: &[(InvocationId, i64)]) {
    for (id, entry) in taken {
        f.broker().give_back(id, *entry).await.unwrap();
    }
}

fn names(taken: &[(InvocationId, i64)]) -> Vec<&str> {
    taken.iter().map(|(id, _)| id.as_str()).collect()
}

/// Many at once are the runs that come one after the other, in the same order. Nobody gets
/// one that another transaction holds, that sleeps, or that is for other workers.
#[tokio::test]
#[ignore = "isolated network gate"]
async fn many_at_once_come_in_the_order_of_one_by_one() {
    let f = patient().await;
    let mut client = f.db.conn().await.unwrap();
    let queued = "
        INSERT INTO broker_queue (invocation_id, task_id, queue_name, priority, waited) VALUES
          ('plain', 'rust::shop.pay', 'default', 0, NULL),
          ('no-task', NULL, 'default', -1, NULL),
          ('high', 'rust::shop.pay', 'default', 5, NULL),
          ('held', 'rust::shop.pay', 'default', 8, NULL),
          ('report', 'rust::shop.pay', 'reports', 9, NULL),
          ('waited-old', 'rust::shop.pay', 'reports', 0, 'rust'),
          ('waited-new', 'rust::shop.pay', 'default', 0, 'rust'),
          ('waited-high', 'rust::shop.pay', 'default', 1, 'rust'),
          ('waited-held', 'rust::shop.pay', 'reports', 8, 'rust'),
          ('waits-too', 'rust::shop.pay', 'default', 3, 'rust'),
          ('train', 'python::shop.train', 'default', 9, 'python'),
          ('elsewhere', 'rust::shop.pay', 'payments', 9, 'rust');
        INSERT INTO broker_queue (invocation_id, task_id, queue_name, priority, reserved_until)
          VALUES ('awake', 'rust::shop.pay', 'default', 7, now() - interval '1 second'),
            ('sleeper', 'rust::shop.pay', 'default', 9, now() + interval '1 hour');
        INSERT INTO waiting_for (waiter_id, waited_on_id) VALUES ('waits-too', 'waited-old');";
    client.batch_execute(queued).await.unwrap();
    let other = client.transaction().await.unwrap();
    let hold = "SELECT 1 FROM broker_queue WHERE invocation_id IN ('held', 'waited-held') \
         FOR UPDATE";
    assert_eq!(other.query(hold, &[]).await.unwrap().len(), 2);

    let order = [
        "waited-high",
        "waited-old",
        "waited-new",
        "awake",
        "high",
        "waits-too",
        "plain",
        "no-task",
        "report",
    ];
    for most in [1, 2, 3, 5, 32] {
        let mut taken = Vec::new();
        while taken.len() < order.len() {
            let next = take(&f, most).await;
            let left = order.len() - taken.len();
            assert_eq!(next.len(), most.min(left), "{most} at once");
            taken.extend(next);
        }
        assert_eq!(names(&taken), order, "{most} at once");
        assert!(take(&f, most).await.is_empty());
        give_back(&f, &taken).await;
    }

    other.commit().await.unwrap();
    let free = take(&f, 32).await;
    let mut all = order.to_vec();
    all.insert(0, "waited-held");
    all.insert(4, "held");
    assert_eq!(names(&free), all);
}

/// Workers that ask for many at the same time never get the same run, and leave none.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "isolated network gate"]
async fn no_run_goes_to_two_workers_that_take_many() {
    let f = Arc::new(patient().await);
    let client = f.db.conn().await.unwrap();
    let many = "
        INSERT INTO broker_queue (invocation_id, task_id, queue_name, priority, waited)
          SELECT 'run-' || n, 'rust::shop.pay', CASE n % 2 WHEN 0 THEN 'default' ELSE 'reports' END,
            n % 5, CASE n % 3 WHEN 0 THEN 'rust' END
          FROM generate_series(1, 300) AS n;";
    client.batch_execute(many).await.unwrap();
    drop(client);
    let workers: Vec<_> = (0..4)
        .map(|_| {
            let f = Arc::clone(&f);
            tokio::spawn(async move {
                let mut taken = Vec::new();
                loop {
                    let next = take(&f, 7).await;
                    if next.is_empty() {
                        return taken;
                    }
                    taken.extend(next);
                }
            })
        })
        .collect();
    let mut taken = Vec::new();
    for worker in workers {
        taken.extend(worker.await.unwrap());
    }
    let mut runs = names(&taken);
    assert_eq!(runs.len(), 300);
    runs.sort_unstable();
    runs.dedup();
    assert_eq!(runs.len(), 300);
}

/// A run that no slot took is due at once, in its old place. Only the entry that was leased
/// is given back.
#[tokio::test]
#[ignore = "isolated network gate"]
async fn what_is_given_back_is_due_at_once() {
    let f = patient().await;
    let client = f.db.conn().await.unwrap();
    let queued = "
        INSERT INTO broker_queue (invocation_id, task_id, queue_name, priority) VALUES
          ('first', 'rust::shop.pay', 'default', 2),
          ('second', 'rust::shop.pay', 'default', 1),
          ('third', 'rust::shop.pay', 'default', 0);";
    client.batch_execute(queued).await.unwrap();
    drop(client);
    let taken = take(&f, 2).await;
    assert_eq!(names(&taken), ["first", "second"]);
    give_back(&f, &[(taken[0].0.clone(), taken[1].1)]).await;
    let due = f.count("broker_queue WHERE reserved_until IS NULL").await;
    assert_eq!(due, 1, "the third one only");
    give_back(&f, &taken[..1]).await;
    let again = take(&f, 2).await;
    assert_eq!(names(&again), ["first", "third"]);
    assert_eq!(again[0], taken[0]);
}

/// A stored run that cannot be read comes without what is stored, and keeps nobody from the
/// others that came with it.
#[tokio::test]
#[ignore = "isolated network gate"]
async fn one_run_that_cannot_be_read_does_not_hold_up_the_others() {
    let f = patient().await;
    let (broken, good) = (InvocationId::new(), InvocationId::new());
    for id in [&broken, &good] {
        assert!(f.publication().submit(submission(id)).await.unwrap());
    }
    let client = f.db.conn().await.unwrap();
    let spoil = "UPDATE invocations SET status='LOST' WHERE invocation_id=$1";
    let spoiled = client.execute(spoil, &[&broken.as_str()]).await.unwrap();
    assert_eq!(spoiled, 1);
    drop(client);
    let queues = ["critical".to_owned()];
    let next = f
        .broker()
        .next_deliveries(TaskLanguage::Rust, &queues, 8)
        .await
        .unwrap();
    let next: Vec<_> = next
        .iter()
        .map(|delivery| (&delivery.invocation_id, delivery.run.is_some()))
        .collect();
    assert_eq!(next, [(&broken, false), (&good, true)]);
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
