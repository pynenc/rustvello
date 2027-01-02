//! A worker gets a run and is gone before it takes it.

use rustvello_core::broker::Delivery;

use super::*;
use crate::call::{from_wire, Call};
use crate::calls::broker::DeliverNext;
use crate::calls::publication::Claim;

fn next() -> DeliverNext {
    DeliverNext {
        language: TaskId::new("tests", "task").language(),
        queues: vec![DEFAULT_QUEUE.to_owned()],
    }
}

/// The answer to a call over this connection.
async fn ask<C: Call>(conn: &Conn, no: u64, call: &C) -> C::Answer {
    let body = Bytes::from(to_wire(call).unwrap());
    let question = |question| Ask::Call {
        no: question,
        app: Some("app".into()),
        name: C::NAME.into(),
        request: Some(RequestId {
            client: 7,
            no,
            open: no,
        }),
        copy: false,
        left_ms: 5_000,
    };
    let mut question: Question = conn.ask(question, body).await.unwrap();
    let Some((Tell::Answer { .. }, answer)) = question.next().await else {
        panic!("no answer to {}", C::NAME);
    };
    from_wire(&answer).unwrap()
}

async fn queued() -> (Served, Link) {
    let served = served().await;
    let link = link_to(served.keeper.address()).await;
    register(&link).await;
    let broker = crate::CellerBroker::new(link.clone());
    broker.route_invocation(&run()).await.unwrap();
    (served, link)
}

async fn connect(served: &Served) -> Arc<Conn> {
    raw_conn(served.keeper.address(), Duration::from_secs(5)).await
}

/// Fails if the next worker has to wait until the lease ends, which takes a minute.
#[tokio::test]
async fn the_run_of_a_worker_that_dies_before_it_takes_it_goes_to_the_next_at_once() {
    let (served, link) = queued().await;
    let dies = connect(&served).await;
    let given: Option<Delivery> = ask(&dies, 1, &next()).await;
    assert_eq!(given.unwrap().invocation_id, run());
    assert_eq!(link.call(next()).await.unwrap(), None);

    drop(dies);
    let begin = Instant::now();
    while link.call(next()).await.unwrap().is_none() {
        assert!(begin.elapsed() < Duration::from_secs(10), "nobody gets it");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Its worker lives and only lost the connection that brought the run.
#[tokio::test]
async fn a_run_that_was_taken_over_another_connection_stays_with_its_worker() {
    let (served, link) = queued().await;
    let [brings, other] = [connect(&served).await, connect(&served).await];
    let given: Option<Delivery> = ask(&brings, 1, &next()).await;
    let claim = Claim {
        run: run(),
        runner: worker(),
        delivery: given.unwrap().entry,
    };
    let taken = ask(&other, 2, &claim).await;
    assert_eq!(taken.status, InvocationStatus::Pending);
    drop(brings);
    for _ in 0..20 {
        assert_eq!(link.call(next()).await.unwrap(), None);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(status(&link).await, InvocationStatus::Pending);
}
