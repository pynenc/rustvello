//! The memory gets full and the store takes submits more slowly: who waits, and who
//! does not.

use std::sync::Arc;
use std::time::Duration;

use crate::common::layouts::{small, Machine};
use crate::common::work::{plain, QUEUE};
use rustvello_celler::keeper::status::Line;
use rustvello_celler::StoreSettings;
use rustvello_core::publication::SubmissionPublication;
use rustvello_proto::identifiers::{InvocationId, RunnerId};

const SOON: Duration = Duration::from_secs(5);
/// Runs that come in per second.
const STREAM: u32 = 40;

fn block(runs: u32) -> Vec<SubmissionPublication> {
    (0..runs).map(|_| plain()).collect()
}

#[tokio::test]
async fn a_slowed_submit_waits_and_everything_from_inside_passes() {
    let settings = StoreSettings {
        memory_bytes: 4 << 20,
        ..small()
    };
    let machine = Machine::new(1, settings);
    machine.start().unwrap();
    let shop = machine.backends();
    let worker = RunnerId::from_string("worker-1");
    shop.control
        .register_heartbeat(&worker, true)
        .await
        .unwrap();

    // Nobody works, so the runs pile up, until the store does something about it.
    let mut slowed = None;
    for _ in 0..400 {
        shop.publication.submit_block(block(STREAM)).await.unwrap();
        let status = machine.pass(Duration::from_secs(1)).await;
        slowed = status.lines.iter().find_map(|line| match line {
            Line::Slowed { submits_per_second } => Some(*submits_per_second),
            _ => None,
        });
        if slowed.is_some() {
            break;
        }
    }
    let slowed = slowed.expect("the memory got full, and no submit was slowed");
    assert!(slowed < STREAM, "{slowed}");

    // This block finds the way free and uses it up for the next five seconds.
    let five_seconds = block(5 * slowed);
    shop.publication.submit_block(five_seconds).await.unwrap();
    let publication = Arc::clone(&shop.publication);
    let outside = tokio::spawn(async move { publication.submit(plain()).await });

    let mut of_a_run = plain();
    of_a_run.invocation.parent_invocation_id = Some(InvocationId::new());
    assert!(shop.publication.submit(of_a_run).await.unwrap());
    let mut of_a_worker = plain();
    of_a_worker.runner_id = worker;
    assert!(shop.publication.submit(of_a_worker).await.unwrap());
    let taken = shop.broker.retrieve_invocation_from_queue(QUEUE, None);
    assert!(taken.await.unwrap().is_some());
    assert!(!outside.is_finished(), "it was to wait for five seconds");

    machine.pass(Duration::from_secs(6)).await;
    let done = tokio::time::timeout(SOON, outside).await;
    assert!(done.expect("its time has come").unwrap().unwrap());
}

/// Fails if a small store that ran many runs is full of what it remembers of them:
/// one did, and refused every new run for seven hours, with no run in it.
#[tokio::test]
async fn a_small_store_whose_runs_are_all_gone_has_room_for_new_ones() {
    let settings = StoreSettings {
        memory_bytes: 4 << 20,
        ..small()
    };
    let machine = Machine::new(1, settings);
    machine.start().unwrap();
    let shop = machine.backends();
    let mut status = machine.pass(Duration::from_secs(1)).await;
    let at_first = status.memory_bytes;
    for round in 0..50 {
        let done = shop.publication.submit_block(block(400)).await;
        done.unwrap_or_else(|why| panic!("{round}: {why}: {:?}", status.rows));
        shop.broker.purge(None).await.unwrap();
        shop.control.purge().await.unwrap();
        shop.state.purge().await.unwrap();
        status = machine.pass(Duration::from_secs(1)).await;
    }
    assert!(status.is_ok(), "{:?}", status.lines);
    let more = status.memory_bytes - at_first;
    assert!(more < status.memory_budget / 8, "{more} bytes for no run");
}
