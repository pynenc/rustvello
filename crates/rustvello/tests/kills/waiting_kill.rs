//! Kill test for tasks that wait for other runs.
//!
//! A worker with one slot holds a chain: a run waits for a run that waits for a
//! run, the last two in lent slots. The worker is killed (SIGKILL) while the last
//! one works. Recovery must find all three, though two belonged to lent slots, and
//! a fresh worker with one slot must finish them.

use std::time::Duration;

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;
use rustvello_test_suite::whole::WholeControl;

use crate::common::{child, until, Place, Process};

const POLL: Duration = Duration::from_millis(20);
const DEPTH: u32 = 2;

/// The same id each time the waiting run is executed, so it is submitted once.
fn key_below(waiter: &InvocationId) -> String {
    format!("below-{waiter}")
}

/// Waits for a run that waits for a run, `depth` times. The last one hangs the first
/// time it is executed.
#[rustvello::task(module = "waiting_kill")]
async fn chain(depth: u32) -> RustvelloResult<u32> {
    let place = Place::told().expect("a process of the test");
    if depth == 0 {
        let first_time = std::fs::File::create_new(place.barrier()).is_ok();
        if first_time {
            std::future::pending::<()>().await;
        }
        return Ok(0);
    }
    let app = app(&place).await;
    let waiter = get_invocation_context().unwrap().invocation_id;
    let depth = depth - 1;
    let below = app
        .submit_call_with_key(
            &key_below(&waiter),
            &ChainTask::new(),
            ChainParams { depth },
            // Each execution has a trace of its own, and the trace is part of
            // what must be the same when a key is submitted again.
            Some(TraceContextCarrier::default()),
        )
        .await?;
    Ok(below.wait(POLL).await? + 1)
}

async fn app(place: &Place) -> RustvelloApp {
    let builder = place
        .builder()
        .max_pending_seconds(3)
        .auto_discover_tasks()
        .heartbeat_interval(1)
        .runner_dead_after_seconds(3)
        .recovery_check_interval(1);
    builder.build().await.unwrap()
}

fn worker(place: &Place) -> Process {
    place.start(child!(waiting_kill_child), "work", "")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waiting_chain_survives_the_kill_of_its_worker() {
    let place = Place::new("sqlite", None);
    let client = app(&place).await;
    let task = ChainTask::new();
    let params = ChainParams { depth: DEPTH };
    let top = client.submit_call(&task, params).await.unwrap();
    let mut runs = vec![top.invocation_id().clone()];
    for _ in 0..DEPTH {
        let key = key_below(&runs[runs.len() - 1]);
        runs.push(InvocationId::from_key(Task::task_id(&task), &key));
    }

    let mut first = worker(&place);
    first.reaches(&place.barrier(), "the last run").await;
    for run in &runs {
        let status = client.get_status(run).await.unwrap();
        assert_eq!(status, InvocationStatus::Running, "{run}");
    }
    // Its file stays, so the last run does not hang again.
    first.kill();

    let _second = worker(&place);
    until("the chain ends", async || {
        let status = client.get_status(&runs[0]).await.unwrap();
        status.is_terminal()
    })
    .await;
    assert_eq!(top.result().await.unwrap(), DEPTH);
    let control = client.orchestrator();
    for run in &runs {
        let status = client.get_status(run).await.unwrap();
        assert_eq!(status, InvocationStatus::Success, "{run}");
        let waiters = control.get_waiters(run).await.unwrap();
        assert!(waiters.is_empty(), "{run} is still waited for");
    }
}

/// Child process body; a no-op unless spawned by the test above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiting_kill_child() {
    let Some(place) = Place::told() else {
        return;
    };
    let runner = app(&place).await.into_runner();
    let runner = runner.with_num_workers(1).with_idle_sleep(20);
    runner.run().await.unwrap();
}
