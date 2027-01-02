//! A worker that is told to stop (SIGTERM) before it has begun to work.

use std::process::Command;

use rustvello::prelude::*;
use rustvello::runner::SubprocessSpec;
use rustvello_proto::identifiers::ExecutorKind;

use crate::common::{child, told, Process};

/// The file with which the process says that it starts.
const STARTS: &str = "KILLS_EARLY_STOP_STARTS";

/// A runner that never gets ready: its worker process says nothing.
#[tokio::test]
async fn early_stop_child() {
    let Some(starts) = told(STARTS) else {
        return;
    };
    let silent = "touch \"$0\"; exec cat";
    let app = Rustvello::builder().app_id("early-stop");
    let runner = app.build().await.unwrap().into_runner();
    let runner = runner.with_subprocess_executor(SubprocessSpec {
        command: ["sh", "-c", silent, &starts].map(str::to_owned).to_vec(),
        env: Vec::new(),
        kind: ExecutorKind::Python,
        expected_tasks: Vec::new(),
    });
    runner.run().await.unwrap();
}

/// Fails if a runner listens only once it has begun to work. The signal ends this process
/// then, which is no success; the first process of a container would not hear it at all,
/// and go on until it is killed.
#[tokio::test]
async fn a_runner_that_is_told_to_stop_while_it_starts_ends() {
    let folder = tempfile::tempdir().unwrap();
    let starts = folder.path().join("starts");
    let mut runner = Process::start(child!(early_stop_child).env(STARTS, &starts));
    runner
        .reaches(&starts, "the start of its worker process")
        .await;
    let id = runner.id().to_string();
    let sent = Command::new("kill").args(["-TERM", &id]).status();
    assert!(sent.unwrap().success());
    runner.finish().await;
}
