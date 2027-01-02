//! Large arguments and results end to end, on the memory backends and on
//! SQLite (a temporary directory removed when the test ends).
//!
//! - a task gets a 14 MB JSON argument and returns a 14 MB result, both kept
//!   in the payload store and read back equal;
//! - a value over `max_payload_size` fails the submit with
//!   `RustvelloError::PayloadTooLarge` and nothing is written;
//! - the purge of a finished invocation, then a sweep, removes the values only
//!   it held and keeps an argument another invocation shares;
//! - (SQLite) a process killed while it submits large values loses no submit that
//!   returned and leaves no value a reader can see half written.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustvello::app::RustvelloApp;
use rustvello::prelude::*;
use rustvello_core::payload::PayloadManager;
use rustvello_test_suite::whole::WholeControl;

const DEADLINE: Duration = Duration::from_secs(120);

fn task_id() -> TaskId {
    TaskId::new("large_payloads", "rename_rows")
}

/// A JSON list of small records, at least `min_len` bytes long.
fn json_rows(min_len: usize) -> String {
    let mut out = String::with_capacity(min_len + 64);
    out.push('[');
    let mut i = 0u64;
    while out.len() < min_len {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&format!(
            "{{\"id\":{i},\"symbol\":\"SYM{}\",\"error\":null}}",
            i % 5000
        ));
        i += 1;
    }
    out.push(']');
    out
}

/// What the task returns for `rows`: the same list with other symbols.
fn renamed(rows: &str) -> String {
    rows.replace("SYM", "OUT")
}

fn rows_args(rows: &str) -> SerializedArguments {
    let mut args = SerializedArguments::new();
    args.insert("rows", rows);
    args
}

/// The task body: read the `rows` argument, return it renamed.
fn rename_rows() -> rustvello_core::task::TaskFn {
    Arc::new(|args_json: String| {
        let args: BTreeMap<String, String> = serde_json::from_str(&args_json).unwrap();
        Ok(renamed(&args["rows"]))
    })
}

#[derive(Clone, Copy, Debug)]
enum Backend {
    Memory,
    #[cfg(feature = "sqlite")]
    Sqlite,
}

/// A worker app and a client app sharing one set of backends. The returned
/// directory (SQLite only) must live as long as the apps.
async fn apps(
    backend: Backend,
    app_id: &str,
    config: PayloadConfig,
) -> (RustvelloApp, RustvelloApp, Option<tempfile::TempDir>) {
    let builder = Rustvello::builder().app_id(app_id).payload_config(config);
    let (worker, dir) = match backend {
        Backend::Memory => (builder.memory().build().await.unwrap(), None),
        #[cfg(feature = "sqlite")]
        Backend::Sqlite => {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("large.db");
            let app = builder
                .sqlite(path.to_str().unwrap(), app_id)
                .build()
                .await
                .unwrap();
            (app, Some(dir))
        }
    };
    let mut worker = worker;
    worker
        .register_task(task_id(), TaskConfig::default(), rename_rows())
        .unwrap();
    let mut client = RustvelloApp::with_backends(
        AppConfig::new(app_id),
        worker.broker(),
        worker.orchestrator(),
        worker.state_backend(),
        Arc::clone(worker.payloads()),
    );
    client
        .register_task(task_id(), TaskConfig::default(), rename_rows())
        .unwrap();
    (worker, client, dir)
}

/// Run invocations until `id` is final.
async fn run_until_final(runner: &TaskRunner, client: &RustvelloApp, id: &InvocationId) {
    let started = Instant::now();
    while !client.get_status(id).await.unwrap().is_terminal() {
        assert!(started.elapsed() < DEADLINE, "{id} never finished");
        if !runner.run_one().await.unwrap() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

async fn stat(payloads: &PayloadManager, name: &str) -> u64 {
    payloads
        .usage_stats()
        .await
        .into_iter()
        .find(|(k, _)| *k == name)
        .and_then(|(_, v)| v.parse().ok())
        .unwrap_or_else(|| panic!("usage_stats has no {name:?}"))
}

// ── 14 MB in, 14 MB out ─────────────────────────────────────────────

async fn large_argument_and_result_round_trip(backend: Backend) {
    let (worker, client, _dir) = apps(backend, "large-rt", PayloadConfig::default()).await;
    let rows = json_rows(14_000_000);
    let id = client.submit(&task_id(), rows_args(&rows)).await.unwrap();

    // The record keeps a reference, not the 14 MB.
    let invocation = client.state_backend().get_invocation(&id).await.unwrap();
    let call = client
        .state_backend()
        .get_call(&invocation.call_id)
        .await
        .unwrap();
    let argument = &call.serialized_arguments.0["rows"];
    assert!(argument.is_stored(), "a 14 MB argument is stored");
    assert_eq!(argument.size(), rows.len() as u64);
    assert_eq!(client.payloads().open(argument).await.unwrap(), rows);

    let runner = worker.into_runner();
    run_until_final(&runner, &client, &id).await;
    assert_eq!(
        client.get_status(&id).await.unwrap(),
        InvocationStatus::Success
    );

    let stored = client
        .state_backend()
        .get_result(&id)
        .await
        .unwrap()
        .unwrap();
    assert!(stored.is_stored(), "a 14 MB result is stored");
    let result = client.get_result(&id).await.unwrap().unwrap();
    assert_eq!(result.len(), rows.len());
    assert!(result == renamed(&rows), "the result read back differs");

    // A fresh manager (empty cache) over the same store reads it too.
    let fresh = PayloadManager::new(
        Arc::clone(client.payloads().store()),
        client.payloads().config().clone(),
    );
    assert!(fresh.open(&stored).await.unwrap() == result);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_large_argument_and_result_round_trip() {
    large_argument_and_result_round_trip(Backend::Memory).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_large_argument_and_result_round_trip() {
    large_argument_and_result_round_trip(Backend::Sqlite).await;
}

// ── Too large: refused at submit, nothing written ───────────────────

async fn too_large_fails_at_submit(backend: Backend) {
    let config = PayloadConfig::default()
        .with_inline_threshold(1024)
        .with_max_payload_size(64 * 1024);
    let (_worker, client, _dir) = apps(backend, "large-limit", config).await;

    let err = client
        .submit(&task_id(), rows_args(&json_rows(100_000)))
        .await
        .unwrap_err();
    match &err {
        RustvelloError::PayloadTooLarge { size, limit, .. } => {
            assert!(*size > 64 * 1024, "{err}");
            assert_eq!(*limit, 64 * 1024);
        }
        other => panic!("expected PayloadTooLarge, got {other}"),
    }
    assert!(
        err.to_string().contains("rows"),
        "names the argument: {err}"
    );

    assert_eq!(
        client
            .orchestrator()
            .count_invocations(None, None)
            .await
            .unwrap(),
        0
    );
    assert_eq!(client.broker().count_invocations(None).await.unwrap(), 0);
    assert!(client
        .orchestrator()
        .get_invocations_by_task(&task_id())
        .await
        .unwrap()
        .is_empty());
    assert_eq!(stat(client.payloads(), "payloads").await, 0);

    // A value under the limit still goes through.
    client
        .submit(&task_id(), rows_args(&json_rows(10_000)))
        .await
        .unwrap();
}

#[tokio::test]
async fn memory_too_large_fails_at_submit() {
    too_large_fails_at_submit(Backend::Memory).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_too_large_fails_at_submit() {
    too_large_fails_at_submit(Backend::Sqlite).await;
}

// ── Purge, then sweep ───────────────────────────────────────────────

async fn purge_then_sweep_keeps_shared_values(backend: Backend) {
    let config = PayloadConfig::default().with_sweep_grace_secs(0);
    let (worker, client, _dir) = apps(backend, "large-purge", config).await;
    let rows = json_rows(1_000_000);

    let finished = client.submit(&task_id(), rows_args(&rows)).await.unwrap();
    let runner = worker.into_runner();
    run_until_final(&runner, &client, &finished).await;
    let result = client
        .state_backend()
        .get_result(&finished)
        .await
        .unwrap()
        .unwrap();
    assert!(result.is_stored());

    tokio::time::sleep(Duration::from_millis(50)).await;
    let cutoff = chrono::Utc::now();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // A second invocation of the same call holds the same argument.
    let waiting = client.submit(&task_id(), rows_args(&rows)).await.unwrap();
    let call_id = client
        .state_backend()
        .get_invocation(&waiting)
        .await
        .unwrap()
        .call_id;
    let argument = client
        .state_backend()
        .get_call(&call_id)
        .await
        .unwrap()
        .serialized_arguments
        .0["rows"]
        .clone();
    assert!(argument.is_stored());
    assert_eq!(stat(client.payloads(), "payloads").await, 2);

    let lifecycle = rustvello::orchestration::Orchestrator::new(
        client.orchestrator(),
        client.state_backend(),
        client.broker(),
        Arc::clone(client.payloads()),
        None,
        0.0,
    );
    assert_eq!(lifecycle.purge_finished_before(cutoff).await.unwrap(), 1);
    assert!(client
        .state_backend()
        .get_invocation(&finished)
        .await
        .is_err());

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(client.payloads().sweep().await.unwrap(), 1, "the result");
    let payloads = client.payloads();
    assert!(payloads.meta(&result.digest()).await.unwrap().is_none());
    assert!(payloads.meta(&argument.digest()).await.unwrap().is_some());
    assert_eq!(stat(payloads, "payloads").await, 1);

    // The waiting invocation still runs on its argument.
    run_until_final(&runner, &client, &waiting).await;
    assert_eq!(
        client.get_status(&waiting).await.unwrap(),
        InvocationStatus::Success
    );
    assert!(client.get_result(&waiting).await.unwrap().unwrap() == renamed(&rows));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_purge_then_sweep_keeps_shared_values() {
    purge_then_sweep_keeps_shared_values(Backend::Memory).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_purge_then_sweep_keeps_shared_values() {
    purge_then_sweep_keeps_shared_values(Backend::Sqlite).await;
}

// ── SQLite: a process killed during large submits ───────────────────

#[cfg(feature = "sqlite")]
mod kill {
    use std::collections::HashMap;
    use std::io::Write as _;
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command, Stdio};

    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use rustvello::prelude::*;

    use super::{task_id, Arc, Duration, Instant, PayloadManager, RustvelloApp, DEADLINE};
    use rustvello_test_suite::whole::WholeControl;

    const APP: &str = "large-kill";

    /// Random text that compresses poorly, `len` bytes long.
    fn random_text(len: usize, seed: u64) -> String {
        const ALPHABET: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut state = seed | 1;
        let mut out = String::with_capacity(len + 8);
        while out.len() < len {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            for b in state.to_le_bytes() {
                out.push(char::from(ALPHABET[usize::from(b & 63)]));
            }
        }
        out.truncate(len);
        out
    }

    async fn app(db: &Path) -> RustvelloApp {
        let mut app = Rustvello::builder()
            .app_id(APP)
            .sqlite(db.to_str().unwrap(), APP)
            .build()
            .await
            .unwrap();
        app.register_task(task_id(), TaskConfig::default(), super::rename_rows())
            .unwrap();
        app
    }

    struct Submitter(Child);

    impl Drop for Submitter {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    fn spawn_submitter(dir: &Path, round: usize) -> Submitter {
        let child = crate::test_name(module_path!(), "large_submit_child");
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &child, "--nocapture"])
            .env("LARGE_KILL_DIR", dir)
            .env("LARGE_KILL_ROUND", round.to_string())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        Submitter(child)
    }

    /// The runs whose submit has returned, as the process of `round` wrote them down.
    fn submitted(dir: &Path, round: usize) -> Vec<InvocationId> {
        let text = std::fs::read_to_string(dir.join(format!("submitted-{round}")));
        text.unwrap_or_default()
            .split_inclusive('\n')
            .filter_map(|line| line.strip_suffix('\n'))
            .map(InvocationId::from)
            .collect()
    }

    const ROUNDS: usize = 6;

    /// Kill a process that keeps submitting 4 MiB values, at random moments. Whatever it
    /// was doing, every submit that returned kept its run and its argument, every value
    /// a reader finds is whole, and the sweep takes away nothing that a run refers to.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn kill_during_large_submits_leaves_no_partial_value() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("kill.db");
        let mut random = StdRng::seed_from_u64(crate::test_seed());
        for round in 0..ROUNDS {
            // The first round has a finished submit, so there is always a run to check.
            let finished = if round == 0 {
                1
            } else {
                random.random_range(0..3)
            };
            let then = Duration::from_millis(random.random_range(0..60));
            let started = dir.path().join(format!("started-{round}"));
            let mut child = spawn_submitter(dir.path(), round);
            let begin = Instant::now();
            while !started.exists() || submitted(dir.path(), round).len() < finished {
                assert!(
                    begin.elapsed() < DEADLINE,
                    "round {round}: the submits hang"
                );
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            tokio::time::sleep(then).await;
            child.0.kill().unwrap();
            child.0.wait().unwrap();
        }

        let reader = app(&db).await;
        let state = reader.state_backend();
        // A fresh manager: nothing comes from a cache.
        let fresh = PayloadManager::new(
            Arc::clone(reader.payloads().store()),
            PayloadConfig::default(),
        );
        let mut referenced = HashMap::new();
        let ids = reader
            .orchestrator()
            .get_invocations_by_task(&task_id())
            .await
            .unwrap();
        for id in ids {
            // Killed between the control and the state record: no call yet.
            let Ok(invocation) = state.get_invocation(&id).await else {
                continue;
            };
            let call = state.get_call(&invocation.call_id).await.unwrap();
            let argument = call.serialized_arguments.0["rows"].clone();
            assert!(argument.is_stored());
            // Opening checks the length and the SHA-256 of the whole value.
            let text = fresh.open(&argument).await.unwrap();
            assert_eq!(text.len() as u64, argument.size());
            referenced.insert(id, argument);
        }
        for round in 0..ROUNDS {
            for id in submitted(dir.path(), round) {
                assert!(
                    referenced.contains_key(&id),
                    "round {round}: {id} was submitted and is lost"
                );
            }
        }

        // Sweep everything nobody holds, whatever its age.
        let later = chrono::Utc::now() + chrono::TimeDelta::seconds(5);
        reader.payloads().store().sweep(later).await.unwrap();

        // A submit holds its value before it writes the run, so each kill can leave one
        // held value without a run.
        let left = super::stat(reader.payloads(), "payloads").await;
        assert!(
            left <= (referenced.len() + ROUNDS) as u64,
            "{left} stored values left, only {} referenced",
            referenced.len()
        );
        // For the same reason no run can lose its argument to a sweep.
        let after = PayloadManager::new(
            Arc::clone(reader.payloads().store()),
            PayloadConfig::default(),
        );
        for (id, argument) in &referenced {
            let text = after
                .open(argument)
                .await
                .unwrap_or_else(|error| panic!("the sweep took the argument of {id}: {error}"));
            assert_eq!(text.len() as u64, argument.size());
        }
    }

    /// Child process body: submit large values until killed (at most 100, so
    /// it never outlives a crashed parent for long). A no-op unless spawned
    /// by the test above.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn large_submit_child() {
        let Ok(dir) = std::env::var("LARGE_KILL_DIR") else {
            return;
        };
        let dir = PathBuf::from(dir);
        let round: u64 = std::env::var("LARGE_KILL_ROUND").unwrap().parse().unwrap();
        let client = app(&dir.join("kill.db")).await;
        let text = random_text(4 * 1024 * 1024, 1000 + round);
        let mut finished = std::fs::File::create(dir.join(format!("submitted-{round}"))).unwrap();
        std::fs::write(dir.join(format!("started-{round}")), b"").unwrap();
        for i in 0..100 {
            // Another beginning makes it another value.
            let rows = format!("{round}-{i}-{text}");
            let id = client
                .submit(&task_id(), super::rows_args(&rows))
                .await
                .unwrap();
            finished.write_all(format!("{id}\n").as_bytes()).unwrap();
        }
    }
}
