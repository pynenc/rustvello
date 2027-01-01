//! The commands on no store or on a SQLite file.

use assert_cmd::Command;
use predicates::prelude::*;

fn cli() -> Command {
    Command::cargo_bin("rustvello").expect("binary should exist")
}

#[test]
fn cli_info_shows_version() {
    cli()
        .arg("info")
        .assert()
        .success()
        .stdout(predicate::str::contains("Rustvello v"));
}

#[test]
fn cli_info_shows_documentation() {
    cli()
        .arg("info")
        .assert()
        .success()
        .stdout(predicate::str::contains("https://rustvello.readthedocs.io"));
}

#[test]
fn cli_config_default() {
    cli()
        .args(["config", "--app-id", "test-cli"])
        .assert()
        .success()
        .stdout(predicate::str::contains("test-cli"))
        .stdout(predicate::str::contains("Effective Configuration"));
}

#[test]
fn cli_help_flag() {
    cli()
        .arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "Rustvello distributed task system CLI",
        ))
        .stdout(predicate::str::contains("investigate"));
}

#[test]
fn cli_version_flag() {
    cli()
        .arg("--version")
        .assert()
        .success()
        .stdout(predicate::str::contains("rustvello"));
}

#[test]
fn cli_purge_requires_yes() {
    cli()
        .args(["purge", "--db-path", "unused.db"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Use --yes to confirm"));
}

#[test]
fn cli_status_invalid_uuid() {
    let dir = tempfile::tempdir().unwrap();
    on_app(
        "status",
        "not-a-uuid",
        dir.path().join("cli.db").to_str().unwrap(),
    )
    .assert()
    .failure()
    .stderr(predicate::str::contains("Invalid invocation ID"));
}

#[test]
fn cli_investigate_invalid_uuid() {
    let dir = tempfile::tempdir().unwrap();
    on_app(
        "investigate",
        "not-a-uuid",
        dir.path().join("cli.db").to_str().unwrap(),
    )
    .assert()
    .failure()
    .stderr(predicate::str::contains("invalid UUID for InvocationId"));
}

#[test]
fn cli_unknown_subcommand() {
    cli().arg("nonexistent").assert().failure();
}

#[test]
fn cli_cancel_queued_invocation_then_reports_already_final() {
    use rustvello::prelude::*;

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cli.db");
    let db_path = db.to_str().unwrap().to_owned();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let invocation_id = runtime.block_on(async {
        let mut app = Rustvello::builder()
            .app_id("cli")
            .sqlite(&db_path, "cli")
            .build()
            .await
            .unwrap();
        let task = TaskId::new("cli", "never_run");
        app.register_task(
            task.clone(),
            TaskConfig::default(),
            std::sync::Arc::new(|_| Ok("null".to_owned())),
        )
        .unwrap();
        app.submit(&task, SerializedArguments::new()).await.unwrap()
    });

    cli()
        .args([
            "cancel",
            invocation_id.as_str(),
            "--app-id",
            "cli",
            "--db-path",
        ])
        .arg(&db_path)
        .assert()
        .success()
        .stdout(predicate::str::contains("cancelled"));
    cli()
        .args([
            "cancel",
            invocation_id.as_str(),
            "--app-id",
            "cli",
            "--db-path",
        ])
        .arg(&db_path)
        .assert()
        .code(3)
        .stdout(predicate::str::contains("CANCELLED"));
}

/// A database with one queued workflow of the app `cli`, and its id.
fn workflow_database(dir: &tempfile::TempDir) -> (String, String) {
    let (db_path, mut ids) = database(dir, 1);
    (db_path, ids.remove(0))
}

/// A database with this many queued workflows of the app `cli`, and their ids.
fn database(dir: &tempfile::TempDir, runs: usize) -> (String, Vec<String>) {
    let db_path = dir.path().join("cli.db").to_str().unwrap().to_owned();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let ids = runtime.block_on(async {
        use rustvello::prelude::*;

        let mut app = Rustvello::builder()
            .app_id("cli")
            .sqlite(&db_path, "cli")
            .build()
            .await
            .unwrap();
        let task = TaskId::new("cli", "order");
        let mut config = TaskConfig::default();
        config.is_workflow_task = true;
        app.register_task(
            task.clone(),
            config,
            std::sync::Arc::new(|_| Ok("null".to_owned())),
        )
        .unwrap();
        let mut ids = Vec::new();
        for _ in 0..runs {
            let id = app.submit(&task, SerializedArguments::new()).await.unwrap();
            ids.push(id.to_string());
        }
        ids
    });
    (db_path, ids)
}

/// Store what the runtime stores when attempt 0 of the workflow ends in a wait.
fn suspend(db_path: &str, invocation_id: &str, waiting: &serde_json::Value) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        use rustvello::prelude::*;

        let app = Rustvello::builder()
            .app_id("cli")
            .sqlite(db_path, "cli")
            .build()
            .await
            .unwrap();
        let id = InvocationId::from_string(invocation_id);
        let state = app.state_backend();
        rustvello_core::execution::begin_execution(
            state.as_ref(),
            &id,
            0,
            &TraceContextCarrier::default(),
        )
        .await
        .unwrap();
        state
            .set_workflow_data(
                &id,
                rustvello_core::suspension::WAITING_KEY,
                &Payload::Inline(waiting.to_string()),
            )
            .await
            .unwrap();
        let runner = RunnerId::from_string("worker-1");
        for status in [
            InvocationStatus::Pending,
            InvocationStatus::Running,
            InvocationStatus::Retry,
        ] {
            app.orchestrator()
                .set_invocation_status(&id, status, Some(&runner))
                .await
                .unwrap();
        }
    });
}

fn on_app(command: &str, invocation_id: &str, db_path: &str) -> Command {
    let mut cli = cli();
    cli.args([
        command,
        invocation_id,
        "--app-id",
        "cli",
        "--db-path",
        db_path,
    ]);
    cli
}

/// `list` and `purge` opened the file of the app `rustvello`, whatever the app was.
#[test]
fn cli_lists_and_purges_the_app_that_it_is_given() {
    let dir = tempfile::tempdir().unwrap();
    let (db_path, id) = workflow_database(&dir);
    let app = ["--app-id", "cli", "--db-path", &db_path];
    let list = || {
        let mut cli = cli();
        cli.args(["list", "--status", "REGISTERED"]).args(app);
        cli
    };

    list()
        .assert()
        .success()
        .stdout(predicate::str::contains(&id));
    cli().args(["purge", "--yes"]).args(app).assert().success();
    list()
        .assert()
        .success()
        .stdout(predicate::str::contains(&id).not());
}

/// The conditions on the event `paid`, and the trigger runs that wait for a worker.
async fn waiting_triggers(store: &dyn rustvello_core::trigger::TriggerStore) -> (usize, usize) {
    let conditions = store.get_event_conditions("paid").await.unwrap();
    let size = rustvello_core::page::PageSize::MAX;
    let pending = store.pending_trigger_runs(None, size).await.unwrap();
    (conditions.len(), pending.items.len())
}

/// It left them, and the next worker started their runs in the empty store.
#[test]
fn cli_purge_takes_the_triggers_and_what_they_have_pending() {
    use std::sync::Arc;

    use rustvello::prelude::*;
    use rustvello_core::trigger::{TriggerManager, TriggerStore};
    use rustvello_sqlite::{db::Database, trigger::SqliteTriggerStore};

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("cli.db").to_str().unwrap().to_owned();
    let db = Arc::new(Database::open(&db_path, "cli").unwrap());
    let store: Arc<dyn TriggerStore> = Arc::new(SqliteTriggerStore::new(db));
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        TriggerBuilder::new()
            .on_event("paid")
            .build_and_register(&TaskId::new("cli", "order"), &store)
            .await
            .unwrap();
        let manager = TriggerManager::new(Arc::clone(&store));
        manager
            .emit_event("paid", serde_json::json!({}))
            .await
            .unwrap();
        manager.evaluate_trigger_runs().await.unwrap();
        assert_eq!(waiting_triggers(&*store).await, (1, 1));
    });

    cli()
        .args(["purge", "--yes", "--app-id", "cli", "--db-path", &db_path])
        .assert()
        .success();
    assert_eq!(runtime.block_on(waiting_triggers(&*store)), (0, 0));
}

/// A mistyped path became a new empty database: `list` found nothing in it and `purge`
/// had purged all of it.
#[test]
fn cli_makes_no_store_where_there_is_none() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("prd.db").to_str().unwrap().to_owned();
    let id = "550e8400-e29b-41d4-a716-446655440000";
    for command in [
        &["list"][..],
        &["status", id],
        &["investigate", id],
        &["cancel", id],
        &["signal", id, "approval"],
        &["purge", "--yes"],
    ] {
        cli()
            .args(command)
            .args(["--app-id", "cli", "--db-path", &db_path])
            .assert()
            .code(1)
            .stderr(predicate::str::contains("there is no file"))
            .stderr(predicate::str::contains("prd_cli.db"));
    }
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);

    // The file of another app is not this app's.
    std::fs::write(dir.path().join("prd_other.db"), "").unwrap();
    cli()
        .args(["list", "--app-id", "cli", "--db-path", &db_path])
        .assert()
        .code(1);
    assert_eq!(dir.path().read_dir().unwrap().count(), 1);
}

/// It printed every run of the store.
#[test]
fn cli_list_shows_one_page_and_how_to_see_the_next() {
    let dir = tempfile::tempdir().unwrap();
    let (db_path, mut ids) = database(&dir, 5);
    let list = |args: &[&str]| {
        let mut cli = cli();
        cli.arg("list").args(args);
        cli.args(["--app-id", "cli", "--db-path", &db_path]);
        cli
    };

    let mut seen = Vec::new();
    let mut place: Option<String> = None;
    for _ in 0..3 {
        let mut args = vec!["--limit", "2"];
        if let Some(place) = &place {
            args.extend(["--after", place]);
        }
        let output = list(&args).output().unwrap();
        let text = String::from_utf8(output.stdout).unwrap();
        assert!(text.contains("Found 5 invocations:"), "{text}");
        let page = text.lines().filter_map(|line| line.strip_prefix("  "));
        seen.extend(page.map(str::to_owned));
        let hint = String::from_utf8(output.stderr).unwrap();
        place = hint
            .split_once("add: --after ")
            .and_then(|(_, next)| next.split_whitespace().next())
            .map(str::to_owned);
    }
    ids.reverse();
    assert_eq!(seen, ids, "the last submitted first");
    assert_eq!(place, None, "that was the last page");

    list(&["--limit", "0"]).assert().code(2);
    list(&["--after", "7"])
        .assert()
        .code(2)
        .stderr(predicate::str::contains("start again at its first page"));
}

#[test]
fn cli_investigate_prints_the_end_of_a_long_history() {
    use rustvello::prelude::*;

    let dir = tempfile::tempdir().unwrap();
    let (db_path, id) = workflow_database(&dir);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let app = Rustvello::builder()
            .app_id("cli")
            .sqlite(&db_path, "cli")
            .build()
            .await
            .unwrap();
        let state = app.state_backend();
        for _ in 0..205 {
            let record = InvocationStatusRecord::new(InvocationStatus::Retry, None);
            let entry = InvocationHistory::new(InvocationId::from_string(&*id), record, None);
            state.add_history(&entry).await.unwrap();
        }
    });

    let output = on_app("investigate", &id, &db_path).output().unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    let report: serde_json::Value = serde_json::from_str(&text[text.find('{').unwrap()..]).unwrap();
    assert_eq!(report["history"].as_array().unwrap().len(), 200);
    assert_eq!(report["older_history_left_out"], true);
    assert!(
        report["registration"]["timestamp"].is_string(),
        "it is the first entry"
    );
}

/// A worker needs the tasks compiled in, which this program cannot have: it
/// failed every run that it took.
#[test]
fn cli_has_no_worker() {
    cli().arg("run").assert().failure();
}

#[test]
fn cli_shows_what_a_workflow_waits_for() {
    let dir = tempfile::tempdir().unwrap();
    let (db_path, id) = workflow_database(&dir);

    on_app("status", &id, &db_path)
        .assert()
        .success()
        .stdout(predicate::str::contains("Waiting:").not());

    suspend(
        &db_path,
        &id,
        &serde_json::json!({
            "kind": "signal",
            "name": "approval",
            "until": null,
            "since": "2026-01-01T10:00:00Z",
            "attempt": 0,
        }),
    );
    let line = "Waiting:    for signal \"approval\", since 2026-01-01 10:00:00 UTC";
    on_app("status", &id, &db_path)
        .assert()
        .success()
        .stdout(predicate::str::contains("Status:     RETRY"))
        .stdout(predicate::str::contains(line));
    on_app("investigate", &id, &db_path)
        .args(["--format", "text"])
        .assert()
        .success()
        .stdout(predicate::str::contains(line));

    let output = on_app("investigate", &id, &db_path).output().unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    let report: serde_json::Value = serde_json::from_str(&text[text.find('{').unwrap()..]).unwrap();
    assert_eq!(
        report["waiting"],
        serde_json::json!({
            "kind": "signal",
            "name": "approval",
            "until": null,
            "since": "2026-01-01T10:00:00+00:00",
        })
    );
}

#[test]
fn cli_status_says_until_when_a_workflow_sleeps() {
    for (until, line) in [
        (
            "2100-01-01T14:00:00Z",
            "Waiting:    sleeping until 2100-01-01 14:00:00 UTC (\"trial period\"), since 2026-01-01 10:00:00 UTC",
        ),
        (
            "2026-01-01T14:00:00Z",
            "Waiting:    for a worker; sleep \"trial period\" ended at 2026-01-01 14:00:00 UTC",
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (db_path, id) = workflow_database(&dir);
        suspend(
            &db_path,
            &id,
            &serde_json::json!({
                "kind": "sleep",
                "name": "trial period",
                "until": until,
                "since": "2026-01-01T10:00:00Z",
                "attempt": 0,
            }),
        );
        on_app("status", &id, &db_path)
            .assert()
            .success()
            .stdout(predicate::str::contains(line));
    }
}

#[test]
fn cli_signal_is_stored_once_and_refused_after_the_end() {
    let dir = tempfile::tempdir().unwrap();
    let (db_path, id) = workflow_database(&dir);

    on_app("signal", &id, &db_path)
        .args(["approval", r#"{"ok": true}"#])
        .assert()
        .success()
        .stdout(predicate::str::contains(format!(
            "Signal \"approval\" stored for workflow {id}"
        )));
    on_app("signal", &id, &db_path)
        .arg("approval")
        .assert()
        .success()
        .stdout(predicate::str::contains(format!(
            "Signal \"approval\" was already sent to workflow {id}; the first one counts"
        )));

    on_app("cancel", &id, &db_path).assert().success();
    on_app("signal", &id, &db_path)
        .args(["payment", "-5"])
        .assert()
        .success()
        .stdout(predicate::str::contains(format!(
            "Workflow {id} has ended; signal \"payment\" was not stored"
        )));
}

#[test]
fn cli_signal_refuses_bad_json() {
    let dir = tempfile::tempdir().unwrap();
    let (db_path, id) = workflow_database(&dir);

    on_app("signal", &id, &db_path)
        .args(["approval", "yes"])
        .assert()
        .code(1)
        .stderr(predicate::str::contains(
            "The signal value is not valid JSON",
        ))
        .stderr(predicate::str::contains("Nothing was sent"));
    // The refused signal did not take the name.
    on_app("signal", &id, &db_path)
        .args(["approval", r#""yes""#])
        .assert()
        .success()
        .stdout(predicate::str::contains("stored for workflow"));
}

#[test]
fn cli_signal_unknown_workflow_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let (db_path, _) = workflow_database(&dir);
    on_app("signal", "550e8400-e29b-41d4-a716-446655440000", &db_path)
        .arg("approval")
        .assert()
        .code(1)
        .stderr(predicate::str::contains("Error:"));
}
