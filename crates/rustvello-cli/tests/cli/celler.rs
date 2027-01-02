//! `rustvello celler` and the usual commands on a Celler store.

use assert_cmd::Command;
use predicates::prelude::*;
use predicates::str::contains;
use rustvello::prelude::*;
use tempfile::TempDir;

#[rustvello::task]
fn celler_double(x: i32) -> i32 {
    x * 2
}

struct Store {
    dir: TempDir,
    /// A run with the result 42.
    done: String,
    /// A run that is still queued.
    queued: String,
}

/// A folder that no process has open, with two runs of the app `shop`.
fn store() -> Store {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("tasks.celler");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (done, queued) = runtime.block_on(async {
        let open = || async {
            Rustvello::builder()
                .app_id("shop")
                .auto_discover_tasks()
                .celler(folder.to_str().unwrap(), "shop")
                .build()
                .await
                .unwrap()
        };
        let mut ids = Vec::new();
        for (x, work) in [(21, true), (1, false)] {
            let app = open().await;
            let call = CellerDoubleParams { x };
            let handle = app.call(&CellerDoubleTask::new(), call).await.unwrap();
            ids.push(handle.invocation_id().to_string());
            if work {
                assert!(app.into_runner().run_one().await.unwrap());
            }
        }
        (ids.remove(0), ids.remove(0))
    });
    Store { dir, done, queued }
}

impl Store {
    fn path(&self, name: &str) -> String {
        self.dir.path().join(name).to_str().unwrap().to_owned()
    }

    fn folder(&self) -> String {
        self.path("tasks.celler")
    }

    /// The last position of its log.
    fn end(&self) -> u64 {
        let shown = celler(&["status", &self.folder(), "--json"])
            .output()
            .unwrap();
        let status: serde_json::Value = serde_json::from_slice(&shown.stdout).unwrap();
        status["folder"]["end"].as_u64().unwrap()
    }
}

fn rustvello() -> Command {
    Command::cargo_bin("rustvello").unwrap()
}

fn celler(args: &[&str]) -> Command {
    let mut command = rustvello();
    command.arg("celler").args(args);
    command
}

fn on_shop(command: &str, args: &[&str], db_path: &str) -> Command {
    let mut rustvello = rustvello();
    rustvello.arg(command).args(args);
    rustvello.args(["--app-id", "shop", "--db-path", db_path]);
    rustvello
}

#[test]
fn celler_folders_work_with_the_usual_commands() {
    let store = store();
    let folder = store.folder();
    on_shop("status", &[&store.done], &folder)
        .assert()
        .success()
        .stdout(contains("SUCCESS").and(contains("42")));
    on_shop("list", &["--status", "REGISTERED"], &folder)
        .assert()
        .success()
        .stdout(contains(&store.queued));
    on_shop("investigate", &[&store.done], &folder)
        .assert()
        .success()
        .stdout(contains("\"SUCCESS\""));
    on_shop("cancel", &[&store.queued], &folder)
        .assert()
        .success()
        .stdout(contains("cancelled"));
    on_shop("cancel", &[&store.queued], &folder)
        .assert()
        .code(3)
        .stdout(contains("CANCELLED"));
    on_shop("purge", &["--yes"], &folder).assert().success();
    on_shop("status", &[&store.done], &folder).assert().code(1);
}

#[test]
fn no_celler_store_is_made_in_a_folder_that_has_none() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().to_str().unwrap();
    on_shop("purge", &["--yes"], folder).assert().code(1);
    on_shop("cancel", &["00000000-0000-4000-8000-000000000001"], folder)
        .assert()
        .code(1);
    celler(&["set-aside", folder]).assert().code(1);
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
}

#[test]
fn celler_status_counts_the_rows_of_each_app() {
    let store = store();
    celler(&["status", &store.folder()])
        .assert()
        .success()
        .stdout(contains("Positions:").and(contains("App shop")));
    celler(&["set-aside", &store.folder()])
        .assert()
        .success()
        .stdout(contains("No call is set aside."));
    celler(&["release", &store.folder(), "abc"])
        .assert()
        .code(3);
}

#[test]
fn celler_drop_app_deletes_one_app_only_when_it_is_confirmed() {
    let store = store();
    let folder = store.folder();
    celler(&["drop-app", &folder, "--app-id", "shop"])
        .assert()
        .success()
        .stdout(contains("--yes"));
    on_shop("status", &[&store.done], &folder)
        .assert()
        .success();
    celler(&["drop-app", &folder, "--app-id", "shop", "--yes"])
        .assert()
        .success();
    on_shop("status", &[&store.done], &folder).assert().code(1);
}

#[test]
fn celler_verify_finds_a_changed_byte_and_repair_mends_it_from_a_copy() {
    let store = store();
    let (folder, copy) = (store.folder(), store.path("copy"));
    celler(&["verify", &folder])
        .assert()
        .success()
        .stdout(contains("OK: every check passed."));
    celler(&["backup", &folder, &copy]).assert().success();
    celler(&["bisect", &folder, &copy])
        .assert()
        .success()
        .stdout(contains("No difference."));

    // A byte in the first frame of the log.
    let log = std::fs::read_dir(&folder)
        .unwrap()
        .map(|file| file.unwrap().path())
        .filter(|path| path.extension().is_none())
        .filter(|path| {
            let name = path.file_name().unwrap().to_string_lossy();
            name.starts_with("log-")
        })
        .min()
        .unwrap();
    let mut bytes = std::fs::read(&log).unwrap();
    let at = bytes.iter().position(|byte| *byte != 0).unwrap() + 40;
    bytes[at] ^= 1;
    std::fs::write(&log, bytes).unwrap();

    celler(&["verify", &folder])
        .assert()
        .code(3)
        .stdout(contains("DAMAGE"));
    celler(&["status", &folder])
        .assert()
        .code(3)
        .stdout(contains("Positions:").and(contains("DAMAGE")));
    celler(&["repair", &folder, "--from", &copy])
        .assert()
        .success();
    on_shop("status", &[&store.done], &folder)
        .assert()
        .success()
        .stdout(contains("42"));
}

#[test]
fn celler_restore_goes_back_to_a_position_and_leaves_the_old_folder() {
    let store = store();
    let (folder, old) = (store.folder(), store.path("before"));
    let end = store.end();
    celler(&["restore", &folder, &old, "--to", "1"])
        .assert()
        .success()
        .stdout(contains(format!("Positions 2 to {end} are only in")));
    on_shop("status", &[&store.queued], &old).assert().code(1);
    on_shop("status", &[&store.queued], &folder)
        .assert()
        .success();
    // Never into a folder with something in it.
    celler(&["restore", &folder, &old, "--to", "1"])
        .assert()
        .code(1);
    // It is another store, whatever it has.
    celler(&["bisect", &folder, &old])
        .assert()
        .code(1)
        .stderr(contains("not copies of one store"));

    let now = store.path("now");
    celler(&["restore", &folder, &now, "--at", "2999-01-01T00:00:00Z"])
        .assert()
        .success();
    on_shop("status", &[&store.queued], &now).assert().success();
}

#[test]
fn celler_shows_a_run_the_log_and_all_rows() {
    let store = store();
    let folder = store.folder();
    celler(&["show", "run", &folder, &store.done, "--app-id", "shop"])
        .assert()
        .success()
        .stdout(contains(&store.done).and(contains("42")));
    celler(&["log", "show", &folder, "--from", "1", "--to", "1"])
        .assert()
        .success()
        .stdout(contains("position 1 ").and(contains("position 2 ").not()));
    let dumped = celler(&["dump", &folder]).output().unwrap();
    assert!(dumped.status.success());
    let text = String::from_utf8(dumped.stdout).unwrap();
    assert!(text.contains(&store.queued));
    for line in text.lines() {
        serde_json::from_str::<serde_json::Value>(line).unwrap();
    }
}

#[test]
fn celler_export_makes_a_database_that_the_sqlite_commands_read() {
    let store = store();
    let database = store.path("copy.db");
    let export = || {
        let folder = store.folder();
        celler(&["export", &folder, "--sqlite", &database, "--app-id", "shop"])
    };
    export()
        .assert()
        .success()
        .stdout(contains("Copied 2 runs"));
    on_shop("status", &[&store.done], &database)
        .assert()
        .success()
        .stdout(contains("SUCCESS").and(contains("42")));
    on_shop("list", &["--status", "REGISTERED"], &database)
        .assert()
        .success()
        .stdout(contains(&store.queued));
    // An export never writes into a database that is there.
    export().assert().code(1);
}

#[test]
fn celler_import_brings_the_runs_of_a_database_into_a_new_store() {
    let store = store();
    let (database, new) = (store.path("copy.db"), store.path("new.celler"));
    let folder = store.folder();
    celler(&["export", &folder, "--sqlite", &database, "--app-id", "shop"])
        .assert()
        .success();
    let import = |from: &str| {
        let mut import = celler(&["import", &new, "--app-id", "shop"]);
        import.env("RUSTVELLO_IMPORT_FROM", from);
        import
    };
    // An exported file has no queue, so it does not say how urgent a run is.
    import(&database)
        .assert()
        .code(1)
        .stderr(contains("--priority"));
    let mut with_priority = import(&database);
    with_priority.args(["--priority", "*=0"]);
    with_priority.assert().success().stdout(
        contains("2 runs of the app shop")
            .and(contains("1 runs wait in their queues"))
            .and(contains(format!("celler_url=\"auto:{new}\""))),
    );
    on_shop("status", &[&store.done], &new)
        .assert()
        .success()
        .stdout(contains("SUCCESS").and(contains("42")));
    on_shop("list", &["--status", "REGISTERED"], &new)
        .assert()
        .success()
        .stdout(contains(&store.queued));
    celler(&["verify", &new]).assert().success();

    // Nothing is written over what is there.
    import(&database)
        .assert()
        .code(1)
        .stderr(contains("not an empty folder"));
    for address in ["amqp://shop:hidden@mq", "host=db password=hidden"] {
        import(address)
            .assert()
            .code(1)
            .stderr(contains("hidden").not().and(contains("mongodb://")));
    }
    import(&store.path("other.db"))
        .assert()
        .code(1)
        .stderr(contains("no file"));
}

/// `rustvello celler serve` on a free port.
#[cfg(unix)]
struct Served {
    process: std::process::Child,
    address: String,
}

#[cfg(unix)]
impl Served {
    fn start(args: &[&str]) -> Self {
        use std::io::{BufRead, BufReader};

        let mut process = std::process::Command::new(assert_cmd::cargo::cargo_bin("rustvello"))
            .args(["celler", "serve", "--listen", "127.0.0.1:0"])
            .args(args)
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let output = BufReader::new(process.stdout.take().unwrap());
        let address = output
            .lines()
            .map_while(Result::ok)
            .find_map(|line| Some(line.split_once("listens on ")?.1.to_owned()))
            .expect("the keeper did not start");
        Self { process, address }
    }

    /// SIGTERM, as a service manager sends it; its exit code.
    fn terminate(mut self) -> Option<i32> {
        let id = self.process.id().to_string();
        let sent = std::process::Command::new("kill").arg(id).status().unwrap();
        assert!(sent.success());
        self.process.wait().unwrap().code()
    }
}

#[cfg(unix)]
impl Drop for Served {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

#[cfg(unix)]
#[test]
fn celler_keeper_answers_others_and_ends_when_it_is_told_to() {
    let store = store();
    let secret = store.path("secret");
    std::fs::write(&secret, "open sesame\n").unwrap();
    let keeper = Served::start(&["--folder", &store.folder(), "--secret-file", &secret]);
    let address = format!("celler://{}", keeper.address);

    celler(&["status", &address, "--secret-file", &secret])
        .assert()
        .success()
        .stdout(contains("writer").and(contains("App shop")));
    // Without the secret nobody gets an answer.
    celler(&["status", &address]).assert().failure();
    on_shop("cancel", &[&store.queued], &address)
        .env("RUSTVELLO_CELLER_SECRET", "open sesame")
        .assert()
        .success()
        .stdout(contains("cancelled"));

    // The folder has one process at a time; reading its files is allowed.
    on_shop("purge", &["--yes"], &store.folder())
        .assert()
        .code(1)
        .stderr(contains("rustvello celler serve"));
    on_shop("status", &[&store.queued], &store.folder())
        .assert()
        .success()
        .stdout(contains("CANCELLED"));

    assert_eq!(keeper.terminate(), Some(0));
    on_shop("status", &[&store.done], &store.folder())
        .assert()
        .success()
        .stdout(contains("42"));
}
