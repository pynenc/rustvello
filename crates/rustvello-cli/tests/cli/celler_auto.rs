//! `rustvello celler up`, and the usual commands on `auto:<folder>`.

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

use predicates::prelude::PredicateBooleanExt;
use predicates::str::contains;

/// Dead when the test ends, however it went.
struct Keeper(Child);

impl Drop for Keeper {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn rustvello(args: &[&str]) -> assert_cmd::Command {
    let mut command = assert_cmd::Command::cargo_bin("rustvello").unwrap();
    command.args(args);
    command
}

#[test]
fn celler_commands_find_the_keeper_that_up_runs() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("tasks.celler");
    let folder = folder.to_str().unwrap();
    let url = format!("auto:{folder}");
    let up = Command::new(assert_cmd::cargo::cargo_bin("rustvello"))
        .args(["celler", "up", "--folder", folder])
        .stdout(Stdio::piped())
        .spawn();
    let mut keeper = Keeper(up.unwrap());
    let mut lines = BufReader::new(keeper.0.stdout.take().unwrap()).lines();
    let line = lines.next().expect("it starts").unwrap();
    assert!(line.contains("listens on 127.0.0.1:"), "{line}");

    rustvello(&["celler", "status", &url])
        .assert()
        .success()
        .stdout(contains("writer").and(contains("OK")));
    // A second one hears who is there, and the first one goes on.
    rustvello(&["celler", "up", "--folder", folder])
        .assert()
        .failure()
        .stderr(contains("runs already"));

    let pid = keeper.0.id().to_string();
    assert!(Command::new("kill")
        .args(["-TERM", &pid])
        .status()
        .unwrap()
        .success());
    assert!(keeper.0.wait().unwrap().success());
    // Without a keeper the folder itself is read, and none is started.
    rustvello(&["celler", "status", &url])
        .assert()
        .success()
        .stdout(contains("Folder:"));
}

#[test]
fn celler_up_for_several_machines_needs_a_secret() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().to_str().unwrap();
    let join = "127.0.0.1:1,192.0.2.1:1";
    rustvello(&["celler", "up", "--folder", folder, "--join", join])
        .env_remove("RUSTVELLO_CELLER_SECRET")
        .assert()
        .failure()
        .stderr(contains("RUSTVELLO_CELLER_SECRET"));
}
