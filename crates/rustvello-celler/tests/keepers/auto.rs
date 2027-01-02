//! `auto:<folder>`: processes that open the same folder share one keeper, and none
//! of them was told about it. The keeper is a process of this test program.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use crate::common::layouts::{celler, small};
use crate::common::program::{end_with_the_test, runtime, say_address, Program, AT_MOST};
use crate::common::work::submission;
use rustvello_celler::auto::{announced, keeper_main};
use rustvello_celler::{open, AutoSettings, Link, OpenOptions};
use rustvello_core::error::RustvelloResult;
use tempfile::TempDir;

const FOLDER: &str = "CELLER_AUTO_FOLDER";
/// Long enough for a slow machine, and the end of a keeper that a test lost sight of.
const LINGER: u64 = 3;

/// The process that is started as the keeper. As a test of its own it does nothing.
#[test]
fn a_program_that_is_its_own_keeper() {
    keeper_main();
}

/// A process that uses the store. As a test of its own it does nothing.
#[test]
fn a_program_that_opens_the_store() {
    let Ok(folder) = std::env::var(FOLDER) else {
        return;
    };
    end_with_the_test();
    runtime().block_on(async {
        let link = opened(Path::new(&folder), LINGER).await.unwrap();
        say_address(&link.domain());
        std::future::pending::<()>().await;
    });
}

fn this_program() -> Vec<String> {
    let program = std::env::current_exe().unwrap();
    // After `--` the test harness takes the settings for names of tests.
    let test = [
        "--exact",
        "auto::a_program_that_is_its_own_keeper",
        "--nocapture",
        "--",
    ];
    let mut all = vec![program.to_str().unwrap().to_owned()];
    all.extend(test.map(str::to_owned));
    all
}

async fn opened_by(program: Vec<String>, folder: &Path, linger: u64) -> RustvelloResult<Link> {
    let options = OpenOptions {
        store: small(),
        auto: AutoSettings {
            linger_seconds: linger,
            program,
            ..AutoSettings::default()
        },
        ..OpenOptions::default()
    };
    open(&format!("auto:{}", folder.display()), "shop", options).await
}

async fn opened(folder: &Path, linger: u64) -> RustvelloResult<Link> {
    opened_by(this_program(), folder, linger).await
}

/// A folder for a store. Its keeper ends with it, however the test went.
struct Place(TempDir);

impl Place {
    fn new() -> Self {
        Self(TempDir::new().unwrap())
    }

    fn folder(&self) -> PathBuf {
        self.0.path().join("store")
    }

    fn pid(&self) -> u32 {
        announced(&self.folder()).expect("a keeper is there").pid
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.folder().join("auto/keeper.log")).unwrap()
    }

    /// From now on its keeper and the program that started it are of an old version,
    /// for whoever reads about them.
    fn says_that_it_is_old(&self) {
        let path = self.folder().join("auto/keeper.json");
        let Ok(text) = std::fs::read(&path) else {
            return;
        };
        let mut said: serde_json::Value = serde_json::from_slice(&text).unwrap();
        for program in ["build", "started_by"] {
            assert!(said[program]["version"].is_string(), "{said}");
            said[program]["version"] = "0.0.1".into();
        }
        let new = path.with_extension("new");
        std::fs::write(&new, said.to_string()).unwrap();
        std::fs::rename(&new, &path).unwrap();
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        if let Some(keeper) = announced(&self.folder()) {
            signal("-KILL", keeper.pid);
        }
    }
}

/// `false`: there is no such process.
fn signal(signal: &str, pid: u32) -> bool {
    let sent = Command::new("kill")
        .args([signal, &pid.to_string()])
        .stderr(Stdio::null())
        .status();
    sent.unwrap().success()
}

/// The connections of this process go on meanwhile.
async fn wait_until(what: &str, is_so: impl Fn() -> bool) {
    let begin = Instant::now();
    while !is_so() {
        assert!(begin.elapsed() < AT_MOST, "{what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[test]
fn processes_that_open_a_new_folder_at_the_same_moment_get_one_keeper() {
    let place = Place::new();
    let folder = place.folder();
    let settings = [(FOLDER, folder.to_str().unwrap())];
    let mut programs: Vec<Program> = (0..4)
        .map(|_| Program::start("auto::a_program_that_opens_the_store", &settings))
        .collect();
    let stores: Vec<String> = programs.iter_mut().map(Program::address).collect();
    assert!(stores.iter().all(|store| *store == stores[0]), "{stores:?}");
    let log = place.log();
    assert_eq!(log.matches("listens on").count(), 1, "{log}");
    assert!(!log.contains("Error"), "{log}");
    // It is nobody's part: it goes on when those who started it are killed.
    let pid = place.pid();
    programs.iter_mut().for_each(Program::end);
    assert!(signal("-0", pid));
}

#[test]
fn a_client_goes_on_when_its_keeper_is_killed() {
    let place = Place::new();
    runtime().block_on(async {
        let link = opened(&place.folder(), LINGER).await.unwrap();
        let on = celler(link.clone());
        let submitted = submission();
        let run = submitted.invocation.invocation_id.clone();
        on.publication.submit(submitted).await.unwrap();
        for _ in 0..2 {
            let pid = place.pid();
            assert!(signal("-KILL", pid));
            wait_until("it is still there", || !signal("-0", pid)).await;
            on.control.get_invocation_status(&run).await.unwrap();
            assert_ne!(place.pid(), pid);
        }
    });
}

#[test]
fn a_keeper_ends_when_nobody_uses_it_and_the_next_one_has_its_data() {
    let place = Place::new();
    runtime().block_on(async {
        let link = opened(&place.folder(), 1).await.unwrap();
        let store = link.domain();
        let pid = place.pid();
        // It stays as long as somebody is there, also when they ask nothing.
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert!(link.healthy().await);
        assert_eq!(place.pid(), pid, "it ended under its client");
        drop(link);
        wait_until("the keeper stays without a client", || {
            announced(&place.folder()).is_none() && !signal("-0", pid)
        })
        .await;
        let link = opened(&place.folder(), 1).await.unwrap();
        assert_eq!(link.domain(), store);
        assert_ne!(place.pid(), pid);
    });
}

/// After an update of the application its new processes do not talk to the old
/// program for ever.
#[test]
fn the_keeper_of_an_older_program_gives_way_to_the_next_one() {
    let place = Place::new();
    runtime().block_on(async {
        let first = opened(&place.folder(), LINGER).await.unwrap();
        let on = celler(first.clone());
        let submitted = submission();
        let run = submitted.invocation.invocation_id.clone();
        on.publication.submit(submitted).await.unwrap();
        let pid = place.pid();
        let begin = Instant::now();
        while announced(&place.folder()).is_none_or(|there| there.pid == pid) {
            assert!(begin.elapsed() < AT_MOST, "the old keeper stays");
            // It writes the truth again every few seconds.
            place.says_that_it_is_old();
            let second = opened(&place.folder(), LINGER).await.unwrap();
            assert_eq!(second.domain(), first.domain());
        }
        // Who used the old one goes on with the new one.
        on.control.get_invocation_status(&run).await.unwrap();
        wait_until("the old keeper is still there", || !signal("-0", pid)).await;
        // And from here on it stays.
        let pid = place.pid();
        opened(&place.folder(), LINGER).await.unwrap();
        assert_eq!(place.pid(), pid);
    });
}

#[test]
fn a_keeper_that_does_not_start_says_why() {
    let place = Place::new();
    let script = "echo broken on purpose; exit 7";
    let program = ["/bin/sh", "-c", script].map(str::to_owned).to_vec();
    let refused = runtime().block_on(opened_by(program, &place.folder(), LINGER));
    let refused = refused.err().expect("it cannot start").to_string();
    assert!(refused.contains("broken on purpose"), "{refused}");
}
