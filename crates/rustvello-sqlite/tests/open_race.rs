//! Processes that open the same new database file at the same moment.

use std::path::Path;
use std::process::{Command, Stdio};

use rustvello_sqlite::db::Database;

const ROUNDS: usize = 15;
const PROCESSES: usize = 6;

/// The other processes: wait for the start signal, then open the file.
#[test]
fn open_child() {
    let Ok(dir) = std::env::var("RUSTVELLO_OPEN_RACE_DIR") else {
        return;
    };
    let dir = Path::new(&dir);
    std::fs::write(dir.join(format!("ready-{}", std::process::id())), "").unwrap();
    while !dir.join("start").exists() {
        std::hint::spin_loop();
    }
    Database::open(dir.join("new.db"), "race").unwrap();
}

#[test]
fn processes_opening_the_same_new_file_all_succeed() {
    for round in 0..ROUNDS {
        let dir = tempfile::tempdir().unwrap();
        let children: Vec<_> = (0..PROCESSES)
            .map(|_| {
                Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", "open_child", "--nocapture"])
                    .env("RUSTVELLO_OPEN_RACE_DIR", dir.path())
                    .stdout(Stdio::null())
                    .stderr(Stdio::piped())
                    .spawn()
                    .unwrap()
            })
            .collect();
        while std::fs::read_dir(dir.path()).unwrap().count() < PROCESSES {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        std::fs::write(dir.path().join("start"), "").unwrap();
        for child in children {
            let output = child.wait_with_output().unwrap();
            assert!(
                output.status.success(),
                "round {round}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
}
