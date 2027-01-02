//! This test program once more, as a process that a test may kill or stop.

use std::io::{BufRead, BufReader, Read};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// How long a test waits for something that has to happen, also on a busy machine.
pub const AT_MOST: Duration = Duration::from_secs(60);
/// A line that begins so tells where a keeper listens.
const ADDRESS: &str = "@address ";

pub struct Program(Child);

impl Program {
    /// Run one test of this program, which reads the settings from its
    /// environment.
    pub fn start(test: &str, settings: &[(&str, &str)]) -> Self {
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture"])
            .envs(settings.iter().copied())
            // Open as long as the test lives.
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        Self(child)
    }

    pub fn output(&mut self) -> impl Read + Send + 'static {
        self.0.stdout.take().unwrap()
    }

    /// Wait until the keeper in the program listens. The answer: where.
    pub fn address(&mut self) -> String {
        let mut lines = BufReader::new(self.output()).lines().map_while(Result::ok);
        let address = lines
            .find_map(|line| Some(line.split_once(ADDRESS)?.1.trim().to_owned()))
            .expect("the keeper starts");
        // Read on: after a minute the test harness of the program says that it still
        // runs, and ends it when nobody can hear that.
        std::thread::spawn(move || lines.for_each(drop));
        address
    }

    /// Dead at once, wherever it is.
    pub fn end(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }

    /// It stands still, with its connections open, until [`Self::go_on`].
    pub fn stand_still(&self) {
        self.signal("-STOP");
    }

    pub fn go_on(&self) {
        self.signal("-CONT");
    }

    /// As [`Self::stand_still`], until the answer is dropped or this program is gone,
    /// however it went: a process that stands still does not see that itself.
    pub fn held(&self) -> Held {
        let hold = "kill -STOP \"$1\"; read -r _; kill -CONT \"$1\"";
        let holder = Command::new("sh")
            .args(["-c", hold, "hold", &self.0.id().to_string()])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn();
        Held(holder.unwrap())
    }

    pub fn id(&self) -> u32 {
        self.0.id()
    }

    /// Whether it ended by itself.
    pub fn has_ended(&mut self) -> bool {
        matches!(self.0.try_wait(), Ok(Some(_)))
    }

    /// Tell it to stop, as an operator or Kubernetes does. The answer: how long it took to
    /// end by itself, or `None` when it was still there after `at_most`.
    pub fn stops(&mut self, at_most: Duration) -> Option<Duration> {
        let (took, end) = self.ends(at_most)?;
        assert!(end.success(), "it ended with {end}");
        Some(took)
    }

    /// As [`Self::stops`], also for one that may be told before it can hear it.
    pub fn ends(&mut self, at_most: Duration) -> Option<(Duration, ExitStatus)> {
        self.signal("-TERM");
        let told = Instant::now();
        while told.elapsed() < at_most {
            if let Some(end) = self.0.try_wait().unwrap() {
                return Some((told.elapsed(), end));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        None
    }

    /// The process is a child that nobody waited for, so its number is its own.
    fn signal(&self, signal: &str) {
        let sent = Command::new("kill")
            .args([signal, &self.0.id().to_string()])
            .status();
        assert!(sent.unwrap().success());
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        self.end();
    }
}

/// A process that stands still. Drop it to let the process go on.
pub struct Held(Child);

impl Drop for Held {
    fn drop(&mut self) {
        drop(self.0.stdin.take());
        let _ = self.0.wait();
    }
}

/// For the program: end when the test that started it is gone, however it went.
pub fn end_with_the_test() {
    std::thread::spawn(|| {
        let _ = std::io::stdin().read_to_end(&mut Vec::new());
        std::process::exit(0);
    });
}

/// What a program with a keeper says when it listens.
pub fn say_address(address: &str) {
    println!("{ADDRESS}{address}");
}

/// Says that it is over, also when a check fails: the clients would never end.
pub struct AtTheEnd<'a>(pub &'a AtomicBool);

impl Drop for AtTheEnd<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

pub fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}
