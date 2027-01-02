//! What the kill tests share: processes that die, the place where a case has its data,
//! many cases at once, and waiting for a condition.

use std::collections::HashMap;
use std::fmt::Debug;
use std::fs::File;
use std::future::Future;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{LazyLock, Once};
use std::time::{Duration, Instant};

use tokio::sync::Semaphore;
use tokio::task::{JoinSet, LocalSet};

/// How long a test waits for something that has to happen. Far more than it takes: the
/// tests share the machine, and a slow one is no fault.
pub const DEADLINE: Duration = Duration::from_secs(120);

/// How long a message that a worker received, and did not take, is left alone. A minute
/// for users; here others have it soon after the worker died.
pub const LEASE: Duration = Duration::from_secs(3);

pub const POLL: Duration = Duration::from_millis(10);

/// What the processes of a case are told, as variables of their environment.
const BACKEND: &str = "KILLS_BACKEND";
const LOCATION: &str = "KILLS_LOCATION";
const APP: &str = "KILLS_APP";
const DIR: &str = "KILLS_DIR";
const ROLE: &str = "KILLS_ROLE";

/// The command that starts this program again for one test of the same module, which is
/// the body of a process: `child!(step_kill_child)`. It takes the function and not its
/// name, because a name that no test has would run nothing and succeed.
macro_rules! child {
    ($test:ident) => {{
        let _: fn() = $test;
        $crate::common::this_program(module_path!(), stringify!($test))
    }};
}
pub(crate) use child;

/// See [`child`]. `module` is a `module_path!()`, which begins with the name of the
/// program; the name of a test does not.
pub fn this_program(module: &str, test: &str) -> Command {
    let (_program, module) = module.split_once("::").expect("a module of this program");
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", &format!("{module}::{test}"), "--nocapture"])
        .env("RUSTVELLO_GRACE_MS", LEASE.as_millis().to_string())
        // Open as long as the test lives; see `told`.
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    command
}

/// What the test told the process that runs this body, under this name. `None` in a
/// normal run of the program: then the body has nothing to do.
///
/// Such a process ends when its test is gone, however that went.
pub fn told(name: &str) -> Option<String> {
    static ENDS_WITH_THE_TEST: Once = Once::new();
    let told = std::env::var(name).ok()?;
    ENDS_WITH_THE_TEST.call_once(|| {
        std::thread::spawn(|| {
            let _ = std::io::copy(&mut std::io::stdin(), &mut std::io::sink());
            std::process::exit(1);
        });
    });
    Some(told)
}

/// In a process of a case: what it has to do.
pub fn role() -> String {
    std::env::var(ROLE).expect("a process of a case")
}

/// In a process of a case: the folder of the case. For the bodies of tasks.
pub fn dir() -> PathBuf {
    std::env::var(DIR).expect("a process of a case").into()
}

/// One durable line: a process that is killed after this has written it.
pub fn append(file: &Path, line: &str) {
    let mut file = File::options()
        .create(true)
        .append(true)
        .open(file)
        .unwrap();
    file.write_all(format!("{line}\n").as_bytes()).unwrap();
    file.sync_all().unwrap();
}

/// Lets the process stop at the failpoint `point`, or with the fault `error` fail there.
/// Each layer reads variables of its own, and only the one that has the point gets there.
pub fn fault_at(command: &mut Command, point: &str, fault: &str, barrier: &Path) {
    for layer in ["", "SQLITE_", "POSTGRES_", "MONGO_", "REDIS_"] {
        command
            .env(format!("RUSTVELLO_{layer}FAILPOINT"), point)
            .env(format!("RUSTVELLO_{layer}FAULT"), fault)
            .env(format!("RUSTVELLO_{layer}BARRIER_FILE"), barrier);
    }
}

/// A process of a test. It is killed when the test drops it.
pub struct Process {
    child: Child,
    /// The command with its variables, for a test that fails.
    what: String,
}

impl Process {
    pub fn start(command: &mut Command) -> Self {
        let child = command.spawn().unwrap();
        let what = format!("{command:?}");
        Self { child, what }
    }

    /// Nobody waited for it yet, so the number is its own.
    pub fn id(&self) -> u32 {
        self.child.id()
    }

    /// Whether it has ended by itself.
    pub fn has_ended(&mut self) -> bool {
        self.child.try_wait().unwrap().is_some()
    }

    /// Waits until the process says with the file `barrier` that it is at `point`.
    pub async fn reaches(&mut self, barrier: &Path, point: &str) {
        let start = Instant::now();
        while !barrier.exists() {
            assert!(!self.has_ended(), "ended before {point}: {}", self.what);
            assert!(
                start.elapsed() < DEADLINE,
                "never at {point}: {}",
                self.what
            );
            tokio::time::sleep(POLL).await;
        }
    }

    /// SIGKILL. It must hit a process that works: one that has ended proves nothing.
    pub fn kill(mut self) {
        assert!(!self.has_ended(), "ended before the kill: {}", self.what);
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }

    /// SIGKILL when it is at `point`. The next process can use the same `barrier`.
    pub async fn kill_at(mut self, barrier: &Path, point: &str) {
        self.reaches(barrier, point).await;
        self.kill();
        std::fs::remove_file(barrier).unwrap();
    }

    /// Waits until it has ended by itself, with success.
    pub async fn finish(mut self) {
        let start = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success(), "{status}: {}", self.what);
                return;
            }
            assert!(start.elapsed() < DEADLINE, "never ended: {}", self.what);
            tokio::time::sleep(POLL).await;
        }
    }
}

/// `kill` sends SIGKILL.
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Where one case has its data: an app of its own in a store, and a folder of its own.
pub struct Place {
    pub backend: String,
    /// The file or the server of the store.
    pub location: String,
    pub app_id: String,
    pub dir: PathBuf,
    /// Removes the folder when the case is over. The processes only use it.
    _owned: Option<tempfile::TempDir>,
}

impl Place {
    /// SQLite has no `server` to share, so its file is in the folder.
    pub fn new(backend: &str, server: Option<&str>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("kill.db");
        let id = uuid::Uuid::new_v4().simple().to_string();
        Self {
            backend: backend.to_owned(),
            location: server.map_or_else(|| file.to_str().unwrap().to_owned(), str::to_owned),
            app_id: format!("kill{}", &id[..12]),
            dir: dir.path().to_owned(),
            _owned: Some(dir),
        }
    }

    /// In a process of a case: its place. See [`told`].
    pub fn told() -> Option<Self> {
        Some(Self {
            backend: told(BACKEND)?,
            location: std::env::var(LOCATION).unwrap(),
            app_id: std::env::var(APP).unwrap(),
            dir: dir(),
            _owned: None,
        })
    }

    /// The file with which a process says that it is at its failpoint.
    pub fn barrier(&self) -> PathBuf {
        self.dir.join("barrier")
    }

    /// Starts a [`child`] in this place. It stops at `point`, if it gets there.
    pub fn start(&self, command: Command, role: &str, point: &str) -> Process {
        self.start_with(command, role, point, "pause")
    }

    /// With another `fault` than to stop.
    pub fn start_with(
        &self,
        mut command: Command,
        role: &str,
        point: &str,
        fault: &str,
    ) -> Process {
        command
            .env(BACKEND, &self.backend)
            .env(LOCATION, &self.location)
            .env(APP, &self.app_id)
            .env(DIR, &self.dir)
            .env(ROLE, role);
        fault_at(&mut command, point, fault, &self.barrier());
        Process::start(&mut command)
    }

    /// Starts a [`child`] and kills it at `point`.
    pub async fn kill_at(&self, command: Command, role: &str, point: &str) {
        let process = self.start(command, role, point);
        process.kill_at(&self.barrier(), point).await;
    }

    /// The app of this place. On every backend a message that a killed worker received,
    /// and did not take, comes back after [`LEASE`]: where that is no option of the
    /// backend, `RUSTVELLO_GRACE_MS` says it.
    #[cfg(any(
        feature = "sqlite",
        feature = "postgres",
        feature = "mongodb",
        feature = "mongodb3",
        feature = "redis",
        feature = "celler"
    ))]
    pub fn builder(&self) -> rustvello::builder::RustvelloBuilder {
        let (location, app_id) = (&*self.location, &*self.app_id);
        let builder = rustvello::prelude::Rustvello::builder().app_id(app_id);
        match &*self.backend {
            #[cfg(feature = "sqlite")]
            "sqlite" => {
                use rustvello::sqlite::{broker::SqliteBroker, db::Database};
                let db = Database::open(location, app_id).unwrap();
                let broker = SqliteBroker::new(std::sync::Arc::new(db));
                let broker = broker.with_reservation_lease(LEASE).unwrap();
                builder
                    .sqlite(location, app_id)
                    .broker(std::sync::Arc::new(broker))
            }
            #[cfg(feature = "postgres")]
            "postgres" => builder.postgres_with_options(
                location,
                app_id,
                rustvello::postgres::db::PostgresOptions {
                    // Generous budget: CI hosts may be loaded while schemas initialize.
                    operation_timeout_ms: 30_000,
                    delivery_lease_ms: LEASE.as_millis() as u64,
                    ..Default::default()
                },
            ),
            #[cfg(feature = "mongodb")]
            "mongodb" => builder.mongodb(location, "rvtest", app_id),
            #[cfg(feature = "mongodb3")]
            "mongo3" => builder.mongo3(location, "rvtest", app_id),
            #[cfg(feature = "redis")]
            "redis" => builder.redis_with_options(
                location,
                app_id,
                rustvello::redis::prelude::RedisOptions {
                    // Generous budget: many worker processes share one server.
                    connection_timeout_ms: 10_000,
                    operation_timeout_ms: 30_000,
                    delivery_lease_ms: LEASE.as_millis() as u64,
                    ..Default::default()
                },
            ),
            #[cfg(feature = "celler")]
            "celler" => builder.celler(location, app_id),
            other => panic!("unsupported backend {other}"),
        }
    }
}

/// The server of a backend, from the environment.
pub fn server(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("set {name} to a disposable server"))
}

/// Waits until `holds`.
pub async fn until(what: &str, holds: impl AsyncFnMut() -> bool) {
    assert!(comes(holds).await, "never: {what}");
}

/// The same for a test that has more to say when it does not come: whether it came.
pub async fn comes(mut holds: impl AsyncFnMut() -> bool) -> bool {
    let start = Instant::now();
    while !holds().await {
        if start.elapsed() > DEADLINE {
            return false;
        }
        tokio::time::sleep(POLL).await;
    }
    true
}

/// How many cases run at the same time, of all tests of the program together. Many also on
/// a small machine: the processes of a case mostly wait until a dead one is noticed.
static ROOM: LazyLock<Semaphore> = LazyLock::new(|| {
    let cores = std::thread::available_parallelism().map_or(1, usize::from);
    Semaphore::new(12.max(2 * cores))
});

/// Runs all cases, many of them at once. A case that fails does not end the others; the
/// test fails after the last one.
pub async fn at_once<C, F>(cases: impl IntoIterator<Item = C>, run: impl Fn(C) -> F)
where
    C: Debug,
    F: Future<Output = ()> + 'static,
{
    let local = LocalSet::new();
    let mut running = JoinSet::new();
    let mut names = HashMap::new();
    for case in cases {
        let name = format!("{case:?}");
        let case = run(case);
        let started = running.spawn_local_on(
            async move {
                let _room = ROOM.acquire().await.unwrap();
                case.await;
            },
            &local,
        );
        names.insert(started.id(), name);
    }
    assert!(!names.is_empty(), "no cases");
    let failed = local.run_until(async {
        let mut failed = Vec::new();
        while let Some(ended) = running.join_next().await {
            if let Err(error) = ended {
                failed.extend(names.remove(&error.id()));
            }
        }
        failed
    });
    let failed = failed.await;
    assert!(
        failed.is_empty(),
        "{} cases failed, with the messages above: {failed:#?}",
        failed.len()
    );
}
