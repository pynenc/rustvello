//! The layouts of the store: in memory, in a folder, on a disk that is simulated.

use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use rustvello_celler::body::Files;
use rustvello_celler::call::Job;
use rustvello_celler::keeper::clock::{machine_clocks, Clocks, Moment};
use rustvello_celler::keeper::status::StoreStatus;
use rustvello_celler::keeper::{Keeper, KeeperHandle};
use rustvello_celler::link::{Door, Heard, Remote, Wants};
use rustvello_celler::net::{Client, ClientSettings, Secret};
use rustvello_celler::state::State;
use rustvello_celler::{
    CellerBroker, CellerOrchestrator, CellerPayloadStore, CellerStateBackend, CellerTriggerStore,
    FolderStore, KeeperSettings, Link, MemoryStore, StoreSettings,
};
use rustvello_celler_log::disk::Disk;
use rustvello_celler_log::sim::SimDisk;
use rustvello_core::error::RustvelloResult;
use rustvello_test_suite::whole::WholeControl;

use super::disk::Watched;
use super::Backends;

/// The adapters of one app.
pub fn celler(link: Link) -> Backends {
    Backends::new(
        Arc::new(CellerBroker::new(link.clone())),
        Arc::new(CellerOrchestrator::new(link.clone())),
        Arc::new(CellerStateBackend::new(link.clone())),
        Arc::new(CellerTriggerStore::new(link.clone())),
        Arc::new(CellerPayloadStore::new(link)),
    )
}

/// A store and the ways to its apps.
pub enum Store {
    Here(Arc<dyn Door>),
    There(Arc<dyn Remote>),
}

impl Store {
    pub fn link(&self, app: &str) -> Link {
        match self {
            Self::Here(door) => Link::here(Arc::clone(door), app),
            Self::There(remote) => Link::there(Arc::clone(remote), app),
        }
    }

    /// The adapters of one app.
    pub fn shop(&self) -> Backends {
        celler(self.link("shop"))
    }
}

pub async fn memory() -> Store {
    Store::Here(Arc::new(MemoryStore::new()))
}

/// Small files and many snapshots, so that a test of a second goes through what a
/// store does in a week.
pub fn small() -> StoreSettings {
    StoreSettings {
        log_file_bytes: 64 << 10,
        snapshot_log_bytes: 128 << 10,
        keep_hours: 0,
        cache_bytes: 64 << 10,
        // Finished runs leave the memory at once: every read of them has to
        // find them in the files.
        cold_seconds: 0,
        cold_runs: 5,
        ..StoreSettings::default()
    }
}

/// A store in a folder of its own, which goes with it.
struct Kept {
    // Closed before the folder is removed.
    store: Arc<FolderStore>,
    _folder: tempfile::TempDir,
}

/// On the real file system, without the wait for its hardware: what a power cut
/// leaves is tested on a simulated disk.
pub async fn folder() -> Store {
    let folder = tempfile::TempDir::new().unwrap();
    let disk = Watched::new(false);
    let store = FolderStore::open_on(disk, folder.path(), small(), machine_clocks()).unwrap();
    Store::Here(Arc::new(Kept {
        store,
        _folder: folder,
    }))
}

#[async_trait]
impl Door for Kept {
    fn submit(&self, job: Box<dyn Job>) {
        self.store.submit(job);
    }
    fn files(&self) -> Arc<dyn Files> {
        self.store.files()
    }
    fn store_id(&self) -> Arc<str> {
        self.store.store_id()
    }
    fn work_seen(&self) -> u64 {
        self.store.work_seen()
    }
    async fn wait(&self, seen: u64, wants: &Wants, at_most: Duration) {
        self.store.wait(seen, wants, at_most).await;
    }
    async fn put_blob(&self, name: &str, bytes: Bytes) -> RustvelloResult<()> {
        self.store.put_blob(name, bytes).await
    }
    async fn room(&self) {
        self.store.room().await;
    }
    fn healthy(&self) -> bool {
        self.store.healthy()
    }
}

/// A client, and the keepers that it talks to.
struct Served {
    client: Arc<Client>,
    // Ended before the folder is removed.
    _keepers: Vec<KeeperHandle>,
    _folder: tempfile::TempDir,
}

/// Over TCP to a keeper in this process, on a disk as in [`folder`].
pub async fn network() -> Store {
    served(small()).await
}

pub async fn served(store: StoreSettings) -> Store {
    let folder = tempfile::TempDir::new().unwrap();
    let settings = KeeperSettings {
        folder: folder.path().join("store"),
        listen: "127.0.0.1:0".into(),
        store,
        ..KeeperSettings::default()
    };
    let keeper = Keeper::start_with_disk(settings, Watched::new(false));
    let keeper = keeper.await.unwrap();
    let addresses = vec![keeper.address().to_owned()];
    let client = Client::connect(addresses, Secret::none(), ClientSettings::default());
    Store::There(Arc::new(Served {
        client: client.await.unwrap(),
        _keepers: vec![keeper],
        _folder: folder,
    }))
}

/// As many keepers in this process, with a referee in a file, once all have
/// joined. They share the machine and its disk, which a real group never does.
pub async fn group(keepers: usize, store: StoreSettings) -> Store {
    let folder = tempfile::TempDir::new().unwrap();
    let mut running: Vec<KeeperHandle> = Vec::new();
    for n in 0..keepers {
        let settings = KeeperSettings {
            folder: folder.path().join(format!("keeper-{n}")),
            listen: "127.0.0.1:0".into(),
            referee: format!("file:{}", folder.path().join("referee.json").display()),
            store: store.clone(),
            ..KeeperSettings::default()
        };
        let keeper = Keeper::start_with_disk(settings, Watched::new(false));
        running.push(keeper.await.unwrap());
    }
    let began = Instant::now();
    while running
        .iter()
        .any(|keeper| keeper.status().places.len() < keepers)
    {
        assert!(began.elapsed() < Duration::from_secs(60), "not all join");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let addresses = running.iter().map(|keeper| keeper.address().to_owned());
    let client = Client::connect(
        addresses.collect(),
        Secret::none(),
        ClientSettings::default(),
    );
    Store::There(Arc::new(Served {
        client: client.await.unwrap(),
        _keepers: running,
        _folder: folder,
    }))
}

#[async_trait]
impl Remote for Served {
    async fn call(
        &self,
        app: Option<&str>,
        name: &'static str,
        writes: bool,
        call: Vec<u8>,
    ) -> RustvelloResult<Heard> {
        self.client.call(app, name, writes, call).await
    }
    fn store_id(&self) -> Arc<str> {
        self.client.store_id()
    }
    fn work_seen(&self) -> u64 {
        self.client.work_seen()
    }
    async fn wait(&self, seen: u64, wants: &Wants, at_most: Duration) {
        self.client.wait(seen, wants, at_most).await;
    }
    async fn put_blob(&self, name: &str, bytes: Bytes) -> RustvelloResult<()> {
        self.client.put_blob(name, bytes).await
    }
    async fn blob(&self, name: &str) -> RustvelloResult<Option<Bytes>> {
        self.client.blob(name).await
    }
    async fn healthy(&self) -> bool {
        self.client.healthy().await
    }
}

/// What the state finds wrong in its own books.
pub fn faults(state: &State) -> Option<String> {
    if let Err(fault) = state.audit() {
        return Some(fault);
    }
    (state.recount() != state.hash()).then(|| "the hash is not that of the rows".to_owned())
}

/// Clocks that a test can put forward.
#[derive(Clone, Default)]
pub struct Ahead(Arc<AtomicI64>);

impl Ahead {
    pub fn clocks(&self) -> Clocks {
        let (machine, ahead) = (machine_clocks(), Arc::clone(&self.0));
        Arc::new(move || {
            let now = machine();
            let ahead = ahead.load(Ordering::Relaxed);
            Moment {
                steady: now.steady + u64::try_from(ahead).unwrap_or(0),
                wall: now.wall + ahead,
            }
        })
    }

    /// The clocks go on by so much at once.
    pub fn later(&self, by: Duration) {
        let by = i64::try_from(by.as_micros()).unwrap_or(i64::MAX);
        self.0.fetch_add(by, Ordering::Relaxed);
    }
}

/// A machine whose power can go, with one store on its disk.
pub struct Machine {
    pub disk: SimDisk,
    settings: StoreSettings,
    ahead: Ahead,
    store: Mutex<Option<Arc<FolderStore>>>,
    /// The disk as the process sees it that runs now, or ran last.
    process: Mutex<Weak<dyn Disk>>,
    /// Where the store goes on without its disk; it outlives the store.
    memory: Option<tempfile::TempDir>,
}

impl Machine {
    /// With an empty disk and no store yet. When its power goes, its memory goes
    /// too: so here the store does not go on without its disk.
    pub fn new(seed: u64, settings: StoreSettings) -> Self {
        let settings = StoreSettings {
            refuge: false,
            ..settings
        };
        Self::on(seed, settings, None)
    }

    /// Only the disk loses its power, and the process ends: what was answered
    /// without the disk is in the shared memory.
    pub fn with_memory(seed: u64, settings: StoreSettings) -> Self {
        let memory = tempfile::TempDir::new().unwrap();
        let settings = StoreSettings {
            refuge: true,
            refuge_folder: Some(memory.path().to_owned()),
            // Nobody waits for this disk: it does not come back in this life.
            stall_ms: 40,
            ..settings
        };
        Self::on(seed, settings, Some(memory))
    }

    fn on(seed: u64, settings: StoreSettings, memory: Option<tempfile::TempDir>) -> Self {
        Self {
            disk: SimDisk::new(seed),
            settings,
            ahead: Ahead::default(),
            store: Mutex::new(None),
            process: Mutex::new(Weak::<rustvello_celler_log::disk::RealDisk>::new()),
            memory,
        }
    }

    fn held(&self) -> MutexGuard<'_, Option<Arc<FolderStore>>> {
        self.store.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn path() -> &'static Path {
        Path::new("/store")
    }

    /// Start the store, on what the disk has.
    pub fn start(&self) -> RustvelloResult<()> {
        let disk = self.disk.boot();
        *self.process.lock().unwrap() = Arc::downgrade(&disk);
        let store = FolderStore::open_on(
            disk,
            Self::path(),
            self.settings.clone(),
            self.ahead.clocks(),
        )?;
        *self.held() = Some(store);
        Ok(())
    }

    /// Stop the store as a program that ends.
    pub fn close(&self) -> RustvelloResult<()> {
        let store = self.held().take();
        store.map_or(Ok(()), |store| store.close())
    }

    /// The power goes: what was not synced is lost, or half there.
    pub fn power_cut(&self) {
        let store = self.held().take();
        self.disk.crash();
        // Its threads find that the disk is gone, and nobody waits for it.
        if let Some(store) = store {
            store.abandon();
        }
        if self.memory.is_some() {
            self.until_ended();
        }
    }

    /// Wait for the threads of the store that ran last. A process that has ended has
    /// none. Here a late one would write what it knows into the shared memory, over what
    /// the next process has there.
    pub fn until_ended(&self) {
        let process = self.process.lock().unwrap().clone();
        let begin = Instant::now();
        while process.strong_count() > 0 {
            assert!(
                begin.elapsed() < Duration::from_secs(60),
                "threads of an ended store"
            );
            std::thread::sleep(Duration::from_micros(200));
        }
    }

    /// Start on a disk that works. When this computer is busy, a call may take longer
    /// than this store waits for one; then again, as whoever watches a keeper does.
    pub fn start_at_last(&self) {
        for _ in 0..200 {
            match self.start() {
                Ok(()) => return,
                Err(error) if error.to_string().contains("no answer within") => self.power_cut(),
                Err(error) => panic!("{error}"),
            }
        }
        panic!("the store does not start");
    }

    /// The clocks of the machine go on by so much at once.
    pub fn later(&self, by: Duration) {
        self.ahead.later(by);
    }

    /// So much time goes by for the store too. It counts a second for each pause, however
    /// long that was, so there are no pauses here.
    pub async fn awake(&self, by: Duration) {
        let on = self.backends();
        for _ in 0..by.as_secs() {
            self.later(Duration::from_secs(1));
            on.control.get_active_runner_ids(1).await.unwrap();
        }
    }

    /// The same, and the store has done what was due every second.
    pub async fn pass(&self, by: Duration) -> StoreStatus {
        let on = self.backends();
        let until = self.store().status().wall_time + i64::try_from(by.as_micros()).unwrap();
        self.later(by);
        let begin = Instant::now();
        loop {
            // A call wakes the store. Its own work comes right after it.
            on.broker.count_invocations(None).await.unwrap();
            tokio::time::sleep(Duration::from_millis(1)).await;
            let status = self.store().status();
            if status.wall_time >= until {
                return status;
            }
            assert!(
                begin.elapsed() < Duration::from_secs(10),
                "the store does nothing by itself"
            );
        }
    }

    pub fn store(&self) -> Arc<FolderStore> {
        self.held().clone().expect("the store runs")
    }

    pub fn backends(&self) -> Backends {
        celler(Link::here(self.store(), "shop"))
    }

    /// What the store finds wrong in its own books.
    pub fn faults(&self) -> Option<String> {
        let looked = self.store().look(faults);
        looked.unwrap_or_else(|error| Some(error.to_string()))
    }
}
