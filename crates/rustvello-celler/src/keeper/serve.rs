//! A keeper process: a store in a folder that others reach over the network.
//!
//! Without a referee it is one store on one disk ([`FolderStore`]) with a
//! listening side; with one it is a member of a group.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use rustvello_celler_log::disk::Disk;
use rustvello_celler_repl::Referee;
use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};
use rustvello_core::observability::EventEmitter;
use tokio::runtime::Runtime;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use super::canary::Canary;
use super::clock::{machine_clocks, steady};
use super::copy::store_folder;
use super::folder_store::{blocking, raise_format, FolderStore};
use super::ground::real_disk;
use super::http::{self, Http};
use super::member::{referee_of, Member};
use super::seats::{while_it_starts, Listens, SeatDesk};
use super::settings::KeeperSettings;
use super::status::{KeeperRole, KeeperStatus, PlaceStatus};
use super::story::Diary;
use crate::auto::Announced;
use crate::link::Door;
use crate::net::server::{listen, Clients, Place, Served, Server, Turn};
use crate::net::{AdminAsk, Secret};

/// How long a keeper that is dropped is waited for.
const LETS_GO: Duration = Duration::from_secs(2);

/// Starts keepers.
pub struct Keeper;

/// What runs behind a [`KeeperHandle`].
#[async_trait]
pub(crate) trait Runs: Send + Sync {
    fn status(&self) -> KeeperStatus;
    /// Why it stopped by itself.
    fn stopped(&self) -> Option<String>;
    /// Whether its own threads go on, or why a new start of the process would
    /// help. Answers at once.
    fn alive(&self) -> Result<(), String>;
    /// Hand the work over, finish what was accepted, give the folder back.
    async fn stop(&self) -> RustvelloResult<()>;
    /// End now; whatever is in flight is found again at the next start.
    fn abandon(&self);
    #[cfg(test)]
    fn member(&self) -> Option<&Member> {
        None
    }
}

/// What a keeper shows besides its store.
pub(crate) struct Beside {
    clients: Clients,
    canary: Arc<Canary>,
}

impl Beside {
    pub fn show(&self, page: &mut KeeperStatus) {
        page.clients = *self.clients.borrow() as u64;
        if page.role == KeeperRole::Writer {
            self.canary.show(page, steady());
        }
    }
}

/// A keeper that runs in this process until it is stopped or dropped. Dropping
/// it is like a crash; it blocks for a moment, until the folder is free.
pub struct KeeperHandle {
    address: String,
    metrics_address: Option<String>,
    runs: Arc<dyn Runs>,
    clients: Clients,
    /// How long it stays without clients.
    linger: Option<Duration>,
    announced: Option<Arc<Announced>>,
    diary: Arc<Diary>,
    gone: CancellationToken,
    runtime: Option<Runtime>,
}

impl Keeper {
    /// Open or make the folder, listen, and serve.
    pub async fn start(settings: KeeperSettings) -> RustvelloResult<KeeperHandle> {
        Self::start_watched(settings, None).await
    }

    /// The same. What happens to this keeper, and how it does, also goes to `out`,
    /// which must not wait for anything: see
    /// [`rustvello_core::observability::BoundedAsyncEmitter`].
    pub async fn start_watched(
        settings: KeeperSettings,
        out: Option<Arc<dyn EventEmitter>>,
    ) -> RustvelloResult<KeeperHandle> {
        let named = settings.clone();
        let referee = blocking(move || referee_of(&named)).await??;
        Self::start_with(settings, referee, real_disk(), out).await
    }

    /// With a disk of the caller's, for tests.
    #[doc(hidden)]
    pub async fn start_with_disk(
        settings: KeeperSettings,
        disk: Arc<dyn Disk>,
    ) -> RustvelloResult<KeeperHandle> {
        let named = settings.clone();
        let referee = blocking(move || referee_of(&named)).await??;
        Self::start_with(settings, referee, disk, None).await
    }

    /// With a referee and a disk of the caller's.
    #[cfg(test)]
    pub(crate) async fn start_on_disk(
        settings: KeeperSettings,
        referee: Option<Arc<dyn Referee>>,
        disk: Arc<dyn Disk>,
    ) -> RustvelloResult<KeeperHandle> {
        Self::start_with(settings, referee, disk, None).await
    }

    async fn start_with(
        settings: KeeperSettings,
        referee: Option<Arc<dyn Referee>>,
        disk: Arc<dyn Disk>,
        out: Option<Arc<dyn EventEmitter>>,
    ) -> RustvelloResult<KeeperHandle> {
        let secret = settings.secret()?;
        if referee.is_none() {
            // Nobody may believe in a second copy that is not there.
            for (name, set) in [
                ("bucket", settings.bucket.is_some()),
                ("start_from", settings.start_from.is_some()),
            ] {
                if set {
                    return Err(RustvelloError::Configuration {
                        message: format!(
                            "the setting `{name}` is for a group of keepers and needs a referee"
                        ),
                    });
                }
            }
        } else if settings.linger_seconds.is_some() {
            return Err(RustvelloError::Configuration {
                message: "`linger_seconds` is for one keeper without a referee: a keeper of a \
                          group holds a copy, also when it has no clients"
                    .into(),
            });
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads())
            .thread_name("celler-net")
            .enable_all()
            .build()
            .map_err(|error| RustvelloError::Infrastructure {
                kind: InfraErrorKind::Other,
                message: format!("no threads for the network: {error}"),
                source: Some(Box::new(error)),
            })?;
        let gone = CancellationToken::new();
        let clients = Clients::new(watch::Sender::new(0));
        let linger = settings.linger_seconds.map(Duration::from_secs);
        let announce = settings
            .announce
            .clone()
            .map(|path| (path, settings.folder.clone()));
        let count = Arc::clone(&clients);
        let start = Self::start_on(
            &runtime,
            settings,
            secret,
            (referee, disk),
            count,
            out,
            gone.clone(),
        );
        match start.await {
            Ok((address, metrics_address, runs, diary)) => {
                let mut keeper = KeeperHandle {
                    address,
                    metrics_address,
                    runs,
                    clients,
                    linger,
                    announced: None,
                    diary,
                    gone,
                    runtime: Some(runtime),
                };
                if let Some((path, folder)) = announce {
                    keeper.announce(path, folder).await?;
                }
                Ok(keeper)
            }
            Err(error) => {
                gone.cancel();
                runtime.shutdown_background();
                Err(error)
            }
        }
    }

    async fn start_on(
        runtime: &Runtime,
        settings: KeeperSettings,
        secret: Secret,
        (referee, disk): (Option<Arc<dyn Referee>>, Arc<dyn Disk>),
        clients: Clients,
        out: Option<Arc<dyn EventEmitter>>,
        gone: CancellationToken,
    ) -> RustvelloResult<(String, Option<String>, Arc<dyn Runs>, Arc<Diary>)> {
        // Listen first: a wrong address shows before a long load.
        let listener = {
            let (address, secret) = (settings.listen.clone(), secret.clone());
            runtime
                .spawn(async move { listen(&address, &secret).await })
                .await
                .map_err(ended)??
        };
        let real = listener.local_addr().map_err(no_address)?;
        // Before the load too: the probes get an answer from the first moment on.
        let http = Http::new();
        let mut metrics = None;
        if let Some(address) = settings.metrics_listen.clone() {
            let listener = runtime
                .spawn(async move { http::listen(&address).await })
                .await
                .map_err(ended)??;
            metrics = Some(listener.local_addr().map_err(no_address)?.to_string());
            runtime.spawn(Arc::clone(&http).run(listener, gone.clone()));
        }
        let address = settings.address.clone().unwrap_or_else(|| real.to_string());
        let diary = Diary::new(&address, &settings.folder, machine_clocks(), out);
        http.tell(Arc::clone(&diary));
        let canary = Arc::<Canary>::default();
        let beside = Beside {
            clients: Arc::clone(&clients),
            canary: Arc::clone(&canary),
        };
        if let Some(referee) = referee {
            let own = address.parse::<std::net::SocketAddr>();
            if own.is_ok_and(|own| own.ip().is_unspecified()) {
                return Err(RustvelloError::Configuration {
                    message: format!(
                        "other keepers cannot reach this one at {address}: set `address` to a \
                         name or an address of this machine"
                    ),
                });
            }
            // The others may need its vote before the store here is open.
            let seat = SeatDesk::of(&settings, &address)?;
            let listens = Listens {
                listener,
                address: address.clone(),
                secret: secret.clone(),
                clients: Arc::clone(&clients),
            };
            let start = {
                let (secret, handle) = (secret.clone(), runtime.handle().clone());
                let start =
                    move || Member::start(settings, address, secret, referee, handle, disk, beside);
                async { blocking(start).await.and_then(|member| member) }
            };
            let started = while_it_starts(seat.as_ref(), listens, runtime, &gone, start);
            let (member, listener) = started.await?;
            let watched: Arc<dyn Served> = Arc::<Member>::clone(&member);
            diary.start(&watched, secret.clone(), runtime.handle(), &gone);
            runtime.spawn(canary.run(Arc::downgrade(&watched), gone.clone()));
            let served = Arc::<Member>::clone(&member);
            let server = Server::with_seat(served, secret, clients, seat);
            runtime.spawn(server.run(listener, gone));
            http.watch(Arc::<Member>::clone(&member));
            return Ok((real.to_string(), metrics, member, diary));
        }
        let store = {
            let settings = settings.clone();
            let folder = store_folder(&settings.folder);
            blocking(move || FolderStore::shared_on(disk, &folder, settings.store)).await??
        };
        let alone = Arc::new(Alone {
            store,
            address: address.clone(),
            kind: settings.kind,
            beside,
        });
        let watched: Arc<dyn Served> = Arc::<Alone>::clone(&alone);
        diary.start(&watched, secret.clone(), runtime.handle(), &gone);
        runtime.spawn(canary.run(Arc::downgrade(&watched), gone.clone()));
        let server = Server::new(Arc::<Alone>::clone(&alone), secret, clients);
        runtime.spawn(server.run(listener, gone));
        http.watch(Arc::<Alone>::clone(&alone));
        Ok((real.to_string(), metrics, alone, diary))
    }
}

fn threads() -> usize {
    std::thread::available_parallelism().map_or(4, |cores| cores.get().clamp(2, 8))
}

fn no_address(error: std::io::Error) -> RustvelloError {
    RustvelloError::connection_err(error.to_string())
}

fn ended(error: tokio::task::JoinError) -> RustvelloError {
    RustvelloError::Internal {
        message: format!("the start of the keeper stopped: {error}"),
    }
}

impl KeeperHandle {
    /// Where it really listens, also when the settings say port 0.
    pub fn address(&self) -> &str {
        &self.address
    }

    /// Where `/metrics`, `/livez` and `/readyz` are answered, when the settings
    /// ask for it.
    pub fn metrics_address(&self) -> Option<&str> {
        self.metrics_address.as_deref()
    }

    pub fn status(&self) -> KeeperStatus {
        self.runs.status()
    }

    #[cfg(test)]
    pub(crate) fn member(&self) -> &Member {
        self.runs.member().expect("a keeper of a group")
    }

    /// Say to the processes of this machine where this keeper is, for as long as it
    /// serves.
    async fn announce(&mut self, path: PathBuf, folder: PathBuf) -> RustvelloResult<()> {
        let address = self.address.clone();
        let announced = blocking(move || Announced::new(path, &address, &folder)).await??;
        if let Some(runtime) = &self.runtime {
            runtime.spawn(Announced::keep(Arc::downgrade(&announced)));
        }
        self.announced = Some(announced);
        Ok(())
    }

    /// Returns when no client was there for [`KeeperSettings::linger_seconds`], and
    /// never without that setting. Then nobody finds this keeper any more, and it
    /// is time to [`Self::stop`] it.
    pub fn idle(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let mut clients = self.clients.subscribe();
        let (linger, announced) = (self.linger, self.announced.clone());
        async move {
            let Some(linger) = linger else {
                return std::future::pending().await;
            };
            loop {
                // An error: the server has ended, so nobody comes any more.
                let _ = clients.wait_for(|all| *all == 0).await;
                let comes = async { clients.wait_for(|all| *all > 0).await.is_ok() };
                if tokio::time::timeout(linger, comes).await == Ok(true) {
                    continue;
                }
                let Some(announced) = announced.clone() else {
                    return;
                };
                let kept = Arc::clone(&announced);
                let goes = blocking(move || kept.goes(Duration::ZERO)).await;
                if goes.unwrap_or(false) {
                    if *clients.borrow() == 0 {
                        return;
                    }
                    // Somebody came at the last moment.
                    let _ = blocking(move || announced.stays()).await;
                } else {
                    // Somebody looks for it right now.
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    }

    /// Hand the work over to another keeper if there is one, finish what was
    /// accepted, and give the folder back.
    pub async fn stop(self) -> RustvelloResult<()> {
        if let Some(announced) = self.announced.clone() {
            // Who comes from now on waits until the folder is free.
            let _ = blocking(move || announced.goes(LETS_GO)).await;
        }
        self.diary.close().await;
        let done = self.runs.stop().await;
        self.gone.cancel();
        done
    }

    /// Returns when the keeper has stopped by itself, with the reason.
    pub async fn wait(&mut self) -> String {
        loop {
            if let Some(why) = self.runs.stopped() {
                return why;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

impl Drop for KeeperHandle {
    fn drop(&mut self) {
        self.gone.cancel();
        self.runs.abandon();
        if let Some(runtime) = self.runtime.take() {
            // An async task may not wait for a runtime, so it only is told.
            runtime.shutdown_background();
        }
        // Until its threads let go of the store: then the folder is free.
        let begin = Instant::now();
        while Arc::strong_count(&self.runs) > 1 && begin.elapsed() < LETS_GO {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

/// One store on one disk, served over the network.
struct Alone {
    store: Arc<FolderStore>,
    address: String,
    kind: String,
    beside: Beside,
}

#[async_trait]
impl Served for Alone {
    fn store(&self) -> Option<[u8; 16]> {
        self.store.store_files().reader().facts().store
    }

    fn keeper(&self) -> [u8; 16] {
        self.store.store_files().reader().id()
    }

    fn turn(&self, _copy: bool) -> Turn {
        // After it has stopped, the door itself says why.
        Turn::Here {
            door: Arc::<FolderStore>::clone(&self.store),
            age_ms: None,
        }
    }

    fn place(&self) -> Option<Place> {
        Some(Place {
            back: Arc::clone(self.store.back()),
            files: Arc::clone(self.store.store_files()),
            shared: Arc::clone(self.store.shared_state()),
            accepted: self.store.accepted(),
            ended: CancellationToken::new(),
        })
    }

    fn status(&self) -> KeeperStatus {
        let store = self.store.status();
        let id = super::hex(&self.keeper());
        let mut page = KeeperStatus {
            address: self.address.clone(),
            id: id.clone(),
            role: if self.store.healthy() {
                KeeperRole::Writer
            } else {
                KeeperRole::Stopped
            },
            lines: store.lines.clone(),
            epoch: 0,
            writer: Some(self.address.clone()),
            places: vec![PlaceStatus {
                id,
                address: self.address.clone(),
                kind: self.kind.clone(),
                position: Some(store.accepted),
                behind: Some(store.position.saturating_sub(store.accepted)),
            }],
            behind: 0,
            age_ms: None,
            referee: String::new(),
            version: env!("CARGO_PKG_VERSION").into(),
            store_id: self.store.store_id().to_string(),
            store,
            flow: self.store.flow(),
            silent_ms: self.store.shared_state().silent() / 1_000,
            ..KeeperStatus::default()
        };
        self.beside.show(&mut page);
        page
    }

    fn admin(&self, ask: AdminAsk) -> RustvelloResult<String> {
        match ask {
            AdminAsk::TakeOver { .. } | AdminAsk::AcceptLoss { .. } => Ok(
                "this keeper has no referee and no other places: there is nothing to take over"
                    .into(),
            ),
            AdminAsk::HandOver { .. } => Err(RustvelloError::Configuration {
                message: "this store has one place: there is no other keeper to hand it to".into(),
            }),
            AdminAsk::Finalize { note } => raise_format(&*self.store, &note),
        }
    }
}

#[async_trait]
impl Runs for Alone {
    fn status(&self) -> KeeperStatus {
        Served::status(self)
    }

    fn stopped(&self) -> Option<String> {
        self.store.stopped()
    }

    fn alive(&self) -> Result<(), String> {
        if let Some(why) = self.stopped() {
            return Err(why);
        }
        if self.store.shared_state().is_stuck() {
            return Err("the thread that decides the calls hangs".into());
        }
        Ok(())
    }

    async fn stop(&self) -> RustvelloResult<()> {
        let store = Arc::clone(&self.store);
        blocking(move || store.close()).await?
    }

    fn abandon(&self) {
        // The store closes itself with its last user.
    }
}
