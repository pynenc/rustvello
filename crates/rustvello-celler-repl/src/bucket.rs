//! A bucket as referee and as a place: every write is conditional (rule 23).
//!
//! What lies in it, under the prefix of its address:
//!
//! | Name | What | Written |
//! | --- | --- | --- |
//! | `referee` | the referee record and the name of the newest proven snapshot | only if unchanged |
//! | `log/start` | which epoch began the log, and after which frame | once |
//! | `log/<epoch>/<position>` | a run of frames, or the marker that closes the epoch | once |
//! | `files/<kind>/<name>/…` | snapshots, payloads and other files, in parts | once |
//! | `check/…`, `clock/…` | short-lived objects of the checks | once, then deleted |
//!
//! - [`BucketReferee`]: the first line.
//! - [`BucketLog`]: the log.
//! - [`Bucket`]: the connection, the files, and [`Bucket::prove_conditional`].
//!
//! Everything here blocks: call it from a thread that may wait. The requests
//! run on threads of the bucket's own, or on a runtime that the caller names.

mod files;
mod log;
mod referee;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::future::Future;
use std::ops::Range;
use std::sync::mpsc::sync_channel;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt};
use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use object_store::azure::MicrosoftAzureBuilder;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, PutMode, PutOptions, PutPayload, RetryConfig, UpdateVersion};
use tokio::runtime::{Handle, Runtime};
use tokio::time::timeout;
use uuid::Uuid;

pub use files::StoredFile;
pub use log::{BucketLog, Compared, Frames};
pub use referee::{BucketReferee, SnapshotPointer};

/// What can go wrong with a bucket.
#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum BucketError {
    /// No answer, and nothing was written.
    #[error("the bucket is away: {0}")]
    Away(String),
    /// The write may or may not have happened. Ask again with the same bytes.
    #[error("no clear answer from the bucket: {0}")]
    Unclear(String),
    /// A newer writer closed this epoch: nothing more of it becomes part of the log.
    #[error("the log was closed by the writer of epoch {by}")]
    Superseded { by: u64 },
    /// An object of this name with other content is there already.
    #[error("the bucket holds something else as {object}")]
    Taken { object: String },
    /// An object is not what was written.
    #[error("damage in the bucket, object {object}: {message}")]
    Damage { object: String, message: String },
    /// The log in the bucket has no frame at this position any more.
    #[error("the frame at {position} is not in the bucket: start from a snapshot")]
    Gone { position: u64 },
    /// The bucket's log and the writer's are not the same.
    #[error("the bucket's log and the writer's differ at frame {position}")]
    Differs { position: u64 },
    /// The bucket ignores or lacks conditional writes: no place and no referee.
    #[error("this bucket cannot be used, it does not keep conditions: {0}")]
    NotConditional(String),
    #[error("{0}")]
    Refused(String),
}

pub type BucketResult<T> = Result<T, BucketError>;

#[derive(Debug, Clone)]
pub struct BucketSettings {
    /// Time for one request.
    pub limit: Duration,
    /// How often a request is sent before it counts as failed.
    pub tries: u32,
    /// The wait before the second try; it doubles with each further one.
    pub pause: Duration,
    /// Size of the parts of a file.
    pub part_bytes: usize,
    /// How many objects are read at the same time.
    pub read_ahead: usize,
    /// Run the requests here (time and network have to be enabled on it)
    /// instead of on own threads.
    pub runtime: Option<Handle>,
}

impl Default for BucketSettings {
    fn default() -> Self {
        Self {
            limit: Duration::from_secs(10),
            tries: 5,
            pause: Duration::from_millis(100),
            part_bytes: 16 * 1024 * 1024,
            read_ahead: 16,
            runtime: None,
        }
    }
}

/// One bucket, or a folder in one.
pub struct Bucket {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    address: String,
    settings: BucketSettings,
    handle: Handle,
    /// `None` when the caller gave a runtime.
    own: Option<Runtime>,
}

/// An object that was read.
struct Found {
    bytes: Bytes,
    version: UpdateVersion,
}

/// One write that did not succeed.
enum PutFailed {
    /// The condition does not hold, or another write is on its way right now.
    Taken,
    /// Clearly not written.
    Refused(String),
    /// The bucket says it has no conditional writes.
    NoConditions,
    Unclear(String),
}

impl From<PutFailed> for BucketError {
    fn from(failed: PutFailed) -> Self {
        match failed {
            PutFailed::Taken => Self::Refused("the object was changed by somebody else".into()),
            PutFailed::Refused(text) => Self::Away(text),
            PutFailed::NoConditions => Self::NotConditional("it says so itself".into()),
            PutFailed::Unclear(text) => Self::Unclear(text),
        }
    }
}

impl Bucket {
    /// `s3://bucket/prefix`, `gs://bucket/prefix`, `az://container/prefix`.
    /// Region, keys and other endpoints come from the usual environment
    /// variables (`AWS_…`, `GOOGLE_…`, `AZURE_…`).
    ///
    /// `memory://name/prefix` is for tests: one memory per name and process.
    pub fn open(address: &str, settings: BucketSettings) -> BucketResult<Arc<Self>> {
        let wrong = || {
            BucketError::Refused(format!(
                "{address:?} is no bucket address: use s3://bucket/prefix, gs:// or az://"
            ))
        };
        let (scheme, rest) = address.split_once("://").ok_or_else(wrong)?;
        let (name, prefix) = rest.split_once('/').unwrap_or((rest, ""));
        if name.is_empty() {
            return Err(wrong());
        }
        // A hidden second try would meet the first one and report a clash that
        // is none. All tries are made here, where the object is read back.
        let retry = RetryConfig {
            max_retries: 0,
            ..RetryConfig::default()
        };
        let store: Result<Arc<dyn ObjectStore>, object_store::Error> = match scheme {
            "s3" => AmazonS3Builder::from_env()
                .with_bucket_name(name)
                .with_conditional_put(S3ConditionalPut::ETagMatch)
                .with_retry(retry)
                .build()
                .map(|store| Arc::new(store) as Arc<dyn ObjectStore>),
            "gs" => GoogleCloudStorageBuilder::from_env()
                .with_bucket_name(name)
                .with_retry(retry)
                .build()
                .map(|store| Arc::new(store) as Arc<dyn ObjectStore>),
            "az" => MicrosoftAzureBuilder::from_env()
                .with_container_name(name)
                .with_retry(retry)
                .build()
                .map(|store| Arc::new(store) as Arc<dyn ObjectStore>),
            "memory" => Ok(shared_memory(name)),
            _ => return Err(wrong()),
        };
        let store = store.map_err(|error| {
            BucketError::Refused(format!("{address} cannot be opened: {error}"))
        })?;
        Self::on(store, prefix, address, settings)
    }

    /// Use a store that is open already; `address` is only shown to people.
    pub fn on(
        store: Arc<dyn ObjectStore>,
        prefix: &str,
        address: &str,
        settings: BucketSettings,
    ) -> BucketResult<Arc<Self>> {
        let prefix = Path::parse(prefix)
            .map_err(|error| BucketError::Refused(format!("the prefix {prefix:?}: {error}")))?;
        let own = match &settings.runtime {
            Some(_) => None,
            None => Some(
                tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .thread_name("celler-bucket")
                    .enable_all()
                    .build()
                    .map_err(|error| {
                        BucketError::Refused(format!("no threads for the bucket: {error}"))
                    })?,
            ),
        };
        let handle = match (&settings.runtime, &own) {
            (Some(handle), _) => handle.clone(),
            (None, Some(own)) => own.handle().clone(),
            (None, None) => return Err(BucketError::Refused("no runtime".into())),
        };
        Ok(Arc::new(Self {
            store,
            prefix,
            address: address.trim_end_matches('/').to_owned(),
            settings,
            handle,
            own,
        }))
    }

    pub fn address(&self) -> &str {
        &self.address
    }

    /// Check that the bucket really refuses a second creation and a change
    /// with an old version, also when several arrive at once. A bucket that
    /// fails gives [`BucketError::NotConditional`] with what it did wrong. Run
    /// it at a start, at a takeover and daily.
    pub fn prove_conditional(&self) -> BucketResult<()> {
        let base = Uuid::new_v4().simple().to_string();
        let one = self.path(&["check", &base, "one"]);
        let race = self.path(&["check", &base, "race"]);
        let result = self.prove_alone(&one).and_then(|()| self.prove_race(&race));
        for name in [&one, &race] {
            // What stays behind is small and has a name of its own.
            if let Err(error) = self.delete(name) {
                tracing::debug!(object = %name, %error, "a check object was not deleted");
            }
        }
        result
    }

    /// One writer: each write that has to be refused is refused, and each that
    /// has to work works.
    fn prove_alone(&self, name: &Path) -> BucketResult<()> {
        const FIRST: Bytes = Bytes::from_static(b"first");
        const SECOND: Bytes = Bytes::from_static(b"second");
        const THIRD: Bytes = Bytes::from_static(b"third");
        let bad = |text: &str| Err(BucketError::NotConditional(text.into()));

        if self.create(name, &FIRST)?.is_some() {
            return bad("a new object came back with other bytes");
        }
        match self.insist(name, &SECOND, &PutMode::Create) {
            Ok(_) => return bad("it took a second creation of the same name"),
            Err(PutFailed::Taken) => {}
            Err(failed) => return Err(failed.into()),
        }
        let found = self.read_known(name)?;
        if found.bytes != FIRST {
            return bad("a creation that it refused changed the object");
        }
        let old = found.version;
        match self.insist(name, &SECOND, &PutMode::Update(old.clone())) {
            // After an unclear answer the first try may be what refuses the next.
            Ok(_) | Err(PutFailed::Taken) => {}
            Err(failed) => return Err(failed.into()),
        }
        if self.read_known(name)?.bytes != SECOND {
            return bad("it refused a change that named the right version");
        }
        match self.insist(name, &THIRD, &PutMode::Update(old)) {
            Ok(_) => return bad("it took a change that named an old version"),
            Err(PutFailed::Taken) => {}
            Err(failed) => return Err(failed.into()),
        }
        if self.read_known(name)?.bytes != SECOND {
            return bad("a change that it refused changed the object");
        }
        Ok(())
    }

    /// Several writers at once: at most one may be told that it won.
    fn prove_race(&self, name: &Path) -> BucketResult<()> {
        if self.race(name, &PutMode::Create)? > 1 {
            return Err(BucketError::NotConditional(
                "it told several writers at once that each created the same object".into(),
            ));
        }
        // Without a winner every answer was lost; there may be no object.
        let Some(found) = self.read(name)? else {
            return Err(BucketError::Unclear("no write of the check landed".into()));
        };
        if self.race(name, &PutMode::Update(found.version))? > 1 {
            return Err(BucketError::NotConditional(
                "it told several writers at once that each changed the same version".into(),
            ));
        }
        Ok(())
    }

    /// How many of eight writes at once are told that they won.
    fn race(&self, name: &Path, mode: &PutMode) -> BucketResult<usize> {
        let writes: Vec<_> = (0..8_u8)
            .map(|racer| {
                put(
                    Arc::clone(&self.store),
                    name.clone(),
                    Bytes::from(vec![racer; 16]),
                    mode.clone(),
                    self.settings.limit,
                )
            })
            .collect();
        self.run(async move {
            let answers = futures_util::future::join_all(writes).await;
            Ok(answers.iter().filter(|answer| answer.is_ok()).count())
        })
    }

    /// [`Self::put_once`] until the answer is clear.
    fn insist(&self, name: &Path, bytes: &Bytes, mode: &PutMode) -> Result<(), PutFailed> {
        let mut last = PutFailed::Unclear("nothing was tried".into());
        for turn in 0..self.settings.tries.max(1) {
            self.pause(turn);
            match self.put_once(name, bytes.clone(), mode.clone()) {
                Ok(_) => return Ok(()),
                Err(failed @ PutFailed::Unclear(_)) => last = failed,
                Err(failed) => return Err(failed),
            }
        }
        Err(last)
    }

    /// The bucket's clock in microseconds: the time it gives a new object.
    fn clock(&self) -> BucketResult<i64> {
        let name = self.path(&["clock", &Uuid::new_v4().simple().to_string()]);
        // One try: a second one could find the object of the first, whose time is
        // long over.
        let made = self.put_once(&name, Bytes::from_static(b"now"), PutMode::Create);
        let store = Arc::clone(&self.store);
        let (limit, object) = (self.settings.limit, name.clone());
        let time = made.map_err(BucketError::from).and_then(|_| {
            self.run(async move {
                match timeout(limit, store.head(&object)).await {
                    Ok(Ok(meta)) => Ok(meta.last_modified.timestamp_micros()),
                    Ok(Err(error)) => Err(BucketError::Away(error.to_string())),
                    Err(_) => Err(BucketError::Away(late(limit))),
                }
            })
        });
        if let Err(error) = self.delete(&name) {
            tracing::debug!(object = %name, %error, "a clock object was not deleted");
        }
        time
    }

    fn path(&self, parts: &[&str]) -> Path {
        parts
            .iter()
            .fold(self.prefix.clone(), |path, part| path.child(*part))
    }

    /// Wait before the try number `turn`; the first one does not wait.
    fn pause(&self, turn: u32) {
        if turn > 0 {
            std::thread::sleep(self.settings.pause * 2_u32.pow((turn - 1).min(8)));
        }
    }

    /// Carry out `work` on the bucket's threads and wait for it. This works on
    /// any thread, also on one of a runtime.
    fn run<T, F>(&self, work: F) -> BucketResult<T>
    where
        T: Send + 'static,
        F: Future<Output = BucketResult<T>> + Send + 'static,
    {
        let (tell, hear) = sync_channel(1);
        self.handle.spawn(async move {
            let _ = tell.send(work.await);
        });
        hear.recv()
            .unwrap_or_else(|_| Err(BucketError::Unclear("the bucket's threads ended".into())))
    }

    fn read(&self, name: &Path) -> BucketResult<Option<Found>> {
        self.run(get(
            Arc::clone(&self.store),
            name.clone(),
            self.settings.clone(),
        ))
    }

    /// Read an object that has to be there.
    fn read_known(&self, name: &Path) -> BucketResult<Found> {
        self.read(name)?.ok_or_else(|| BucketError::Damage {
            object: name.to_string(),
            message: "it was written and is not there".into(),
        })
    }

    /// A piece of an object; it may be shorter at the end of the object.
    fn read_range(&self, name: &Path, range: Range<u64>) -> BucketResult<Option<Bytes>> {
        let (store, settings, name) =
            (Arc::clone(&self.store), self.settings.clone(), name.clone());
        self.run(async move {
            let mut last = "nothing was tried".to_owned();
            for turn in 0..settings.tries.max(1) {
                wait(&settings, turn).await;
                match timeout(settings.limit, store.get_range(&name, range.clone())).await {
                    Ok(Ok(bytes)) => return Ok(Some(bytes)),
                    Ok(Err(object_store::Error::NotFound { .. })) => return Ok(None),
                    Ok(Err(error)) => last = error.to_string(),
                    Err(_) => last = late(settings.limit),
                }
            }
            Err(BucketError::Away(format!("{name}: {last}")))
        })
    }

    /// Several objects at the same time, in the order of `names`.
    fn read_all(&self, names: Vec<Path>) -> BucketResult<Vec<Option<Bytes>>> {
        let (store, settings) = (Arc::clone(&self.store), self.settings.clone());
        self.run(async move {
            futures_util::stream::iter(names)
                .map(|name| get(Arc::clone(&store), name, settings.clone()))
                .buffered(settings.read_ahead.max(1))
                .map_ok(|found| found.map(|found| found.bytes))
                .try_collect()
                .await
        })
    }

    /// Names and sizes of the objects under `folder`, after `after` if given.
    fn list(&self, folder: Path, after: Option<Path>) -> BucketResult<Vec<(Path, u64)>> {
        let (store, settings) = (Arc::clone(&self.store), self.settings.clone());
        self.run(async move {
            let mut last = "nothing was tried".to_owned();
            for turn in 0..settings.tries.max(1) {
                wait(&settings, turn).await;
                match list_once(&store, &folder, after.as_ref(), settings.limit).await {
                    Ok(names) => return Ok(names),
                    Err(text) => last = text,
                }
            }
            Err(BucketError::Away(format!("no list of {folder}: {last}")))
        })
    }

    /// An object that is not there is fine.
    fn delete(&self, name: &Path) -> BucketResult<()> {
        self.delete_all(vec![name.clone()])
    }

    fn delete_all(&self, names: Vec<Path>) -> BucketResult<()> {
        let (store, settings) = (Arc::clone(&self.store), self.settings.clone());
        self.run(async move {
            futures_util::stream::iter(names.into_iter().map(Ok::<_, BucketError>))
                .try_for_each_concurrent(settings.read_ahead.max(1), |name| {
                    let (store, limit) = (Arc::clone(&store), settings.limit);
                    async move {
                        match timeout(limit, store.delete(&name)).await {
                            Ok(Ok(()) | Err(object_store::Error::NotFound { .. })) => Ok(()),
                            Ok(Err(error)) => Err(BucketError::Unclear(error.to_string())),
                            Err(_) => Err(BucketError::Unclear(late(limit))),
                        }
                    }
                })
                .await
        })
    }

    /// One conditional write, sent once.
    fn put_once(
        &self,
        name: &Path,
        bytes: Bytes,
        mode: PutMode,
    ) -> Result<UpdateVersion, PutFailed> {
        let write = put(
            Arc::clone(&self.store),
            name.clone(),
            bytes,
            mode,
            self.settings.limit,
        );
        self.run(async move { Ok(write.await) })
            .unwrap_or_else(|error| Err(PutFailed::Unclear(error.to_string())))
    }

    /// Create an object, and find out what became of it when the answer does
    /// not say. `None`: the object is there with these bytes. Otherwise the
    /// bytes that are there instead.
    ///
    /// Trying again is safe: it is the same name and the same bytes, so a late
    /// first write can only be ours too.
    fn create(&self, name: &Path, bytes: &Bytes) -> BucketResult<Option<Bytes>> {
        let mut last = "nothing was tried".to_owned();
        let mut maybe_written = false;
        for turn in 0..self.settings.tries.max(1) {
            self.pause(turn);
            match self.put_once(name, bytes.clone(), PutMode::Create) {
                Ok(_) => return Ok(None),
                Err(PutFailed::Taken) => last = "the name is taken".into(),
                Err(PutFailed::Unclear(text)) => {
                    maybe_written = true;
                    last = text;
                }
                Err(PutFailed::Refused(text)) => {
                    last = text;
                    continue;
                }
                Err(failed @ PutFailed::NoConditions) => return Err(failed.into()),
            }
            match self.read(name) {
                Ok(Some(found)) if found.bytes == *bytes => return Ok(None),
                Ok(Some(found)) => return Ok(Some(found.bytes)),
                // Refused, and not there: another write was on its way.
                Ok(None) => {}
                Err(error) => {
                    maybe_written = true;
                    last = error.to_string();
                }
            }
        }
        let text = format!("{name}: {last}");
        Err(if maybe_written {
            BucketError::Unclear(text)
        } else {
            BucketError::Away(text)
        })
    }
}

impl Drop for Bucket {
    fn drop(&mut self) {
        // A plain drop would wait for the threads, which is not allowed on a
        // thread of another runtime.
        if let Some(own) = self.own.take() {
            own.shutdown_background();
        }
    }
}

impl std::fmt::Debug for Bucket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Bucket({})", self.address)
    }
}

/// One read of an object, tried again after an error.
async fn get(
    store: Arc<dyn ObjectStore>,
    name: Path,
    settings: BucketSettings,
) -> BucketResult<Option<Found>> {
    let mut last = "nothing was tried".to_owned();
    for turn in 0..settings.tries.max(1) {
        wait(&settings, turn).await;
        let asked = async {
            let answer = store.get(&name).await?;
            let version = UpdateVersion {
                e_tag: answer.meta.e_tag.clone(),
                version: answer.meta.version.clone(),
            };
            let bytes = answer.bytes().await?;
            Ok::<_, object_store::Error>(Found { bytes, version })
        };
        match timeout(settings.limit, asked).await {
            Ok(Ok(found)) => return Ok(Some(found)),
            Ok(Err(object_store::Error::NotFound { .. })) => return Ok(None),
            Ok(Err(error)) => last = error.to_string(),
            Err(_) => last = late(settings.limit),
        }
    }
    Err(BucketError::Away(format!("{name}: {last}")))
}

async fn list_once(
    store: &Arc<dyn ObjectStore>,
    folder: &Path,
    after: Option<&Path>,
    limit: Duration,
) -> Result<Vec<(Path, u64)>, String> {
    let mut objects = match after {
        Some(after) => store.list_with_offset(Some(folder), after),
        None => store.list(Some(folder)),
    };
    let mut names = Vec::new();
    loop {
        match timeout(limit, objects.try_next()).await {
            Ok(Ok(Some(meta))) => names.push((meta.location, meta.size)),
            Ok(Ok(None)) => return Ok(names),
            Ok(Err(error)) => return Err(error.to_string()),
            Err(_) => return Err(late(limit)),
        }
    }
}

async fn put(
    store: Arc<dyn ObjectStore>,
    name: Path,
    bytes: Bytes,
    mode: PutMode,
    limit: Duration,
) -> Result<UpdateVersion, PutFailed> {
    use object_store::Error;
    let write = store.put_opts(&name, PutPayload::from(bytes), PutOptions::from(mode));
    match timeout(limit, write).await {
        Ok(Ok(answer)) => Ok(UpdateVersion {
            e_tag: answer.e_tag,
            version: answer.version,
        }),
        Ok(Err(Error::AlreadyExists { .. } | Error::Precondition { .. })) => Err(PutFailed::Taken),
        Ok(Err(Error::NotImplemented | Error::NotSupported { .. })) => Err(PutFailed::NoConditions),
        Ok(Err(
            error @ (Error::PermissionDenied { .. }
            | Error::Unauthenticated { .. }
            | Error::NotFound { .. }
            | Error::InvalidPath { .. }
            | Error::UnknownConfigurationKey { .. }),
        )) => Err(PutFailed::Refused(error.to_string())),
        // Also a failed connection: the crate does not say which part failed.
        Ok(Err(error)) => Err(PutFailed::Unclear(error.to_string())),
        Err(_) => Err(PutFailed::Unclear(late(limit))),
    }
}

async fn wait(settings: &BucketSettings, turn: u32) {
    if turn > 0 {
        tokio::time::sleep(settings.pause * 2_u32.pow((turn - 1).min(8))).await;
    }
}

fn late(limit: Duration) -> String {
    format!("no answer within {} ms", limit.as_millis())
}

/// The memory behind `memory://name`.
fn shared_memory(name: &str) -> Arc<dyn ObjectStore> {
    static MEMORIES: OnceLock<Mutex<HashMap<String, Arc<InMemory>>>> = OnceLock::new();
    let mut memories = lock(MEMORIES.get_or_init(Mutex::default));
    Arc::clone(memories.entry(name.to_owned()).or_default()) as Arc<dyn ObjectStore>
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
