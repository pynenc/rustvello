//! The payload layer: where every stored value goes, and how it comes back.
//!
//! Every value Rustvello stores for a task (arguments, results, retry
//! carries, workflow data) passes through one [`PayloadManager`] before a
//! backend sees it:
//!
//! - below [`PayloadConfig::inline_threshold`] it stays inline in its record;
//! - at or above it, it is compressed (Zstandard, when that makes it
//!   smaller), named by the SHA-256 of its text, written once to the
//!   [`PayloadStore`], and the record keeps a [`PayloadRef`];
//! - above [`PayloadConfig::max_payload_size`] it is refused before anything
//!   is written ([`RustvelloError::PayloadTooLarge`]).
//!
//! # Lifecycle
//!
//! A stored value is kept while a **holder** uses it. Holders are invocation
//! ids (an invocation holds its arguments, result and carry; a workflow root
//! also holds its workflow data) plus [`PINNED_HOLDER`] for values written
//! by key ([`PayloadManager::put_keyed`]), which only a full purge removes.
//!
//! The order of writes never loses a value a record refers to:
//!
//! 1. [`PayloadManager::seal`] writes the value (or, when it exists, refreshes
//!    its "last used" time);
//! 2. [`PayloadManager::hold`] records the owner (an invocation id) that will
//!    refer to it ([`PayloadManager::seal_for`] and
//!    [`PayloadManager::seal_call_for`] do 1 and 2);
//! 3. the caller writes the record that holds the reference.
//!
//! [`PayloadManager::release`] drops an owner's holds when it is purged, and
//! [`PayloadManager::sweep`] deletes values that nobody holds and that were
//! not used for [`PayloadConfig::sweep_grace_secs`]. A crash between 1 and 2
//! leaves a value with no holder, which the sweep removes after the grace
//! period. A crash between 2 and 3 keeps the value until its owner's id is
//! released (or a full purge): a small leak, never a lost value.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::config::PayloadConfig;
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::payload::{digest_of, Codec, Payload, PayloadRef};

use crate::error::{lock_err, RustvelloError, RustvelloResult};

/// Size of one stored chunk: 1 MiB. Backends split stored bytes into chunks
/// of this size (the last one shorter), so no single record or command moves
/// a whole large value.
pub const CHUNK_SIZE: usize = 1024 * 1024;

/// Holder of values written by key ([`PayloadManager::put_keyed`]); the sweep
/// never removes them, a full purge does.
pub const PINNED_HOLDER: &str = "__pinned__";

/// The stored bytes of one payload and their description.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StoredPayload {
    /// What was stored: digest (or key), sizes and codec.
    pub meta: PayloadRef,
    /// The stored, possibly compressed, bytes (`meta.stored_size` long).
    pub bytes: Vec<u8>,
}

/// Where stored payloads live. One implementation per backend.
///
/// Every implementation follows the same rules, checked by the shared
/// compliance suite (`rustvello-test-suite`, `payload_store`):
///
/// - **Chunks first, manifest last.** [`Self::put`] writes the bytes in
///   chunks of [`CHUNK_SIZE`], then one manifest record named by
///   `meta.digest`. A value exists only once its manifest exists, so a reader
///   never sees half a value.
/// - **Never rewrite.** When the manifest exists, `put` writes nothing but
///   the "last used" time. Nothing is ever deleted and written again.
/// - **Check on read.** [`Self::get`] fails with
///   [`RustvelloError::payload_corrupt`] when the manifest is missing or the
///   chunks found do not add up to `stored_size`.
/// - **Atomic sweep.** [`Self::sweep`] removes a payload only when, at the
///   moment of removal, it has no holder and its last-used time is before the
///   cutoff, so a concurrent `put` or `hold` always wins.
#[async_trait]
pub trait PayloadStore: Send + Sync {
    /// Store `bytes` (the stored form, `meta.stored_size` long) under
    /// `meta.digest`, unless it is already there; either way set its last-used
    /// time to now.
    async fn put(&self, meta: &PayloadRef, bytes: &[u8]) -> RustvelloResult<()>;

    /// The stored bytes of `digest`, checked complete.
    async fn get(&self, digest: &str) -> RustvelloResult<StoredPayload>;

    /// The description of `digest` without its bytes; `None` if absent.
    async fn meta(&self, digest: &str) -> RustvelloResult<Option<PayloadRef>>;

    /// Record that `holder` uses each of `digests`, and set their last-used
    /// time to now. Holding twice is the same as once.
    async fn hold(&self, holder: &str, digests: &[String]) -> RustvelloResult<()>;

    /// Remove `holder` from every payload it holds.
    async fn release(&self, holder: &str) -> RustvelloResult<()>;

    /// Delete every payload with no holder whose last-used time is before
    /// `used_before`. Returns how many were deleted.
    async fn sweep(&self, used_before: DateTime<Utc>) -> RustvelloResult<usize>;

    /// Delete every payload.
    async fn purge(&self) -> RustvelloResult<()>;

    /// Human-readable name of this implementation.
    fn backend_name(&self) -> &'static str {
        "Unknown"
    }

    /// Key-value statistics (for example payload count and stored bytes).
    async fn usage_stats(&self) -> Vec<(&'static str, String)> {
        Vec::new()
    }
}

/// Opened values kept in memory, bounded in bytes.
struct ByteCache {
    entries: lru::LruCache<String, Arc<str>>,
    bytes: usize,
    capacity: usize,
}

impl ByteCache {
    fn new(capacity: usize) -> Self {
        Self {
            entries: lru::LruCache::unbounded(),
            bytes: 0,
            capacity,
        }
    }

    fn get(&mut self, digest: &str) -> Option<Arc<str>> {
        self.entries.get(digest).cloned()
    }

    fn put(&mut self, digest: String, value: Arc<str>) {
        if value.len() > self.capacity {
            return;
        }
        self.bytes += value.len();
        if let Some(old) = self.entries.put(digest, value) {
            self.bytes -= old.len();
        }
        while self.bytes > self.capacity {
            match self.entries.pop_lru() {
                Some((_, old)) => self.bytes -= old.len(),
                None => break,
            }
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.bytes = 0;
    }
}

/// The payload layer: size routing, compression, content addressing, a
/// byte-bounded cache and the holder lifecycle, on top of any
/// [`PayloadStore`]. See the [module docs](self).
pub struct PayloadManager {
    store: Arc<dyn PayloadStore>,
    config: PayloadConfig,
    cache: Mutex<ByteCache>,
}

impl PayloadManager {
    /// A manager over `store`.
    pub fn new(store: Arc<dyn PayloadStore>, config: PayloadConfig) -> Self {
        let cache = ByteCache::new(config.cache_bytes);
        Self {
            store,
            config,
            cache: Mutex::new(cache),
        }
    }

    /// The configuration.
    pub fn config(&self) -> &PayloadConfig {
        &self.config
    }

    /// The underlying store.
    pub fn store(&self) -> &Arc<dyn PayloadStore> {
        &self.store
    }

    /// Name of the underlying store.
    pub fn backend_name(&self) -> &'static str {
        self.store.backend_name()
    }

    /// Statistics of the underlying store.
    pub async fn usage_stats(&self) -> Vec<(&'static str, String)> {
        self.store.usage_stats().await
    }

    fn check_size(&self, what: &(dyn Fn() -> String + Sync), size: usize) -> RustvelloResult<()> {
        if size > self.config.max_payload_size {
            return Err(RustvelloError::PayloadTooLarge {
                what: what(),
                size: size as u64,
                limit: self.config.max_payload_size as u64,
            });
        }
        Ok(())
    }

    /// Turn serialized text into a payload: inline when small, stored when
    /// large. `what` names the value in a size error.
    pub async fn seal(&self, what: &str, text: String) -> RustvelloResult<Payload> {
        self.seal_with(&|| what.to_owned(), text).await
    }

    async fn seal_with(
        &self,
        what: &(dyn Fn() -> String + Sync),
        text: String,
    ) -> RustvelloResult<Payload> {
        self.check_size(what, text.len())?;
        if text.len() < self.config.inline_threshold {
            return Ok(Payload::Inline(text));
        }
        let level = self.config.compression_level;
        let text: Arc<str> = Arc::from(text);
        let to_pack = Arc::clone(&text);
        let (meta, bytes) = tokio::task::spawn_blocking(move || pack(&to_pack, level))
            .await
            .map_err(|e| RustvelloError::Internal {
                message: format!("payload compression task failed: {e}"),
            })??;
        self.store.put(&meta, &bytes).await?;
        self.cache
            .lock()
            .map_err(lock_err)?
            .put(meta.digest.clone(), text);
        Ok(Payload::Stored(meta))
    }

    /// [`Self::seal`], then hold the result for `holder`. Call it before
    /// writing the record that will hold the value: a crash after the hold
    /// keeps the value (until its holder is purged) rather than losing it.
    pub async fn seal_for(
        &self,
        holder: &str,
        what: &str,
        text: String,
    ) -> RustvelloResult<Payload> {
        let payload = self.seal(what, text).await?;
        self.hold(holder, std::iter::once(&payload)).await?;
        Ok(payload)
    }

    /// [`Self::seal_call`], then hold its arguments for `holder` (the
    /// invocation id), before the caller writes any record.
    pub async fn seal_call_for(&self, holder: &str, call: CallDTO) -> RustvelloResult<CallDTO> {
        let call = self.seal_call(call).await?;
        self.hold_call(holder, &call).await?;
        Ok(call)
    }

    /// [`Self::seal`] for a payload: a large inline one is stored, a stored
    /// one is returned as is.
    pub async fn seal_payload(&self, what: &str, payload: Payload) -> RustvelloResult<Payload> {
        match payload {
            Payload::Inline(text) => self.seal(what, text).await,
            stored @ Payload::Stored(_) => Ok(stored),
        }
    }

    /// Seal every argument of a call to `task_id`.
    pub async fn seal_arguments(
        &self,
        task_id: &TaskId,
        arguments: SerializedArguments,
    ) -> RustvelloResult<SerializedArguments> {
        // Check every size first, so a refused call stores nothing.
        for (name, payload) in &arguments.0 {
            let what = || format!("argument {name:?} of task {task_id}");
            self.check_size(&what, payload.size() as usize)?;
        }
        let mut sealed = BTreeMap::new();
        for (name, payload) in arguments.0 {
            let payload = match payload {
                Payload::Inline(text) => {
                    let what = || format!("argument {name:?} of task {task_id}");
                    self.seal_with(&what, text).await?
                }
                stored @ Payload::Stored(_) => stored,
            };
            sealed.insert(name, payload);
        }
        Ok(SerializedArguments(sealed))
    }

    /// Seal the arguments of `call`. The call id does not change: it is
    /// computed from digests.
    pub async fn seal_call(&self, call: CallDTO) -> RustvelloResult<CallDTO> {
        if !call
            .serialized_arguments
            .0
            .values()
            .any(|p| matches!(p, Payload::Inline(t) if t.len() >= self.config.inline_threshold))
        {
            // Nothing to store; still refuse values over the limit.
            for (name, payload) in &call.serialized_arguments.0 {
                let what = || format!("argument {name:?} of task {}", call.task_id);
                self.check_size(&what, payload.size() as usize)?;
            }
            return Ok(call);
        }
        let CallDTO {
            call_id,
            task_id,
            serialized_arguments,
        } = call;
        let serialized_arguments = self.seal_arguments(&task_id, serialized_arguments).await?;
        Ok(CallDTO {
            call_id,
            task_id,
            serialized_arguments,
        })
    }

    /// The text of a payload: inline as is, stored from the cache or the
    /// store, decompressed and checked against its digest.
    pub async fn open(&self, payload: &Payload) -> RustvelloResult<String> {
        Ok(self.open_shared(payload).await?.to_string())
    }

    /// [`Self::open`] without copying a cached value.
    pub async fn open_shared(&self, payload: &Payload) -> RustvelloResult<Arc<str>> {
        let reference = match payload {
            Payload::Inline(text) => return Ok(Arc::from(text.as_str())),
            Payload::Stored(reference) => reference,
        };
        if let Some(hit) = self.cache.lock().map_err(lock_err)?.get(&reference.digest) {
            return Ok(hit);
        }
        let stored = self.store.get(&reference.digest).await?;
        let expected = reference.clone();
        let text = tokio::task::spawn_blocking(move || unpack(&stored, Some(&expected)))
            .await
            .map_err(|e| RustvelloError::Internal {
                message: format!("payload decompression task failed: {e}"),
            })??;
        let text: Arc<str> = Arc::from(text);
        self.cache
            .lock()
            .map_err(lock_err)?
            .put(reference.digest.clone(), Arc::clone(&text));
        Ok(text)
    }

    /// The text of every argument.
    pub async fn open_arguments(
        &self,
        arguments: &SerializedArguments,
    ) -> RustvelloResult<BTreeMap<String, String>> {
        let mut opened = BTreeMap::new();
        for (name, payload) in &arguments.0 {
            opened.insert(name.clone(), self.open(payload).await?);
        }
        Ok(opened)
    }

    /// Record that `holder` (an invocation id) uses the stored ones among
    /// `payloads`. Call it after the record that holds them is written.
    pub async fn hold<'a>(
        &self,
        holder: &str,
        payloads: impl IntoIterator<Item = &'a Payload>,
    ) -> RustvelloResult<()> {
        let mut digests: Vec<String> = payloads
            .into_iter()
            .filter_map(|p| p.as_stored().map(|r| r.digest.clone()))
            .collect();
        if digests.is_empty() {
            return Ok(());
        }
        digests.sort_unstable();
        digests.dedup();
        self.store.hold(holder, &digests).await
    }

    /// [`Self::hold`] for the arguments of `call`.
    pub async fn hold_call(&self, holder: &str, call: &CallDTO) -> RustvelloResult<()> {
        self.hold(holder, call.serialized_arguments.0.values())
            .await
    }

    /// Drop every hold of `holder` (when its invocation is purged).
    pub async fn release(&self, holder: &str) -> RustvelloResult<()> {
        self.store.release(holder).await
    }

    /// Delete stored values nobody holds and nobody used for
    /// `sweep_grace_secs`. Returns how many were deleted.
    pub async fn sweep(&self) -> RustvelloResult<usize> {
        let grace = i64::try_from(self.config.sweep_grace_secs)
            .ok()
            .and_then(chrono::TimeDelta::try_seconds)
            .unwrap_or(chrono::TimeDelta::MAX);
        let Some(cutoff) = Utc::now().checked_sub_signed(grace) else {
            return Ok(0);
        };
        let removed = self.store.sweep(cutoff).await?;
        if removed > 0 {
            // The cache may hold removed values; they are only memory, but a
            // later open must not succeed for a value the store lost.
            self.cache.lock().map_err(lock_err)?.clear();
        }
        Ok(removed)
    }

    /// The description of a stored value, without loading it.
    pub async fn meta(&self, digest: &str) -> RustvelloResult<Option<PayloadRef>> {
        self.store.meta(digest).await
    }

    /// Store `text` under a caller-chosen `key`, kept until a full purge.
    /// For clients that address values themselves (pynenc's client data
    /// store). Never inline: the key always names a stored value.
    pub async fn put_keyed(&self, key: &str, text: &str) -> RustvelloResult<()> {
        self.check_size(&|| format!("value {key:?}"), text.len())?;
        let level = self.config.compression_level;
        let owned: Arc<str> = Arc::from(text);
        let (mut meta, bytes) = tokio::task::spawn_blocking(move || pack(&owned, level))
            .await
            .map_err(|e| RustvelloError::Internal {
                message: format!("payload compression task failed: {e}"),
            })??;
        meta.digest = key.to_owned();
        self.store.put(&meta, &bytes).await?;
        self.store
            .hold(PINNED_HOLDER, std::slice::from_ref(&meta.digest))
            .await
    }

    /// The text stored by [`Self::put_keyed`]. A missing key is an error
    /// whose message contains `key not found` (clients match on it).
    pub async fn get_keyed(&self, key: &str) -> RustvelloResult<String> {
        if self.store.meta(key).await?.is_none() {
            return Err(RustvelloError::state_backend(format!(
                "key not found: {key}"
            )));
        }
        let stored = self.store.get(key).await?;
        tokio::task::spawn_blocking(move || unpack(&stored, None))
            .await
            .map_err(|e| RustvelloError::Internal {
                message: format!("payload decompression task failed: {e}"),
            })?
    }

    /// Delete every stored value and clear the cache.
    pub async fn purge(&self) -> RustvelloResult<()> {
        self.cache.lock().map_err(lock_err)?.clear();
        self.store.purge().await
    }
}

/// The text of `payload` when a manager may be missing: inline values need
/// none; a stored one without a manager is an error.
pub async fn open_with(
    payloads: Option<&PayloadManager>,
    payload: &Payload,
) -> RustvelloResult<String> {
    match (payload, payloads) {
        (Payload::Inline(text), _) => Ok(text.clone()),
        (Payload::Stored(_), Some(manager)) => manager.open(payload).await,
        (Payload::Stored(reference), None) => Err(RustvelloError::Internal {
            message: format!(
                "stored payload {} read where no payload store is configured",
                reference.digest
            ),
        }),
    }
}

/// [`PayloadManager::seal`] when a manager may be missing: without one the
/// value stays inline.
pub async fn seal_with(
    payloads: Option<&PayloadManager>,
    what: &str,
    text: String,
) -> RustvelloResult<Payload> {
    match payloads {
        Some(manager) => manager.seal(what, text).await,
        None => Ok(Payload::Inline(text)),
    }
}

/// The inline text of a payload that must be inline: Rustvello's own small
/// records (counters, times, execution identity) and arguments the executor
/// has already opened.
pub fn expect_inline<'a>(payload: &'a Payload, what: &str) -> RustvelloResult<&'a str> {
    payload.as_inline().ok_or_else(|| RustvelloError::Internal {
        message: format!("{what} is a stored payload where an opened value was expected"),
    })
}

/// Compress (when it helps) and describe `text`.
fn pack(text: &str, level: i32) -> RustvelloResult<(PayloadRef, Vec<u8>)> {
    let raw = text.as_bytes();
    let digest = digest_of(raw);
    let compressed =
        zstd::bulk::compress(raw, level).map_err(|e| RustvelloError::Serialization {
            message: format!("zstd compression failed: {e}"),
        })?;
    // Keep compression only when it saves at least a tenth.
    let (codec, bytes) = if compressed.len() < raw.len() - raw.len() / 10 {
        (Codec::Zstd, compressed)
    } else {
        (Codec::None, raw.to_vec())
    };
    let meta = PayloadRef {
        digest,
        size: raw.len() as u64,
        stored_size: bytes.len() as u64,
        codec,
    };
    Ok((meta, bytes))
}

/// Decompress stored bytes; check them against `expected` when given (a
/// content-addressed value), else only against the stored description.
fn unpack(stored: &StoredPayload, expected: Option<&PayloadRef>) -> RustvelloResult<String> {
    let meta = &stored.meta;
    let corrupt = |why: String| {
        RustvelloError::payload_corrupt(format!("stored payload {}: {why}", meta.digest))
    };
    if stored.bytes.len() as u64 != meta.stored_size {
        return Err(corrupt(format!(
            "{} stored bytes, expected {}",
            stored.bytes.len(),
            meta.stored_size
        )));
    }
    let size = usize::try_from(meta.size).map_err(|_| corrupt("size too large".into()))?;
    let raw = match meta.codec {
        Codec::None => stored.bytes.clone(),
        Codec::Zstd => zstd::bulk::decompress(&stored.bytes, size)
            .map_err(|e| corrupt(format!("zstd: {e}")))?,
    };
    if raw.len() != size {
        return Err(corrupt(format!("{} bytes, expected {size}", raw.len())));
    }
    if let Some(expected) = expected {
        let digest = digest_of(&raw);
        if digest != expected.digest {
            return Err(corrupt(format!("content hashes to {digest}")));
        }
    }
    String::from_utf8(raw).map_err(|e| corrupt(format!("not UTF-8: {e}")))
}

/// A process-local [`PayloadStore`] for tests and single-process apps.
///
/// Lives here (not in `rustvello-mem`) so that every crate can build a
/// [`PayloadManager`] without a backend.
#[derive(Default)]
pub struct LocalPayloadStore {
    inner: Mutex<LocalInner>,
}

#[derive(Default)]
struct LocalInner {
    entries: std::collections::HashMap<String, LocalEntry>,
}

struct LocalEntry {
    meta: PayloadRef,
    bytes: Arc<[u8]>,
    holders: std::collections::BTreeSet<String>,
    used_at: DateTime<Utc>,
}

impl LocalPayloadStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl PayloadStore for LocalPayloadStore {
    async fn put(&self, meta: &PayloadRef, bytes: &[u8]) -> RustvelloResult<()> {
        let mut inner = self.inner.lock().map_err(lock_err)?;
        let now = Utc::now();
        inner
            .entries
            .entry(meta.digest.clone())
            .and_modify(|e| e.used_at = now)
            .or_insert_with(|| LocalEntry {
                meta: meta.clone(),
                bytes: Arc::from(bytes),
                holders: std::collections::BTreeSet::new(),
                used_at: now,
            });
        Ok(())
    }

    async fn get(&self, digest: &str) -> RustvelloResult<StoredPayload> {
        let inner = self.inner.lock().map_err(lock_err)?;
        let entry = inner.entries.get(digest).ok_or_else(|| {
            RustvelloError::payload_corrupt(format!("stored payload {digest} not found"))
        })?;
        Ok(StoredPayload {
            meta: entry.meta.clone(),
            bytes: entry.bytes.to_vec(),
        })
    }

    async fn meta(&self, digest: &str) -> RustvelloResult<Option<PayloadRef>> {
        let inner = self.inner.lock().map_err(lock_err)?;
        Ok(inner.entries.get(digest).map(|e| e.meta.clone()))
    }

    async fn hold(&self, holder: &str, digests: &[String]) -> RustvelloResult<()> {
        let mut inner = self.inner.lock().map_err(lock_err)?;
        let now = Utc::now();
        for digest in digests {
            if let Some(entry) = inner.entries.get_mut(digest) {
                entry.holders.insert(holder.to_owned());
                entry.used_at = now;
            }
        }
        Ok(())
    }

    async fn release(&self, holder: &str) -> RustvelloResult<()> {
        let mut inner = self.inner.lock().map_err(lock_err)?;
        for entry in inner.entries.values_mut() {
            entry.holders.remove(holder);
        }
        Ok(())
    }

    async fn sweep(&self, used_before: DateTime<Utc>) -> RustvelloResult<usize> {
        let mut inner = self.inner.lock().map_err(lock_err)?;
        let before = inner.entries.len();
        inner
            .entries
            .retain(|_, e| !e.holders.is_empty() || e.used_at >= used_before);
        Ok(before - inner.entries.len())
    }

    async fn purge(&self) -> RustvelloResult<()> {
        self.inner.lock().map_err(lock_err)?.entries.clear();
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "LocalPayloadStore"
    }

    async fn usage_stats(&self) -> Vec<(&'static str, String)> {
        let Ok(inner) = self.inner.lock() else {
            return Vec::new();
        };
        let bytes: u64 = inner.entries.values().map(|e| e.meta.stored_size).sum();
        vec![
            ("payloads", inner.entries.len().to_string()),
            ("stored_bytes", bytes.to_string()),
        ]
    }
}

#[cfg(test)]
#[allow(clippy::clone_on_ref_ptr)]
mod tests {
    use super::*;

    fn manager(threshold: usize) -> PayloadManager {
        PayloadManager::new(
            Arc::new(LocalPayloadStore::new()),
            PayloadConfig::default()
                .with_inline_threshold(threshold)
                .with_max_payload_size(10 * 1024 * 1024),
        )
    }

    fn json_list(n: usize) -> String {
        let rows: Vec<String> = (0..n)
            .map(|i| format!("{{\"id\":{i},\"symbol\":\"SYM{i}\",\"ok\":true}}"))
            .collect();
        format!("[{}]", rows.join(","))
    }

    #[tokio::test]
    async fn small_values_stay_inline() {
        let m = manager(1024);
        let p = m.seal("x", "42".into()).await.unwrap();
        assert_eq!(p, Payload::inline("42"));
        assert_eq!(m.open(&p).await.unwrap(), "42");
    }

    #[tokio::test]
    async fn large_values_are_stored_compressed_and_come_back() {
        let m = manager(1024);
        let text = json_list(10_000);
        let p = m.seal("rows", text.clone()).await.unwrap();
        let r = p.as_stored().expect("stored");
        assert_eq!(r.codec, Codec::Zstd);
        assert!(r.stored_size < r.size / 3, "{r:?}");
        assert_eq!(r.digest, digest_of(text.as_bytes()));
        // A second manager over the same store has no cache: reads the store.
        let store = Arc::clone(m.store());
        let fresh = PayloadManager::new(store, m.config().clone());
        assert_eq!(fresh.open(&p).await.unwrap(), text);
    }

    #[tokio::test]
    async fn too_large_values_are_refused_with_their_name() {
        let m = PayloadManager::new(
            Arc::new(LocalPayloadStore::new()),
            PayloadConfig::default().with_max_payload_size(10),
        );
        let mut args = SerializedArguments::new();
        args.insert("rows", "x".repeat(11));
        args.insert("first", "y".repeat(8));
        let err = m
            .seal_arguments(&TaskId::new("app", "load"), args)
            .await
            .unwrap_err();
        // Nothing stored: the first argument was not written either.
        assert_eq!(m.usage_stats().await[0].1, "0");
        let msg = err.to_string();
        assert!(msg.contains("argument \"rows\" of task"), "{msg}");
        assert!(msg.contains("11 bytes"), "{msg}");
    }

    #[tokio::test]
    async fn sealing_a_call_keeps_its_id() {
        let m = manager(16);
        let mut args = SerializedArguments::new();
        args.insert("small", "1");
        args.insert("big", json_list(50));
        let call = CallDTO::new(TaskId::new("app", "load"), args);
        let id = call.call_id.clone();
        let sealed = m.seal_call(call).await.unwrap();
        assert_eq!(sealed.call_id, id);
        assert!(sealed.serialized_arguments.0["big"].is_stored());
        assert!(!sealed.serialized_arguments.0["small"].is_stored());
        assert_eq!(
            CallDTO::new(sealed.task_id.clone(), sealed.serialized_arguments.clone()).call_id,
            id
        );
    }

    #[tokio::test]
    async fn sweep_keeps_held_values_and_removes_the_rest_after_grace() {
        let store = Arc::new(LocalPayloadStore::new());
        let m = PayloadManager::new(
            store.clone(),
            PayloadConfig::default()
                .with_inline_threshold(8)
                .with_sweep_grace_secs(0),
        );
        let held = m.seal("a", "held value".into()).await.unwrap();
        let loose = m.seal("b", "loose value".into()).await.unwrap();
        m.hold("inv-1", [&held]).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        assert_eq!(m.sweep().await.unwrap(), 1);
        assert!(m.meta(&held.digest()).await.unwrap().is_some());
        assert!(m.meta(&loose.digest()).await.unwrap().is_none());
        m.release("inv-1").await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        assert_eq!(m.sweep().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn keyed_values_are_pinned() {
        let m = PayloadManager::new(
            Arc::new(LocalPayloadStore::new()),
            PayloadConfig::default().with_sweep_grace_secs(0),
        );
        m.put_keyed("__pynenc__client_data__:abc", "value")
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        assert_eq!(m.sweep().await.unwrap(), 0);
        assert_eq!(
            m.get_keyed("__pynenc__client_data__:abc").await.unwrap(),
            "value"
        );
        let missing = m.get_keyed("nope").await.unwrap_err().to_string();
        assert!(missing.contains("key not found"), "{missing}");
    }

    #[tokio::test]
    async fn a_corrupt_value_is_an_error_not_garbage() {
        let store = Arc::new(LocalPayloadStore::new());
        let m = PayloadManager::new(
            store.clone(),
            PayloadConfig::default().with_inline_threshold(4),
        );
        let p = m.seal("a", "some text".into()).await.unwrap();
        let mut forged = p.as_stored().unwrap().clone();
        forged.digest = digest_of(b"other");
        store.put(&forged, b"some text").await.unwrap();
        let fresh = PayloadManager::new(store, m.config().clone());
        let err = fresh.open(&Payload::Stored(forged)).await.unwrap_err();
        assert!(err.to_string().contains("hashes to"), "{err}");
    }

    #[test]
    fn byte_cache_is_bounded() {
        let mut c = ByteCache::new(10);
        c.put("a".into(), Arc::from("12345"));
        c.put("b".into(), Arc::from("12345"));
        c.put("c".into(), Arc::from("12345"));
        assert!(c.get("a").is_none());
        assert!(c.bytes <= 10);
        c.put("huge".into(), Arc::from("x".repeat(11)));
        assert!(c.get("huge").is_none());
    }
}
