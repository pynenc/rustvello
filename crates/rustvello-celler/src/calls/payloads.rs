//! Large values: a file for the bytes, a row for what is known of them.
//!
//! The bytes never enter the log (rule 25). A value is stored in two steps:
//! [`Link::put_blob`], which returns when the file is on every place, and then a
//! call that writes the row, if the file is there at that moment. A file goes
//! only when no row names it, and both are decided on the state thread. So
//! either the row comes first and the file stays, or the file goes first and the
//! call says so; then the file is put again.

// Every call has a function of the same shape, also one that cannot fail.
#![allow(clippy::unnecessary_wraps)]

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::payload::{PayloadStore, StoredPayload};
use rustvello_proto::payload::{self, PayloadRef};
use sha2::{Digest as _, Sha256};

use crate::call::Entry;
use crate::id::{micros, Id};
use crate::link::Link;
use crate::row::Row;
use crate::rows::store::{from_hex, hex, Codec, Digest, Hold, Stored};
use crate::tx::Tx;

pub(crate) const CALLS: &[Entry] = &[
    Entry::of::<NamePayload>(),
    Entry::of::<FindPayload>(),
    Entry::of::<HoldPayloads>(),
    Entry::of::<ReleasePayloads>(),
    Entry::of::<SweepPayloads>(),
    Entry::of::<PurgePayloads>(),
    Entry::of::<PayloadStats>(),
];

/// Rows that one call deletes at most (rule 27).
const SLICE: usize = 1_000;

/// How often a value is put again when its file went away in between. Once is
/// already rare: it takes a sweep of the same value at the same moment.
const TRIES: usize = 5;

/// Hashing more than this is no work for a thread that serves others.
const MUCH: usize = 1024 * 1024;

crate::call! {
    /// Give a payload a row that names its file. `false`: the file is not there.
    Write NamePayload { meta: PayloadRef, file: String } -> bool = name_payload
}

fn name_payload(call: &NamePayload, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    let file = from_hex(&call.file).ok_or_else(|| RustvelloError::Serialization {
        message: format!("{:?} is no name of a payload file", call.file),
    })?;
    let digest = Digest::new(&call.meta.digest);
    let old = tx.get::<Stored>(&digest);
    let holders = old.as_ref().map_or(0, |row| row.holders);
    if let Some(row) = old {
        // Never written again, unless its file was lost.
        if tx.files().has_blob(&hex(&row.file)) {
            if row.file != file {
                tx.blob_unnamed(call.file.clone());
            }
            let used = tx.now();
            tx.put(Stored { used, ..row })?;
            return Ok(true);
        }
    }
    if !tx.files().has_blob(&call.file) {
        return Ok(false);
    }
    tx.put(Stored {
        digest,
        size: call.meta.size,
        stored_size: call.meta.stored_size,
        codec: match call.meta.codec {
            payload::Codec::None => Codec::None,
            payload::Codec::Zstd => Codec::Zstd,
        },
        file,
        used: tx.now(),
        holders,
    })?;
    Ok(true)
}

crate::call! {
    /// What is known of a payload, and the name of its file.
    Read FindPayload { digest: String } -> Option<(PayloadRef, String)> = find
}

fn find(call: &FindPayload, tx: &mut Tx<'_>) -> RustvelloResult<Option<(PayloadRef, String)>> {
    let row = tx.get::<Stored>(&Digest::new(&call.digest));
    Ok(row.map(|row| {
        let meta = PayloadRef {
            digest: call.digest.clone(),
            size: row.size,
            stored_size: row.stored_size,
            codec: match row.codec {
                Codec::None => payload::Codec::None,
                Codec::Zstd => payload::Codec::Zstd,
            },
        };
        (meta, hex(&row.file))
    }))
}

crate::call! {
    Write HoldPayloads { holder: Id, digests: Vec<String> } -> () = hold
}

fn hold(call: &HoldPayloads, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    for digest in &call.digests {
        // Only a value that exists gets a holder.
        let Some(mut row) = tx.get::<Stored>(&Digest::new(digest)) else {
            continue;
        };
        let hold = Hold {
            holder: call.holder.clone(),
            digest: row.digest.clone(),
        };
        if !tx.has::<Hold>(&hold.key()) {
            tx.put(hold)?;
            row.holders += 1;
        }
        row.used = tx.now();
        tx.put(row)?;
    }
    Ok(())
}

crate::call! {
    /// Drop a slice of the holds of a holder. `true`: more are left.
    Write ReleasePayloads { holder: Id } -> bool = release
}

fn release(call: &ReleasePayloads, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    let holds: Vec<Hold> = tx
        .app()
        .range::<Hold>((call.holder.clone(), Digest::first())..)
        .take_while(|hold| hold.holder == call.holder)
        .take(SLICE)
        .collect();
    let more = holds.len() == SLICE;
    drop_holds(tx, holds)?;
    Ok(more)
}

/// Delete holds and count them down in their payloads.
fn drop_holds(tx: &mut Tx<'_>, holds: Vec<Hold>) -> RustvelloResult<()> {
    for hold in holds {
        tx.delete::<Hold>(&hold.key())?;
        if let Some(mut row) = tx.get::<Stored>(&hold.digest) {
            row.holders = row.holders.saturating_sub(1);
            tx.put(row)?;
        }
    }
    Ok(())
}

fn drop_payload(tx: &mut Tx<'_>, digest: &Digest) -> RustvelloResult<()> {
    if let Some(row) = tx.get::<Stored>(digest) {
        tx.delete::<Stored>(digest)?;
        tx.blob_unnamed(hex(&row.file));
    }
    Ok(())
}

crate::call! {
    /// Delete a slice of the payloads that nobody holds and nobody used since
    /// `before`; how many. Fewer than [`SLICE`]: these were the last ones.
    Write SweepPayloads { before: i64 } -> u64 = sweep
}

fn sweep(call: &SweepPayloads, tx: &mut Tx<'_>) -> RustvelloResult<u64> {
    let loose = &tx.app().index().store.loose;
    let old: Vec<Digest> = loose
        .range(..(call.before, Digest::first()))
        .take(SLICE)
        .map(|(_, digest)| digest.clone())
        .collect();
    for digest in &old {
        drop_payload(tx, digest)?;
    }
    Ok(old.len() as u64)
}

crate::call! {
    /// Delete a slice of all payloads. `true`: more may be left.
    Write PurgePayloads {} -> bool = purge_slice
}

fn purge_slice(_: &PurgePayloads, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    let mut room = SLICE;
    purge(tx, &mut room)?;
    Ok(room == 0)
}

/// Delete holds and then payloads, as long as there is room. In this order the
/// count of holders in a payload is right after every slice.
pub(crate) fn purge(tx: &mut Tx<'_>, room: &mut usize) -> RustvelloResult<()> {
    let holds: Vec<Hold> = tx.app().all().take(*room).collect();
    *room -= holds.len();
    drop_holds(tx, holds)?;
    let digests: Vec<Digest> = tx
        .app()
        .all::<Stored>()
        .take(*room)
        .map(|row| row.digest)
        .collect();
    *room -= digests.len();
    for digest in &digests {
        drop_payload(tx, digest)?;
    }
    Ok(())
}

crate::call! {
    /// Payloads and the sum of their stored sizes.
    Read PayloadStats {} -> (u64, u64) = stats
}

fn stats(_: &PayloadStats, tx: &mut Tx<'_>) -> RustvelloResult<(u64, u64)> {
    let app = tx.app();
    Ok((app.len::<Stored>() as u64, app.index().store.payload_bytes))
}

/// Large values of one app.
#[derive(Clone)]
pub struct CellerPayloadStore {
    link: Link,
}

impl CellerPayloadStore {
    pub fn new(link: Link) -> Self {
        Self { link }
    }
}

fn corrupt(digest: &str, why: &str) -> RustvelloError {
    RustvelloError::payload_corrupt(format!("stored payload {digest}: {why}"))
}

/// The name of the file with these bytes.
async fn file_name(bytes: &Bytes) -> RustvelloResult<String> {
    if bytes.len() < MUCH {
        return Ok(hex(&Sha256::digest(bytes)));
    }
    let bytes = bytes.clone();
    tokio::task::spawn_blocking(move || hex(&Sha256::digest(&bytes)))
        .await
        .map_err(|error| RustvelloError::Internal {
            message: format!("hashing a payload failed: {error}"),
        })
}

#[async_trait]
impl PayloadStore for CellerPayloadStore {
    async fn put(&self, meta: &PayloadRef, bytes: &[u8]) -> RustvelloResult<()> {
        let bytes = Bytes::copy_from_slice(bytes);
        let file = file_name(&bytes).await?;
        for tried in 0..=TRIES {
            let call = NamePayload {
                meta: meta.clone(),
                file: file.clone(),
            };
            // Asked first, so that a value that is there is not sent again.
            if self.link.call(call).await? {
                return Ok(());
            }
            if tried < TRIES {
                self.link.put_blob(&file, bytes.clone()).await?;
            }
        }
        Err(RustvelloError::connection_err(format!(
            "the file of payload {} went away {TRIES} times while it was stored",
            meta.digest
        )))
    }

    async fn get(&self, digest: &str) -> RustvelloResult<StoredPayload> {
        for _ in 0..TRIES {
            let find = FindPayload {
                digest: digest.to_owned(),
            };
            let Some((meta, file)) = self.link.call(find).await? else {
                return Err(corrupt(digest, "not found"));
            };
            // Without a file: a sweep took it since. Then its row is gone too.
            if let Some(bytes) = self.link.blob(&file).await? {
                if bytes.len() as u64 != meta.stored_size {
                    let why = format!(
                        "{} stored bytes, expected {}",
                        bytes.len(),
                        meta.stored_size
                    );
                    return Err(corrupt(digest, &why));
                }
                return Ok(StoredPayload {
                    meta,
                    bytes: bytes.into(),
                });
            }
        }
        Err(corrupt(digest, "its file is not there"))
    }

    async fn meta(&self, digest: &str) -> RustvelloResult<Option<PayloadRef>> {
        let find = FindPayload {
            digest: digest.to_owned(),
        };
        Ok(self.link.call(find).await?.map(|(meta, _)| meta))
    }

    async fn hold(&self, holder: &str, digests: &[String]) -> RustvelloResult<()> {
        if digests.is_empty() {
            return Ok(());
        }
        self.link
            .call(HoldPayloads {
                holder: Id::new(holder),
                digests: digests.to_vec(),
            })
            .await
    }

    async fn release(&self, holder: &str) -> RustvelloResult<()> {
        let holder = Id::new(holder);
        while self
            .link
            .call(ReleasePayloads {
                holder: holder.clone(),
            })
            .await?
        {}
        Ok(())
    }

    async fn sweep(&self, used_before: DateTime<Utc>) -> RustvelloResult<usize> {
        let before = micros(used_before);
        let mut swept = 0;
        loop {
            let slice = self.link.call(SweepPayloads { before }).await? as usize;
            swept += slice;
            if slice < SLICE {
                return Ok(swept);
            }
        }
    }

    async fn purge(&self) -> RustvelloResult<()> {
        while self.link.call(PurgePayloads {}).await? {}
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "Celler"
    }

    async fn usage_stats(&self) -> Vec<(&'static str, String)> {
        match self.link.call(PayloadStats {}).await {
            Ok((payloads, bytes)) => vec![
                ("payloads", payloads.to_string()),
                ("stored_bytes", bytes.to_string()),
            ],
            Err(_) => Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::body::Files;
    use crate::call::Job;
    use crate::link::{Door, Wants};
    use crate::memory::MemoryStore;

    fn meta(digest: &str, bytes: &[u8]) -> PayloadRef {
        PayloadRef {
            digest: digest.to_owned(),
            size: bytes.len() as u64,
            stored_size: bytes.len() as u64,
            codec: payload::Codec::None,
        }
    }

    fn check(store: &MemoryStore) {
        let engine = store.engine();
        engine.state.audit().unwrap();
        assert_eq!(engine.state.recount(), engine.state.hash());
        for app in engine.state.apps() {
            for row in app.all::<Stored>() {
                let holds = app.all::<Hold>().filter(|hold| hold.digest == row.digest);
                assert_eq!(holds.count(), row.holders as usize, "{row:?}");
                assert!(engine.files.has_blob(&hex(&row.file)), "{row:?}");
            }
        }
    }

    fn far() -> DateTime<Utc> {
        Utc::now() + chrono::Duration::days(1)
    }

    /// A store that loses each payload file, just put, a number of times: the
    /// sweep of the same value that comes in between.
    struct Losing {
        inner: MemoryStore,
        times: AtomicU32,
    }

    #[async_trait]
    impl Door for Losing {
        fn submit(&self, job: Box<dyn Job>) {
            self.inner.submit(job);
        }
        fn files(&self) -> Arc<dyn Files> {
            self.inner.files()
        }
        fn store_id(&self) -> Arc<str> {
            self.inner.store_id()
        }
        fn work_seen(&self) -> u64 {
            self.inner.work_seen()
        }
        async fn wait(&self, seen: u64, wants: &Wants, at_most: Duration) {
            self.inner.wait(seen, wants, at_most).await;
        }
        async fn put_blob(&self, name: &str, bytes: Bytes) -> RustvelloResult<()> {
            let left = self
                .times
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1));
            if left.is_ok() {
                return Ok(());
            }
            self.inner.put_blob(name, bytes).await
        }
    }

    #[tokio::test]
    async fn no_row_names_a_file_that_is_not_there() {
        for (times, good) in [(2, true), (99, false)] {
            let door = Arc::new(Losing {
                inner: MemoryStore::new(),
                times: AtomicU32::new(times),
            });
            let here: Arc<dyn Door> = Arc::<Losing>::clone(&door);
            let store = CellerPayloadStore::new(Link::here(here, "app"));
            let put = store.put(&meta("a", b"value"), b"value").await;
            assert_eq!(put.is_ok(), good);
            assert_eq!(store.get("a").await.is_ok(), good);
            check(&door.inner);
        }
    }

    #[tokio::test]
    async fn a_file_stays_as_long_as_a_row_of_any_app_names_it() {
        let door = Arc::new(MemoryStore::new());
        let app =
            |name| CellerPayloadStore::new(Link::here(Arc::<MemoryStore>::clone(&door), name));
        let (one, two) = (app("one"), app("two"));
        // The same bytes under two names in one app, and in another app.
        one.put(&meta("a", b"value"), b"value").await.unwrap();
        one.put(&meta("b", b"value"), b"value").await.unwrap();
        two.put(&meta("a", b"value"), b"value").await.unwrap();
        one.hold("run", &["b".to_owned()]).await.unwrap();
        assert_eq!(one.sweep(far()).await.unwrap(), 1);
        check(&door);
        one.release("run").await.unwrap();
        assert_eq!(one.sweep(far()).await.unwrap(), 1);
        assert_eq!(two.get("a").await.unwrap().bytes, b"value");
        check(&door);
        two.purge().await.unwrap();
        let name = file_name(&Bytes::from_static(b"value")).await.unwrap();
        assert!(!door.files().has_blob(&name));
    }

    #[tokio::test]
    async fn bytes_that_no_row_takes_leave_no_file() {
        let door = Arc::new(MemoryStore::new());
        let store = CellerPayloadStore::new(Link::here(Arc::<MemoryStore>::clone(&door), "app"));
        store.put(&meta("a", b"first"), b"first").await.unwrap();
        let second = file_name(&Bytes::from_static(b"second")).await.unwrap();
        door.put_blob(&second, Bytes::from_static(b"second"))
            .await
            .unwrap();
        store.put(&meta("a", b"second"), b"second").await.unwrap();
        assert_eq!(store.get("a").await.unwrap().bytes, b"first");
        assert!(!door.files().has_blob(&second));
        check(&door);
    }

    #[tokio::test]
    async fn holds_and_sweeps_go_in_slices_and_the_counts_stay_right() {
        let door = Arc::new(MemoryStore::new());
        let store = CellerPayloadStore::new(Link::here(Arc::<MemoryStore>::clone(&door), "app"));
        let names: Vec<String> = (0..SLICE + 200).map(|n| format!("value-{n}")).collect();
        for name in &names {
            store
                .put(&meta(name, name.as_bytes()), name.as_bytes())
                .await
                .unwrap();
        }
        store.hold("root", &names).await.unwrap();
        store.hold("other", &names[..1]).await.unwrap();
        store.hold("other", &names[..1]).await.unwrap();
        assert_eq!(store.sweep(far()).await.unwrap(), 0);
        check(&door);
        store.release("root").await.unwrap();
        check(&door);
        assert_eq!(store.sweep(far()).await.unwrap(), names.len() - 1);
        let first = names[0].len().to_string();
        let left = vec![("payloads", "1".to_owned()), ("stored_bytes", first)];
        assert_eq!(store.usage_stats().await, left);
        store.purge().await.unwrap();
        check(&door);
        assert_eq!(store.usage_stats().await[0].1, "0");
    }
}
