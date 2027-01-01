//! Shared payload store test definitions.
//!
//! Every backend's [`PayloadStore`] passes the same tests: the store rules
//! (chunks first and manifest last, never rewrite, check on read, sweep only
//! what nobody holds) and, through a [`PayloadManager`] with the default
//! configuration, the large-value cases (64 MiB that barely compresses, a
//! 20 MB JSON list, one value shared by many holders).
//!
//! Requirements on the store a backend hands to the suite:
//!
//! - each test gets a store no other test uses (a fresh database, or a
//!   unique app id), because the tests purge and count;
//! - the last-used time keeps at least millisecond precision (the tests wait
//!   tens of milliseconds between a cutoff and a later use).
//!
//! Use [`payload_store_suite!`](crate::payload_store_suite) to generate the
//! tests.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;

pub use rustvello_core::payload::{PayloadManager, PayloadStore, CHUNK_SIZE};
use rustvello_proto::config::PayloadConfig;
use rustvello_proto::payload::{digest_of, Codec, Payload, PayloadRef};

/// Short pause so that times before and after it differ in every backend.
const TICK: Duration = Duration::from_millis(50);

/// The first state of a stream; nearby seeds (32 and 33) give different streams.
fn mixed(seed: u64) -> u64 {
    seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1
}

/// The next state (xorshift64), no dependency needed.
fn next_random(mut state: u64) -> u64 {
    state ^= state << 13;
    state ^= state >> 7;
    state ^ (state << 17)
}

/// Deterministic pseudo-random bytes.
pub fn random_bytes(len: usize, seed: u64) -> Vec<u8> {
    let mut state = mixed(seed);
    let mut out = Vec::with_capacity(len + 8);
    while out.len() < len {
        state = next_random(state);
        out.extend_from_slice(&state.to_le_bytes());
    }
    out.truncate(len);
    out
}

/// Random text that compresses poorly, `len` bytes long: a 64-letter alphabet
/// (like base64). Ten letters for each random number, because the longest text is
/// written by a debug build.
pub fn random_text(len: usize, seed: u64) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut state = mixed(seed);
    let mut out = String::with_capacity(len + 10);
    while out.len() < len {
        state = next_random(state);
        for shift in (0..60).step_by(6) {
            out.push(char::from(ALPHABET[((state >> shift) & 63) as usize]));
        }
    }
    out.truncate(len);
    out
}

/// A JSON list of small records, `{"id":..,"symbol":"..","error":null}`, at
/// least `min_len` bytes long.
pub fn json_records(min_len: usize) -> String {
    let mut out = String::with_capacity(min_len + 64);
    out.push('[');
    let mut i = 0u64;
    while out.len() < min_len {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&format!(
            "{{\"id\":{i},\"symbol\":\"SYM{}\",\"error\":null}}",
            i % 5000
        ));
        i += 1;
    }
    out.push(']');
    out
}

/// Description and bytes of a value stored as is.
fn plain(bytes: Vec<u8>) -> (PayloadRef, Vec<u8>) {
    let meta = PayloadRef {
        digest: digest_of(&bytes),
        size: bytes.len() as u64,
        stored_size: bytes.len() as u64,
        codec: Codec::None,
    };
    (meta, bytes)
}

/// One named statistic of `usage_stats`, as a number.
pub async fn stat(store: &dyn PayloadStore, name: &str) -> Option<u64> {
    store
        .usage_stats()
        .await
        .into_iter()
        .find(|(k, _)| *k == name)
        .and_then(|(_, v)| v.parse().ok())
}

/// The store as the tests take it; for [`payload_store_suite!`].
#[doc(hidden)]
pub fn shared(store: impl PayloadStore + 'static) -> Arc<dyn PayloadStore> {
    Arc::new(store)
}

fn manager(store: &Arc<dyn PayloadStore>, config: PayloadConfig) -> PayloadManager {
    PayloadManager::new(Arc::clone(store), config)
}

// ── The store rules ─────────────────────────────────────────────────

/// A value of several chunks (3.5 MiB) comes back byte for byte.
pub async fn test_put_get_round_trip(store: Arc<dyn PayloadStore>) {
    let (meta, bytes) = plain(random_bytes(3 * CHUNK_SIZE + CHUNK_SIZE / 2, 7));
    store.put(&meta, &bytes).await.unwrap();

    let got = store.get(&meta.digest).await.unwrap();
    assert_eq!(got.meta, meta);
    assert_eq!(got.bytes.len(), bytes.len());
    assert!(got.bytes == bytes, "stored bytes differ");
    assert_eq!(store.meta(&meta.digest).await.unwrap(), Some(meta));
}

/// Reading a digest that was never stored is an error, and its meta is
/// `None`.
pub async fn test_get_missing_errors(store: Arc<dyn PayloadStore>) {
    let digest = digest_of(b"never stored");
    assert!(store.get(&digest).await.is_err());
    assert_eq!(store.meta(&digest).await.unwrap(), None);
}

/// A second `put` of the same digest writes nothing but the last-used time:
/// the first description and bytes stay, and the refreshed time keeps the
/// value through a sweep whose cutoff is before the second `put`.
pub async fn test_put_twice_keeps_first_and_refreshes_use(store: Arc<dyn PayloadStore>) {
    let (meta, bytes) = plain(random_bytes(CHUNK_SIZE + 10, 11));
    store.put(&meta, &bytes).await.unwrap();

    tokio::time::sleep(TICK).await;
    let cutoff = Utc::now();
    tokio::time::sleep(TICK).await;

    // Same digest, other bytes and sizes: must not replace anything.
    let other = random_bytes(100, 12);
    let forged = PayloadRef {
        digest: meta.digest.clone(),
        size: other.len() as u64,
        stored_size: other.len() as u64,
        codec: Codec::None,
    };
    store.put(&forged, &other).await.unwrap();

    assert_eq!(store.meta(&meta.digest).await.unwrap(), Some(meta.clone()));
    let got = store.get(&meta.digest).await.unwrap();
    assert!(got.bytes == bytes, "a second put rewrote the value");

    assert_eq!(store.sweep(cutoff).await.unwrap(), 0, "put refreshes use");
    assert!(store.get(&meta.digest).await.is_ok());
}

/// While a large `put` runs, a reader either finds nothing or the whole
/// value: a manifest is never visible before its chunks.
///
/// Writes again until some reads began during a write, so that it cannot pass
/// without having looked.
pub async fn test_reader_never_sees_a_partial_value(store: Arc<dyn PayloadStore>) {
    const WRITES: u64 = 50;
    let mut during_a_write = 0;
    for write in 0..WRITES {
        let (meta, bytes) = plain(random_bytes(8 * CHUNK_SIZE + 3, 21 + write));
        let writing = Arc::new(AtomicBool::new(false));
        let writer = tokio::spawn({
            let (store, writing) = (Arc::clone(&store), Arc::clone(&writing));
            let (meta, bytes) = (meta.clone(), bytes.clone());
            async move {
                writing.store(true, Ordering::SeqCst);
                let put = store.put(&meta, &bytes).await;
                writing.store(false, Ordering::SeqCst);
                put
            }
        });
        while !writer.is_finished() {
            let began_during_it = writing.load(Ordering::SeqCst);
            let visible = store.meta(&meta.digest).await.unwrap().is_some();
            match store.get(&meta.digest).await {
                Ok(got) => assert!(got.bytes == bytes, "a reader saw a partial value"),
                Err(error) => assert!(!visible, "a visible value misses a part: {error}"),
            }
            during_a_write += u32::from(began_during_it);
            tokio::task::yield_now().await;
        }
        writer.await.unwrap().unwrap();
        let got = store.get(&meta.digest).await.unwrap();
        assert!(got.bytes == bytes, "stored bytes differ");
        if during_a_write >= 3 {
            return;
        }
    }
    panic!("only {during_a_write} reads during {WRITES} writes");
}

/// The sweep removes a value nobody holds and nobody used since the cutoff;
/// it keeps a held one and a recently used one. After its holder releases
/// it, a value goes in the next sweep.
pub async fn test_hold_release_sweep(store: Arc<dyn PayloadStore>) {
    let (held, held_bytes) = plain(random_bytes(1000, 31));
    let (loose, loose_bytes) = plain(random_bytes(1000, 32));
    let (recent, recent_bytes) = plain(random_bytes(1000, 33));
    store.put(&held, &held_bytes).await.unwrap();
    store.put(&loose, &loose_bytes).await.unwrap();
    store.put(&recent, &recent_bytes).await.unwrap();
    store
        .hold("inv-held", std::slice::from_ref(&held.digest))
        .await
        .unwrap();
    // Holding twice is the same as once.
    store
        .hold("inv-held", std::slice::from_ref(&held.digest))
        .await
        .unwrap();

    tokio::time::sleep(TICK).await;
    let cutoff = Utc::now();
    tokio::time::sleep(TICK).await;
    store.put(&recent, &recent_bytes).await.unwrap();

    assert_eq!(store.sweep(cutoff).await.unwrap(), 1);
    assert!(store.meta(&held.digest).await.unwrap().is_some(), "held");
    assert!(store.meta(&loose.digest).await.unwrap().is_none(), "loose");
    assert!(store.get(&loose.digest).await.is_err());
    assert!(
        store.meta(&recent.digest).await.unwrap().is_some(),
        "recent"
    );

    // Releasing a holder that holds nothing is fine.
    store.release("inv-unknown").await.unwrap();
    store.release("inv-held").await.unwrap();
    assert_eq!(store.sweep(cutoff).await.unwrap(), 1);
    assert!(store.meta(&held.digest).await.unwrap().is_none());
    assert!(store.meta(&recent.digest).await.unwrap().is_some());
}

/// A value held by two holders survives the release of one of them.
pub async fn test_shared_value_kept_until_last_release(store: Arc<dyn PayloadStore>) {
    let (meta, bytes) = plain(random_bytes(2000, 41));
    store.put(&meta, &bytes).await.unwrap();
    let digests = std::slice::from_ref(&meta.digest);
    store.hold("inv-a", digests).await.unwrap();
    store.hold("inv-b", digests).await.unwrap();
    tokio::time::sleep(TICK).await;
    let later = Utc::now();

    store.release("inv-a").await.unwrap();
    assert_eq!(store.sweep(later).await.unwrap(), 0);
    assert!(store.get(&meta.digest).await.is_ok());

    store.release("inv-b").await.unwrap();
    assert_eq!(store.sweep(later).await.unwrap(), 1);
    assert!(store.get(&meta.digest).await.is_err());
}

/// `purge` removes every value, held or not.
pub async fn test_purge(store: Arc<dyn PayloadStore>) {
    let (a, a_bytes) = plain(random_bytes(CHUNK_SIZE + 1, 51));
    let (b, b_bytes) = plain(random_bytes(10, 52));
    store.put(&a, &a_bytes).await.unwrap();
    store.put(&b, &b_bytes).await.unwrap();
    store
        .hold("inv-a", std::slice::from_ref(&a.digest))
        .await
        .unwrap();

    store.purge().await.unwrap();
    for digest in [&a.digest, &b.digest] {
        assert_eq!(store.meta(digest).await.unwrap(), None);
        assert!(store.get(digest).await.is_err());
    }
    if let Some(count) = stat(store.as_ref(), "payloads").await {
        assert_eq!(count, 0);
    }
}

/// The store has a name, and `usage_stats` reports `payloads` and `stored_bytes`.
pub async fn test_usage_stats(store: Arc<dyn PayloadStore>) {
    assert!(!store.backend_name().is_empty());
    store.purge().await.unwrap();
    let (a, a_bytes) = plain(random_bytes(CHUNK_SIZE + 5, 61));
    let (b, b_bytes) = plain(random_bytes(300, 62));
    store.put(&a, &a_bytes).await.unwrap();
    store.put(&b, &b_bytes).await.unwrap();
    store.put(&b, &b_bytes).await.unwrap();

    assert_eq!(stat(store.as_ref(), "payloads").await, Some(2));
    assert_eq!(
        stat(store.as_ref(), "stored_bytes").await,
        Some(a.stored_size + b.stored_size)
    );
}

// ── Through the payload manager ─────────────────────────────────────

/// `mib` MiB of text that barely compresses are stored, and a fresh manager
/// (empty cache) reads them back equal.
pub async fn test_manager_large_value(store: Arc<dyn PayloadStore>, mib: usize) {
    let config = PayloadConfig::default();
    let text = random_text(mib * 1024 * 1024, 71);
    let sealed = manager(&store, config.clone())
        .seal("rows", text.clone())
        .await
        .unwrap();
    let reference = sealed.as_stored().expect("a large value is stored");
    assert_eq!(reference.size, text.len() as u64);
    assert_eq!(reference.digest, digest_of(text.as_bytes()));
    assert!(
        reference.stored_size > reference.size / 2,
        "random text must not shrink much: {reference:?}"
    );

    let fresh = manager(&store, config);
    let opened = fresh.open(&sealed).await.unwrap();
    assert_eq!(opened.len(), text.len());
    assert!(opened == text, "opened value differs");
}

/// A 20 MB JSON list of small records is compressed when stored and comes
/// back equal.
pub async fn test_manager_json_list_compresses(store: Arc<dyn PayloadStore>) {
    let config = PayloadConfig::default();
    let text = json_records(20_000_000);
    let sealed = manager(&store, config.clone())
        .seal("result of load", text.clone())
        .await
        .unwrap();
    let reference = sealed.as_stored().expect("stored");
    assert_eq!(reference.codec, Codec::Zstd);
    assert!(
        reference.stored_size < reference.size / 5,
        "a JSON list compresses well: {reference:?}"
    );
    let stored = store.meta(&reference.digest).await.unwrap().unwrap();
    assert_eq!(&stored, reference);

    let opened = manager(&store, config).open(&sealed).await.unwrap();
    assert!(opened == text, "opened value differs");
}

/// Fifty holders of one 2 MB value store it once; it stays while any of them
/// holds it and goes in the sweep after the last release.
pub async fn test_manager_one_value_many_holders(store: Arc<dyn PayloadStore>) {
    store.purge().await.unwrap();
    let config = PayloadConfig::default().with_sweep_grace_secs(0);
    let m = manager(&store, config);
    let text = json_records(2_000_000);
    let first = m.seal("shared", text.clone()).await.unwrap();
    let again = m.seal("shared", text).await.unwrap();
    assert_eq!(first, again);

    let holders: Vec<String> = (0..50).map(|i| format!("inv-{i}")).collect();
    for holder in &holders {
        m.hold(holder, [&first]).await.unwrap();
    }
    assert_eq!(stat(store.as_ref(), "payloads").await, Some(1));

    let (last, others) = holders.split_last().unwrap();
    for holder in others {
        m.release(holder).await.unwrap();
    }
    tokio::time::sleep(TICK).await;
    assert_eq!(m.sweep().await.unwrap(), 0, "one holder left");
    assert!(m.meta(&first.digest()).await.unwrap().is_some());

    m.release(last).await.unwrap();
    tokio::time::sleep(TICK).await;
    assert_eq!(m.sweep().await.unwrap(), 1);
    assert!(m.meta(&first.digest()).await.unwrap().is_none());
    assert_eq!(stat(store.as_ref(), "payloads").await, Some(0));
}

/// Small values stay inline and never reach the store.
pub async fn test_manager_small_values_stay_inline(store: Arc<dyn PayloadStore>) {
    store.purge().await.unwrap();
    let m = manager(&store, PayloadConfig::default());
    let sealed = m.seal("n", "42".to_owned()).await.unwrap();
    assert_eq!(sealed, Payload::inline("42"));
    assert_eq!(m.open(&sealed).await.unwrap(), "42");
    assert_eq!(stat(store.as_ref(), "payloads").await, Some(0));
}

/// Values written by key are kept by the sweep, small or large; a purge
/// removes them.
pub async fn test_manager_keyed_values_survive_sweep(store: Arc<dyn PayloadStore>) {
    let m = manager(&store, PayloadConfig::default().with_sweep_grace_secs(0));
    let large = json_records(2_000_000);
    m.put_keyed("client-data:large", &large).await.unwrap();
    m.put_keyed("client-data:small", "\"x\"").await.unwrap();
    tokio::time::sleep(TICK).await;
    assert_eq!(m.sweep().await.unwrap(), 0);

    let fresh = manager(&store, PayloadConfig::default());
    assert!(fresh.get_keyed("client-data:large").await.unwrap() == large);
    assert_eq!(fresh.get_keyed("client-data:small").await.unwrap(), "\"x\"");

    fresh.purge().await.unwrap();
    assert!(fresh.get_keyed("client-data:small").await.is_err());
}

/// A value over `max_payload_size` is refused and nothing is written.
pub async fn test_manager_refuses_too_large(store: Arc<dyn PayloadStore>) {
    store.purge().await.unwrap();
    let m = manager(
        &store,
        PayloadConfig::default()
            .with_inline_threshold(16)
            .with_max_payload_size(1000),
    );
    let err = m.seal("rows", "x".repeat(1001)).await.unwrap_err();
    assert!(
        matches!(
            err,
            rustvello_core::error::RustvelloError::PayloadTooLarge { .. }
        ),
        "{err}"
    );
    assert_eq!(stat(store.as_ref(), "payloads").await, Some(0));
}

/// Generate the payload store compliance tests.
///
/// `$setup` is evaluated inside each `async` test (it may use `.await`) and
/// yields a value implementing [`PayloadStore`]; each test gets its own
/// store. `payload_store_suite!(ignored: $setup)` marks every test
/// `#[ignore = "requires Docker"]`. The largest value has 64 MiB;
/// `payload_store_suite!(in_process: $setup)` takes 8 MiB, enough for a store
/// that sends nothing over a connection.
///
/// ```rust,ignore
/// mod payload_store_suite {
///     use rustvello_mem::payload_store::MemPayloadStore;
///     rustvello_test_suite::payload_store_suite!(in_process: MemPayloadStore::new());
/// }
/// ```
#[macro_export]
macro_rules! payload_store_suite {
    (ignored: $setup:expr) => {
        $crate::__payload_store_tests!([ignore = "requires Docker"] $setup, 64);
    };
    (in_process: $setup:expr) => {
        $crate::__payload_store_tests!([] $setup, 8);
    };
    ($setup:expr) => {
        $crate::__payload_store_tests!([] $setup, 64);
    };
}

/// The tests of [`payload_store_suite!`]; not for direct use.
#[doc(hidden)]
#[macro_export]
macro_rules! __payload_store_tests {
    ($attr:tt $setup:expr, $mib:expr) => {
        $crate::__suite_tests!(
            $attr((), $crate::payload_store::shared($setup)),
            store {
                suite_payload_put_get_round_trip: $crate::payload_store::test_put_get_round_trip(
                    store
                ),
                suite_payload_get_missing_errors: $crate::payload_store::test_get_missing_errors(
                    store
                ),
                suite_payload_put_twice_keeps_first:
                    $crate::payload_store::test_put_twice_keeps_first_and_refreshes_use(store),
                suite_payload_reader_never_sees_partial_value:
                    $crate::payload_store::test_reader_never_sees_a_partial_value(store),
                suite_payload_hold_release_sweep: $crate::payload_store::test_hold_release_sweep(
                    store
                ),
                suite_payload_shared_value_kept:
                    $crate::payload_store::test_shared_value_kept_until_last_release(store),
                suite_payload_purge: $crate::payload_store::test_purge(store),
                suite_payload_usage_stats: $crate::payload_store::test_usage_stats(store),
                suite_payload_manager_large_value: $crate::payload_store::test_manager_large_value(
                    store, $mib
                ),
                suite_payload_manager_json_list_compresses:
                    $crate::payload_store::test_manager_json_list_compresses(store),
                suite_payload_manager_one_value_many_holders:
                    $crate::payload_store::test_manager_one_value_many_holders(store),
                suite_payload_manager_small_values_stay_inline:
                    $crate::payload_store::test_manager_small_values_stay_inline(store),
                suite_payload_manager_keyed_values_survive_sweep:
                    $crate::payload_store::test_manager_keyed_values_survive_sweep(store),
                suite_payload_manager_refuses_too_large:
                    $crate::payload_store::test_manager_refuses_too_large(store),
            }
        );
    };
}
