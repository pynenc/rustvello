use std::collections::VecDeque;

use async_trait::async_trait;
use futures_util::stream::BoxStream;
use futures_util::{FutureExt, StreamExt};
use object_store::{
    Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, PutMultipartOptions,
    PutResult,
};

use super::*;
use crate::referee::{Record, Referee, RefereeError, Version};

const STORE: [u8; 16] = [7; 16];

/// What goes wrong with one write.
#[derive(Debug, Clone, Copy)]
enum Fault {
    Fine,
    /// It fails, and nothing was written.
    Before,
    /// It is carried out, and the answer is lost.
    After,
    /// It is carried out, and no answer ever comes.
    Hang,
    /// It fails, and arrives when the test calls [`Faulty::land`].
    Late,
    /// The bucket says that it cannot do this.
    Unknown,
}

#[derive(Debug, Default)]
struct Faults {
    writes: VecDeque<Fault>,
    late: Vec<(Path, PutPayload, PutOptions)>,
    /// Conditions of writes to names with this ending are ignored.
    ignore_creates: Option<&'static str>,
    ignore_updates: Option<&'static str>,
    refuse_updates: bool,
}

/// A bucket in memory that loses answers, shows old lists and forgets
/// conditions.
#[derive(Debug, Default)]
struct Faulty {
    inner: InMemory,
    faults: Mutex<Faults>,
}

impl std::fmt::Display for Faulty {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Faulty")
    }
}

fn lost() -> Error {
    Error::Generic {
        store: "Faulty",
        source: "the connection was lost".into(),
    }
}

impl Faulty {
    fn next(&self, faults: &[Fault]) {
        lock(&self.faults).writes = faults.iter().copied().collect();
    }

    /// The writes that were on their way arrive now.
    fn land(&self) {
        let late = std::mem::take(&mut lock(&self.faults).late);
        for (name, payload, options) in late {
            let _ = self.inner.put_opts(&name, payload, options).now_or_never();
        }
    }

    fn names(&self) -> Vec<Path> {
        self.inner
            .list(None)
            .map(|meta| meta.unwrap().location)
            .collect()
            .now_or_never()
            .unwrap()
    }

    fn bytes(&self, name: &Path) -> Option<Bytes> {
        let found = self.inner.get(name).now_or_never().unwrap().ok()?;
        Some(found.bytes().now_or_never().unwrap().unwrap())
    }

    fn overwrite(&self, name: &Path, bytes: Vec<u8>) {
        self.inner
            .put(name, bytes.into())
            .now_or_never()
            .unwrap()
            .unwrap();
    }
}

#[async_trait]
impl ObjectStore for Faulty {
    async fn put_opts(
        &self,
        name: &Path,
        payload: PutPayload,
        mut options: PutOptions,
    ) -> Result<PutResult, Error> {
        let fault = {
            let mut faults = lock(&self.faults);
            let ignored = match &options.mode {
                PutMode::Overwrite => None,
                PutMode::Create => faults.ignore_creates,
                PutMode::Update(_) if faults.refuse_updates => {
                    return Err(Error::Precondition {
                        path: name.to_string(),
                        source: "refused".into(),
                    })
                }
                PutMode::Update(_) => faults.ignore_updates,
            };
            if ignored.is_some_and(|ending| name.as_ref().ends_with(ending)) {
                options.mode = PutMode::Overwrite;
            }
            let fault = faults.writes.pop_front().unwrap_or(Fault::Fine);
            if matches!(fault, Fault::Late) {
                faults
                    .late
                    .push((name.clone(), payload.clone(), options.clone()));
            }
            fault
        };
        match fault {
            Fault::Fine => self.inner.put_opts(name, payload, options).await,
            Fault::Before | Fault::Late => Err(lost()),
            Fault::After => {
                let _ = self.inner.put_opts(name, payload, options).await;
                Err(lost())
            }
            Fault::Hang => {
                let _ = self.inner.put_opts(name, payload, options).await;
                futures_util::future::pending().await
            }
            Fault::Unknown => Err(Error::NotImplemented),
        }
    }

    async fn put_multipart_opts(
        &self,
        name: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>, Error> {
        self.inner.put_multipart_opts(name, options).await
    }

    async fn get_opts(&self, name: &Path, options: GetOptions) -> Result<GetResult, Error> {
        self.inner.get_opts(name, options).await
    }

    async fn delete(&self, name: &Path) -> Result<(), Error> {
        self.inner.delete(name).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta, Error>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult, Error> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> Result<(), Error> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> Result<(), Error> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

fn quick() -> BucketSettings {
    BucketSettings {
        limit: Duration::from_secs(5),
        tries: 4,
        pause: Duration::from_millis(1),
        runtime: None,
    }
}

fn setup() -> (Arc<Faulty>, Arc<Bucket>) {
    let store = Arc::new(Faulty::default());
    let shared = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let bucket = Bucket::on(shared, "shop/celler", "memory://test", quick()).unwrap();
    (store, bucket)
}

fn record(epoch: u64) -> Record {
    Record {
        store: STORE,
        format: 1,
        epoch,
        writer: [1; 16],
        limit_ms: 5_000,
        list: Vec::new(),
        epochs: vec![(epoch, 1)],
        notes: Vec::new(),
        forced: false,
    }
}

// The referee

#[test]
fn the_record_changes_only_if_nobody_changed_it_since_it_was_read() {
    let (_, bucket) = setup();
    let one = BucketReferee::new(Arc::clone(&bucket));
    let two = BucketReferee::new(Arc::clone(&bucket));
    assert_eq!(one.read(), Ok(None));
    let first = one.write(None, &record(1)).unwrap();
    assert_eq!(two.read(), Ok(Some((first.clone(), record(1)))));
    assert_eq!(two.write(None, &record(9)), Err(RefereeError::Changed));
    let second = two.write(Some(&first), &record(2)).unwrap();
    assert_eq!(
        one.write(Some(&first), &record(3)),
        Err(RefereeError::Changed)
    );
    assert_eq!(one.read(), Ok(Some((second, record(2)))));
    for nonsense in ["", "{}", "7"] {
        let version = Version(nonsense.into());
        assert_eq!(
            one.write(Some(&version), &record(3)),
            Err(RefereeError::Changed)
        );
    }
}

#[test]
fn an_unclear_change_of_the_record_can_be_read_back() {
    let (store, bucket) = setup();
    let referee = BucketReferee::new(Arc::clone(&bucket));
    store.next(&[Fault::After]);
    let answer = referee.write(None, &record(1));
    assert!(matches!(answer, Err(RefereeError::Unclear(_))));
    let (version, found) = referee.read().unwrap().unwrap();
    assert_eq!(found, record(1));

    // It is on its way: whoever writes first wins, never both.
    store.next(&[Fault::Late]);
    let answer = referee.write(Some(&version), &record(2));
    assert!(matches!(answer, Err(RefereeError::Unclear(_))));
    assert_eq!(referee.read(), Ok(Some((version.clone(), record(1)))));
    let third = referee.write(Some(&version), &record(3)).unwrap();
    store.land();
    assert_eq!(referee.read(), Ok(Some((third, record(3)))));
}

#[test]
fn a_write_without_any_answer_ends_after_the_limit() {
    let store = Arc::new(Faulty::default());
    let shared = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let settings = BucketSettings {
        limit: Duration::from_millis(50),
        ..quick()
    };
    let bucket = Bucket::on(shared, "shop/celler", "memory://test", settings).unwrap();
    let referee = BucketReferee::new(bucket);
    store.next(&[Fault::Hang]);
    let answer = referee.write(None, &record(1));
    assert!(matches!(answer, Err(RefereeError::Unclear(_))));
    assert_eq!(referee.read().unwrap().unwrap().1, record(1));
}

#[test]
fn no_two_writes_of_the_record_have_the_same_bytes() {
    let (store, bucket) = setup();
    let referee = BucketReferee::new(Arc::clone(&bucket));
    let name = Path::from("shop/celler/referee");
    let version = referee.write(None, &record(1)).unwrap();
    let first = store.bytes(&name).unwrap();
    referee.write(Some(&version), &record(1)).unwrap();
    assert_ne!(store.bytes(&name).unwrap(), first);
}

#[test]
fn a_record_that_cannot_be_read_is_not_an_absent_one() {
    let (store, bucket) = setup();
    let referee = BucketReferee::new(Arc::clone(&bucket));
    store.overwrite(&Path::from("shop/celler/referee"), b"{ half".to_vec());
    assert!(matches!(referee.read(), Err(RefereeError::Away(_))));
    assert_eq!(referee.write(None, &record(1)), Err(RefereeError::Changed));
}

#[test]
fn the_clock_is_the_buckets_and_leaves_nothing_behind() {
    let (store, bucket) = setup();
    let referee = BucketReferee::new(Arc::clone(&bucket));
    let own = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64;
    let time = referee.clock().unwrap();
    assert!((time - own).abs() < 60_000_000, "{time} and {own}");
    assert!(store.names().is_empty());
}

#[test]
fn a_clock_whose_answer_was_lost_says_nothing_instead_of_an_old_time() {
    let (store, bucket) = setup();
    let referee = BucketReferee::new(Arc::clone(&bucket));
    // The object got its time long before a second try finds it.
    for fault in [Fault::After, Fault::Before] {
        store.next(&[fault]);
        assert_eq!(referee.clock(), None);
        assert!(store.names().is_empty());
    }
}

// The check of the conditions

#[test]
fn a_bucket_that_keeps_conditions_passes_the_check() {
    let (store, bucket) = setup();
    bucket.prove_conditional().unwrap();
    // The creation; the second one; the change; the change with an old version.
    store.next(&[
        Fault::After,
        Fault::After,
        Fault::Fine,
        Fault::After,
        Fault::Fine,
        Fault::Before,
        Fault::Fine,
    ]);
    bucket.prove_conditional().unwrap();
    assert!(store.names().is_empty());
}

#[test]
fn a_bucket_that_does_not_keep_conditions_is_named() {
    type Set = fn(&mut Faults);
    let bad: [(Set, &str); 6] = [
        (|f| f.ignore_creates = Some("one"), "second creation"),
        (|f| f.ignore_creates = Some("race"), "each created"),
        (|f| f.ignore_updates = Some("one"), "an old version"),
        (|f| f.ignore_updates = Some("race"), "each changed"),
        (|f| f.refuse_updates = true, "the right version"),
        (|f| f.writes = [Fault::Unknown].into(), "says so itself"),
    ];
    for (set, words) in bad {
        let (store, bucket) = setup();
        set(&mut lock(&store.faults));
        match bucket.prove_conditional() {
            Err(BucketError::NotConditional(text)) => {
                assert!(text.contains(words), "{words}: {text}");
            }
            other => panic!("{words}: {other:?}"),
        }
    }
}

#[test]
fn a_bucket_that_is_away_is_not_called_unfit() {
    let (store, bucket) = setup();
    store.next(&[Fault::Before; 40]);
    let answer = bucket.prove_conditional();
    assert!(matches!(answer, Err(BucketError::Unclear(_))), "{answer:?}");
}

// Addresses and threads

#[test]
fn an_address_names_the_kind_the_bucket_and_the_prefix() {
    let open = |address: &str| Bucket::open(address, quick());
    let one = open("memory://an-address-names/shop/").unwrap();
    let two = open("memory://an-address-names/shop").unwrap();
    let elsewhere = open("memory://an-address-names").unwrap();
    let of = |bucket: &Arc<Bucket>| BucketReferee::new(Arc::clone(bucket));
    let version = of(&one).write(None, &record(1)).unwrap();
    assert_eq!(of(&two).read(), Ok(Some((version, record(1)))));
    assert_eq!(of(&elsewhere).read(), Ok(None));
    assert_eq!(one.address(), "memory://an-address-names/shop");
    assert_eq!(
        BucketReferee::new(two).describe(),
        "object memory://an-address-names/shop/referee"
    );
    open("s3://shop/celler").unwrap();
    for bad in [
        "",
        "shop",
        "s3://",
        "s3:///celler",
        "ftp://shop",
        "s3://shop/a//b",
    ] {
        assert!(matches!(open(bad), Err(BucketError::Refused(_))), "{bad:?}");
    }
}

#[test]
fn a_bucket_works_on_a_given_runtime_and_from_its_threads() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let given = BucketSettings {
        runtime: Some(runtime.handle().clone()),
        ..quick()
    };
    for settings in [given, quick()] {
        runtime.block_on(async {
            let store = Arc::new(InMemory::new());
            let bucket = Bucket::on(store, "", "memory://test", settings).unwrap();
            bucket.prove_conditional().unwrap();
        });
    }
}
