use std::collections::{BTreeSet, VecDeque};
use std::ops::Range;

use async_trait::async_trait;
use futures_util::stream::BoxStream;
use futures_util::FutureExt;
use object_store::{
    Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, PutMultipartOptions,
    PutResult,
};
use rustvello_celler_log::folder::Kind;
use rustvello_celler_log::{seeds, End, Frame, Head};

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
    /// Lists know only these names.
    listed: Option<BTreeSet<Path>>,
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

    /// From now on lists show what is there now.
    fn freeze_lists(&self) {
        lock(&self.faults).listed = Some(self.names().into_iter().collect());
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

    fn remove(&self, name: &Path) {
        self.inner.delete(name).now_or_never().unwrap().unwrap();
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
        let listed = lock(&self.faults).listed.clone();
        self.inner
            .list(prefix)
            .try_filter(move |meta| {
                let shown = listed
                    .as_ref()
                    .is_none_or(|names| names.contains(&meta.location));
                futures_util::future::ready(shown)
            })
            .boxed()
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
        part_bytes: 10,
        read_ahead: 3,
        runtime: None,
    }
}

fn setup() -> (Arc<Faulty>, Arc<Bucket>) {
    let store = Arc::new(Faulty::default());
    let shared = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let bucket = Bucket::on(shared, "shop/celler", "memory://test", quick()).unwrap();
    (store, bucket)
}

fn log_of(bucket: &Arc<Bucket>) -> BucketLog {
    BucketLog::new(Arc::clone(bucket), STORE)
}

fn frame(after: End, epoch: u64) -> Frame {
    let position = after.position + 1;
    let head = Head {
        store: STORE,
        format: 1,
        epoch,
        position,
        prev: after.hash,
        ..Head::default()
    };
    Frame::new(
        head,
        format!("change {position} of epoch {epoch}").as_bytes(),
        b"body",
    )
}

fn frames(mut after: End, epoch: u64, count: usize) -> Vec<Frame> {
    (0..count)
        .map(|_| {
            let frame = frame(after, epoch);
            after = frame.end();
            frame
        })
        .collect()
}

/// Every frame as an object of its own.
fn append_each(log: &BucketLog, frames: &[Frame]) {
    for frame in frames {
        log.append(std::slice::from_ref(frame)).unwrap();
    }
}

fn read_all(log: &BucketLog, from: u64) -> Vec<Frame> {
    log.read_from(from)
        .unwrap()
        .collect::<BucketResult<_>>()
        .unwrap()
}

fn log_object(epoch: u64, first: u64) -> Path {
    Path::from(format!("shop/celler/log/{epoch:020}/{first:020}"))
}

// The log

#[test]
fn frames_come_back_in_order_over_objects_and_epochs() {
    let (_, bucket) = setup();
    let first = log_of(&bucket);
    first.start(1, End::default()).unwrap();
    let mut all = frames(End::default(), 1, 9);
    first.append(&all[..3]).unwrap();
    first.append(&all[3..4]).unwrap();
    assert_eq!(first.append(&all[4..]).unwrap(), all[8].end());

    let second = log_of(&bucket);
    assert_eq!(second.close(2).unwrap(), all[8].end());
    let more = frames(all[8].end(), 2, 7);
    append_each(&second, &more);
    all.extend(more);

    let third = log_of(&bucket);
    assert_eq!(third.close(3).unwrap(), all[15].end());
    let more = frames(all[15].end(), 3, 2);
    third.append(&more).unwrap();
    all.extend(more);

    for log in [first, second, third, log_of(&bucket)] {
        assert_eq!(log.end().unwrap(), Some(all[17].end()));
        for from in 1..=18 {
            assert_eq!(read_all(&log, from as u64), all[from - 1..], "from {from}");
        }
        assert!(read_all(&log, 19).is_empty());
    }
}

#[test]
fn a_marker_is_smaller_than_any_frame() {
    assert!(super::log::MARKER_SIZE < Frame::new(Head::default(), b"", b"").bytes().len());
}

#[test]
fn after_an_unclear_answer_the_object_is_read_back() {
    let (store, bucket) = setup();
    let log = log_of(&bucket);
    log.start(1, End::default()).unwrap();
    let all = frames(End::default(), 1, 4);
    store.next(&[Fault::After]);
    log.append(&all[..1]).unwrap();
    store.next(&[Fault::Before, Fault::Before, Fault::After]);
    log.append(&all[1..2]).unwrap();
    store.next(&[Fault::Before; 4]);
    let answer = log.append(&all[2..]);
    assert!(matches!(answer, Err(BucketError::Unclear(_))), "{answer:?}");
    assert_eq!(log_of(&bucket).end().unwrap(), Some(all[1].end()));
    log.append(&all[2..]).unwrap();
    assert_eq!(read_all(&log_of(&bucket), 1), all);
}

#[test]
fn a_write_without_any_answer_ends_after_the_limit() {
    let store = Arc::new(Faulty::default());
    let shared = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let settings = BucketSettings {
        limit: Duration::from_millis(100),
        ..quick()
    };
    let bucket = Bucket::on(shared, "shop/celler", "memory://test", settings).unwrap();
    let log = log_of(&bucket);
    log.start(1, End::default()).unwrap();
    let all = frames(End::default(), 1, 1);
    store.next(&[Fault::Hang]);
    assert_eq!(log.append(&all).unwrap(), all[0].end());
}

#[test]
fn a_repeat_with_more_frames_goes_on_after_what_landed() {
    let (store, bucket) = setup();
    let log = log_of(&bucket);
    log.start(1, End::default()).unwrap();
    let all = frames(End::default(), 1, 3);
    store.next(&[Fault::Late; 4]);
    assert!(matches!(
        log.append(&all[..1]),
        Err(BucketError::Unclear(_))
    ));
    store.land();
    assert_eq!(log.append(&all).unwrap(), all[2].end());
    assert_eq!(log.append(&all[1..]).unwrap(), all[2].end());
    assert_eq!(read_all(&log, 1), all);
}

#[test]
fn an_object_that_takes_the_name_of_the_marker_first_belongs_to_the_log() {
    let (store, bucket) = setup();
    let old = log_of(&bucket);
    old.start(1, End::default()).unwrap();
    let all = frames(End::default(), 1, 4);
    append_each(&old, &all[..1]);
    // The new writer does not see the last objects in its list.
    store.freeze_lists();
    append_each(&old, &all[1..3]);
    let new = log_of(&bucket);
    assert_eq!(new.close(2).unwrap(), all[2].end());
    assert_eq!(
        old.append(&all[3..]),
        Err(BucketError::Superseded { by: 2 })
    );
    assert_eq!(read_all(&new, 1), all[..3]);
}

#[test]
fn after_the_marker_no_frame_of_the_old_writer_is_part_of_the_log() {
    let (_, bucket) = setup();
    let old = log_of(&bucket);
    old.start(1, End::default()).unwrap();
    let new = log_of(&bucket);
    let mut accepted = Vec::new();
    std::thread::scope(|scope| {
        let closer = scope.spawn(|| {
            std::thread::sleep(Duration::from_millis(20));
            new.close(2).unwrap()
        });
        let mut end = End::default();
        let refused = loop {
            let next = frame(end, 1);
            match old.append(std::slice::from_ref(&next)) {
                Ok(now) => end = now,
                Err(error) => break error,
            }
            accepted.push(next);
            // As a writer that waits for calls: it leaves a gap for the marker.
            std::thread::sleep(Duration::from_millis(u64::from(end.position % 2 == 0)));
        };
        assert_eq!(refused, BucketError::Superseded { by: 2 });
        assert_eq!(closer.join().unwrap(), end);
    });

    // A writer that ignores the refusal and goes on under the names behind it.
    let end = accepted.last().map_or(End::default(), Frame::end);
    for stray in &frames(end, 1, 5)[1..] {
        let name = log_object(1, stray.head.position);
        assert_eq!(bucket.create(&name, stray.bytes()).unwrap(), None);
    }
    let later = frames(end, 2, 5);
    append_each(&new, &later);
    let whole = [accepted, later].concat();
    for log in [new, log_of(&bucket)] {
        assert_eq!(log.end().unwrap(), Some(whole[whole.len() - 1].end()));
        assert_eq!(read_all(&log, 1), whole);
        for from in whole.len() - 6..=whole.len() {
            assert_eq!(read_all(&log, from as u64), whole[from - 1..]);
        }
    }
    let third = log_of(&bucket);
    assert_eq!(third.close(3).unwrap(), whole[whole.len() - 1].end());
}

#[test]
fn a_late_write_of_the_old_writer_meets_the_marker() {
    let (store, bucket) = setup();
    let old = log_of(&bucket);
    old.start(1, End::default()).unwrap();
    let all = frames(End::default(), 1, 3);
    append_each(&old, &all[..2]);
    store.next(&[Fault::Late; 4]);
    assert!(matches!(
        old.append(&all[2..]),
        Err(BucketError::Unclear(_))
    ));
    let new = log_of(&bucket);
    assert_eq!(new.close(2).unwrap(), all[1].end());
    store.land();
    assert_eq!(
        old.append(&all[2..]),
        Err(BucketError::Superseded { by: 2 })
    );
    assert_eq!(read_all(&log_of(&bucket), 1), all[..2]);
}

#[test]
fn a_writer_can_ask_whether_somebody_closed_its_log() {
    let (store, bucket) = setup();
    let old = log_of(&bucket);
    assert!(matches!(old.confirm(), Err(BucketError::Refused(_))));
    old.start(1, End::default()).unwrap();
    let all = frames(End::default(), 1, 2);
    append_each(&old, &all[..1]);
    assert_eq!(old.confirm().unwrap(), all[0].end());
    // A write lands after its writer gave up on it, and then comes the marker.
    store.next(&[Fault::Late; 4]);
    assert!(old.append(&all[1..]).is_err());
    store.land();
    assert_eq!(old.confirm().unwrap(), all[0].end());
    assert_eq!(log_of(&bucket).close(2).unwrap(), all[1].end());
    assert_eq!(old.confirm(), Err(BucketError::Superseded { by: 2 }));
    assert!(matches!(
        old.append(&all[1..]),
        Err(BucketError::Refused(_))
    ));
}

#[test]
fn without_conditions_an_old_writer_gets_in_so_the_check_has_to_stop_the_bucket() {
    let (store, bucket) = setup();
    let old = log_of(&bucket);
    old.start(1, End::default()).unwrap();
    let all = frames(End::default(), 1, 3);
    append_each(&old, &all[..2]);
    let new = log_of(&bucket);
    new.close(2).unwrap();
    lock(&store.faults).ignore_creates = Some("");
    old.append(&all[2..]).unwrap();
    assert_eq!(read_all(&log_of(&bucket), 1), all);
    assert!(matches!(
        bucket.prove_conditional(),
        Err(BucketError::NotConditional(_))
    ));
}

#[test]
fn an_epoch_that_never_wrote_is_closed_too() {
    let (_, bucket) = setup();
    let first = log_of(&bucket);
    first.start(1, End::default()).unwrap();
    let mut all = frames(End::default(), 1, 2);
    first.append(&all).unwrap();
    let second = log_of(&bucket);
    second.close(2).unwrap();
    let third = log_of(&bucket);
    assert_eq!(third.close(3).unwrap(), all[1].end());
    assert_eq!(
        second.append(&frames(all[1].end(), 2, 1)),
        Err(BucketError::Superseded { by: 3 })
    );
    let more = frames(all[1].end(), 3, 2);
    third.append(&more).unwrap();
    all.extend(more);
    assert_eq!(read_all(&log_of(&bucket), 1), all);
}

#[test]
fn a_writer_that_comes_after_a_newer_one_never_writes() {
    let (_, bucket) = setup();
    let first = log_of(&bucket);
    first.start(1, End::default()).unwrap();
    let third = log_of(&bucket);
    third.close(3).unwrap();
    let second = log_of(&bucket);
    assert_eq!(second.close(2), Err(BucketError::Superseded { by: 3 }));
    assert!(matches!(
        second.append(&frames(End::default(), 2, 1)),
        Err(BucketError::Refused(_))
    ));
    assert_eq!(
        second.start(2, End::default()),
        Err(BucketError::Refused(
            "the bucket has a log already, begun by epoch 1: close it instead".into()
        ))
    );
}

#[test]
fn a_marker_with_an_unclear_answer_is_found_again() {
    let (store, bucket) = setup();
    let old = log_of(&bucket);
    old.start(1, End::default()).unwrap();
    let all = frames(End::default(), 1, 2);
    append_each(&old, &all[..1]);

    let new = log_of(&bucket);
    store.next(&[Fault::Late; 4]);
    assert!(matches!(new.close(2), Err(BucketError::Unclear(_))));
    assert!(matches!(
        new.append(&frames(all[0].end(), 2, 1)),
        Err(BucketError::Refused(_))
    ));
    // The old writer is faster than the marker that is still on its way.
    append_each(&old, &all[1..]);
    store.land();
    store.next(&[Fault::After]);
    assert_eq!(new.close(2).unwrap(), all[1].end());
    assert_eq!(new.close(2).unwrap(), all[1].end());
    assert_eq!(read_all(&log_of(&bucket), 1), all);
}

#[test]
fn a_list_that_is_behind_hides_nothing() {
    let (store, bucket) = setup();
    store.freeze_lists();
    let mut all = Vec::new();
    let mut end = End::default();
    for epoch in 1..=4 {
        let log = log_of(&bucket);
        if epoch == 1 {
            log.start(1, end).unwrap();
        } else {
            assert_eq!(log.close(epoch).unwrap(), end);
        }
        let more = frames(end, epoch, 5);
        append_each(&log, &more);
        end = more[4].end();
        all.extend(more);
    }
    let reader = log_of(&bucket);
    for from in [1, 4, 5, 6, 13, 20] {
        assert_eq!(read_all(&reader, from as u64), all[from - 1..]);
    }
}

#[test]
fn damage_and_missing_objects_end_the_reading_with_an_error() {
    let (store, bucket) = setup();
    let log = log_of(&bucket);
    log.start(1, End::default()).unwrap();
    let all = frames(End::default(), 1, 5);
    append_each(&log, &all);
    let name = log_object(1, 3);
    let whole = store.bytes(&name).unwrap();

    let check = |what: &str| {
        let mut found = log.read_from(1).unwrap();
        assert_eq!(found.next(), Some(Ok(all[0].clone())), "{what}");
        assert_eq!(found.next(), Some(Ok(all[1].clone())), "{what}");
        let error = found.next().unwrap().unwrap_err();
        assert!(
            matches!(&error, BucketError::Damage { object, .. } if *object == name.to_string()),
            "{what}: {error}"
        );
        assert_eq!(found.next(), None, "{what}");
    };
    for at in 0..whole.len() {
        let mut bytes = whole.to_vec();
        bytes[at] ^= 0x10;
        store.overwrite(&name, bytes);
        check(&format!("a changed byte at {at}"));
    }
    store.overwrite(&name, whole[..whole.len() - 1].to_vec());
    check("a cut object");
    store.overwrite(&name, Vec::new());
    check("an empty object");
    store.overwrite(&name, frame(End::default(), 1).bytes().to_vec());
    check("an object of another place");
    store.overwrite(&name, frame(all[0].end(), 1).bytes().to_vec());
    check("a frame of another position");
    store.remove(&name);
    check("a missing object");
}

#[test]
fn a_frame_on_another_chain_is_damage() {
    let (store, bucket) = setup();
    let log = log_of(&bucket);
    log.start(1, End::default()).unwrap();
    let all = frames(End::default(), 1, 3);
    append_each(&log, &all);
    let other = End {
        position: 1,
        hash: [9; 16],
    };
    store.overwrite(&log_object(1, 2), frame(other, 1).bytes().to_vec());
    let found: Vec<_> = log.read_from(1).unwrap().collect();
    assert_eq!(found.len(), 2);
    assert!(matches!(found[1], Err(BucketError::Damage { .. })));
}

#[test]
fn frames_that_do_not_follow_are_not_written() {
    let (store, bucket) = setup();
    let log = log_of(&bucket);
    log.start(2, End::default()).unwrap();
    let all = frames(End::default(), 2, 3);
    log.append(&all[..1]).unwrap();
    let names = store.names();
    let foreign = Frame::new(
        Head {
            store: [8; 16],
            ..all[1].head
        },
        b"x",
        b"",
    );
    for wrong in [
        &all[2..],
        &frames(all[0].end(), 3, 1),
        &frames(End::default(), 1, 3),
        &[foreign],
    ] {
        assert!(log.append(wrong).is_err());
    }
    assert_eq!(store.names(), names);
}

#[test]
fn the_buckets_log_is_compared_with_the_writers() {
    let (_, bucket) = setup();
    let log = log_of(&bucket);
    log.start(1, End::default()).unwrap();
    let all = frames(End::default(), 1, 5);
    append_each(&log, &all);
    let own = |position: u64| Ok(all.get(position as usize - 1).map(Frame::end));
    let seen = log.compare(2, &mut { own }).unwrap();
    assert_eq!((seen.frames, seen.end), (4, Some(all[4].end())));
    let mut other = |position: u64| {
        if position == 4 {
            Ok(Some(End::default()))
        } else {
            own(position)
        }
    };
    assert_eq!(
        log.compare(1, &mut other),
        Err(BucketError::Differs { position: 4 })
    );
}

#[test]
fn a_bucket_that_comes_back_goes_on_with_the_writers_log() {
    let (_, bucket) = setup();
    let first = log_of(&bucket);
    first.start(1, End::default()).unwrap();
    let old = frames(End::default(), 1, 5);
    append_each(&first, &old);

    // The writer's log went another way after frame 3.
    let second = log_of(&bucket);
    second.restart_after(2, old[2].end()).unwrap();
    let new = frames(old[2].end(), 2, 3);
    append_each(&second, &new);
    let whole = [&old[..3], &new[..]].concat();
    for from in 1..=6 {
        assert_eq!(
            read_all(&log_of(&bucket), from as u64),
            whole[from - 1..],
            "from {from}"
        );
    }
    assert!(matches!(
        second.restart_after(2, old[2].end()),
        Err(BucketError::Refused(_))
    ));

    // The writer has no longer the frames that the bucket lacks.
    let far = End {
        position: 100,
        hash: [3; 16],
    };
    let third = log_of(&bucket);
    third.restart_after(3, far).unwrap();
    let last = frames(far, 3, 2);
    append_each(&third, &last);
    let reader = log_of(&bucket);
    assert_eq!(read_all(&reader, 101), last);
    let found: Vec<_> = reader.read_from(1).unwrap().collect();
    assert_eq!(found.len(), 7);
    assert_eq!(found[6], Err(BucketError::Gone { position: 7 }));
    let found: Vec<_> = reader.read_from(50).unwrap().collect();
    assert_eq!(found, [Err(BucketError::Gone { position: 50 })]);
}

#[test]
fn the_log_of_another_store_is_refused() {
    let (_, bucket) = setup();
    log_of(&bucket).start(1, End::default()).unwrap();
    let other = BucketLog::new(Arc::clone(&bucket), [8; 16]);
    assert!(matches!(other.end(), Err(BucketError::Refused(_))));
    assert!(other.start(1, End::default()).is_err());
    assert!(other.close(2).is_err());
}

#[test]
fn a_bucket_that_was_emptied_and_begun_again_is_another_place() {
    let (store, bucket) = setup();
    let log = log_of(&bucket);
    assert_eq!(log.id().unwrap(), None);
    log.start(1, End::default()).unwrap();
    let id = log.id().unwrap();
    append_each(&log, &frames(End::default(), 1, 2));
    log_of(&bucket).close(2).unwrap();
    assert_eq!(log_of(&bucket).id().unwrap(), id);
    for name in store.names() {
        store.remove(&name);
    }
    let again = log_of(&bucket);
    again.start(3, End::default()).unwrap();
    assert_ne!(again.id().unwrap(), id);
}

#[test]
fn a_bucket_without_a_log_is_not_an_empty_log() {
    let (_, bucket) = setup();
    let log = log_of(&bucket);
    assert_eq!(log.end().unwrap(), None);
    assert!(matches!(log.close(2), Err(BucketError::Refused(_))));
    assert!(log.read_from(1).is_err());
}

// Deleting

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
    }
}

fn snapshot(bucket: &Bucket, name: &str, at: End) -> SnapshotPointer {
    let bytes = format!("the state at {}", at.position);
    let file = bucket
        .put_file(Kind::Snapshot, name, Vec::new(), &mut bytes.as_bytes())
        .unwrap();
    SnapshotPointer {
        at,
        texts: at,
        name: name.into(),
        size: file.size,
        hash: file.hash,
    }
}

#[test]
fn only_what_the_named_snapshot_covers_is_deleted_and_never_a_marker() {
    let (store, bucket) = setup();
    let referee = BucketReferee::new(Arc::clone(&bucket));
    referee.write(None, &record(1)).unwrap();
    let old = log_of(&bucket);
    old.start(1, End::default()).unwrap();
    let all = frames(End::default(), 1, 10);
    append_each(&old, &all);

    assert_eq!(old.delete_before(&referee, 1, u64::MAX), Ok(0));
    let pointer = snapshot(&bucket, "at-6", all[5].end());
    referee.move_snapshot(1, &pointer).unwrap();
    assert_eq!(old.delete_before(&referee, 1, 4), Ok(3));
    assert_eq!(old.delete_before(&referee, 1, u64::MAX), Ok(3));
    assert_eq!(old.delete_before(&referee, 1, u64::MAX), Ok(0));
    for log in [&old, &log_of(&bucket)] {
        assert_eq!(read_all(log, 7), all[6..]);
        let found: Vec<_> = log.read_from(5).unwrap().collect();
        assert_eq!(found, [Err(BucketError::Gone { position: 5 })]);
    }

    let new = log_of(&bucket);
    new.close(2).unwrap();
    let more = frames(all[9].end(), 2, 2);
    append_each(&new, &more);
    let (version, _) = referee.read().unwrap().unwrap();
    referee.write(Some(&version), &record(2)).unwrap();
    assert_eq!(
        old.delete_before(&referee, 1, u64::MAX),
        Err(BucketError::Superseded { by: 2 })
    );
    let pointer = snapshot(&bucket, "at-11", more[0].end());
    referee.move_snapshot(2, &pointer).unwrap();
    // Frames 7 to 11; the marker between 10 and 11 stays.
    assert_eq!(new.delete_before(&referee, 2, u64::MAX), Ok(5));
    assert!(store.names().contains(&log_object(1, 11)));
    assert_eq!(
        old.append(&frames(all[9].end(), 1, 1)),
        Err(BucketError::Superseded { by: 2 })
    );
    let reader = log_of(&bucket);
    assert_eq!(read_all(&reader, 12), more[1..]);
    assert_eq!(reader.end().unwrap(), Some(more[1].end()));
}

#[test]
fn frames_with_texts_that_a_snapshot_names_stay_there() {
    let (_, bucket) = setup();
    let referee = BucketReferee::new(Arc::clone(&bucket));
    referee.write(None, &record(1)).unwrap();
    let log = log_of(&bucket);
    log.start(1, End::default()).unwrap();
    let all = frames(End::default(), 1, 10);
    append_each(&log, &all);
    assert_eq!(log.whole_after(), Ok(Some(End::default())));

    let pointer = SnapshotPointer {
        texts: all[2].end(),
        ..snapshot(&bucket, "at-6", all[5].end())
    };
    referee.move_snapshot(1, &pointer).unwrap();
    assert_eq!(log.delete_before(&referee, 1, u64::MAX), Ok(3));
    assert_eq!(read_all(&log, 4), all[3..]);
    assert_eq!(log_of(&bucket).whole_after(), Ok(Some(all[2].end())));

    // What is gone cannot be named again, nor what comes after the snapshot.
    for texts in [all[1].end(), all[8].end()] {
        let wrong = SnapshotPointer {
            texts,
            ..snapshot(&bucket, "at-8", all[7].end())
        };
        let answer = referee.move_snapshot(1, &wrong);
        assert!(matches!(answer, Err(BucketError::Refused(_))), "{answer:?}");
    }
}

#[test]
fn no_marker_goes_into_the_name_of_a_deleted_frame_when_the_list_is_behind() {
    let (store, bucket) = setup();
    let referee = BucketReferee::new(Arc::clone(&bucket));
    referee.write(None, &record(1)).unwrap();
    let old = log_of(&bucket);
    old.start(1, End::default()).unwrap();
    let begun: BTreeSet<_> = store.names().into_iter().collect();
    let all = frames(End::default(), 1, 6);
    append_each(&old, &all[..2]);
    let two: BTreeSet<_> = store.names().into_iter().collect();
    append_each(&old, &all[2..]);
    let pointer = snapshot(&bucket, "at-4", all[3].end());
    referee.move_snapshot(1, &pointer).unwrap();
    assert_eq!(old.delete_before(&referee, 1, u64::MAX), Ok(4));

    for behind in [begun, two] {
        lock(&store.faults).listed = Some(behind);
        let answer = log_of(&bucket).close(2);
        assert!(matches!(answer, Err(BucketError::Away(_))), "{answer:?}");
        assert!(!store.names().contains(&log_object(1, 1)));
    }
    lock(&store.faults).listed = None;
    assert_eq!(log_of(&bucket).close(2), Ok(all[5].end()));
    assert_eq!(read_all(&log_of(&bucket), 5), all[4..]);
}

#[test]
fn a_frame_that_lands_again_after_it_was_deleted_is_no_damage() {
    let (store, bucket) = setup();
    let referee = BucketReferee::new(Arc::clone(&bucket));
    referee.write(None, &record(1)).unwrap();
    let log = log_of(&bucket);
    log.start(1, End::default()).unwrap();
    let all = frames(End::default(), 1, 8);
    append_each(&log, &all[..2]);
    store.next(&[Fault::Late]);
    append_each(&log, &all[2..]);
    let pointer = snapshot(&bucket, "at-6", all[5].end());
    referee.move_snapshot(1, &pointer).unwrap();
    assert_eq!(log.delete_before(&referee, 1, u64::MAX), Ok(6));
    store.land();
    assert!(store.names().contains(&log_object(1, 3)));
    let found: Vec<_> = log_of(&bucket).read_from(5).unwrap().collect();
    assert_eq!(found, [Err(BucketError::Gone { position: 5 })]);
    assert_eq!(read_all(&log_of(&bucket), 7), all[6..]);
}

#[test]
fn a_file_that_a_start_still_needs_is_not_deleted() {
    let (store, bucket) = setup();
    let referee = BucketReferee::new(Arc::clone(&bucket));
    referee.write(None, &record(1)).unwrap();
    let at = |position| End {
        position,
        hash: [1; 16],
    };
    bucket
        .put_file(
            Kind::Payload,
            "large",
            Vec::new(),
            &mut &b"twenty-five bytes of text"[..],
        )
        .unwrap();
    let old = snapshot(&bucket, "at-5", at(5));
    let refused = |kind, name: &str, until| {
        let answer = bucket.delete_file(&referee, kind, name, until);
        assert!(matches!(answer, Err(BucketError::Refused(_))), "{answer:?}");
    };
    refused(Kind::Payload, "large", 1);
    referee.move_snapshot(1, &old).unwrap();
    refused(Kind::Payload, "large", 6);
    refused(Kind::Snapshot, "at-5", 5);
    referee
        .move_snapshot(1, &snapshot(&bucket, "at-9", at(9)))
        .unwrap();
    bucket
        .delete_file(&referee, Kind::Payload, "large", 6)
        .unwrap();
    bucket
        .delete_file(&referee, Kind::Snapshot, "at-5", 5)
        .unwrap();
    assert_eq!(bucket.file(Kind::Payload, "large").unwrap(), None);
    assert_eq!(bucket.files(Kind::Snapshot).unwrap(), ["at-9"]);
    let left = store.names();
    assert!(!left.iter().any(|name| name.as_ref().contains("large")));
}

// Files

#[test]
fn a_file_is_written_once_and_comes_back_whole() {
    let (_, bucket) = setup();
    let bytes: Vec<u8> = (0..35).collect();
    for (name, bytes) in [
        ("cold-1", &bytes[..]),
        ("even", &bytes[..30]),
        ("empty", &[]),
    ] {
        let file = bucket
            .put_file(Kind::Cold, name, vec![1], &mut &bytes[..])
            .unwrap();
        assert_eq!(file.size, bytes.len() as u64);
        assert_eq!(file.hash, rustvello_celler_log::frame::hash(bytes));
        let mut back = Vec::new();
        assert_eq!(bucket.read_file(Kind::Cold, name, &mut back).unwrap(), file);
        assert_eq!(back, bytes);
        // The same again is fine, also with another note.
        let again = bucket.put_file(Kind::Cold, name, vec![2], &mut &bytes[..]);
        assert_eq!(again.unwrap(), file);
        for other in [&b"other bytes"[..], &[bytes, b"and more"].concat()] {
            let answer = bucket.put_file(Kind::Cold, name, vec![1], &mut &other[..]);
            assert!(matches!(answer, Err(BucketError::Taken { .. })), "{name}");
        }
        assert_eq!(bucket.file(Kind::Cold, name).unwrap(), Some(file));
    }
    assert_eq!(
        bucket.files(Kind::Cold).unwrap(),
        ["cold-1", "empty", "even"]
    );
    assert_eq!(bucket.file(Kind::Payload, "cold-1").unwrap(), None);
    for bad in ["", "a/b", "..", ".hidden", "a b"] {
        assert!(bucket.file(Kind::Cold, bad).is_err(), "{bad:?}");
    }
}

#[test]
fn any_piece_of_a_file_can_be_read() {
    let (_, bucket) = setup();
    let bytes: Vec<u8> = (0..35).collect();
    let file = bucket
        .put_file(Kind::Cold, "cold", Vec::new(), &mut &bytes[..])
        .unwrap();
    let piece = |range: Range<usize>| {
        bucket
            .read_file_range(&file, range.start as u64, range.len())
            .unwrap()
    };
    for start in [0, 1, 9, 10, 11, 29, 30, 34, 35, 40] {
        for length in [0, 1, 9, 10, 11, 25, 60] {
            let expected = bytes.get(start..).unwrap_or_default();
            let expected = &expected[..length.min(expected.len())];
            assert_eq!(
                piece(start..start + length),
                expected,
                "{length} at {start}"
            );
        }
    }
}

#[test]
fn a_file_without_its_last_object_is_not_there() {
    let (store, bucket) = setup();
    let bytes: Vec<u8> = (0..25).collect();
    let put = || bucket.put_file(Kind::Snapshot, "half", Vec::new(), &mut &bytes[..]);
    let mut faults = vec![Fault::Fine; 3];
    faults.extend([Fault::Before; 4]);
    store.next(&faults);
    assert!(matches!(put(), Err(BucketError::Unclear(_))));
    assert_eq!(bucket.file(Kind::Snapshot, "half").unwrap(), None);
    assert!(bucket.files(Kind::Snapshot).unwrap().is_empty());
    put().unwrap();
    assert_eq!(bucket.files(Kind::Snapshot).unwrap(), ["half"]);
}

#[test]
fn the_parts_of_a_writer_that_died_can_be_found_and_deleted() {
    let (store, bucket) = setup();
    let referee = BucketReferee::new(Arc::clone(&bucket));
    referee.write(None, &record(1)).unwrap();
    let pointer = snapshot(&bucket, "whole-one", frame(End::default(), 1).end());
    referee.move_snapshot(1, &pointer).unwrap();
    let put = |text: &str| {
        let mut bytes = text.as_bytes();
        bucket.put_file(Kind::Snapshot, "half", Vec::new(), &mut bytes)
    };
    store.next(&[[Fault::Fine; 2].as_slice(), &[Fault::Before; 4]].concat());
    put("the first writer comes this far").unwrap_err();
    assert_eq!(bucket.files(Kind::Snapshot).unwrap(), ["whole-one"]);
    assert_eq!(bucket.half_files(Kind::Snapshot).unwrap(), ["half"]);
    // They are in the way of another file with this name.
    assert!(matches!(
        put("another text"),
        Err(BucketError::Taken { .. })
    ));
    bucket
        .delete_file(&referee, Kind::Snapshot, "half", 0)
        .unwrap();
    assert!(bucket.half_files(Kind::Snapshot).unwrap().is_empty());
    put("another text").unwrap();
}

#[test]
fn a_file_with_a_changed_or_missing_part_is_damage() {
    let (store, bucket) = setup();
    let bytes: Vec<u8> = (0..25).collect();
    bucket
        .put_file(Kind::Cold, "cold", Vec::new(), &mut &bytes[..])
        .unwrap();
    let part = Path::from("shop/celler/files/cold/cold/00000001");
    let read = || bucket.read_file(Kind::Cold, "cold", &mut Vec::new());
    store.overwrite(&part, vec![0; 10]);
    assert!(matches!(read(), Err(BucketError::Damage { .. })));
    store.remove(&part);
    assert!(matches!(read(), Err(BucketError::Damage { .. })));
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
fn epoch_and_snapshot_pointer_are_one_object() {
    let (store, bucket) = setup();
    let referee = BucketReferee::new(Arc::clone(&bucket));
    let at = |position| End {
        position,
        hash: [1; 16],
    };
    let first = snapshot(&bucket, "at-5", at(5));
    assert!(referee.move_snapshot(1, &first).is_err());
    let version = referee.write(None, &record(1)).unwrap();
    // Also when the answer is lost.
    store.next(&[Fault::After]);
    let moved = referee.move_snapshot(1, &first).unwrap();
    // Whoever read the record before the move has to read it again.
    assert_eq!(
        referee.write(Some(&version), &record(2)),
        Err(RefereeError::Changed)
    );
    // A keeper that never read the pointer does not lose it.
    let other = BucketReferee::new(Arc::clone(&bucket));
    let version = other.write(Some(&moved), &record(2)).unwrap();
    let (now, found, pointer) = referee.read_all().unwrap().unwrap();
    assert_eq!((now, found), (version, record(2)));
    assert_eq!(pointer, Some(first.clone()));

    let second = snapshot(&bucket, "at-9", at(9));
    assert_eq!(
        referee.move_snapshot(1, &second),
        Err(BucketError::Superseded { by: 2 })
    );
    referee.move_snapshot(2, &second).unwrap();
    let back = referee.move_snapshot(2, &first);
    assert!(matches!(back, Err(BucketError::Refused(_))), "{back:?}");
    let absent = SnapshotPointer {
        at: at(12),
        texts: at(12),
        name: "at-12".into(),
        ..second.clone()
    };
    let other_bytes = SnapshotPointer {
        at: at(12),
        texts: at(12),
        size: 3,
        ..second.clone()
    };
    for wrong in [absent, other_bytes] {
        let answer = referee.move_snapshot(2, &wrong);
        assert!(matches!(answer, Err(BucketError::Refused(_))), "{answer:?}");
    }
    let (_, _, pointer) = referee.read_all().unwrap().unwrap();
    assert_eq!(pointer, Some(second));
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

// Writers against each other

struct Random(u64);

impl Random {
    fn below(&mut self, end: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % end
    }
}

/// Lost, late and doubled writes, old lists, and writers that go on after they
/// were replaced: what a writer was told to be in the bucket stays in its log.
#[test]
fn what_was_written_stays_in_the_log_whoever_closes_it() {
    let landed = seeds::play(&seeds::and_new(0..60), |seed| {
        let mut landed = 0;
        let mut random = Random(seed);
        let (store, bucket) = setup();
        let first = log_of(&bucket);
        first.start(1, End::default()).unwrap();
        // Each writer with its epoch, its end, and frames without an answer yet.
        let mut writers = vec![(first, 1, End::default(), Vec::new())];
        let (mut newest, mut kept) = (1, Vec::<Frame>::new());
        for _ in 0..40 {
            let faults: Vec<Fault> = (0..3)
                .map(|_| match random.below(8) {
                    0 | 1 => Fault::Late,
                    2 => Fault::After,
                    3 | 4 => Fault::Before,
                    _ => Fault::Fine,
                })
                .collect();
            match random.below(12) {
                0 => {
                    landed += lock(&store.faults).late.len();
                    store.land();
                }
                1 => store.freeze_lists(),
                2 => lock(&store.faults).listed = None,
                3 | 4 => {
                    let epoch = newest + 1 + random.below(2);
                    let log = log_of(&bucket);
                    store.next(&faults);
                    let Ok(end) = log.close(epoch) else {
                        continue;
                    };
                    newest = epoch;
                    let all = read_all(&log, 1);
                    assert!(
                        all.starts_with(&kept),
                        "seed {seed}: epoch {epoch} lost some"
                    );
                    assert_eq!(all.last().map_or(End::default(), Frame::end), end);
                    kept = all;
                    writers.push((log, epoch, end, Vec::new()));
                }
                _ => {
                    let number = if random.below(4) == 0 {
                        random.below(writers.len() as u64) as usize
                    } else {
                        writers.len() - 1
                    };
                    let (log, epoch, end, open) = &mut writers[number];
                    if open.is_empty() {
                        *open = frames(*end, *epoch, 1 + random.below(3) as usize);
                    }
                    store.next(&faults);
                    match log.append(open) {
                        Ok(now) => {
                            assert_eq!(*epoch, newest, "seed {seed}: an old writer got in");
                            *end = now;
                            kept.append(open);
                        }
                        Err(BucketError::Unclear(_) | BucketError::Superseded { .. }) => {}
                        Err(BucketError::Refused(_)) if *epoch < newest => {}
                        Err(error) => panic!("seed {seed}: {error}"),
                    }
                }
            }
        }
        store.land();
        lock(&store.faults).listed = None;
        let all = read_all(&log_of(&bucket), 1);
        assert!(
            all.starts_with(&kept),
            "seed {seed}: the log lost some at the end"
        );
        landed
    });
    let landed: usize = landed.iter().sum();
    assert!(landed > 20, "only {landed} writes were late");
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
    log_of(&one).start(1, End::default()).unwrap();
    assert_eq!(log_of(&two).end().unwrap(), Some(End::default()));
    assert_eq!(log_of(&elsewhere).end().unwrap(), None);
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
