//! What a writer does with a bucket, one step at a time, with logs made by hand.

use rustvello_celler_log::disk::RealDisk;
use rustvello_celler_log::folder::Facts;
use rustvello_celler_log::{Head, Options};
use rustvello_celler_repl::{Record, Referee};
use tempfile::TempDir;
use tokio::runtime::Runtime;

use super::*;
use crate::keeper::copy::Direct;

const STORE: [u8; 16] = [9; 16];

/// Frames after `before`, one for each text.
fn chain(before: End, epoch: u64, texts: &[&str]) -> Vec<Frame> {
    let mut end = before;
    texts
        .iter()
        .map(|text| {
            let head = Head {
                store: STORE,
                format: 1,
                epoch,
                position: end.position + 1,
                prev: end.hash,
                accepted: end.position,
                ..Head::default()
            };
            let frame = Frame::new(head, text.as_bytes(), b"");
            end = frame.end();
            frame
        })
        .collect()
}

fn with(before: &[Frame], epoch: u64, texts: &[&str]) -> Vec<Frame> {
    let mut frames = before.to_vec();
    frames.extend(chain(end_of(before), epoch, texts));
    frames
}

fn end_of(frames: &[Frame]) -> End {
    frames.last().map_or_else(End::default, Frame::end)
}

/// A keeper's side of a bucket, without the keeper.
struct Side {
    speaker: Speaker,
    news: Receiver<Event>,
    _runtime: Runtime,
    _folder: TempDir,
}

impl Side {
    fn new(address: &str, epoch: u64, frames: &[Frame]) -> Self {
        let place = TempDir::new().unwrap();
        let options = Options {
            log_file_bytes: 64 << 10,
        };
        let (mut folder, _) = Folder::open(RealDisk::new(), place.path(), options).unwrap();
        let facts = Facts {
            store: Some(STORE),
            epoch,
            accepted: 0,
            format: 1,
            grounds: Vec::new(),
        };
        folder.set_facts(facts).unwrap();
        for frame in frames {
            folder.append(frame).unwrap();
        }
        folder.sync().unwrap();
        let runtime = Runtime::new().unwrap();
        let (events, news) = channel();
        let settings = KeeperSettings {
            // Only a record in the bucket itself is asked for.
            referee: address.into(),
            ..KeeperSettings::default()
        };
        let of = Of::new(&settings, address).unwrap();
        of.epoch.store(epoch, Ordering::Release);
        let carrier = Carrier {
            of: Arc::new(of),
            files: Arc::new(StoreFiles::new(folder.reader(), 0)),
            back: Arc::new(Direct(Mutex::new(folder))),
            shared: Arc::new(Shared::new()),
            events,
            runtime: runtime.handle().clone(),
        };
        Self {
            // Nobody sends it a task: the tests call its steps.
            speaker: Speaker::new(carrier, channel().1),
            news,
            _runtime: runtime,
            _folder: place,
        }
    }

    fn reader(&self) -> &Reader {
        self.speaker.carrier.reader()
    }

    fn log(&self) -> BucketLog {
        BucketLog::new(Arc::clone(&self.speaker.carrier.of.bucket), STORE)
    }

    fn frames(&self) -> Vec<Frame> {
        let frames = self.reader().frames(self.reader().first());
        frames.map(Result::unwrap).collect()
    }

    fn close(&mut self, epoch: u64, accepted: u64) -> Result<(End, bool), Trouble> {
        let place = Place {
            id: self.log().id().unwrap().unwrap(),
            kind: PlaceKind::Bucket,
            address: String::new(),
            ground: Ground::default(),
        };
        match self.speaker.close(epoch, &place, accepted, true)? {
            BucketNews::Closed {
                end, last, reload, ..
            } => {
                assert_eq!(last.map(|frame| frame.end()), Some(end));
                Ok((end, reload))
            }
            _ => panic!("the log is closed, or it is an error"),
        }
    }

    fn append(&self, frames: Vec<Frame>) {
        assert!(self.speaker.write(&mut frames.clone()).is_ok());
    }

    /// The bucket is the referee too, and this keeper writes.
    fn referee(&self) -> BucketReferee {
        let referee = BucketReferee::new(Arc::clone(&self.speaker.carrier.of.bucket));
        let record = Record {
            store: STORE,
            format: 1,
            epoch: 1,
            writer: self.reader().id(),
            limit_ms: 5_000,
            list: Vec::new(),
            epochs: vec![(1, 1)],
            notes: Vec::new(),
        };
        referee.write(None, &record).unwrap();
        referee
    }

    fn put_payload(&self, name: &'static str, bytes: Vec<u8>) {
        let done = self.speaker.carrier.on_own(move |folder| {
            let mut file = folder.new_file()?;
            file.write(&bytes)?;
            file.finish()?;
            folder.adopt(file, FileKind::Payload, name, vec![0; 8])
        });
        assert!(done.is_ok());
    }

    fn remove_payload(&self, name: &str) {
        let names = vec![(FileKind::Payload, name.to_owned())];
        let done = self
            .speaker
            .carrier
            .on_own(move |folder| folder.remove_files(&names));
        assert!(done.is_ok());
    }

    fn payloads_there(&self) -> Vec<String> {
        let mut names = self
            .speaker
            .carrier
            .of
            .bucket
            .files(FileKind::Payload)
            .unwrap();
        names.sort();
        names
    }

    fn put_snapshot(&self, begin: End, end: End) -> (Named, SnapshotNote) {
        self.put_snapshot_with(begin, end, begin)
    }

    /// Its rows name texts that came after `texts`.
    fn put_snapshot_with(&self, begin: End, end: End, texts: End) -> (Named, SnapshotNote) {
        let note = SnapshotNote {
            begin,
            end,
            texts,
            format: 1,
            ..SnapshotNote::default()
        };
        let name = format!("{:016x}", begin.position);
        let as_name = name.clone();
        let done = self.speaker.carrier.on_own(move |folder| {
            let mut file = folder.new_file()?;
            file.write(b"all rows")?;
            file.finish()?;
            folder.adopt(file, FileKind::Snapshot, &as_name, note.to_bytes())?;
            folder.set_proven(FileKind::Snapshot, &as_name)
        });
        assert!(done.is_ok());
        let named = self.reader().file(FileKind::Snapshot, &name).unwrap();
        (named.unwrap(), note)
    }
}

fn read_log(log: &BucketLog, from: u64) -> Vec<Frame> {
    log.read_from(from).unwrap().map(Result::unwrap).collect()
}

/// What another writer left in the bucket at this address.
fn left(address: &str, frames: &[Frame]) -> BucketLog {
    let log = BucketLog::new(open_bucket(address, Duration::from_secs(1)).unwrap(), STORE);
    log.start(1, End::default()).unwrap();
    log.append(frames).unwrap();
    log
}

#[test]
fn a_new_writer_cuts_its_own_log_to_the_one_in_the_bucket() {
    let both = chain(End::default(), 1, &["a", "b", "c", "d", "e", "f", "g"]);
    let cases = [
        ("same", both.clone(), both.clone()),
        ("own-shorter", both.clone(), with(&both, 1, &["h", "i"])),
        ("own-longer", with(&both, 1, &["x"]), both.clone()),
        ("own-empty", Vec::new(), both.clone()),
        ("parted", with(&both, 1, &["x"]), with(&both, 1, &["h"])),
        (
            "parted-early",
            with(&both, 1, &["x", "y", "z", "u", "v"]),
            with(&both, 1, &["h", "i", "j"]),
        ),
        (
            "parted-and-shorter",
            with(&both, 1, &["x", "y"]),
            with(&both, 1, &["h", "i", "j", "k", "l", "m"]),
        ),
    ];
    for (case, own, there) in cases {
        let address = format!("memory://cut/{case}");
        let old = left(&address, &there);
        let mut side = Side::new(&address, 2, &own);
        let accepted = own.len().min(2) as u64;
        let Ok((end, reload)) = side.close(2, accepted) else {
            panic!("{case}: it was not closed");
        };
        assert_eq!(end, end_of(&there), "{case}");
        assert!(!reload, "{case}");
        assert_eq!(side.frames(), there, "{case}");
        // The old writer gets nothing in any more, the new one goes on.
        let late = chain(end, 1, &["late"]);
        assert_eq!(
            old.append(&late),
            Err(BucketError::Superseded { by: 2 }),
            "{case}"
        );
        let next = chain(end, 2, &["next"]);
        assert!(side.speaker.put_run(2, &next).is_ok(), "{case}");
        assert_eq!(side.log().end().unwrap(), Some(end_of(&next)), "{case}");
    }
}

#[test]
fn a_bucket_that_lacks_accepted_frames_stops_the_new_writer() {
    let both = chain(End::default(), 1, &["a", "b", "c"]);
    left("memory://lacks/shorter", &both[..2]);
    let mut side = Side::new("memory://lacks/shorter", 2, &both);
    assert!(matches!(side.close(2, 3), Err(Trouble::Wrong(_))));
    assert_eq!(side.frames(), both, "the own log stays as it is");

    left("memory://lacks/other", &with(&both[..2], 1, &["x", "y"]));
    let mut side = Side::new("memory://lacks/other", 2, &both);
    assert!(matches!(side.close(2, 3), Err(Trouble::Wrong(_))));
    assert_eq!(side.frames(), both);
}

#[test]
fn an_empty_folder_begins_with_the_snapshot_in_the_bucket() {
    let address = "memory://begins/one";
    let all = chain(End::default(), 1, &["a", "b", "c", "d", "e", "f"]);
    // A writer whose log began long ago, and that has a payload too.
    let mut writer = Side::new(address, 1, &all);
    writer.put_snapshot(all[2].end(), all[3].end());
    writer.put_payload("large", vec![5; 3_000_000]);
    let Ok(BucketNews::Here(place)) = writer.speaker.add(1) else {
        panic!("the bucket did not get everything");
    };
    assert_eq!(place.kind, PlaceKind::Bucket);
    assert!(matches!(
        writer.news.try_recv(),
        Ok(Event::Bucket(1, BucketNews::Nearly))
    ));
    assert_eq!(read_log(&writer.log(), 4), all[3..]);
    assert!(matches!(
        writer.log().read_from(3),
        Err(BucketError::Gone { .. })
    ));

    let mut side = Side::new(address, 2, &[]);
    let Ok((end, reload)) = side.close(2, 0) else {
        panic!("it was not closed");
    };
    assert_eq!(end, end_of(&all));
    assert!(reload, "the memory has to be loaded again");
    assert_eq!(side.frames(), all[3..]);
    let snapshot = side.speaker.carrier.newest_snapshot().unwrap();
    assert_eq!(snapshot.1.begin, all[2].end());
    let there = side.reader().file(FileKind::Payload, "large").unwrap();
    assert_eq!(there.unwrap().size, 3_000_000);

    // One that is not empty and too old cannot be filled.
    let mut old = Side::new(address, 3, &all[..2]);
    assert!(matches!(old.close(3, 2), Err(Trouble::TooFar)));
}

#[test]
fn a_bucket_with_another_log_begins_again_at_the_newest_snapshot() {
    let address = "memory://again/one";
    let all = chain(End::default(), 1, &["a", "b", "c", "d", "e", "f"]);
    left(address, &with(&all[..3], 1, &["x", "y"]));
    let mut side = Side::new(address, 2, &all);
    side.put_snapshot(all[3].end(), all[4].end());
    assert!(matches!(side.speaker.add(2), Ok(BucketNews::Here(_))));
    assert_eq!(read_log(&side.log(), 5), all[4..]);
    assert_eq!(side.log().end().unwrap(), Some(end_of(&all)));

    // The next writer finds a part of its own log there, and only goes on.
    let more = with(&all, 2, &["g", "h"]);
    let mut next = Side::new(address, 3, &more);
    next.put_snapshot(more[4].end(), more[5].end());
    assert!(matches!(next.speaker.add(3), Ok(BucketNews::Here(_))));
    assert_eq!(read_log(&next.log(), 5), more[4..]);
    assert!(next.speaker.carrier.check(3).is_ok());
    assert_eq!(lock(&next.speaker.carrier.of.kept).compared, 8);
}

#[test]
fn what_no_start_needs_any_more_goes_from_the_bucket() {
    let address = "memory://old/one";
    let all = chain(End::default(), 1, &["a", "b", "c", "d", "e", "f", "g", "h"]);
    let mut side = Side::new(address, 1, &all[..4]);
    let carrier = side.speaker.carrier.clone();
    let referee = side.referee();
    for name in ["again", "old", "stays"] {
        side.put_payload(name, name.into());
    }
    assert!(matches!(side.speaker.add(1), Ok(BucketNews::Here(_))));
    side.remove_payload("old");
    side.remove_payload("again");

    side.put_snapshot(all[1].end(), all[2].end());
    assert!(carrier.keep(1).is_ok());
    let pointer = referee.read_all().unwrap().unwrap().2.unwrap();
    assert_eq!(pointer.at, all[1].end());
    // A start from there reads frames that may name the files.
    assert_eq!(side.payloads_there(), ["again", "old", "stays"]);

    side.append(all[4..].to_vec());
    assert!(side.speaker.fill(1, 8).is_ok());
    side.put_payload("again", "again".into());
    side.put_snapshot(all[5].end(), all[6].end());
    assert!(carrier.keep(1).is_ok());
    assert_eq!(side.payloads_there(), ["again", "stays"]);
    let snapshots = carrier.of.bucket.files(FileKind::Snapshot).unwrap();
    assert_eq!(snapshots, [format!("{:016x}", 6)]);

    // A writer that was replaced touches nothing any more.
    side.remove_payload("stays");
    carrier.of.epoch.store(0, Ordering::Release);
    side.put_snapshot(all[7].end(), all[7].end());
    assert!(matches!(carrier.keep(1), Err(Trouble::Over)));
    assert_eq!(
        referee.read_all().unwrap().unwrap().2.unwrap().at,
        all[5].end()
    );
}

#[test]
fn old_texts_that_rows_still_name_stay_in_the_bucket_and_come_with_a_start() {
    let address = "memory://texts/one";
    let all = chain(End::default(), 1, &["a", "b", "c", "d", "e", "f", "g", "h"]);
    let mut side = Side::new(address, 1, &all[..1]);
    let carrier = side.speaker.carrier.clone();
    let referee = side.referee();
    assert!(matches!(side.speaker.add(1), Ok(BucketNews::Here(_))));
    for frame in &all[1..] {
        let one = std::slice::from_ref(frame);
        side.append(one.to_vec());
        assert!(side.speaker.put_run(1, one).is_ok());
    }
    let begins = || {
        let texts = referee.read_all().unwrap().unwrap().2.unwrap().texts;
        let before = side.log().read_from(texts.position).unwrap().next();
        assert!(matches!(before, Some(Err(BucketError::Gone { .. }))));
        assert_eq!(
            read_log(&side.log(), texts.position + 1)[0].head.prev,
            texts.hash
        );
        texts
    };
    side.put_snapshot_with(all[4].end(), all[5].end(), all[2].end());
    assert!(carrier.keep(1).is_ok());
    assert_eq!(begins(), all[2].end());
    // This one asks for more than it needs: what is gone stays gone.
    side.put_snapshot_with(all[6].end(), all[6].end(), all[1].end());
    assert!(carrier.keep(1).is_ok());
    assert_eq!(begins(), all[2].end());

    let mut new = Side::new(address, 2, &[]);
    assert!(matches!(new.close(2, 0), Ok((end, true)) if end == end_of(&all)));
    assert_eq!(new.frames(), all[3..]);
    let snapshot = new.speaker.carrier.newest_snapshot().unwrap();
    assert_eq!(snapshot.1.begin, all[6].end());
}

/// A file whose writer dies on the way.
struct Dies;

impl Read for Dies {
    fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
        Err(std::io::Error::other("the writer died"))
    }
}

#[test]
fn a_check_puts_again_what_is_missing_and_removes_the_parts_of_a_dead_writer() {
    let address = "memory://mended/one";
    let all = chain(End::default(), 1, &["a", "b", "c", "d"]);
    let mut side = Side::new(address, 1, &all);
    let carrier = side.speaker.carrier.clone();
    let bucket = Arc::clone(&carrier.of.bucket);
    let referee = side.referee();
    side.put_payload("kept", "kept".into());
    assert!(matches!(side.speaker.add(1), Ok(BucketNews::Here(_))));
    let small_parts = BucketSettings {
        part_bytes: 4,
        ..BucketSettings::default()
    };
    let other = Bucket::open(address, small_parts).unwrap();
    let mut from = (&b"half"[..]).chain(Dies);
    other
        .put_file(FileKind::Payload, "dead", Vec::new(), &mut from)
        .unwrap_err();
    let half = || bucket.half_files(FileKind::Payload).unwrap();
    // Without a snapshot in the record nothing may be deleted.
    assert!(carrier.check(1).is_ok() && carrier.check(1).is_ok());
    assert_eq!(half(), ["dead"]);

    side.put_snapshot(all[1].end(), all[2].end());
    assert!(carrier.keep(1).is_ok());
    // An earlier writer woke up and deletes what is in use again.
    bucket
        .delete_file(&referee, FileKind::Payload, "kept", 0)
        .unwrap();
    assert!(carrier.check(1).is_ok());
    assert_eq!(side.payloads_there(), ["kept"]);
    assert_eq!(half(), ["dead"], "it may still be on its way");
    assert!(carrier.check(1).is_ok());
    assert!(half().is_empty());
    assert_eq!(side.payloads_there(), ["kept"]);
}

#[test]
fn a_file_that_went_bad_gets_no_name_in_the_bucket() {
    let side = Side::new("memory://bad/one", 1, &[]);
    let (mut named, _) = side.put_snapshot(End::default(), End::default());
    named.hash[0] ^= 1;
    let carrier = &side.speaker.carrier;
    assert!(carrier.put(&named).is_err());
    let there = carrier.of.bucket.files(FileKind::Snapshot).unwrap();
    assert!(there.is_empty());
    named.hash[0] ^= 1;
    carrier.put(&named).unwrap();
    // One that nobody has any more is not waited for.
    named.name = "gone".into();
    carrier.put(&named).unwrap();
}
