//! The log in a bucket (rule 23).
//!
//! Each epoch has a folder of its own, `log/<epoch>/`. An object in it is a run
//! of frames, named by the position of its first frame, and can only be
//! created. A new writer closes the folder of the writer before it with a
//! marker under the first free name, which is the very name the old writer
//! needs for its next object: from then on the bucket refuses the old writer.
//!
//! The marker names the epoch that goes on, so the folders form one chain that
//! begins at `log/start`. Only what is on that chain is part of the log: an
//! epoch that no marker names has no log, whatever lies in its folder. That is
//! why a writer may create objects only after its own marker is in place, and
//! why an epoch that never wrote anything is closed like any other.
//!
//! A list of names is only a hint about where to look. What counts is reading
//! an object by its name, and creating one.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use object_store::path::Path;
use rustvello_celler_log::frame::{hash, Hash};
use rustvello_celler_log::{End, Frame, LogResult};

use super::{lock, Bucket, BucketError, BucketReferee, BucketResult};
use crate::referee::KeeperId;

/// How long [`BucketLog::close`] races with an old writer that goes on writing.
const CLOSE_LIMIT: Duration = Duration::from_secs(30);
/// How many objects that no list named are looked at one after the other.
const BEYOND_THE_LIST: usize = 64;

#[cfg(test)]
pub(super) const MARKER_SIZE: usize = Marker::SIZE;

/// The log of one store in a bucket. The keeper that is the writer appends to
/// it; any keeper may read it.
pub struct BucketLog {
    bucket: Arc<Bucket>,
    store: [u8; 16],
    /// What this process knows of the chain. It only grows: neither a marker
    /// nor the end of a closed epoch ever changes.
    known: Mutex<Option<Known>>,
    /// Set while this process may append. Held during a write, so there is one
    /// at a time and no gap.
    writing: Mutex<Option<Writing>>,
}

#[derive(Debug, Clone, Copy)]
struct Writing {
    epoch: u64,
    end: End,
}

/// The chain of epochs, up to where it was last looked at.
#[derive(Debug, Clone)]
struct Known {
    /// Hash of `log/start`.
    id: Hash,
    /// Oldest first.
    closed: Vec<Part>,
    /// The epoch that no marker closes, as far as known.
    epoch: u64,
    /// Its log begins after this frame, and went up to `end` when last seen.
    after: End,
    end: End,
}

/// The part of the log that one epoch wrote: the frames after `after`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Part {
    epoch: u64,
    after: End,
    /// The last frame that counts; `None` while nobody closed the epoch.
    until: Option<End>,
}

/// Closes one epoch and names the next. `log/start` is one too, for epoch 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Marker {
    store: [u8; 16],
    closes: u64,
    /// The epoch that goes on.
    by: u64,
    /// The last frame of the closed epoch that counts.
    after: End,
}

/// What lies under one name of the log.
enum Object {
    Frames(Vec<Frame>),
    Marker(Marker),
}

/// What [`BucketLog::compare`] looked at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Compared {
    pub frames: u64,
    /// The last frame of the bucket's log; `None` when there was none to compare.
    pub end: Option<End>,
}

impl Marker {
    const MAGIC: [u8; 16] = *b"CELLER-CLOSE-001";
    /// Smaller than any run of frames, so its size in a list tells it apart.
    const SIZE: usize = 88;

    fn bytes(&self) -> Bytes {
        let mut out = Vec::with_capacity(Self::SIZE);
        out.extend_from_slice(&Self::MAGIC);
        out.extend_from_slice(&self.store);
        out.extend_from_slice(&self.closes.to_le_bytes());
        out.extend_from_slice(&self.by.to_le_bytes());
        out.extend_from_slice(&self.after.position.to_le_bytes());
        out.extend_from_slice(&self.after.hash);
        let check = hash(&out);
        out.extend_from_slice(&check);
        Bytes::from(out)
    }

    /// `None` when these bytes are no whole marker.
    fn read(bytes: &[u8]) -> Option<Self> {
        let (content, check) = bytes.split_at_checked(Self::SIZE - 16)?;
        let number = |at: usize| Some(u64::from_le_bytes(content[at..at + 8].try_into().ok()?));
        let id = |at: usize| <[u8; 16]>::try_from(&content[at..at + 16]).ok();
        if content[..16] != Self::MAGIC || hash(content) != check {
            return None;
        }
        Some(Self {
            store: id(16)?,
            closes: number(32)?,
            by: number(40)?,
            after: End {
                position: number(48)?,
                hash: id(56)?,
            },
        })
    }
}

impl Known {
    fn parts(&self) -> VecDeque<Part> {
        let open = Part {
            epoch: self.epoch,
            after: self.after,
            until: None,
        };
        self.closed.iter().copied().chain([open]).collect()
    }

    /// Go over a marker into the next epoch.
    fn pass(&mut self, marker: &Marker) {
        self.closed.push(Part {
            epoch: self.epoch,
            after: self.after,
            until: Some(marker.after),
        });
        self.epoch = marker.by;
        self.after = marker.after;
        self.end = marker.after;
    }
}

impl BucketLog {
    pub fn new(bucket: Arc<Bucket>, store: [u8; 16]) -> Self {
        Self {
            bucket,
            store,
            known: Mutex::new(None),
            writing: Mutex::new(None),
        }
    }

    /// Begin the log of a bucket that has none, after the frame `after` of the
    /// store ([`End::default`] for a new store). This process may append then.
    pub fn start(&self, epoch: u64, after: End) -> BucketResult<()> {
        let mut writing = lock(&self.writing);
        *writing = None;
        let marker = self.marker(0, epoch, after)?;
        if let Some(found) = self.bucket.create(&self.start_name(), &marker.bytes())? {
            let there = self.start_marker(&found)?;
            return Err(if there.by > epoch {
                BucketError::Superseded { by: there.by }
            } else {
                BucketError::Refused(format!(
                    "the bucket has a log already, begun by epoch {}: close it instead",
                    there.by
                ))
            });
        }
        // The same start again may find what it wrote before.
        let known = self.look()?.ok_or_else(|| self.no_log())?;
        if known.epoch != epoch {
            return Err(BucketError::Superseded { by: known.epoch });
        }
        *writing = Some(Writing {
            epoch,
            end: known.end,
        });
        Ok(())
    }

    /// Close every epoch before `epoch`: put the closing marker under the first
    /// free name. An object that takes that name first belongs to the log, and
    /// the next name is tried.
    ///
    /// Write the referee first. The answer is the end of the log: the truth, to
    /// which the new writer cuts its own log before it serves. This process may
    /// append after it. Asking again with the same epoch is fine.
    pub fn close(&self, epoch: u64) -> BucketResult<End> {
        self.seal(epoch, None)
    }

    /// For a bucket that is **not** on the list, and so confirmed nothing that
    /// counts: go on after the frame `after` of the writer's log, whatever the
    /// bucket's log holds beyond it or lacks before it. Needs an epoch that has
    /// not written to this bucket.
    pub fn restart_after(&self, epoch: u64, after: End) -> BucketResult<()> {
        self.seal(epoch, Some(after)).map(|_| ())
    }

    fn seal(&self, epoch: u64, after: Option<End>) -> BucketResult<End> {
        let mut writing = lock(&self.writing);
        *writing = None;
        let begun = Instant::now();
        let mut known = self.look()?.ok_or_else(|| self.no_log())?;
        if after.is_none() && known.end.position < self.covered()?.position {
            // The names of deleted frames are free, and no place for a marker.
            return Err(self.list_is_behind());
        }
        loop {
            if known.epoch > epoch {
                return Err(BucketError::Superseded { by: known.epoch });
            }
            if known.epoch == epoch {
                if after.is_some_and(|after| after != known.end) {
                    return Err(BucketError::Refused(format!(
                        "epoch {epoch} has written to this bucket already: only a new epoch \
                         can begin its log again"
                    )));
                }
                *writing = Some(Writing {
                    epoch,
                    end: known.end,
                });
                return Ok(known.end);
            }
            let marker = self.marker(known.epoch, epoch, after.unwrap_or(known.end))?;
            let first_free = self.name(known.epoch, known.end.position + 1);
            match self.bucket.create(&first_free, &marker.bytes())? {
                None => known.pass(&marker),
                Some(found) => self.follow(&mut known, &first_free, found)?,
            }
            *lock(&self.known) = Some(known.clone());
            if known.epoch < epoch && begun.elapsed() > CLOSE_LIMIT {
                return Err(BucketError::Away(format!(
                    "the writer of epoch {} is still writing, faster than it can be closed",
                    known.epoch
                )));
            }
        }
    }

    /// Take the object at the next name of the open epoch into the chain.
    fn follow(&self, known: &mut Known, name: &Path, bytes: Bytes) -> BucketResult<()> {
        match self.object(name, known.epoch, known.end.position + 1, bytes)? {
            Object::Marker(marker) => {
                check_marker(name, &marker, known.epoch)?;
                known.pass(&marker);
            }
            Object::Frames(run) => {
                if let (Some(first), Some(last)) = (run.first(), run.last()) {
                    if first.head.prev != known.end.hash {
                        return Err(damage(
                            name,
                            "its first frame does not follow the one before",
                        ));
                    }
                    known.end = last.end();
                }
            }
        }
        Ok(())
    }

    /// Write these frames as one object and return when the bucket has it. One
    /// call at a time; the frames follow the last ones written.
    ///
    /// After [`BucketError::Unclear`] nothing is known: call again with the
    /// same frames, or with these and more. [`BucketError::Superseded`] means
    /// that a newer writer closed the log: these frames are not accepted.
    pub fn append(&self, frames: &[Frame]) -> BucketResult<End> {
        let mut held = lock(&self.writing);
        let mut writing = (*held).ok_or_else(not_the_writer)?;
        // A repeat may bring frames that landed the first time.
        let new = frames.partition_point(|frame| frame.head.position <= writing.end.position);
        if let Some(old) = frames[..new].last() {
            if old.end().position == writing.end.position && old.end() != writing.end {
                return Err(BucketError::Differs {
                    position: writing.end.position,
                });
            }
        }
        let mut rest = &frames[new..];
        self.check_run(writing, rest)?;
        while !rest.is_empty() {
            let mut bytes = BytesMut::with_capacity(rest.iter().map(|f| f.bytes().len()).sum());
            for frame in rest {
                bytes.extend_from_slice(frame.bytes());
            }
            let position = writing.end.position + 1;
            let name = self.name(writing.epoch, position);
            let done = match self.bucket.create(&name, &bytes.freeze())? {
                None => rest.len(),
                Some(found) => match self.object(&name, writing.epoch, position, found)? {
                    // An earlier try with fewer frames landed after all.
                    Object::Frames(run) if rest.starts_with(&run) => run.len(),
                    other => {
                        *held = None;
                        return Err(match other {
                            Object::Marker(marker) => BucketError::Superseded { by: marker.by },
                            Object::Frames(_) => BucketError::Taken {
                                object: name.to_string(),
                            },
                        });
                    }
                },
            };
            writing.end = rest[done - 1].end();
            *held = Some(writing);
            rest = &rest[done..];
        }
        Ok(writing.end)
    }

    /// Ask whether this process is still the writer: nobody has closed its log.
    /// One small read; a writer needs a fresh answer before it answers reads
    /// (rule 6). Gives the end that [`Self::append`] confirmed last.
    pub fn confirm(&self) -> BucketResult<End> {
        let mut held = lock(&self.writing);
        let writing = (*held).ok_or_else(not_the_writer)?;
        let mut next = writing.end.position + 1;
        loop {
            let name = self.name(writing.epoch, next);
            let Some(found) = self.bucket.read(&name)? else {
                return Ok(writing.end);
            };
            match self.object(&name, writing.epoch, next, found.bytes)? {
                Object::Marker(marker) => {
                    *held = None;
                    return Err(BucketError::Superseded { by: marker.by });
                }
                // An own write without a clear answer. The marker may be behind it.
                Object::Frames(run) => next += run.len() as u64,
            }
        }
    }

    fn check_run(&self, writing: Writing, frames: &[Frame]) -> BucketResult<()> {
        let mut end = writing.end;
        for frame in frames {
            if frame.head.store != self.store || frame.head.epoch > writing.epoch {
                return Err(BucketError::Refused(format!(
                    "frame {} is not of this store, or of a newer epoch than {}",
                    frame.head.position, writing.epoch
                )));
            }
            if frame.head.position != end.position + 1 || frame.head.prev != end.hash {
                return Err(BucketError::Refused(format!(
                    "frame {} does not follow: the bucket's log ends at {}",
                    frame.head.position, end.position
                )));
            }
            end = frame.end();
        }
        Ok(())
    }

    /// The id under which the referee's list names this place. It comes from the
    /// object that began the log: a bucket that was emptied and begun again is
    /// another place. `None` when the bucket has no log.
    pub fn id(&self) -> BucketResult<Option<KeeperId>> {
        Ok(self.look()?.map(|known| known.id))
    }

    /// The end of the log now; `None` when the bucket has no log.
    pub fn end(&self) -> BucketResult<Option<End>> {
        Ok(self.look()?.map(|known| known.end))
    }

    /// The frames from `position` on, up to the closing marker of the last
    /// epoch, or to the end when nobody closed it. Each one is checked: its
    /// hash, its position, and that it follows the one before.
    pub fn read_from(&self, position: u64) -> BucketResult<Frames<'_>> {
        let position = position.max(1);
        let known = self.look()?.ok_or_else(|| self.no_log())?;
        let mut parts = known.parts();
        if parts
            .front()
            .is_some_and(|part| position <= part.after.position)
        {
            return Err(BucketError::Gone { position });
        }
        while parts
            .front()
            .and_then(|part| part.until)
            .is_some_and(|until| until.position < position)
        {
            parts.pop_front();
        }
        let mut frames = Frames {
            log: self,
            from: position,
            parts,
            before: None,
            next: 0,
            listed: VecDeque::new(),
            ready: VecDeque::new(),
            out: VecDeque::new(),
            done: false,
        };
        frames.enter()?;
        Ok(frames)
    }

    /// Read the bucket's log again from `position` on and compare it with the
    /// writer's: `ours` gives the end of the writer's log at a position. Run it
    /// with [`Bucket::prove_conditional`]: at a start, at a takeover and daily.
    pub fn compare(
        &self,
        position: u64,
        ours: &mut dyn FnMut(u64) -> LogResult<Option<End>>,
    ) -> BucketResult<Compared> {
        let mut seen = Compared {
            frames: 0,
            end: None,
        };
        for frame in self.read_from(position)? {
            let end = frame?.end();
            let own = ours(end.position).map_err(|error| {
                BucketError::Refused(format!("the writer's own log cannot be read: {error}"))
            })?;
            if own != Some(end) {
                return Err(BucketError::Differs {
                    position: end.position,
                });
            }
            seen.frames += 1;
            seen.end = Some(end);
        }
        Ok(seen)
    }

    /// Delete the objects of the log that hold only frames before `position`,
    /// and never one that the snapshot in the referee object does not cover.
    /// Markers stay forever: a free name would let an old writer in again.
    /// Answers how many objects went.
    pub fn delete_before(
        &self,
        referee: &BucketReferee,
        epoch: u64,
        position: u64,
    ) -> BucketResult<usize> {
        let Some((_, record, snapshot)) = referee.read_all()? else {
            return Err(BucketError::Refused(
                "nothing is deleted without a referee record in the bucket".into(),
            ));
        };
        if record.store != self.store {
            return Err(BucketError::Refused(
                "the referee record is of another store".into(),
            ));
        }
        if record.epoch != epoch {
            return Err(BucketError::Superseded { by: record.epoch });
        }
        let Some(snapshot) = snapshot else {
            return Ok(0);
        };
        let keep_from = position.min(snapshot.texts.position + 1);
        let known = self.look()?.ok_or_else(|| self.no_log())?;
        let listing = self.list(None)?;
        let mut names = Vec::new();
        for part in known.parts() {
            let Some(folder) = listing.get(&part.epoch) else {
                continue;
            };
            // An object ends before the next one begins. The last one of a
            // folder has no next one: it stays.
            for ((first, size), next) in folder.iter().zip(folder.keys().skip(1)) {
                if *next <= keep_from && *size != Marker::SIZE as u64 {
                    names.push(self.name(part.epoch, *first));
                }
            }
        }
        let count = names.len();
        self.bucket.delete_all(names)?;
        Ok(count)
    }

    /// Follow the chain from where it was last seen to its end.
    fn look(&self) -> BucketResult<Option<Known>> {
        let known = lock(&self.known).clone();
        let mut known = match known {
            Some(known) => known,
            None => match self.bucket.read(&self.start_name())? {
                None => return Ok(None),
                Some(found) => {
                    let start = self.start_marker(&found.bytes)?;
                    Known {
                        id: hash(&found.bytes),
                        closed: Vec::new(),
                        epoch: start.by,
                        after: start.after,
                        end: start.after,
                    }
                }
            },
        };
        let listing = self.list(Some((known.epoch, known.end.position)))?;
        let markers = self.listed_markers(&listing)?;
        let mut beyond = 0;
        loop {
            let listed = listing.get(&known.epoch);
            let next = known.end.position + 1;
            // The closing marker is the first one in the folder.
            let marker = markers
                .range((known.epoch, next)..=(known.epoch, u64::MAX))
                .next();
            if let Some(((_, first), marker)) = marker {
                check_marker(&self.name(known.epoch, *first), marker, known.epoch)?;
                known.pass(marker);
                continue;
            }
            // Nobody closed it, as far as the list knows: read its last object,
            // and then what the list may not know yet.
            let last = listed
                .and_then(|folder| folder.keys().next_back())
                .copied()
                .filter(|last| *last > next);
            let name = self.name(known.epoch, last.unwrap_or(next));
            let Some(found) = self.bucket.read(&name)? else {
                match last {
                    None => break,
                    Some(last) if last <= self.covered()?.position => {
                        return Err(self.list_is_behind())
                    }
                    Some(_) => return Err(damage(&name, "it was in the list and is not there")),
                }
            };
            match last {
                Some(last) => match self.object(&name, known.epoch, last, found.bytes)? {
                    Object::Frames(run) => {
                        if let Some(frame) = run.last() {
                            known.end = frame.end();
                        }
                    }
                    Object::Marker(marker) => {
                        check_marker(&name, &marker, known.epoch)?;
                        known.pass(&marker);
                    }
                },
                None => self.follow(&mut known, &name, found.bytes)?,
            }
            // A writer that goes on writing must not keep a reader here.
            beyond += 1;
            if beyond >= BEYOND_THE_LIST {
                break;
            }
        }
        *lock(&self.known) = Some(known.clone());
        Ok(Some(known))
    }

    /// Frames up to here may have been deleted: the referee object names a
    /// snapshot that does not need them.
    fn covered(&self) -> BucketResult<End> {
        let referee = BucketReferee::new(Arc::clone(&self.bucket));
        let snapshot = referee.read_all()?.and_then(|(_, _, snapshot)| snapshot);
        Ok(snapshot.map_or_else(End::default, |snapshot| snapshot.texts))
    }

    /// Every frame after this is there: where the log began, or up to where
    /// frames may have been deleted. `None` when the bucket has no log.
    pub fn whole_after(&self) -> BucketResult<Option<End>> {
        let Some(known) = self.look()? else {
            return Ok(None);
        };
        let began = known.parts().front().map_or(known.after, |part| part.after);
        let covered = self.covered()?;
        Ok(Some(if covered.position > began.position {
            covered
        } else {
            began
        }))
    }

    fn list_is_behind(&self) -> BucketError {
        BucketError::Away(format!(
            "the list of names in {} is behind: it lacks frames after the snapshot",
            self.bucket.address()
        ))
    }

    fn listed_markers(&self, listing: &Listing) -> BucketResult<BTreeMap<(u64, u64), Marker>> {
        let places: Vec<(u64, u64)> = listing
            .iter()
            .flat_map(|(epoch, folder)| {
                folder
                    .iter()
                    .filter(|(_, size)| **size == Marker::SIZE as u64)
                    .map(|(first, _)| (*epoch, *first))
            })
            .collect();
        let names = places
            .iter()
            .map(|(epoch, first)| self.name(*epoch, *first))
            .collect();
        let mut markers = BTreeMap::new();
        for (place, bytes) in places.into_iter().zip(self.bucket.read_all(names)?) {
            let name = self.name(place.0, place.1);
            let bytes =
                bytes.ok_or_else(|| damage(&name, "it was in the list and is not there"))?;
            match self.object(&name, place.0, place.1, bytes)? {
                Object::Marker(marker) => markers.insert(place, marker),
                Object::Frames(_) => None,
            };
        }
        Ok(markers)
    }

    /// Epoch, position of the first frame and size of the objects of the log,
    /// after the given place.
    fn list(&self, after: Option<(u64, u64)>) -> BucketResult<Listing> {
        let folder = self.bucket.path(&["log"]);
        let after = after.map(|(epoch, position)| self.name(epoch, position));
        let mut listing = Listing::new();
        for (object, size) in self.bucket.list(folder.clone(), after)? {
            if let Some((epoch, first)) = place_of(&object, &folder) {
                listing.entry(epoch).or_default().insert(first, size);
            }
        }
        Ok(listing)
    }

    /// Read what lies under a name; `first` is the position in that name.
    fn object(&self, name: &Path, epoch: u64, first: u64, bytes: Bytes) -> BucketResult<Object> {
        if let Some(marker) = Marker::read(&bytes) {
            if marker.store != self.store {
                return Err(damage(name, "it belongs to another store"));
            }
            return Ok(Object::Marker(marker));
        }
        let mut frames: Vec<Frame> = Vec::new();
        let mut rest = bytes;
        while !rest.is_empty() {
            let frame = Frame::read(&rest)
                .map_err(|error| damage(name, &error.to_string()))?
                .ok_or_else(|| damage(name, "it ends in the middle of a frame"))?;
            let follows = match frames.last() {
                Some(before) => {
                    frame.head.position == before.head.position + 1
                        && frame.head.prev == before.end().hash
                }
                None => frame.head.position == first,
            };
            if !follows {
                return Err(damage(name, "its frames do not follow each other"));
            }
            if frame.head.store != self.store || frame.head.epoch > epoch {
                return Err(damage(name, "a frame is of another store or a newer epoch"));
            }
            rest = rest.slice(frame.bytes().len()..);
            frames.push(frame);
        }
        if frames.is_empty() {
            return Err(damage(name, "it is empty"));
        }
        Ok(Object::Frames(frames))
    }

    fn marker(&self, closes: u64, by: u64, after: End) -> BucketResult<Marker> {
        if by <= closes {
            return Err(BucketError::Refused("epochs begin at 1".into()));
        }
        Ok(Marker {
            store: self.store,
            closes,
            by,
            after,
        })
    }

    fn start_marker(&self, bytes: &[u8]) -> BucketResult<Marker> {
        let name = self.start_name();
        let marker = Marker::read(bytes).ok_or_else(|| damage(&name, "it is no marker"))?;
        if marker.store != self.store {
            return Err(BucketError::Refused(format!(
                "{} holds the log of another store",
                self.bucket.address()
            )));
        }
        check_marker(&name, &marker, 0)?;
        Ok(marker)
    }

    fn start_name(&self) -> Path {
        self.bucket.path(&["log", "start"])
    }

    fn name(&self, epoch: u64, first: u64) -> Path {
        self.bucket
            .path(&["log", &format!("{epoch:020}"), &format!("{first:020}")])
    }

    fn no_log(&self) -> BucketError {
        BucketError::Refused(format!(
            "there is no log in {} yet: start one",
            self.bucket.address()
        ))
    }
}

/// Epoch, then position of the first frame, then size.
type Listing = BTreeMap<u64, BTreeMap<u64, u64>>;

/// Frames of the log in order, read some objects ahead. After an error it ends.
pub struct Frames<'a> {
    log: &'a BucketLog,
    from: u64,
    /// The epochs still to read; the first one is being read.
    parts: VecDeque<Part>,
    /// The end of the frame before `next`; unknown at a start in the middle.
    before: Option<End>,
    /// The name of the object that comes next.
    next: u64,
    /// Names after `next` that the list gave.
    listed: VecDeque<u64>,
    /// Objects read ahead.
    ready: VecDeque<(u64, Bytes)>,
    out: VecDeque<Frame>,
    done: bool,
}

impl Frames<'_> {
    /// Find the object to begin with in the first of `parts`.
    fn enter(&mut self) -> BucketResult<()> {
        let Some(part) = self.parts.front().copied() else {
            return Ok(());
        };
        let folder = self
            .log
            .bucket
            .path(&["log", &format!("{:020}", part.epoch)]);
        let objects = self.log.bucket.list(folder, None)?;
        let all = self.log.bucket.path(&["log"]);
        let first = part.after.position + 1;
        let last = part.until.map_or(u64::MAX, |until| until.position);
        let mut listed: Vec<u64> = objects
            .iter()
            .filter_map(|(object, _)| place_of(object, &all))
            .map(|(_, position)| position)
            .filter(|position| (first..=last).contains(position))
            .collect();
        listed.sort_unstable();
        // The object that holds `from` is the last one that begins before it.
        let before = listed.partition_point(|position| *position <= self.from.max(first));
        self.next = listed[..before].last().copied().unwrap_or(first);
        self.before = (self.next == first).then_some(part.after);
        self.listed = listed.split_off(before).into();
        self.ready.clear();
        Ok(())
    }

    /// Read the next object into `out`. `false`: this is the end of the log.
    fn step(&mut self) -> BucketResult<bool> {
        let Some(part) = self.parts.front().copied() else {
            return Ok(false);
        };
        if let Some(until) = part.until.filter(|until| self.next > until.position) {
            if self.before.is_some_and(|before| before != until) {
                return Err(damage(
                    &self.log.name(part.epoch, self.next),
                    "the closing marker names another frame than the last one",
                ));
            }
            self.parts.pop_front();
            self.enter()?;
            return Ok(true);
        }
        let name = self.log.name(part.epoch, self.next);
        let Some(bytes) = self.take(part)? else {
            if part.until.is_none() && self.listed.is_empty() {
                return Ok(false);
            }
            // The first ones are deleted once a snapshot covers them; one of them
            // may have landed again after that.
            return Err(if self.next > self.from {
                damage(&name, "it is missing, and the log goes on after it")
            } else {
                BucketError::Gone {
                    position: self.from,
                }
            });
        };
        let run = match self.log.object(&name, part.epoch, self.next, bytes)? {
            Object::Frames(run) => run,
            // Closed while it was read: this is the end that counts.
            Object::Marker(_) if part.until.is_none() => return Ok(false),
            // The epoch ends here, and the log goes on after a gap.
            Object::Marker(_) => {
                return Err(BucketError::Gone {
                    position: self.next.max(self.from),
                })
            }
        };
        for frame in run {
            if part
                .until
                .is_some_and(|until| frame.head.position > until.position)
            {
                break;
            }
            if self
                .before
                .is_some_and(|before| before.hash != frame.head.prev)
            {
                return Err(damage(
                    &name,
                    "its first frame does not follow the one before",
                ));
            }
            self.before = Some(frame.end());
            self.next = frame.head.position + 1;
            if frame.head.position >= self.from {
                self.out.push_back(frame);
            }
        }
        Ok(true)
    }

    /// The bytes of the object `next`, and read the listed ones after it ahead.
    fn take(&mut self, part: Part) -> BucketResult<Option<Bytes>> {
        while self.ready.front().is_some_and(|(at, _)| *at < self.next) {
            self.ready.pop_front();
        }
        if self.ready.front().is_some_and(|(at, _)| *at == self.next) {
            return Ok(self.ready.pop_front().map(|(_, bytes)| bytes));
        }
        while self.listed.front().is_some_and(|at| *at <= self.next) {
            self.listed.pop_front();
        }
        self.ready.clear();
        let ahead = self.log.bucket.settings.read_ahead.max(1) - 1;
        let positions: Vec<u64> = [self.next]
            .into_iter()
            .chain(self.listed.iter().copied().take(ahead))
            .collect();
        let names = positions
            .iter()
            .map(|at| self.log.name(part.epoch, *at))
            .collect();
        let mut found = positions.into_iter().zip(self.log.bucket.read_all(names)?);
        let wanted = found.next().and_then(|(_, bytes)| bytes);
        if wanted.is_some() {
            self.ready = found.filter_map(|(at, bytes)| Some((at, bytes?))).collect();
        }
        Ok(wanted)
    }
}

impl Iterator for Frames<'_> {
    type Item = BucketResult<Frame>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(frame) = self.out.pop_front() {
                return Some(Ok(frame));
            }
            if self.done {
                return None;
            }
            match self.step() {
                Ok(true) => {}
                Ok(false) => self.done = true,
                Err(error) => {
                    self.done = true;
                    return Some(Err(error));
                }
            }
        }
    }
}

fn not_the_writer() -> BucketError {
    BucketError::Refused("this keeper has not closed the epochs before it".into())
}

fn check_marker(name: &Path, marker: &Marker, epoch: u64) -> BucketResult<()> {
    if marker.closes == epoch && marker.by > epoch {
        Ok(())
    } else {
        Err(damage(name, "the marker is for another epoch"))
    }
}

/// Epoch and position in the name of an object of the log.
fn place_of(object: &Path, log: &Path) -> Option<(u64, u64)> {
    let mut parts = object.prefix_match(log)?;
    let epoch = parts.next()?.as_ref().parse().ok()?;
    let first = parts.next()?.as_ref().parse().ok()?;
    parts.next().is_none().then_some((epoch, first))
}

fn damage(object: &Path, message: &str) -> BucketError {
    BucketError::Damage {
        object: object.to_string(),
        message: message.to_owned(),
    }
}
