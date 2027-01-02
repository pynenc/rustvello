//! Reads of frames, bodies and named files, from any thread.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock};

use bytes::Bytes;

use crate::disk::{Disk, DiskFile};
use crate::error::{LogError, LogResult};
use crate::folder::{Facts, Kind, LogFile, Named, Opened};
use crate::frame::{End, Frame, Hash, HEADER};
use crate::list::{List, Lists, LogLine};
use crate::log::{
    log_name, read_lock, scan, write_lock, Found, OpenLog, Range, Walker, PIECE, SLOT,
};
use crate::shared::{covered, lock, Shared};

/// Reads frames, bodies and named files, from any thread, also while the owner
/// writes. Sees what the owner has appended, synced or not.
#[derive(Clone)]
pub struct Reader {
    pub(crate) shared: Arc<Shared>,
}

impl Reader {
    /// Read a folder that another process may have open, without its lock. It
    /// writes nothing and refuses only a list that it cannot read; damage is
    /// told as [`Folder::open`] tells it. The reader keeps the list and the end
    /// as they are now; open another one to see more. What the owner deletes
    /// later is [`LogError::NotFound`]. While the owner writes, `cut_end` can be
    /// the frame that is on its way at this moment.
    pub fn open(disk: Arc<dyn Disk>, path: &Path) -> LogResult<(Self, Opened)> {
        let mut list = Lists::look(&disk, path)?;
        for _ in 0..10 {
            let found = Self::look(&disk, path, &list)?;
            // A file that the owner deleted meanwhile is no damage.
            let now = Lists::look(&disk, path)?;
            if found.1.damage.is_empty() || now.logs == list.logs {
                return Ok(found);
            }
            list = now;
        }
        Err(LogError::Refused(format!(
            "{} changes faster than it can be read",
            path.display()
        )))
    }

    fn look(disk: &Arc<dyn Disk>, path: &Path, list: &List) -> LogResult<(Self, Opened)> {
        let shared = Shared::new(Arc::clone(disk), path, list.clone(), true);
        let covered = covered(list);
        let mut opened = Opened::default();
        let mut end = list.base;
        for line in list.logs.iter().filter(|l| !l.is_empty()) {
            if let Some(last) = line.last() {
                shared.check_closed(line, covered, &mut opened)?;
                end = last;
                continue;
            }
            let number = line.file.number;
            end = line.before();
            let file = match disk.open(&shared.at(&log_name(number))) {
                Ok(file) => file,
                Err(LogError::NotFound(_)) => {
                    opened.damage.push((number, line.file.first));
                    continue;
                }
                Err(e) => return Err(e),
            };
            let range = Range {
                first: line.file.first,
                prev: line.prev,
                last: None,
            };
            let mut walker = shared.walker(line, &file)?;
            let found = scan(&mut walker, range, list.facts.accepted)?;
            end = found.end;
            opened.cut_end = found.cut;
            opened.lost(number, &found);
            write_lock(&shared.view).growing = Some(Arc::new(OpenLog {
                number,
                file,
                size: line.file.size,
                index: RwLock::new(found.index),
            }));
        }
        write_lock(&shared.view).end = end;
        Ok((Self { shared }, opened))
    }

    /// The random id of the folder.
    pub fn id(&self) -> [u8; 16] {
        read_lock(&self.shared.view).list.id
    }

    pub fn facts(&self) -> Facts {
        read_lock(&self.shared.view).list.facts.clone()
    }

    pub fn end(&self) -> End {
        read_lock(&self.shared.view).end
    }

    /// The first position that is still in the log.
    pub fn first(&self) -> u64 {
        read_lock(&self.shared.view).list.base.position + 1
    }

    pub fn log_files(&self) -> Vec<LogFile> {
        let view = read_lock(&self.shared.view);
        view.list.logs.iter().map(|l| l.file.clone()).collect()
    }

    pub fn files(&self) -> Vec<Named> {
        let view = read_lock(&self.shared.view);
        view.list.named.values().cloned().collect()
    }

    /// The names of the files of one kind.
    pub fn names(&self, kind: Kind) -> Vec<String> {
        let view = read_lock(&self.shared.view);
        let files = view.list.named.range((kind, String::new())..);
        let files = files.take_while(|((of, _), _)| *of == kind);
        files.map(|((_, name), _)| name.clone()).collect()
    }

    /// The frame at `position`; `None` after the end or before the first one.
    pub fn frame(&self, position: u64) -> LogResult<Option<Frame>> {
        let Some((log, _)) = self.shared.locate(position)? else {
            return Ok(None);
        };
        self.frame_of(&log, position).map(Some)
    }

    fn frame_of(&self, log: &OpenLog, position: u64) -> LogResult<Frame> {
        if let Some(frame) = lock(&self.shared.recent).get(log.number, position) {
            return Ok(frame);
        }
        let frame = log.frame(self.shared.seed, position)?;
        lock(&self.shared.recent).put(log.number, &frame);
        Ok(frame)
    }

    /// Frames from `position` on, read ahead in large pieces. Checks that each
    /// follows the one before; stops after an error. After the end it can be
    /// asked again later. A first position that was deleted is an error.
    pub fn frames(&self, from: u64) -> Box<dyn Iterator<Item = LogResult<Frame>> + Send> {
        Box::new(Frames {
            shared: Arc::clone(&self.shared),
            next: from.max(1),
            prev: None,
            place: None,
            turns: self.shared.turns.load(Ordering::Acquire),
            stopped: false,
        })
    }

    /// The end before the first frame: position 0 of a new log, or where the
    /// deleted files ended.
    pub fn before_first(&self) -> End {
        read_lock(&self.shared.view).list.base
    }

    /// Position and hash of the last frame at or before `position`. The end
    /// before the first frame counts too: position 0 of a new log, or where the
    /// deleted files ended.
    pub fn end_at(&self, position: u64) -> LogResult<Option<End>> {
        {
            let view = read_lock(&self.shared.view);
            if position < view.list.base.position {
                return Ok(None);
            }
            if position >= view.end.position {
                return Ok(Some(view.end));
            }
            if position == view.list.base.position {
                return Ok(Some(view.list.base));
            }
            let mut lines = view.list.logs.iter().filter(|l| !l.is_empty());
            if let Some(end) = lines.find_map(|l| l.last().filter(|e| e.position == position)) {
                return Ok(Some(end));
            }
        }
        Ok(self.frame(position)?.map(|f| f.end()))
    }

    /// `length` bytes at `offset` in the bodies of the frame at `position`.
    /// The frame was checked at least once since this process began.
    pub fn body(&self, position: u64, offset: u32, length: u32) -> LogResult<Bytes> {
        let Some((log, _)) = self.shared.locate(position)? else {
            return Err(LogError::NotFound(format!("frame {position}")));
        };
        let end = u64::from(offset) + u64::from(length);
        let outside = |bodies: u64| {
            LogError::Refused(format!(
                "frame {position} has {bodies} bytes of bodies, not {end}"
            ))
        };
        let place = read_lock(&log.index).find(position);
        let large = place
            .filter(|p| p.checked && p.position == position)
            .and_then(|p| p.large.map(|(_, bodies)| (p.at, u64::from(bodies))));
        if let Some((at, bodies)) = large {
            // A large frame that was seen whole: only the bytes asked for.
            if end > bodies {
                return Err(outside(bodies));
            }
            let mut out = vec![0; length as usize];
            let from = at + SLOT + HEADER as u64 + u64::from(offset);
            log.file.read_at(from, &mut out)?;
            return Ok(Bytes::from(out));
        }
        let frame = self.frame_of(&log, position)?;
        if end > frame.bodies.len() as u64 {
            return Err(outside(frame.bodies.len() as u64));
        }
        let body = frame.bodies.slice(offset as usize..end as usize);
        if body.len() * 4 < frame.bytes().len() {
            // A short body must not hold a long frame in memory.
            return Ok(Bytes::copy_from_slice(&body));
        }
        Ok(body)
    }

    #[allow(clippy::unnecessary_wraps)] // the others of its kind can fail
    pub fn file(&self, kind: Kind, name: &str) -> LogResult<Option<Named>> {
        let view = read_lock(&self.shared.view);
        Ok(view.list.named.get(&(kind, name.to_owned())).cloned())
    }

    /// `length` bytes of a named file. They are not checked: whoever reads the
    /// whole file compares it with [`Named::hash`].
    pub fn read_file(
        &self,
        kind: Kind,
        name: &str,
        offset: u64,
        length: usize,
    ) -> LogResult<Bytes> {
        let size = self.file(kind, name)?.map_or(0, |named| named.size);
        let file = self.open_file(kind, name)?;
        if offset
            .checked_add(length as u64)
            .is_none_or(|end| end > size)
        {
            return Err(LogError::Refused(format!(
                "{name} has {size} bytes, not {length} from byte {offset} on"
            )));
        }
        let mut out = vec![0; length];
        file.read_at(offset, &mut out)?;
        Ok(Bytes::from(out))
    }

    /// The open file, for a [`crate::table::Table`]. It stays readable after its
    /// name was removed.
    pub fn open_file(&self, kind: Kind, name: &str) -> LogResult<Arc<dyn DiskFile>> {
        let unknown = || LogError::NotFound(name.to_owned());
        self.file(kind, name)?.ok_or_else(unknown)?;
        let path = self.shared.at(&kind.file_name(name)?);
        match self.shared.disk.open(&path) {
            // Taken off the list between the two looks.
            Err(LogError::NotFound(_)) if self.file(kind, name)?.is_none() => Err(unknown()),
            opened => opened.map_err(|e| self.shared.missing(e)),
        }
    }

    /// Read everything again and compare (rule 24): one file per call, `after`
    /// the one named by the last answer. Answers the file and its damage; `None`
    /// after the last file. Reads past the cache. The growing log file is left
    /// out.
    pub fn scrub(&self, after: Option<String>) -> LogResult<Option<Scrubbed>> {
        let mut items = BTreeMap::new();
        {
            let view = read_lock(&self.shared.view);
            for line in &view.list.logs {
                if line.file.last.is_some() && !line.is_empty() {
                    items.insert(log_name(line.file.number), Item::Log(line.clone()));
                }
            }
            for named in view.list.named.values() {
                let name = named.kind.file_name(&named.name)?;
                items.insert(name, Item::File(named.clone()));
            }
        }
        for (name, item) in items {
            if after.as_ref().is_some_and(|after| name <= *after) {
                continue;
            }
            let file = self.shared.disk.open(&self.shared.at(&name));
            let checked = file.and_then(|file| match &item {
                Item::Log(line) => self.scrub_log(line, &file),
                Item::File(named) => scrub_file(named, &*file),
            });
            let (bytes, damage) = match checked {
                Ok(found) => found,
                Err(LogError::NotFound(_)) if self.is_gone(&item) => continue,
                Err(LogError::NotFound(_)) => {
                    (0, Some("it is in the list and not on the disk".to_owned()))
                }
                Err(e) => (0, Some(e.to_string())),
            };
            return Ok(Some(Scrubbed {
                file: name,
                bytes,
                damage,
            }));
        }
        Ok(None)
    }

    /// Taken off the list since the round began.
    fn is_gone(&self, item: &Item) -> bool {
        let view = read_lock(&self.shared.view);
        match item {
            Item::Log(line) => {
                let number = line.file.number;
                view.list.logs.iter().all(|l| l.file.number != number)
            }
            Item::File(named) => !view
                .list
                .named
                .contains_key(&(named.kind, named.name.clone())),
        }
    }

    fn scrub_log(
        &self,
        line: &LogLine,
        file: &Arc<dyn DiskFile>,
    ) -> LogResult<(u64, Option<String>)> {
        let found = self.shared.scan_closed(line, file, true)?;
        let damage = found
            .lost
            .map(|(position, why)| format!("frame {position}: {why}"));
        Ok((found.index.used, damage))
    }
}

/// A file that [`Reader::scrub`] reads.
enum Item {
    Log(LogLine),
    File(Named),
}

fn scrub_file(named: &Named, file: &dyn DiskFile) -> LogResult<(u64, Option<String>)> {
    let size = file.len()?;
    if size != named.size {
        let message = format!("it has {size} bytes, the list says {}", named.size);
        return Ok((size, Some(message)));
    }
    let mut hasher = xxhash_rust::xxh3::Xxh3Default::new();
    let mut piece = vec![0; PIECE.min(size) as usize];
    let mut at = 0;
    while at < size {
        let part = (size - at).min(PIECE) as usize;
        file.read_at_uncached(at, &mut piece[..part])?;
        hasher.update(&piece[..part]);
        at += part as u64;
    }
    let same = hasher.digest128().to_le_bytes() == named.hash;
    let damage = (!same).then(|| "its hash is not the one in the list".to_owned());
    Ok((size, damage))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Scrubbed {
    pub file: String,
    pub bytes: u64,
    pub damage: Option<String>,
}

struct Frames {
    shared: Arc<Shared>,
    next: u64,
    prev: Option<Hash>,
    place: Option<FramesPlace>,
    /// [`Shared::turns`] when it was last compared.
    turns: u64,
    stopped: bool,
}

struct FramesPlace {
    log: Arc<OpenLog>,
    walker: Walker,
    at: u64,
    /// The last position that was in this file when it was looked up.
    until: u64,
}

impl Frames {
    fn step(&mut self) -> LogResult<Option<Frame>> {
        loop {
            let turns = self.shared.turns.load(Ordering::Acquire);
            if turns != self.turns {
                self.turns = turns;
                self.place = None;
                self.still_there()?;
            }
            let found = self.read();
            // An error can come from frames that were set aside at this moment.
            if found.is_ok() || self.shared.turns.load(Ordering::Acquire) == turns {
                return found;
            }
        }
    }

    fn read(&mut self) -> LogResult<Option<Frame>> {
        if self.place.as_ref().is_none_or(|p| self.next > p.until) && !self.look_up()? {
            return Ok(None);
        }
        let Some(place) = &mut self.place else {
            return Ok(None);
        };
        let (frame, next) = match place.walker.frame(place.at)? {
            Found::Frame(frame, next) if frame.head.position == self.next => (frame, next),
            Found::Frame(..) | Found::End => {
                return Err(place.log.lost(self.next, "it is not where it was"));
            }
            Found::Bad(why) => return Err(place.log.lost(self.next, &why)),
        };
        if self.prev.is_some_and(|prev| prev != frame.head.prev) {
            let why = "it does not follow the one before";
            return Err(place.log.lost(self.next, why));
        }
        place.at = next;
        self.next += 1;
        self.prev = Some(frame.end().hash);
        Ok(Some(frame))
    }

    /// Frames were set aside: maybe also the last one that was given.
    fn still_there(&self) -> LogResult<()> {
        let Some(hash) = self.prev else { return Ok(()) };
        let given = End {
            position: self.next - 1,
            hash,
        };
        let shared = Arc::clone(&self.shared);
        match (Reader { shared }).end_at(given.position)? {
            Some(end) if end != given => Err(LogError::Refused(format!(
                "frame {} was set aside after it was read",
                given.position
            ))),
            _ => Ok(()),
        }
    }

    /// Finds the file of the next frame. `false`: there is no such frame yet.
    fn look_up(&mut self) -> LogResult<bool> {
        let Some((log, until)) = self.shared.locate(self.next)? else {
            let first = read_lock(&self.shared.view).list.base.position + 1;
            if self.next < first {
                return Err(LogError::NotFound(format!(
                    "frame {} (the log begins at {first})",
                    self.next
                )));
            }
            return Ok(false);
        };
        let used = read_lock(&log.index).used;
        if let Some(place) = &mut self.place {
            if place.log.number == log.number {
                place.walker.limit = used;
                place.until = until;
                return Ok(true);
            }
        }
        let found = read_lock(&log.index).find(self.next);
        let Some(found) = found else {
            return Err(log.lost(self.next, "nothing tells where it begins"));
        };
        let (_, at) = log.walk_to(self.shared.seed, found, self.next)?;
        let file = Arc::clone(&log.file);
        self.place = Some(FramesPlace {
            walker: Walker::new(file, log.number, self.shared.seed, used),
            log,
            at,
            until,
        });
        Ok(true)
    }
}

impl Iterator for Frames {
    type Item = LogResult<Frame>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.stopped {
            return None;
        }
        let step = self.step();
        self.stopped = step.is_err();
        step.transpose()
    }
}
