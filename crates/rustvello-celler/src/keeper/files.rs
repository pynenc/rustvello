//! What answers and decisions read from: memory first, then the files of the
//! folder.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Once, PoisonError};

use bytes::Bytes;
use lru::LruCache;
use rustvello_celler_log::disk::DiskFile;
use rustvello_celler_log::folder::Kind;
use rustvello_celler_log::table::{Filters, Table};
use rustvello_celler_log::{handles, Frame, LogError, Reader};
use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};

use super::clock::steady;
use super::gate::ask_again;
use crate::body::{sum, Files, There};
use crate::care::machine;
use crate::cold;

/// Open files of finished runs, with their block indexes in memory. Each takes
/// a file handle: at most a quarter of those that the process may have.
const TABLES: usize = 512;
/// What the block indexes of open files of finished runs may take: about 4 bytes for
/// each run in them.
const TABLE_BYTES: u64 = 256 << 20;
/// Handles for all else that a keeper opens: the log, copies for other keepers, the
/// referee, pages for people.
const OWN_HANDLES: usize = 128;
/// Also a process with very few handles lets some clients in.
const LEAST_CONNECTIONS: usize = 16;
/// Frames that wait to be applied and are kept in memory.
const FRAMES: usize = 64;
/// How long a file without a row stays after it was put, microseconds.
const PUT_STAYS: u64 = 3_600_000_000;
/// Above so many of them, the old ones are forgotten.
const PUTS: usize = 10_000;
/// Marks a whole frame in the cache, beside single texts by their offset.
const WHOLE: u32 = u32::MAX;
/// What an entry of the cache takes beside its text, about.
const ENTRY: usize = 128;

/// How many connections a keeper may take at once, so that its files still find a
/// handle. The first call asks the system for as many handles as it gives.
pub(crate) fn connections_allowed() -> usize {
    static ASKED: Once = Once::new();
    ASKED.call_once(handles::raise_most_open);
    connections(handles::most_open())
}

fn connections(handles: usize) -> usize {
    let own = tables(handles) + OWN_HANDLES;
    handles.saturating_sub(own).max(LEAST_CONNECTIONS)
}

fn tables(handles: usize) -> usize {
    TABLES.min(handles / 4)
}

struct Memory {
    /// The texts of frames that may not be in the log yet.
    pinned: BTreeMap<u64, Bytes>,
    cache: LruCache<(u64, u32), Bytes>,
    /// What the entries of the cache take.
    held: usize,
    limit: usize,
    /// The limit of the settings.
    usual: usize,
}

impl Memory {
    fn find(&mut self, at: &There) -> Option<Bytes> {
        let from = at.offset as usize;
        let to = from + at.length as usize;
        let inside = |all: &Bytes| (to <= all.len()).then(|| all.slice(from..to));
        if let Some(all) = self.pinned.get(&at.position) {
            return inside(all);
        }
        if let Some(all) = self.cache.get(&(at.position, WHOLE)) {
            return inside(all);
        }
        self.cache
            .get(&(at.position, at.offset))
            .filter(|bytes| bytes.len() == at.length as usize)
            .cloned()
    }

    fn keep(&mut self, key: (u64, u32), bytes: Bytes) {
        // One large text must not push out everything else.
        if bytes.is_empty() || bytes.len() > self.limit / 4 {
            return;
        }
        // A part of a frame would hold all of it, and most of a frame is no text.
        let bytes = Bytes::copy_from_slice(&bytes);
        self.held += bytes.len() + ENTRY;
        if let Some(old) = self.cache.put(key, bytes) {
            self.held -= old.len() + ENTRY;
        }
        self.shrink();
    }

    fn shrink(&mut self) {
        while self.held > self.limit {
            let Some((_, old)) = self.cache.pop_lru() else {
                break;
            };
            self.held -= old.len() + ENTRY;
        }
    }
}

/// Files of finished runs that are open, with the bytes that each takes beside its
/// filters.
struct Tables {
    open: LruCache<String, (Table, u64)>,
    bytes: u64,
}

impl Tables {
    fn remove(&mut self, name: &str) {
        if let Some((_, bytes)) = self.open.pop(name) {
            self.bytes -= bytes;
        }
    }

    /// Close those that were not used for the longest time.
    fn keep(&mut self, name: &str, table: Table, bytes: u64, (files, most): (usize, u64)) {
        self.remove(name);
        while self.open.len() >= files || self.bytes + bytes > most {
            let Some((_, (_, old))) = self.open.pop_lru() else {
                break;
            };
            self.bytes -= old;
        }
        self.bytes += bytes;
        self.open.put(name.to_owned(), (table, bytes));
    }
}

/// The files of one open folder, for any thread.
pub struct StoreFiles {
    reader: Reader,
    memory: Mutex<Memory>,
    tables: Mutex<Tables>,
    /// Files of finished runs that may be open at once, and the bytes that they may take.
    tables_limit: (usize, u64),
    /// Of every file of finished runs, also when it is closed: each submit asks all of
    /// them whether they have its id, on the thread that decides.
    filters: Mutex<HashMap<String, Filters>>,
    /// Frames that were just written and wait to be applied, by position.
    frames: Mutex<BTreeMap<u64, Frame>>,
    /// Payload files that are being removed: no row may name them any more.
    going: Mutex<HashSet<String>>,
    /// When a file was put here or asked for last, steady microseconds: a row
    /// that names it may be on its way.
    put: Mutex<HashMap<String, u64>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl StoreFiles {
    pub fn new(reader: Reader, cache_bytes: u64) -> Self {
        let fits = machine::share(cache_bytes, machine::CACHE);
        let usual = usize::try_from(fits).unwrap_or(usize::MAX);
        Self {
            reader,
            memory: Mutex::new(Memory {
                pinned: BTreeMap::new(),
                cache: LruCache::unbounded(),
                held: 0,
                limit: usual,
                usual,
            }),
            tables: Mutex::new(Tables {
                open: LruCache::unbounded(),
                bytes: 0,
            }),
            tables_limit: (TABLES, machine::share(TABLE_BYTES, machine::CACHE)),
            filters: Mutex::new(HashMap::new()),
            frames: Mutex::new(BTreeMap::new()),
            going: Mutex::new(HashSet::new()),
            put: Mutex::new(HashMap::new()),
        }
    }

    /// Keep at most so many bytes of texts, but never more than the settings say;
    /// `None`: as many as those. Whether that is another limit than before.
    pub(crate) fn limit_cache(&self, bytes: Option<u64>) -> bool {
        let mut memory = lock(&self.memory);
        let bytes = bytes.map_or(usize::MAX, |bytes| {
            usize::try_from(bytes).unwrap_or(usize::MAX)
        });
        let limit = bytes.min(memory.usual);
        let is_new = std::mem::replace(&mut memory.limit, limit) != limit;
        memory.shrink();
        is_new
    }

    /// Keep a frame of the log for [`Self::take_frame`], when there is room.
    pub(crate) fn keep_frame(&self, frame: &Frame) {
        let mut frames = lock(&self.frames);
        if frames.len() < FRAMES {
            frames.insert(frame.head.position, frame.clone());
        }
    }

    /// The frame at this position after the one with this hash, if it was kept.
    /// Older ones are forgotten.
    pub(crate) fn take_frame(&self, position: u64, prev: &[u8; 16]) -> Option<Frame> {
        let mut frames = lock(&self.frames);
        while let Some((&first, _)) = frames.first_key_value() {
            if first >= position {
                break;
            }
            frames.pop_first();
        }
        frames
            .remove(&position)
            .filter(|frame| frame.head.prev == *prev)
    }

    pub fn reader(&self) -> &Reader {
        &self.reader
    }

    /// The texts of a frame that is on its way to the log.
    pub(crate) fn pin(&self, position: u64, bodies: Bytes) {
        lock(&self.memory).pinned.insert(position, bodies);
    }

    /// The frames up to here are in the log: they are only cached from now on.
    pub(crate) fn unpin(&self, up_to: u64) {
        let mut memory = lock(&self.memory);
        while let Some((&position, _)) = memory.pinned.first_key_value() {
            if position > up_to {
                break;
            }
            if let Some(bodies) = memory.pinned.remove(&position) {
                memory.keep((position, WHOLE), bodies);
            }
        }
    }

    /// Forget everything after this position: those frames never counted.
    pub(crate) fn forget_after(&self, position: u64) {
        lock(&self.frames).retain(|at, _| *at <= position);
        let mut memory = lock(&self.memory);
        memory.pinned.clear();
        let gone: Vec<(u64, u32)> = memory
            .cache
            .iter()
            .map(|(key, _)| *key)
            .filter(|key| key.0 > position)
            .collect();
        for key in gone {
            if let Some(old) = memory.cache.pop(&key) {
                memory.held -= old.len() + ENTRY;
            }
        }
    }

    /// From now on no row can name this payload file: its removal has begun.
    pub(crate) fn begin_removal(&self, name: &str) {
        lock(&self.going).insert(name.to_owned());
    }

    /// Whether nobody put the file again since then.
    pub(crate) fn removal_stands(&self, name: &str) -> bool {
        lock(&self.going).contains(name)
    }

    /// The file is gone, or it has to stay after all.
    pub(crate) fn end_removal(&self, name: &str) {
        lock(&self.going).remove(name);
    }

    /// Somebody puts this file: it is not swept away for a while.
    pub(crate) fn is_put(&self, name: &str) {
        let now = steady();
        let mut put = lock(&self.put);
        if put.len() >= PUTS {
            put.retain(|_, at| now < *at + PUT_STAYS);
        }
        put.insert(name.to_owned(), now);
    }

    pub(crate) fn was_put_lately(&self, name: &str) -> bool {
        let at = lock(&self.put).get(name).copied();
        at.is_some_and(|at| steady() < at + PUT_STAYS)
    }

    pub(crate) fn drop_table(&self, name: &str) {
        lock(&self.tables).remove(name);
        lock(&self.filters).remove(name);
    }

    /// Bytes that the filters and block indexes of files of finished runs take.
    pub fn memory(&self) -> u64 {
        let filters = lock(&self.filters);
        let filters: usize = filters.values().map(Filters::memory).sum();
        filters as u64 + lock(&self.tables).bytes
    }

    /// Open a file of finished runs. Its filters are kept from now on.
    fn open_table(&self, name: &str) -> RustvelloResult<Option<(Table, Filters)>> {
        let Some(file) = self.cold_file(name)? else {
            return Ok(None);
        };
        let table = Table::open(file).map_err(from_log)?;
        let filters = table.filters();
        // The open table shares them, so they are in memory once.
        lock(&self.filters).insert(name.to_owned(), filters.clone());
        Ok(Some((table, filters)))
    }

    fn cold_file(&self, name: &str) -> RustvelloResult<Option<Arc<dyn DiskFile>>> {
        match self.reader.open_file(Kind::Cold, name) {
            Ok(file) => Ok(Some(file)),
            Err(LogError::NotFound(_)) => Ok(None),
            Err(error) => Err(from_log(error)),
        }
    }

    /// Whether the folder has files of finished runs whose filters are not in memory, or
    /// the other way round.
    pub(crate) fn lacks_filters(&self) -> bool {
        let names = self.reader.names(Kind::Cold);
        let filters = lock(&self.filters);
        names.len() != filters.len() || names.iter().any(|name| !filters.contains_key(name))
    }

    /// Get the filters of all files of finished runs into memory. Takes a while, and is
    /// for a thread that may wait: then the one that decides does not have to.
    pub(crate) fn read_filters(&self, stop: &AtomicBool) {
        let names = self.reader.names(Kind::Cold);
        let here: HashSet<&str> = names.iter().map(String::as_str).collect();
        lock(&self.filters).retain(|name, _| here.contains(name.as_str()));
        for name in &names {
            if stop.load(Ordering::Relaxed) {
                return;
            }
            // Whoever needs the file hears this again.
            if let Err(error) = self.cold_filters(name) {
                tracing::debug!(%error, name, "the filters of a file are not read");
            }
        }
    }
}

impl Files for StoreFiles {
    fn there(&self, at: &There) -> RustvelloResult<Bytes> {
        if let Some(bytes) = lock(&self.memory).find(at) {
            return Ok(bytes);
        }
        let bytes = self
            .reader
            .body(at.position, at.offset, at.length)
            .map_err(from_log)?;
        if sum(&bytes) != at.sum {
            return Err(RustvelloError::payload_corrupt(format!(
                "DAMAGE: the text at position {}, offset {} is not the one that was written",
                at.position, at.offset
            )));
        }
        lock(&self.memory).keep((at.position, at.offset), bytes.clone());
        Ok(bytes)
    }

    fn blob(&self, name: &str) -> RustvelloResult<Option<Bytes>> {
        let Some(named) = self.reader.file(Kind::Payload, name).map_err(from_log)? else {
            return Ok(None);
        };
        let size = usize::try_from(named.size).map_err(|_| {
            RustvelloError::payload_corrupt(format!("payload {name} is larger than the memory"))
        })?;
        let bytes = match self.reader.read_file(Kind::Payload, name, 0, size) {
            Ok(bytes) => bytes,
            Err(LogError::NotFound(_)) => return Ok(None),
            Err(error) => return Err(from_log(error)),
        };
        if rustvello_celler_log::frame::hash(&bytes) != named.hash {
            return Err(RustvelloError::payload_corrupt(format!(
                "DAMAGE: the payload file {name} is not the one that was written"
            )));
        }
        Ok(Some(bytes))
    }

    fn has_blob(&self, name: &str) -> bool {
        !lock(&self.going).contains(name)
            && matches!(self.reader.file(Kind::Payload, name), Ok(Some(_)))
    }

    fn cold(&self, name: &str) -> RustvelloResult<Option<Table>> {
        if let Some((table, _)) = lock(&self.tables).open.get(name) {
            return Ok(Some(table.clone()));
        }
        let Some((table, filters)) = self.open_table(name)? else {
            return Ok(None);
        };
        let (files, bytes) = self.tables_limit;
        let limit = (files.min(tables(handles::most_open())).max(1), bytes);
        let own = table.memory().saturating_sub(filters.memory());
        lock(&self.tables).keep(name, table.clone(), own as u64, limit);
        Ok(Some(table))
    }

    fn cold_filters(&self, name: &str) -> RustvelloResult<Option<Filters>> {
        if let Some(filters) = lock(&self.filters).get(name) {
            return Ok(Some(filters.clone()));
        }
        Ok(self.open_table(name)?.map(|(_, filters)| filters))
    }

    fn cold_value(&self, name: &str, section: u8, key: &[u8]) -> RustvelloResult<Option<Bytes>> {
        let filters = self.cold_filters(name)?;
        let filters = filters.ok_or_else(|| cold::missing(name))?;
        let value = filters.get(section, key, || self.reader.open_file(Kind::Cold, name));
        value.map_err(|error| match error {
            LogError::NotFound(_) => cold::missing(name),
            LogError::NoHandles(_) => from_log(error),
            error => cold::from_log(name, error),
        })
    }
}

/// An error of the files in the words that callers know.
pub fn from_log(error: LogError) -> RustvelloError {
    let kind = match &error {
        LogError::Locked(folder) => {
            return RustvelloError::Configuration {
                message: format!(
                    "the folder {folder} is in use by another process: only one process can open \
                     it. For several processes use `auto:{folder}`, which starts a keeper by \
                     itself, or start one, `rustvello celler serve --folder {folder}`, and use its \
                     address `celler://host:port`"
                ),
            }
        }
        LogError::NetworkDisk(_) => {
            return RustvelloError::Configuration {
                message: error.to_string(),
            }
        }
        // A handle may be free a moment later, and another keeper may have one now.
        LogError::NoHandles(_) => return ask_again(error.to_string()),
        LogError::Damage { .. } | LogError::NotNext { .. } | LogError::NotFound(_) => {
            InfraErrorKind::DataCorruption
        }
        _ => InfraErrorKind::Other,
    };
    RustvelloError::Infrastructure {
        kind,
        message: error.to_string(),
        source: Some(Box::new(error)),
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use rustvello_celler_log::sim::SimDisk;
    use rustvello_celler_log::table::TableWriter;
    use rustvello_celler_log::{Folder, Options};

    use super::*;
    use crate::cold::keys::{has_id, section, whole_id, write_known, Known};
    use crate::cold::ColdView;
    use crate::id::{Id, Sym};
    use crate::rows::cold::ColdFile;
    use crate::rows::{St, FORMAT};

    const RUNS: u32 = 100;

    /// Each file has ids between those of the others.
    fn id(file: u64, n: u32) -> Id {
        let id = (u128::from(n) << 64) | u128::from(file);
        Id::Uuid(id.to_be_bytes())
    }

    fn put_file(folder: &mut Folder, no: u64) -> ColdFile {
        let ids: Vec<Vec<u8>> = (0..RUNS)
            .filter_map(|n| whole_id(true, &id(no, n)))
            .collect();
        let mut table = TableWriter::new(folder.new_file().unwrap());
        table.section(section::RUNS, false).unwrap();
        for n in 0..RUNS {
            table.add(&n.to_be_bytes(), b"its rows").unwrap();
        }
        table.section(section::IDS, true).unwrap();
        for (n, id) in (0..).zip(&ids) {
            let known = Known {
                n,
                task: Sym(1),
                status: St(1),
                kind: None,
            };
            table.add(id, &write_known(&known)).unwrap();
        }
        table.section(section::HAS, true).unwrap();
        for id in &ids {
            table.add(&has_id(id), b"").unwrap();
        }
        let file = table.finish(&FORMAT.to_le_bytes()).unwrap();
        let name = no.to_string();
        folder.adopt(file, Kind::Cold, &name, Vec::new()).unwrap();
        ColdFile {
            no,
            name: name.into(),
            hash: [0; 16],
            size: 0,
            runs: RUNS,
            sealed: RUNS,
            closed: true,
            uuids: true,
            created: (0, 0),
            history: None,
            purge_from: None,
            lowest: None,
            states: RUNS,
            counts: Vec::new(),
            flows: Vec::new(),
        }
    }

    /// Fails if each submit opens all files of finished runs again as soon as there are
    /// more of them than may be open at once.
    #[test]
    fn an_id_that_is_in_no_file_is_known_without_opening_one() {
        let disk = SimDisk::new(1);
        let path = Path::new("/store");
        let (mut folder, _) = Folder::open(disk.boot(), path, Options::default()).unwrap();
        let mut view = ColdView::default();
        for no in 1..=6 {
            let row = put_file(&mut folder, no);
            view.files.insert(no, Arc::new(row));
        }
        let files = StoreFiles {
            tables_limit: (4, u64::MAX),
            ..StoreFiles::new(folder.reader(), 1 << 20)
        };
        assert!(files.lacks_filters());
        files.read_filters(&AtomicBool::new(false));
        assert!(!files.lacks_filters());

        let before = disk.counts().reads;
        for n in 0..RUNS {
            assert!(view.find(&files, &id(7, n)).unwrap().is_none());
        }
        // Now and then a filter says "maybe".
        let reads = disk.counts().reads - before;
        assert!(reads < 10, "{reads} reads for {RUNS} new ids");
        for no in 1..=6 {
            let found = view.find(&files, &id(no, 5)).unwrap().unwrap();
            assert_eq!((found.seen.file.no, found.n), (no, 5));
        }
        // One block for each of these, and no directory.
        assert!(disk.counts().reads - before <= reads + 6);

        // What is kept counts as memory of the store, until the file is gone.
        let filters = files.memory();
        for no in 1..=6 {
            assert!(files.cold(&no.to_string()).unwrap().is_some());
        }
        assert_eq!(lock(&files.tables).open.len(), 4);
        assert!(filters > 0 && files.memory() > filters);
        (1..=6).for_each(|no| files.drop_table(&no.to_string()));
        assert_eq!(files.memory(), 0);
    }

    /// Fails if a short text keeps its long frame in memory, or if very many short ones take
    /// far more than the cache may have.
    #[test]
    fn the_cache_takes_no_more_than_it_may() {
        let disk = SimDisk::new(1);
        let options = Options::default();
        let (folder, _) = Folder::open(disk.boot(), Path::new("/store"), options).unwrap();
        let files = StoreFiles::new(folder.reader(), 1 << 20);
        let frame = Bytes::from(vec![7; 64 << 10]);
        let text = frame.slice(..10);
        for position in 1..=20_000 {
            files.pin(position, text.clone());
            files.unpin(position);
        }
        let memory = lock(&files.memory);
        let (_, newest) = memory.cache.peek_mru().unwrap();
        assert_eq!(newest, &text);
        assert_ne!(newest.as_ptr(), text.as_ptr(), "a part of the frame");
        assert_eq!(memory.cache.len(), (1 << 20) / (10 + ENTRY));
        assert!(memory.held <= 1 << 20);
    }

    #[test]
    fn connections_leave_enough_handles_for_the_files() {
        for handles in [256, 1_024, 4_096, 1 << 20] {
            let used = connections(handles) + tables(handles) + OWN_HANDLES;
            assert!(used <= handles, "{used} of {handles}");
        }
        assert!(connections(1_024) >= 600);
        assert_eq!(connections(64), LEAST_CONNECTIONS);
    }
}
