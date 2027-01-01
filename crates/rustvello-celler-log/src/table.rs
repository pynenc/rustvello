//! A file of sorted pairs, written once, checked block by block.
//!
//! One file holds several sections; each has its own order. A section can carry
//! a filter that says "this key is not here" without reading.
//!
//! The file: blocks, then the directory (block index, filters, note), then a
//! last piece of 64 bytes that says where the directory is. A block holds pairs
//! until it has about 16 KiB:
//!
//! | What | Size |
//! | --- | --- |
//! | pairs: length of the key (7 bits per byte), key, value | |
//! | where each pair begins | 4 bytes each |
//! | number of pairs | 4 |
//! | checksum of the block, seeded with its place in the file | 8 |

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::disk::DiskFile;
use crate::error::{LogError, LogResult};
use crate::folder::NewFile;
use crate::frame::{array_at, hash, u64_at, Hash};

const BLOCK: usize = 16 * 1024;
/// Number of pairs and checksum behind the places of the pairs.
const TAIL: usize = 12;
const LAST: usize = 64;
const MAGIC: [u8; 8] = *b"CELLTBL1";
/// A scan reads up to this many bytes ahead.
const AHEAD: u64 = 256 * 1024;

/// The directory of one section.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Section {
    id: u8,
    /// Number of pairs.
    pairs: u64,
    /// The first keys of all blocks, one after the other, and where each ends.
    firsts: Vec<u8>,
    first_ends: Vec<u32>,
    last: Vec<u8>,
    /// Place and size of each block.
    blocks: Vec<(u64, u32)>,
    /// Pairs before each block.
    before: Vec<u64>,
    filter: Option<Filter>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Directory {
    /// Shared with [`Filters`].
    sections: Vec<Arc<Section>>,
    note: Vec<u8>,
}

/// About ten bits per key, all bits of one key in one piece of 64 bytes. Says
/// "maybe" for about one missing key in a hundred.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Filter {
    bits: Vec<u8>,
}

impl Filter {
    const PIECE: usize = 64;

    /// An empty one with room for so many keys.
    fn with_room(keys: u64) -> Self {
        let bits = usize::try_from(keys.saturating_mul(10)).unwrap_or(usize::MAX);
        let pieces = bits.div_ceil(Self::PIECE * 8).max(1);
        Self {
            bits: vec![0; pieces * Self::PIECE],
        }
    }

    fn add(&mut self, key: u128) {
        let (piece, places) = Self::places(key, self.bits.len() / Self::PIECE);
        for bit in places {
            self.bits[piece + bit / 8] |= 1 << (bit % 8);
        }
    }

    /// The high half of the hash picks the piece, the low half seven bits in it.
    fn places(key: u128, pieces: usize) -> (usize, [usize; 7]) {
        let high = key >> 64;
        let piece = ((high * pieces as u128) >> 64) as usize;
        let low = key as u64;
        let places = std::array::from_fn(|n| ((low >> (n * 9)) & 511) as usize);
        (piece * Self::PIECE, places)
    }

    fn may_have(&self, key: &[u8]) -> bool {
        let pieces = self.bits.len() / Self::PIECE;
        let (piece, places) = Self::places(xxhash_rust::xxh3::xxh3_128(key), pieces);
        places
            .iter()
            .all(|bit| self.bits[piece + bit / 8] & (1 << (bit % 8)) != 0)
    }
}

/// Writes sections one after the other, keys in ascending order.
pub struct TableWriter {
    file: NewFile,
    done: Vec<Section>,
    now: Option<Section>,
    /// Hashes of the keys of this section, when it gets a filter and nobody said for how
    /// many keys.
    hashes: Option<Vec<u128>>,
    block: Vec<u8>,
    places: Vec<u32>,
    first: Vec<u8>,
}

fn refused(message: impl Into<String>) -> LogError {
    LogError::Refused(message.into())
}

impl TableWriter {
    pub fn new(file: NewFile) -> Self {
        Self {
            file,
            done: Vec::new(),
            now: None,
            hashes: None,
            block: Vec::with_capacity(BLOCK + 1024),
            places: Vec::new(),
            first: Vec::new(),
        }
    }

    /// Begin section `id`; `filter` when most lookups will not find their key.
    pub fn section(&mut self, id: u8, filter: bool) -> LogResult<()> {
        self.close_section()?;
        if self.done.iter().any(|s| s.id == id) {
            return Err(refused(format!("the table has a section {id} already")));
        }
        self.now = Some(Section {
            id,
            ..Section::default()
        });
        self.hashes = filter.then(Vec::new);
        Ok(())
    }

    /// The same with a filter for at most so many keys. Needs no memory for each key
    /// until the section ends: for sections with millions of them.
    pub fn section_for(&mut self, id: u8, keys: u64) -> LogResult<()> {
        self.section(id, false)?;
        if let Some(section) = &mut self.now {
            section.filter = Some(Filter::with_room(keys));
        }
        Ok(())
    }

    /// Refuses a key that is not greater than the one before.
    pub fn add(&mut self, key: &[u8], value: &[u8]) -> LogResult<()> {
        let Some(section) = &mut self.now else {
            return Err(refused("a pair needs a section"));
        };
        if section.pairs > 0 && key <= section.last.as_slice() {
            return Err(refused(format!(
                "a key of section {} is not greater than the one before",
                section.id
            )));
        }
        if key.len() + value.len() > u32::MAX as usize / 2 {
            return Err(refused("a pair of a table has at most 2 GiB"));
        }
        section.pairs += 1;
        section.last.clear();
        section.last.extend_from_slice(key);
        if let Some(hashes) = &mut self.hashes {
            hashes.push(xxhash_rust::xxh3::xxh3_128(key));
        }
        if let Some(filter) = &mut section.filter {
            filter.add(xxhash_rust::xxh3::xxh3_128(key));
        }
        let size = self.block.len() + self.places.len() * 4 + TAIL;
        if !self.places.is_empty() && size + key.len() + value.len() + 9 > BLOCK {
            self.close_block()?;
        }
        if self.places.is_empty() {
            self.first.clear();
            self.first.extend_from_slice(key);
        }
        self.places.push(self.block.len() as u32);
        let mut length = key.len();
        while length > 127 {
            self.block.push(length as u8 | 128);
            length >>= 7;
        }
        self.block.push(length as u8);
        self.block.extend_from_slice(key);
        self.block.extend_from_slice(value);
        Ok(())
    }

    fn close_block(&mut self) -> LogResult<()> {
        let Some(section) = &mut self.now else {
            return Ok(());
        };
        if self.places.is_empty() {
            return Ok(());
        }
        for place in &self.places {
            self.block.extend_from_slice(&place.to_le_bytes());
        }
        let pairs = self.places.len() as u32;
        self.block.extend_from_slice(&pairs.to_le_bytes());
        let at = self.file.size();
        let check = xxhash_rust::xxh3::xxh3_64_with_seed(&self.block, at);
        self.block.extend_from_slice(&check.to_le_bytes());

        section.firsts.extend_from_slice(&self.first);
        let end = u32::try_from(section.firsts.len())
            .map_err(|_| refused("the keys of this table are too long"))?;
        section.first_ends.push(end);
        section.blocks.push((at, self.block.len() as u32));
        let before = section.before.last().copied().unwrap_or(0);
        // `before` of the next block; the first one is added at the section's end.
        section.before.push(before + u64::from(pairs));
        self.file.write(&self.block)?;
        self.block.clear();
        self.places.clear();
        Ok(())
    }

    fn close_section(&mut self) -> LogResult<()> {
        self.close_block()?;
        if let Some(mut section) = self.now.take() {
            section.before.insert(0, 0);
            section.before.truncate(section.blocks.len());
            if let Some(hashes) = self.hashes.take() {
                let mut filter = Filter::with_room(hashes.len() as u64);
                hashes.into_iter().for_each(|hash| filter.add(hash));
                section.filter = Some(filter);
            }
            self.done.push(section);
        }
        Ok(())
    }

    /// Writes the block index, the filters and `note`; the file is finished.
    pub fn finish(mut self, note: &[u8]) -> LogResult<NewFile> {
        self.close_section()?;
        let directory = Directory {
            sections: self.done.into_iter().map(Arc::new).collect(),
            note: note.to_vec(),
        };
        let directory = postcard::to_stdvec(&directory)
            .map_err(|e| refused(format!("the directory of a table cannot be written: {e}")))?;
        let mut last = [0; LAST];
        last[..8].copy_from_slice(&MAGIC);
        last[8..16].copy_from_slice(&self.file.size().to_le_bytes());
        last[16..24].copy_from_slice(&(directory.len() as u64).to_le_bytes());
        last[24..40].copy_from_slice(&hash(&directory));
        let check = xxhash_rust::xxh3::xxh3_64(&last[..56]);
        last[56..].copy_from_slice(&check.to_le_bytes());
        self.file.write(&directory)?;
        self.file.write(&last)?;
        self.file.finish()?;
        Ok(self.file)
    }
}

impl Section {
    fn first(&self, block: usize) -> &[u8] {
        let from = block
            .checked_sub(1)
            .map_or(0, |b| self.first_ends[b] as usize);
        &self.firsts[from..self.first_ends[block] as usize]
    }

    /// Number of blocks whose first key passes; they are the first ones.
    fn blocks_while(&self, passes: impl Fn(&[u8]) -> bool) -> usize {
        let (mut low, mut high) = (0, self.blocks.len());
        while low < high {
            let middle = usize::midpoint(low, high);
            if passes(self.first(middle)) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low
    }

    /// `false`: the key is certainly not in it.
    fn may_have(&self, key: &[u8]) -> bool {
        if self.blocks.is_empty() || key < self.first(0) || key > self.last.as_slice() {
            return false;
        }
        self.filter.as_ref().is_none_or(|f| f.may_have(key))
    }

    /// The value of this key. `read` reads the block that can have it.
    fn get(
        &self,
        key: &[u8],
        read: impl FnOnce((u64, u32)) -> LogResult<Block>,
    ) -> LogResult<Option<Bytes>> {
        if !self.may_have(key) {
            return Ok(None);
        }
        let Some(n) = self.blocks_while(|first| first <= key).checked_sub(1) else {
            return Ok(None);
        };
        let block = read(self.blocks[n])?;
        let n = block.below(key);
        if n == block.pairs || block.key(n) != key {
            return Ok(None);
        }
        Ok(Some(block.bytes.slice(block.pair(n).1)))
    }

    /// Nothing in it may lead a read outside of the file.
    fn is_sound(&self, end: u64) -> bool {
        let count = self.blocks.len();
        self.first_ends.len() == count
            && self.before.len() == count
            && self.first_ends.is_sorted()
            && self.first_ends.last().map_or(0, |&e| e as usize) == self.firsts.len()
            && self.before.is_sorted()
            && self.before.last().is_none_or(|&b| b < self.pairs)
            && self
                .blocks
                .iter()
                .all(|&(at, size)| size as usize > TAIL && at + u64::from(size) <= end)
            && self
                .filter
                .as_ref()
                .is_none_or(|f| !f.bits.is_empty() && f.bits.len() % Filter::PIECE == 0)
    }

    fn memory(&self) -> usize {
        self.firsts.len()
            + self.last.len()
            + self.first_ends.len() * 4
            + self.blocks.len() * 16
            + self.before.len() * 8
            + self.filter.as_ref().map_or(0, |f| f.bits.len())
    }
}

/// A checked block: its bytes without the checksum.
#[derive(Clone)]
struct Block {
    bytes: Bytes,
    pairs: usize,
}

impl Block {
    /// `None`: damaged.
    fn read(bytes: Bytes, at: u64) -> Option<Self> {
        let end = bytes.len().checked_sub(8)?;
        if xxhash_rust::xxh3::xxh3_64_with_seed(&bytes[..end], at) != u64_at(&bytes, end) {
            return None;
        }
        let bytes = bytes.slice(..end);
        let count = end.checked_sub(4)?;
        let pairs = u32::from_le_bytes(array_at(&bytes, count)) as usize;
        (pairs > 0 && pairs.checked_mul(4)? <= count).then_some(Self { bytes, pairs })
    }

    /// Where pair `n` begins; for `n` = number of pairs, where the last one ends.
    fn place(&self, n: usize) -> usize {
        let places = self.bytes.len() - 4 - self.pairs * 4;
        if n >= self.pairs {
            return places;
        }
        let place = u32::from_le_bytes(array_at(&self.bytes, places + n * 4)) as usize;
        place.min(places)
    }

    /// Key and value of pair `n` as ranges of the block's bytes.
    fn pair(&self, n: usize) -> (std::ops::Range<usize>, std::ops::Range<usize>) {
        let end = self.place(n + 1);
        let mut at = self.place(n).min(end);
        let mut length = 0_usize;
        let mut shift = 0;
        while at < end && shift < 35 {
            let b = self.bytes[at];
            at += 1;
            length |= usize::from(b & 127) << shift;
            shift += 7;
            if b < 128 {
                break;
            }
        }
        let split = at.saturating_add(length).min(end);
        (at..split, split..end)
    }

    fn key(&self, n: usize) -> &[u8] {
        &self.bytes[self.pair(n).0]
    }

    /// Number of pairs with a key below `key`.
    fn below(&self, key: &[u8]) -> usize {
        let (mut low, mut high) = (0, self.pairs);
        while low < high {
            let middle = usize::midpoint(low, high);
            if self.key(middle) < key {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low
    }
}

/// Blocks that were read lately, of all open tables together.
struct Cache {
    parts: Vec<Mutex<CachePart>>,
}

#[derive(Default)]
struct CachePart {
    /// Table and place, the block, when it was last used.
    blocks: HashMap<(u64, u64), (Block, u64)>,
    bytes: usize,
    clock: u64,
}

impl Cache {
    const PARTS: usize = 16;
    /// 32 MiB in all.
    const PART_BYTES: usize = 2 * 1024 * 1024;

    fn get() -> &'static Self {
        static CACHE: OnceLock<Cache> = OnceLock::new();
        CACHE.get_or_init(|| Self {
            parts: (0..Self::PARTS).map(|_| Mutex::default()).collect(),
        })
    }

    fn part(&self, table: u64, at: u64) -> std::sync::MutexGuard<'_, CachePart> {
        let n = (table.wrapping_mul(31).wrapping_add(at / BLOCK as u64)) as usize % Self::PARTS;
        self.parts[n].lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn find(&self, table: u64, at: u64) -> Option<Block> {
        let mut part = self.part(table, at);
        part.clock += 1;
        let clock = part.clock;
        let (block, used) = part.blocks.get_mut(&(table, at))?;
        *used = clock;
        Some(block.clone())
    }

    fn keep(&self, table: u64, at: u64, block: &Block) {
        let size = block.bytes.len();
        if size > Self::PART_BYTES / 8 {
            return;
        }
        let mut part = self.part(table, at);
        part.clock += 1;
        let clock = part.clock;
        if part
            .blocks
            .insert((table, at), (block.clone(), clock))
            .is_none()
        {
            part.bytes += size;
        }
        while part.bytes > Self::PART_BYTES {
            let oldest = part
                .blocks
                .iter()
                .min_by_key(|(_, (_, used))| *used)
                .map(|(key, _)| *key);
            let Some((old, _)) = oldest.and_then(|key| part.blocks.remove(&key)) else {
                break;
            };
            part.bytes -= old.bytes.len();
        }
    }
}

struct Inner {
    /// Tells the blocks of this table from others in the cache.
    number: u64,
    file: Arc<dyn DiskFile>,
    directory: Directory,
}

/// An open table. Block index and filters are in memory, blocks are read and
/// checked when asked for, with a small cache that all tables share.
#[derive(Clone)]
pub struct Table {
    inner: Arc<Inner>,
}

fn damaged(message: impl Into<String>) -> LogError {
    LogError::damage("a table", message)
}

impl Table {
    pub fn open(file: Arc<dyn DiskFile>) -> LogResult<Self> {
        static NUMBER: AtomicU64 = AtomicU64::new(0);
        let size = file.len()?;
        let Some(end) = size.checked_sub(LAST as u64) else {
            return Err(damaged("it is too short"));
        };
        let mut last = [0; LAST];
        file.read_at(end, &mut last)?;
        if last[..8] != MAGIC || u64_at(&last, 56) != xxhash_rust::xxh3::xxh3_64(&last[..56]) {
            return Err(damaged("its last 64 bytes are not those of a table"));
        }
        let (at, length) = (u64_at(&last, 8), u64_at(&last, 16));
        if at.checked_add(length) != Some(end) {
            return Err(damaged("its directory is not where it should be"));
        }
        let mut bytes = vec![0; length as usize];
        file.read_at(at, &mut bytes)?;
        let stated: Hash = array_at(&last, 24);
        if stated != hash(&bytes) {
            return Err(damaged("the hash of its directory is wrong"));
        }
        let directory: Directory = postcard::from_bytes(&bytes)
            .map_err(|e| damaged(format!("its directory cannot be read: {e}")))?;
        if !directory.sections.iter().all(|s| s.is_sound(at)) {
            return Err(damaged("its directory makes no sense"));
        }
        Ok(Self {
            inner: Arc::new(Inner {
                number: NUMBER.fetch_add(1, Ordering::Relaxed),
                file,
                directory,
            }),
        })
    }

    pub fn note(&self) -> &[u8] {
        &self.inner.directory.note
    }

    fn find_section(&self, id: u8) -> Option<(usize, &Section)> {
        let sections = self.inner.directory.sections.iter().enumerate();
        let mut sections = sections.map(|(n, section)| (n, &**section));
        sections.find(|(_, section)| section.id == id)
    }

    /// What can stay in memory when the table is closed.
    pub fn filters(&self) -> Filters {
        let sections = self.inner.directory.sections.iter();
        let sections = sections.filter(|section| section.filter.is_some());
        Filters {
            inner: Arc::new(Kept {
                number: self.inner.number,
                sections: sections.cloned().collect(),
                note: self.note().to_vec(),
            }),
        }
    }

    /// Entries of a section.
    pub fn len(&self, section: u8) -> u64 {
        self.find_section(section).map_or(0, |(_, s)| s.pairs)
    }

    pub fn is_empty(&self, section: u8) -> bool {
        self.len(section) == 0
    }

    /// `false`: the key is certainly not there. Reads nothing.
    pub fn may_have(&self, section: u8, key: &[u8]) -> bool {
        let section = self.find_section(section);
        section.is_some_and(|(_, section)| section.may_have(key))
    }

    pub fn get(&self, section: u8, key: &[u8]) -> LogResult<Option<Bytes>> {
        let Some((_, section)) = self.find_section(section) else {
            return Ok(None);
        };
        section.get(key, |place| self.inner.block(place))
    }

    /// Pairs with `from <= key < to` in ascending order; `to` empty: to the end.
    pub fn range(&self, section: u8, from: &[u8], to: &[u8]) -> Pairs {
        self.scan(section, from, to, false)
    }

    /// The same pairs in descending order.
    pub fn range_back(&self, section: u8, from: &[u8], to: &[u8]) -> Pairs {
        self.scan(section, from, to, true)
    }

    fn scan(&self, section: u8, from: &[u8], to: &[u8], back: bool) -> Pairs {
        let Some((number, section)) = self.find_section(section) else {
            return Box::new(std::iter::empty());
        };
        // The blocks that can hold such keys.
        let first = section
            .blocks_while(|first| first <= from)
            .saturating_sub(1);
        let end = if to.is_empty() {
            section.blocks.len()
        } else {
            section.blocks_while(|first| first < to)
        };
        Box::new(Scan {
            inner: Arc::clone(&self.inner),
            section: number,
            from: from.to_vec(),
            to: to.to_vec(),
            back,
            blocks: first..end.max(first),
            ahead: 1,
            read: Vec::new(),
            now: None,
            failed: false,
        })
    }

    /// How many keys lie in the range, from the block index and at most two blocks.
    pub fn count(&self, section: u8, from: &[u8], to: &[u8]) -> LogResult<u64> {
        let Some((_, section)) = self.find_section(section) else {
            return Ok(0);
        };
        let end = if to.is_empty() {
            section.pairs
        } else {
            self.below(section, to)?
        };
        Ok(end.saturating_sub(self.below(section, from)?))
    }

    /// Number of pairs of the section with a key below `key`.
    fn below(&self, section: &Section, key: &[u8]) -> LogResult<u64> {
        let Some(n) = section.blocks_while(|first| first < key).checked_sub(1) else {
            return Ok(0);
        };
        let in_block = self.inner.block(section.blocks[n])?.below(key);
        Ok(section.before[n] + in_block as u64)
    }

    /// Bytes in memory (block index, filters).
    pub fn memory(&self) -> usize {
        let sections = &self.inner.directory.sections;
        self.note().len() + memory_of(sections)
    }
}

fn memory_of(sections: &[Arc<Section>]) -> usize {
    sections.iter().map(|section| section.memory()).sum()
}

struct Kept {
    /// The one of the table.
    number: u64,
    sections: Vec<Arc<Section>>,
    note: Vec<u8>,
}

/// The sections of a table that have a filter: filters and block indexes, without the
/// file. Small enough to stay in memory for every table that there is, so that a key that
/// is in none of them is known without opening one.
#[derive(Clone)]
pub struct Filters {
    inner: Arc<Kept>,
}

impl Filters {
    /// As [`Table::note`].
    pub fn note(&self) -> &[u8] {
        &self.inner.note
    }

    fn find_section(&self, id: u8) -> Option<&Section> {
        let mut sections = self.inner.sections.iter();
        sections.find(|section| section.id == id).map(|one| &**one)
    }

    /// As [`Table::may_have`]. `false` also for a section without a filter.
    pub fn may_have(&self, section: u8, key: &[u8]) -> bool {
        let section = self.find_section(section);
        section.is_some_and(|section| section.may_have(key))
    }

    /// As [`Table::get`]. `open`: the file of the table. It is only asked for when the
    /// filter says "maybe" and the block was not read lately.
    pub fn get(
        &self,
        section: u8,
        key: &[u8],
        open: impl FnOnce() -> LogResult<Arc<dyn DiskFile>>,
    ) -> LogResult<Option<Bytes>> {
        let Some(section) = self.find_section(section) else {
            return Ok(None);
        };
        section.get(key, |place| block(self.inner.number, place, open))
    }

    /// Bytes in memory.
    pub fn memory(&self) -> usize {
        self.inner.note.len() + memory_of(&self.inner.sections)
    }
}

/// The block at this place of the table with this number.
fn block(
    table: u64,
    (at, size): (u64, u32),
    open: impl FnOnce() -> LogResult<Arc<dyn DiskFile>>,
) -> LogResult<Block> {
    if let Some(block) = Cache::get().find(table, at) {
        return Ok(block);
    }
    let mut bytes = vec![0; size as usize];
    open()?.read_at(at, &mut bytes)?;
    let block = check(Bytes::from(bytes), at)?;
    Cache::get().keep(table, at, &block);
    Ok(block)
}

impl Inner {
    fn block(&self, place: (u64, u32)) -> LogResult<Block> {
        block(self.number, place, || Ok(Arc::clone(&self.file)))
    }

    /// Blocks that lie one after the other, with one read.
    fn blocks(&self, blocks: &[(u64, u32)]) -> LogResult<Vec<Block>> {
        if let [one] = blocks {
            return Ok(vec![self.block(*one)?]);
        }
        let (Some(first), Some(last)) = (blocks.first(), blocks.last()) else {
            return Ok(Vec::new());
        };
        let end = last.0 + u64::from(last.1);
        let mut bytes = vec![0; end.saturating_sub(first.0) as usize];
        self.file.read_at(first.0, &mut bytes)?;
        let bytes = Bytes::from(bytes);
        blocks
            .iter()
            .map(|&(at, size)| {
                let from = at.saturating_sub(first.0) as usize;
                let to = from + size as usize;
                if to > bytes.len() {
                    return Err(damaged("its blocks are not in order"));
                }
                check(bytes.slice(from..to), at)
            })
            .collect()
    }
}

fn check(bytes: Bytes, at: u64) -> LogResult<Block> {
    Block::read(bytes, at).ok_or_else(|| damaged(format!("the block at byte {at} is damaged")))
}

pub type Pairs = Box<dyn Iterator<Item = LogResult<(Bytes, Bytes)>> + Send>;

struct Scan {
    inner: Arc<Inner>,
    section: usize,
    from: Vec<u8>,
    to: Vec<u8>,
    back: bool,
    /// Blocks that are still to read.
    blocks: std::ops::Range<usize>,
    /// How many blocks to read next; doubles with every read.
    ahead: usize,
    /// Read and waiting; the next one is the last of the list.
    read: Vec<Block>,
    /// The block at work and its pairs that are still to give.
    now: Option<(Block, std::ops::Range<usize>)>,
    failed: bool,
}

impl Scan {
    fn step(&mut self) -> LogResult<Option<(Bytes, Bytes)>> {
        loop {
            if let Some((block, pairs)) = &mut self.now {
                let n = if self.back {
                    pairs.next_back()
                } else {
                    pairs.next()
                };
                if let Some(n) = n {
                    let (key, value) = block.pair(n);
                    return Ok(Some((block.bytes.slice(key), block.bytes.slice(value))));
                }
            }
            if self.read.is_empty() {
                self.read_ahead()?;
            }
            let Some(block) = self.read.pop() else {
                return Ok(None);
            };
            let from = block.below(&self.from);
            let to = if self.to.is_empty() {
                block.pairs
            } else {
                block.below(&self.to)
            };
            self.now = Some((block, from..to.max(from)));
        }
    }

    fn read_ahead(&mut self) -> LogResult<()> {
        let all = &self.inner.directory.sections[self.section].blocks;
        let count = self.ahead.min(self.blocks.len());
        let mut bytes = 0;
        let fits = |n: &usize| {
            bytes += u64::from(all[*n].1);
            bytes <= AHEAD
        };
        let part = if self.back {
            let end = self.blocks.end;
            let n = (end - count..end).rev().take_while(fits).count();
            end - n.max(count.min(1))..end
        } else {
            let start = self.blocks.start;
            let n = (start..start + count).take_while(fits).count();
            start..start + n.max(count.min(1))
        };
        self.read = self.inner.blocks(&all[part.clone()])?;
        if self.back {
            self.blocks.end = part.start;
        } else {
            self.blocks.start = part.end;
            self.read.reverse();
        }
        self.ahead = (self.ahead * 2).min(64);
        Ok(())
    }
}

impl Iterator for Scan {
    type Item = LogResult<(Bytes, Bytes)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        let step = self.step();
        self.failed = step.is_err();
        step.transpose()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::Path;

    use super::*;
    use crate::folder::{Folder, Kind, Options};
    use crate::sim::{Random, SimDisk};

    const PATH: &str = "/s";

    struct Made {
        disk: SimDisk,
        folder: Folder,
    }

    impl Made {
        fn new() -> Self {
            let disk = SimDisk::new(1);
            let options = Options {
                log_file_bytes: 4096,
            };
            let (folder, _) = Folder::open(disk.boot(), Path::new(PATH), options).unwrap();
            Self { disk, folder }
        }

        fn writer(&self) -> TableWriter {
            TableWriter::new(self.folder.new_file().unwrap())
        }

        fn open(&mut self, writer: TableWriter, note: &[u8]) -> Table {
            let file = writer.finish(note).unwrap();
            self.folder
                .adopt(file, Kind::Cold, "t", note.to_vec())
                .unwrap();
            let file = self.folder.reader().open_file(Kind::Cold, "t").unwrap();
            Table::open(file).unwrap()
        }

        fn reads(&self) -> u64 {
            self.disk.counts().reads
        }
    }

    fn key(n: u32) -> Vec<u8> {
        n.to_be_bytes().to_vec()
    }

    /// Section 1 with the even numbers below 20,000, section 7 with a filter.
    fn numbers(made: &mut Made) -> Table {
        let mut writer = made.writer();
        for (id, filter) in [(1, false), (7, true)] {
            writer.section(id, filter).unwrap();
            for n in 0..10_000 {
                writer
                    .add(&key(n * 2), format!("value {n} of section {id}").as_bytes())
                    .unwrap();
            }
        }
        writer.section(9, true).unwrap();
        made.open(writer, b"a note")
    }

    fn collect(pairs: Pairs) -> Vec<(Vec<u8>, Vec<u8>)> {
        pairs
            .map(|p| p.map(|(k, v)| (k.to_vec(), v.to_vec())).unwrap())
            .collect()
    }

    #[test]
    fn every_pair_is_found_by_its_key_and_no_other_is() {
        let mut made = Made::new();
        let table = numbers(&mut made);
        assert_eq!(table.note(), b"a note");
        assert_eq!(
            (table.len(1), table.len(7), table.len(9)),
            (10_000, 10_000, 0)
        );
        assert!(table.is_empty(9) && table.is_empty(200) && !table.is_empty(1));
        for id in [1, 7] {
            for n in (0..10_000).step_by(37) {
                let value = table.get(id, &key(n * 2)).unwrap().unwrap();
                assert_eq!(value, format!("value {n} of section {id}"));
                assert_eq!(table.get(id, &key(n * 2 + 1)).unwrap(), None);
            }
            assert_eq!(table.get(id, b"").unwrap(), None);
            assert_eq!(table.get(id, &[255; 9]).unwrap(), None);
        }
        assert_eq!(table.get(9, &key(0)).unwrap(), None);
        assert_eq!(table.get(200, &key(0)).unwrap(), None);
    }

    #[test]
    fn a_filter_says_no_for_almost_every_missing_key_without_reading() {
        let mut made = Made::new();
        let table = numbers(&mut made);
        let reads = made.reads();
        let mut maybe = 0;
        for n in 0..10_000 {
            assert!(table.may_have(7, &key(n * 2)), "a key that is there");
            maybe += u32::from(table.may_have(7, &key(n * 2 + 1)));
        }
        assert!(maybe < 300, "{maybe} of 10,000 missing keys passed");
        assert_eq!(made.reads(), reads);
        assert!(!table.may_have(1, &key(30_000)), "after the last key");
        // Ten bits per key, and an index entry for each block.
        assert!(table.memory() < 60_000, "{} bytes", table.memory());
    }

    /// Fails if a key that is not there costs an open file, or if one that is there is
    /// not found without the table.
    #[test]
    fn the_filters_answer_when_the_table_is_closed() {
        let mut made = Made::new();
        let table = numbers(&mut made);
        let (filters, all) = (table.filters(), table.memory());
        drop(table);
        assert_eq!(filters.note(), b"a note");
        assert!(filters.memory() < all, "{} of {all}", filters.memory());
        assert!(!filters.may_have(1, &key(2)), "a section without a filter");
        let reader = made.folder.reader();
        let mut opened = 0;
        for n in (0..20_000).step_by(7) {
            let value = filters.get(7, &key(n), || {
                opened += 1;
                reader.open_file(Kind::Cold, "t")
            });
            let right = (n % 2 == 0).then(|| format!("value {} of section 7", n / 2));
            assert_eq!(value.unwrap(), right.map(Bytes::from));
        }
        assert!(opened < 60, "{opened} times for about 30 blocks");
    }

    #[test]
    fn a_filter_is_the_same_when_the_number_of_keys_is_known_before() {
        let made = Made::new();
        let file = |known: bool| {
            let mut writer = made.writer();
            if known {
                writer.section_for(7, 500).unwrap();
            } else {
                writer.section(7, true).unwrap();
            }
            for n in 0..500 {
                writer.add(&key(n), b"").unwrap();
            }
            writer.finish(b"").unwrap().hash()
        };
        assert_eq!(file(true), file(false));
    }

    #[test]
    fn ranges_and_counts_agree_with_a_sorted_map() {
        let mut made = Made::new();
        let mut random = Random(5);
        let mut map = BTreeMap::new();
        while map.len() < 3000 {
            let length = random.below(12) as usize;
            let key: Vec<u8> = (0..length).map(|_| random.below(4) as u8).collect();
            let size = if random.below(200) == 0 { 40_000 } else { 60 };
            map.insert(key, vec![random.next() as u8; random.below(size) as usize]);
        }
        let mut writer = made.writer();
        writer.section(3, false).unwrap();
        for (key, value) in &map {
            writer.add(key, value).unwrap();
        }
        let table = made.open(writer, b"");
        assert_eq!(table.len(3), 3000);
        let keys: Vec<&Vec<u8>> = map.keys().collect();
        for round in 0..150 {
            let mut end = || -> Vec<u8> {
                match random.below(4) {
                    0 => Vec::new(),
                    1 => keys[random.below(3000) as usize].clone(),
                    _ => (0..random.below(12))
                        .map(|_| random.below(4) as u8)
                        .collect(),
                }
            };
            let (from, to) = (end(), end());
            let expected: Vec<_> = map
                .iter()
                .filter(|(k, _)| **k >= from && (to.is_empty() || **k < to))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            let context = format!("round {round}: {from:?} to {to:?}");
            assert_eq!(
                table.count(3, &from, &to).unwrap(),
                expected.len() as u64,
                "{context}"
            );
            let mut back = collect(table.range_back(3, &from, &to));
            back.reverse();
            assert!(back == expected, "{context}");
            assert!(collect(table.range(3, &from, &to)) == expected, "{context}");
        }
    }

    #[test]
    fn a_count_reads_at_most_two_blocks_and_a_scan_reads_ahead() {
        let mut made = Made::new();
        let table = numbers(&mut made);
        let reads = made.reads();
        assert_eq!(table.count(1, &key(3), &key(19_001)).unwrap(), 9499);
        assert!(made.reads() - reads <= 2);
        let reads = made.reads();
        assert_eq!(table.count(1, b"", b"").unwrap(), 10_000);
        assert_eq!(made.reads(), reads);
        // About 330 KB in blocks of 16 KiB.
        for pairs in [table.range(1, b"", b""), table.range_back(1, b"", b"")] {
            let reads = made.reads();
            assert_eq!(pairs.count(), 10_000);
            assert!(made.reads() - reads <= 6, "{} reads", made.reads() - reads);
        }
        // The first pairs of a range cost one block.
        let reads = made.reads();
        assert_eq!(table.range(7, &key(9000), b"").take(10).count(), 10);
        assert!(made.reads() - reads <= 1);
        // The same block again comes from memory.
        let reads = made.reads();
        table.get(7, &key(9002)).unwrap().unwrap();
        assert_eq!(made.reads(), reads);
    }

    #[test]
    fn keys_must_rise_and_sections_come_once() {
        let made = Made::new();
        let mut writer = made.writer();
        assert!(writer.add(b"a", b"").is_err(), "no section yet");
        writer.section(1, true).unwrap();
        writer.add(b"", b"the empty key").unwrap();
        writer.add(b"b", b"").unwrap();
        assert!(writer.add(b"b", b"").is_err());
        assert!(writer.add(b"a", b"").is_err());
        writer.add(b"c", b"").unwrap();
        writer.section(2, false).unwrap();
        writer.add(b"a", b"each section has its own order").unwrap();
        assert!(writer.section(1, false).is_err());
    }

    #[test]
    fn a_damaged_block_is_an_error_for_its_keys_only() {
        let mut made = Made::new();
        let table = numbers(&mut made);
        let path = Path::new(PATH).join("cold-t");
        assert!(made.disk.flip_bit(&path, 20_000, 2));
        let error = table.range(1, b"", b"").find_map(Result::err).unwrap();
        assert!(matches!(error, LogError::Damage { .. }));
        let read = table.range(1, b"", b"").count();
        assert!(read < 10_000, "the scan stops at the damage");
        assert!(table.get(1, &key(0)).unwrap().is_some());
        assert!(table.get(1, &key(19_998)).unwrap().is_some());
    }

    #[test]
    fn a_damaged_or_foreign_file_is_no_table() {
        let mut made = Made::new();
        drop(numbers(&mut made));
        let path = Path::new(PATH).join("cold-t");
        let open = |made: &Made| Table::open(made.disk.boot().open(&path).unwrap());
        assert!(open(&made).is_ok());
        let size = made.disk.on_disk(&path).unwrap().len() as u64;
        for back in [1, 30, 60, 64, 65, 500, 5000] {
            assert!(made.disk.flip_bit(&path, size - back, 5));
            assert!(
                matches!(open(&made), Err(LogError::Damage { .. })),
                "{back} bytes before the end"
            );
            assert!(made.disk.flip_bit(&path, size - back, 5));
        }
        assert!(open(&made).is_ok());
        let short = made.disk.boot().create(&Path::new(PATH).join("x"), 10);
        assert!(Table::open(short.unwrap()).is_err());
    }

    #[test]
    fn a_table_without_pairs_and_one_without_sections_can_be_opened() {
        let mut made = Made::new();
        let writer = made.writer();
        let table = made.open(writer, b"n");
        assert_eq!((table.len(0), table.note()), (0, &b"n"[..]));
        assert_eq!(table.range(0, b"", b"").count(), 0);
        assert_eq!(table.count(0, b"", b"").unwrap(), 0);
    }
}
