//! Ordered maps for very many keys: smaller and faster than those of the standard
//! library for the two ways in which the store uses them.
//!
//! Both cut their keys into leaves of neighbours and keep the lowest key of every
//! leaf in one list. No step moves more than one leaf, so none takes long. A walk is
//! in the order of the keys, whatever happened before: nothing that is written or
//! answered can depend on how a leaf looks inside.
//!
//! - [`Sorted`]: keys that come nearly in order and go nearly in order, such as times.
//!   A leaf is a sorted queue, and full when keys only come at its end.
//! - [`Spread`]: keys that come in no order and are looked up one by one, such as the
//!   ids of runs. A leaf finds a key by its hash; a walk sorts one leaf after the other.

use std::collections::VecDeque;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::{Bound, RangeBounds};

/// The leaf that has a key, or would have it. The first one has everything below
/// the second.
fn leaf_of<K: Ord>(lows: &[K], key: &K) -> usize {
    lows.partition_point(|low| low <= key).saturating_sub(1)
}

// ---------------------------------------------------------------------------
// Sorted
// ---------------------------------------------------------------------------

/// Most keys in a leaf of a [`Sorted`].
const QUEUE: usize = 512;

/// A set of keys that come and go nearly in order.
#[derive(Clone)]
pub struct Sorted<K> {
    /// Not above any key of the leaf, and above every key of the leaf before.
    lows: Vec<K>,
    /// None is empty, but for a last one that stays.
    leaves: Vec<VecDeque<K>>,
    len: usize,
}

impl<K> Default for Sorted<K> {
    fn default() -> Self {
        Self {
            lows: Vec::new(),
            leaves: Vec::new(),
            len: 0,
        }
    }
}

impl<K: Ord + Clone> Sorted<K> {
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn first(&self) -> Option<&K> {
        self.leaves.first()?.front()
    }

    pub fn last(&self) -> Option<&K> {
        self.leaves.last()?.back()
    }

    /// Whether the key is new.
    pub fn insert(&mut self, key: K) -> bool {
        if self.leaves.is_empty() {
            self.lows.push(key.clone());
            self.leaves.push(VecDeque::new());
        }
        let n = leaf_of(&self.lows, &key);
        let leaf = &mut self.leaves[n];
        let at = if leaf.back().is_none_or(|last| *last < key) {
            leaf.len()
        } else {
            match leaf.binary_search(&key) {
                Ok(_) => return false,
                Err(at) => at,
            }
        };
        self.len += 1;
        if n == 0 && key < self.lows[0] {
            self.lows[0] = key.clone();
        }
        if leaf.len() < QUEUE {
            leaf.insert(at, key);
            return true;
        }
        let (low, upper) = if at == QUEUE {
            // Keys come in order: the full leaf stays full.
            (key.clone(), VecDeque::from([key]))
        } else {
            let cut = if at > QUEUE / 4 * 3 { at } else { QUEUE / 2 };
            let mut upper = leaf.split_off(cut);
            let low = upper[0].clone();
            if at <= cut {
                leaf.insert(at, key);
            } else {
                upper.insert(at - cut, key);
            }
            leaf.shrink_to_fit();
            (low, upper)
        };
        self.lows.insert(n + 1, low);
        self.leaves.insert(n + 1, upper);
        true
    }

    /// Whether the key was there.
    pub fn remove(&mut self, key: &K) -> bool {
        let n = leaf_of(&self.lows, key);
        let Some(leaf) = self.leaves.get_mut(n) else {
            return false;
        };
        let at = if leaf.front() == Some(key) {
            0
        } else {
            let Ok(at) = leaf.binary_search(key) else {
                return false;
            };
            at
        };
        leaf.remove(at);
        self.len -= 1;
        if leaf.len() < QUEUE / 8 && self.leaves.len() > 1 {
            self.join(n);
        }
        true
    }

    /// Drop an empty leaf; join a small one with a neighbour that has room.
    fn join(&mut self, n: usize) {
        let len = self.leaves[n].len();
        if len == 0 {
            self.leaves.remove(n);
            self.lows.remove(n);
            return;
        }
        let has_room =
            |leaf: Option<&VecDeque<K>>| leaf.is_some_and(|leaf| leaf.len() + len <= QUEUE / 2);
        let left = if n > 0 && has_room(self.leaves.get(n - 1)) {
            n - 1
        } else if has_room(self.leaves.get(n + 1)) {
            n
        } else {
            return;
        };
        let mut right = self.leaves.remove(left + 1);
        self.lows.remove(left + 1);
        self.leaves[left].append(&mut right);
        self.leaves[left].shrink_to(QUEUE / 2);
    }

    /// Leaf and place in it of the first key that is not `before` the bound.
    fn place(&self, key: &K, before: impl Fn(&K) -> bool) -> (usize, usize) {
        let n = leaf_of(&self.lows, key);
        (n, self.leaves[n].partition_point(before))
    }

    /// Keys in order.
    pub fn range(&self, keys: impl RangeBounds<K>) -> impl DoubleEndedIterator<Item = &K> + '_ {
        let last = self.leaves.len().saturating_sub(1);
        let (from, to) = if self.leaves.is_empty() {
            ((0, 0), (0, 0))
        } else {
            (
                match keys.start_bound() {
                    Bound::Unbounded => (0, 0),
                    Bound::Included(first) => self.place(first, |key| key < first),
                    Bound::Excluded(first) => self.place(first, |key| key <= first),
                },
                match keys.end_bound() {
                    Bound::Unbounded => (last, self.leaves[last].len()),
                    Bound::Included(end) => self.place(end, |key| key <= end),
                    Bound::Excluded(end) => self.place(end, |key| key < end),
                },
            )
        };
        (from.0..self.leaves.len().min(to.0 + 1)).flat_map(move |n| {
            let leaf = &self.leaves[n];
            let end = if n == to.0 { to.1 } else { leaf.len() };
            let start = if n == from.0 { from.1.min(end) } else { 0 };
            leaf.range(start..end)
        })
    }

    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &K> + '_ {
        self.range(..)
    }
}

impl<K: Ord + Clone> PartialEq for Sorted<K> {
    fn eq(&self, other: &Self) -> bool {
        self.len == other.len && self.iter().eq(other.iter())
    }
}

impl<K: Ord + Clone + fmt::Debug> fmt::Debug for Sorted<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.iter()).finish()
    }
}

// ---------------------------------------------------------------------------
// Spread
// ---------------------------------------------------------------------------

/// Most rows in a leaf of a [`Spread`]. Below [`NO_ROW`], with ten bits for the
/// number of a row in a slot.
const LEAF: usize = 1_000;
/// So few rows are looked through one by one.
const FEW: usize = 8;

/// A slot of the hash table of a leaf: number of a row, and six bits of its hash.
type Slot = u16;
const FREE: Slot = Slot::MAX;
/// A row was there: a search goes on after it.
const GONE: Slot = Slot::MAX - 1;
const NO_ROW: usize = 1_022;

fn slot(hash: u64, row: usize) -> Slot {
    ((hash >> 58) as Slot) << 10 | row as Slot
}

fn row_of(slot: Slot) -> usize {
    usize::from(slot & 1_023)
}

struct Leaf<K, V> {
    /// In the order in which they came; the last one fills a gap.
    rows: Vec<(K, V)>,
    /// Empty while there are few rows.
    slots: Vec<Slot>,
    /// How many slots are [`GONE`].
    gone: usize,
}

impl<K, V> Default for Leaf<K, V> {
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            slots: Vec::new(),
            gone: 0,
        }
    }
}

impl<K: Hash + Ord + Clone, V> Leaf<K, V> {
    fn find(&self, key: &K, hash: u64) -> Option<usize> {
        if self.slots.is_empty() {
            return self.rows.iter().position(|row| row.0 == *key);
        }
        let mask = self.slots.len() - 1;
        let mut at = hash as usize & mask;
        loop {
            let found = self.slots[at];
            if found == FREE {
                return None;
            }
            let row = row_of(found);
            if row < NO_ROW && found == slot(hash, row) && self.rows[row].0 == *key {
                return Some(row);
            }
            at = (at + 1) & mask;
        }
    }

    /// The slot that has this row.
    fn slot_of(&self, hash: u64, row: usize) -> usize {
        let mask = self.slots.len() - 1;
        let mut at = hash as usize & mask;
        while row_of(self.slots[at]) != row {
            at = (at + 1) & mask;
        }
        at
    }

    /// Put the number of a row into the first slot that is free for it.
    fn note(&mut self, hash: u64, row: usize) {
        let mask = self.slots.len() - 1;
        let mut at = hash as usize & mask;
        while self.slots[at] < GONE {
            at = (at + 1) & mask;
        }
        self.gone -= usize::from(self.slots[at] == GONE);
        self.slots[at] = slot(hash, row);
    }

    /// Make the slots again, half of them free or more.
    fn index(&mut self) {
        self.gone = 0;
        self.slots = if self.rows.len() > FEW {
            vec![FREE; (self.rows.len() * 2).next_power_of_two()]
        } else {
            Vec::new()
        };
        if !self.slots.is_empty() {
            for row in 0..self.rows.len() {
                self.note(hash_of(&self.rows[row].0), row);
            }
        }
    }

    /// A row that is not there yet.
    fn push(&mut self, hash: u64, key: K, value: V) {
        let row = self.rows.len();
        if row == self.rows.capacity() {
            self.rows.reserve_exact((row / 4).max(4));
        }
        self.rows.push((key, value));
        let used = self.rows.len() + self.gone;
        if self.slots.is_empty() {
            if row >= FEW {
                self.index();
            }
        } else if used * 4 > self.slots.len() * 3 {
            self.index();
        } else {
            self.note(hash, row);
        }
    }

    fn take(&mut self, hash: u64, row: usize) -> (K, V) {
        let last = self.rows.len() - 1;
        if !self.slots.is_empty() {
            let at = self.slot_of(hash, row);
            self.slots[at] = GONE;
            self.gone += 1;
            if row != last {
                let hash = hash_of(&self.rows[last].0);
                let at = self.slot_of(hash, last);
                self.slots[at] = slot(hash, row);
            }
        }
        let taken = self.rows.swap_remove(row);
        if last > 32 && last * 3 < self.rows.capacity() {
            self.rows.shrink_to(last + last / 4);
            self.index();
        }
        taken
    }

    /// Give the upper half away; its lowest key.
    fn split(&mut self) -> (K, Self) {
        let mut keys: Vec<&K> = self.rows.iter().map(|row| &row.0).collect();
        let half = keys.len() / 2;
        let low = (*keys.select_nth_unstable(half).1).clone();
        let room = half + half / 4 + 1;
        let (mut below, mut upper) = (Vec::with_capacity(room), Vec::with_capacity(room));
        for row in std::mem::take(&mut self.rows) {
            if row.0 < low {
                below.push(row);
            } else {
                upper.push(row);
            }
        }
        self.rows = below;
        self.index();
        let mut upper = Self {
            rows: upper,
            ..Self::default()
        };
        upper.index();
        (low, upper)
    }

    /// Its rows within the bounds, by key.
    fn sorted(&self, from: &Bound<K>, to: &Bound<K>) -> Vec<(&K, &V)> {
        let mut rows: Vec<(&K, &V)> = self
            .rows
            .iter()
            .map(|(key, value)| (key, value))
            .filter(|(key, _)| RangeBounds::<K>::contains(&(from.as_ref(), to.as_ref()), key))
            .collect();
        rows.sort_unstable_by_key(|row| row.0);
        rows
    }
}

/// A map from keys that come in no order.
pub struct Spread<K, V> {
    /// Not above any key of the leaf, and above every key of the leaf before.
    lows: Vec<K>,
    /// None is empty, but for a last one that stays.
    leaves: Vec<Leaf<K, V>>,
    len: usize,
    /// No key is above it: when keys come in order, full leaves stay full.
    top: Option<K>,
}

impl<K, V> Default for Spread<K, V> {
    fn default() -> Self {
        Self {
            lows: Vec::new(),
            leaves: Vec::new(),
            len: 0,
            top: None,
        }
    }
}

/// Where a key is or belongs, until the next change of the map.
#[derive(Clone, Copy)]
pub struct Place {
    leaf: usize,
    hash: u64,
    row: Option<usize>,
}

impl Place {
    pub fn is_taken(&self) -> bool {
        self.row.is_some()
    }
}

impl<K: Hash + Ord + Clone, V> Spread<K, V> {
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn find(&self, key: &K) -> Place {
        let hash = hash_of(key);
        let leaf = leaf_of(&self.lows, key);
        let row = self.leaves.get(leaf).and_then(|leaf| leaf.find(key, hash));
        Place { leaf, hash, row }
    }

    pub fn get(&self, key: &K) -> Option<&V> {
        let place = self.find(key);
        // First of all: an empty map has no leaf either.
        let row = place.row?;
        Some(&self.leaves[place.leaf].rows[row].1)
    }

    pub fn contains_key(&self, key: &K) -> bool {
        self.find(key).is_taken()
    }

    /// The value at a place that is taken.
    pub fn at(&mut self, place: Place) -> Option<&mut V> {
        let row = place.row?;
        Some(&mut self.leaves[place.leaf].rows[row].1)
    }

    /// Put a key at the place where it belongs. When it is there, its value is
    /// another one afterwards.
    pub fn put(&mut self, place: Place, key: K, value: V) {
        if let Some(old) = self.at(place) {
            *old = value;
            return;
        }
        let is_top = self.top.as_ref().is_none_or(|top| *top < key);
        if is_top {
            self.top = Some(key.clone());
        }
        if self.leaves.is_empty() {
            self.lows.push(key.clone());
            self.leaves.push(Leaf::default());
        }
        let mut n = place.leaf;
        if n == 0 && key < self.lows[0] {
            self.lows[0] = key.clone();
        }
        if self.leaves[n].rows.len() >= LEAF {
            let (low, upper) = if is_top {
                (key.clone(), Leaf::default())
            } else {
                self.leaves[n].split()
            };
            n += usize::from(key >= low);
            let after = place.leaf + 1;
            self.lows.insert(after, low);
            self.leaves.insert(after, upper);
        }
        self.leaves[n].push(place.hash, key, value);
        self.len += 1;
    }

    pub fn insert(&mut self, key: K, value: V) {
        self.put(self.find(&key), key, value);
    }

    pub fn remove(&mut self, key: &K) -> Option<V> {
        let place = self.find(key);
        self.take(place)
    }

    /// Take away what is at a place.
    pub fn take(&mut self, place: Place) -> Option<V> {
        let leaf = self.leaves.get_mut(place.leaf)?;
        let (_, value) = leaf.take(place.hash, place.row?);
        self.len -= 1;
        if leaf.rows.len() < LEAF / 8 && self.leaves.len() > 1 {
            self.join(place.leaf);
        }
        Some(value)
    }

    /// Drop an empty leaf; join a small one with a neighbour that has room.
    fn join(&mut self, n: usize) {
        let len = self.leaves[n].rows.len();
        if len == 0 {
            self.leaves.remove(n);
            self.lows.remove(n);
            return;
        }
        let has_room =
            |leaf: Option<&Leaf<K, V>>| leaf.is_some_and(|leaf| leaf.rows.len() + len <= LEAF / 2);
        let left = if n > 0 && has_room(self.leaves.get(n - 1)) {
            n - 1
        } else if has_room(self.leaves.get(n + 1)) {
            n
        } else {
            return;
        };
        let right = self.leaves.remove(left + 1);
        self.lows.remove(left + 1);
        self.leaves[left].rows.extend(right.rows);
        self.leaves[left].index();
    }

    /// Rows in the order of their keys.
    pub fn range(
        &self,
        keys: impl RangeBounds<K>,
    ) -> impl DoubleEndedIterator<Item = (&K, &V)> + '_ {
        let from = keys.start_bound().cloned();
        let to = keys.end_bound().cloned();
        let leaf = |bound: &Bound<K>, open: usize| match bound {
            Bound::Unbounded => open,
            Bound::Included(key) | Bound::Excluded(key) => leaf_of(&self.lows, key),
        };
        let end = (leaf(&to, usize::MAX - 1) + 1).min(self.leaves.len());
        (leaf(&from, 0)..end).flat_map(move |n| self.leaves[n].sorted(&from, &to))
    }

    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&K, &V)> + '_ {
        self.range(..)
    }
}

impl<K: Hash + Ord + Clone> Spread<K, u64> {
    /// The same as [`crate::row::count`].
    pub fn count(&mut self, key: K, up: bool) {
        let place = self.find(&key);
        match self.at(place) {
            Some(n) if up => *n += 1,
            Some(n) if *n > 1 => *n -= 1,
            Some(_) => {
                self.take(place);
            }
            None if up => self.put(place, key, 1),
            None => {}
        }
    }
}

impl<K: Hash + Ord + Clone, V: PartialEq> PartialEq for Spread<K, V> {
    fn eq(&self, other: &Self) -> bool {
        self.len == other.len
            && self
                .iter()
                .all(|(key, value)| other.get(key) == Some(value))
    }
}

impl<K: Hash + Ord + Clone + fmt::Debug, V: fmt::Debug> fmt::Debug for Spread<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}

/// A set of keys that come in no order.
pub struct SpreadSet<K>(Spread<K, ()>);

impl<K> Default for SpreadSet<K> {
    fn default() -> Self {
        Self(Spread::default())
    }
}

impl<K: Hash + Ord + Clone> SpreadSet<K> {
    pub fn insert(&mut self, key: K) {
        self.0.insert(key, ());
    }

    pub fn remove(&mut self, key: &K) {
        self.0.remove(key);
    }

    /// Keys in order.
    pub fn range(&self, keys: impl RangeBounds<K>) -> impl DoubleEndedIterator<Item = &K> + '_ {
        self.0.range(keys).map(|(key, ())| key)
    }
}

impl<K: Hash + Ord + Clone> PartialEq for SpreadSet<K> {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl<K: Hash + Ord + Clone + fmt::Debug> fmt::Debug for SpreadSet<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.range(..)).finish()
    }
}

/// Fast, and the same in every process. Somebody who chooses ids to share a hash
/// makes one leaf slow, not more.
fn hash_of<K: Hash>(key: &K) -> u64 {
    let mut hash = Mixed(0);
    key.hash(&mut hash);
    hash.finish()
}

struct Mixed(u64);

impl Mixed {
    fn add(&mut self, n: u64) {
        self.0 = (self.0.rotate_left(23) ^ n).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        self.0 ^= self.0 >> 32;
    }
}

impl Hasher for Mixed {
    fn write(&mut self, bytes: &[u8]) {
        let (eights, rest) = bytes.as_chunks::<8>();
        for eight in eights {
            self.add(u64::from_le_bytes(*eight));
        }
        if !rest.is_empty() {
            let mut eight = [0; 8];
            eight[..rest.len()].copy_from_slice(rest);
            self.add(u64::from_le_bytes(eight));
        }
    }
    fn write_u8(&mut self, n: u8) {
        self.add(u64::from(n));
    }
    fn write_u32(&mut self, n: u32) {
        self.add(u64::from(n));
    }
    fn write_u64(&mut self, n: u64) {
        self.add(n);
    }
    fn write_usize(&mut self, n: usize) {
        self.add(n as u64);
    }
    fn finish(&self) -> u64 {
        // The low bits choose the slot, the high ones are kept in it.
        self.0.wrapping_mul(0xff51_afd7_ed55_8ccd) ^ self.0 >> 29
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::*;

    /// Numbers that look random and are the same in every run.
    struct Dice(u64);
    impl Dice {
        fn next(&mut self, below: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(0x5851_f42d_4c95_7f2d)
                .wrapping_add(0x1405_7b7e_f767_814f);
            (self.0 >> 33) % below
        }
        fn bound(&mut self, below: u64) -> Bound<u64> {
            match self.next(3) {
                0 => Bound::Unbounded,
                1 => Bound::Included(self.next(below)),
                _ => Bound::Excluded(self.next(below)),
            }
        }
        /// Two bounds that the maps of the standard library do not refuse.
        fn bounds(&mut self, below: u64) -> (Bound<u64>, Bound<u64>) {
            loop {
                let (from, to) = (self.bound(below), self.bound(below));
                let number = |bound: &Bound<u64>| match bound {
                    Bound::Unbounded => None,
                    Bound::Included(n) | Bound::Excluded(n) => Some(*n),
                };
                if number(&from).is_none_or(|from| number(&to).is_none_or(|to| from < to)) {
                    return (from, to);
                }
            }
        }
    }

    impl<K: Ord + Clone> Sorted<K> {
        fn check(&self) {
            assert_eq!(self.lows.len(), self.leaves.len());
            assert_eq!(
                self.len,
                self.leaves.iter().map(VecDeque::len).sum::<usize>()
            );
            for (n, leaf) in self.leaves.iter().enumerate() {
                assert!(leaf.len() <= QUEUE && (!leaf.is_empty() || self.leaves.len() == 1));
                assert!(leaf.iter().all(|key| *key >= self.lows[n]));
                assert!(leaf
                    .iter()
                    .all(|key| self.lows.get(n + 1).is_none_or(|low| key < low)));
                assert!(leaf.iter().zip(leaf.iter().skip(1)).all(|(a, b)| a < b));
            }
        }
    }

    impl<K: Hash + Ord + Clone, V> Spread<K, V> {
        fn check(&self) {
            assert_eq!(self.lows.len(), self.leaves.len());
            assert_eq!(
                self.len,
                self.leaves
                    .iter()
                    .map(|leaf| leaf.rows.len())
                    .sum::<usize>()
            );
            for (n, leaf) in self.leaves.iter().enumerate() {
                assert!(
                    leaf.rows.len() <= LEAF && (!leaf.rows.is_empty() || self.leaves.len() == 1)
                );
                for (key, _) in &leaf.rows {
                    assert!(*key >= self.lows[n]);
                    assert!(self.lows.get(n + 1).is_none_or(|low| key < low));
                    assert!(self.top.as_ref().is_some_and(|top| key <= top));
                }
                let gone = leaf.slots.iter().filter(|slot| **slot == GONE).count();
                assert_eq!(gone, leaf.gone);
                assert!(leaf.slots.is_empty() || leaf.slots.contains(&FREE));
            }
        }
    }

    /// Keys at random, keys in order, and a queue: more come first, then more go.
    fn next_key(dice: &mut Dice, kind: u64, step: u64, below: u64) -> (u64, bool) {
        let puts = if step < 6_000 { 3 } else { 1 };
        match kind {
            0 => (dice.next(below), dice.next(4) < puts),
            1 => (step, true),
            _ if step % 4 < puts => (step, true),
            _ => (step.saturating_sub(5_000), false),
        }
    }

    #[test]
    fn a_sorted_set_is_what_the_set_of_the_standard_library_is() {
        for kind in 0..3 {
            let mut dice = Dice(kind + 1);
            let (mut mine, mut real) = (Sorted::default(), BTreeSet::new());
            for step in 0..12_000 {
                let (key, put) = next_key(&mut dice, kind, step, 9_000);
                if put {
                    assert_eq!(mine.insert(key), real.insert(key));
                } else {
                    assert_eq!(mine.remove(&key), real.remove(&key));
                }
                assert_eq!((mine.len(), mine.first()), (real.len(), real.first()));
                assert_eq!(mine.last(), real.last());
                if step % 300 == 0 {
                    mine.check();
                    assert!(mine.iter().eq(real.iter()));
                    let bounds = dice.bounds(12_000);
                    assert!(mine.range(bounds).eq(real.range(bounds)), "{bounds:?}");
                    assert!(
                        mine.range(bounds).rev().eq(real.range(bounds).rev()),
                        "{bounds:?}"
                    );
                }
            }
            for key in real.clone() {
                assert!(mine.remove(&key));
            }
            mine.check();
            assert!(mine.is_empty() && mine == Sorted::default());
        }
    }

    #[test]
    fn a_spread_map_is_what_the_map_of_the_standard_library_is() {
        for kind in 0..3 {
            let mut dice = Dice(kind + 1);
            let (mut mine, mut real) = (Spread::default(), BTreeMap::new());
            for step in 0..12_000 {
                let (key, put) = next_key(&mut dice, kind, step, 9_000);
                assert_eq!(mine.get(&key), real.get(&key));
                if put {
                    mine.insert(key, step);
                    real.insert(key, step);
                } else {
                    assert_eq!(mine.remove(&key), real.remove(&key));
                }
                assert_eq!(mine.len(), real.len());
                if step % 300 == 0 {
                    mine.check();
                    assert!(mine.iter().eq(real.iter()));
                    let bounds = dice.bounds(12_000);
                    assert!(mine.range(bounds).eq(real.range(bounds)), "{bounds:?}");
                    assert!(
                        mine.range(bounds).rev().eq(real.range(bounds).rev()),
                        "{bounds:?}"
                    );
                }
            }
            for key in real.keys() {
                assert!(mine.remove(key).is_some());
            }
            mine.check();
            assert!(mine.is_empty() && mine == Spread::default());
        }
    }

    #[test]
    fn two_maps_with_the_same_rows_are_equal_whatever_happened_before() {
        let mut dice = Dice(5);
        let (mut one, mut other) = (Spread::default(), Spread::default());
        let (mut first, mut second) = (Sorted::default(), Sorted::default());
        for key in 0..3_000_u64 {
            one.insert(key, key);
            first.insert(key);
        }
        for _ in 0..20_000 {
            let key = dice.next(6_000);
            other.insert(key, key);
            second.insert(key);
        }
        assert!(one != other && first != second);
        for key in 3_000..6_000 {
            other.remove(&key);
            second.remove(&key);
        }
        for key in 0..3_000 {
            other.insert(key, key);
            second.insert(key);
        }
        assert!(one == other && first == second);
        assert_eq!(format!("{one:?}{first:?}"), format!("{other:?}{second:?}"));
    }

    #[test]
    fn a_count_at_zero_goes_away() {
        let mut counts = Spread::default();
        for up in [true, true, false] {
            counts.count(7, up);
        }
        assert_eq!(counts.get(&7), Some(&1));
        counts.count(7, false);
        counts.count(8, false);
        assert!(counts.is_empty());
    }

    #[test]
    fn keys_in_order_fill_the_leaves() {
        let (mut spread, mut sorted) = (Spread::default(), Sorted::default());
        for key in 0..100_000_u64 {
            spread.insert(key, ());
            sorted.insert(key);
        }
        assert_eq!(spread.leaves.len(), 100_000 / LEAF);
        assert_eq!(sorted.leaves.len(), 100_000_usize.div_ceil(QUEUE));
    }
}
