//! Pieces of a file that are remembered, by their place. They never overlap: a
//! later piece takes the place of what it covers.

use std::collections::BTreeMap;

use bytes::Bytes;

/// What a piece costs besides its bytes.
const EACH: u64 = 64;

struct Extent {
    bytes: Bytes,
    /// The number of the change that wrote it.
    seq: u64,
}

impl Extent {
    fn cost(&self) -> u64 {
        self.bytes.len() as u64 + EACH
    }
}

#[derive(Default)]
pub(super) struct Extents {
    map: BTreeMap<u64, Extent>,
    cost: u64,
}

impl Extents {
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Bytes in memory, about.
    pub fn cost(&self) -> u64 {
        self.cost
    }

    fn add(&mut self, at: u64, bytes: Bytes, seq: u64) {
        let new = Extent { bytes, seq };
        self.cost += new.cost();
        if let Some(old) = self.map.insert(at, new) {
            self.cost -= old.cost();
        }
    }

    fn remove(&mut self, at: u64) -> Option<Extent> {
        let old = self.map.remove(&at)?;
        self.cost -= old.cost();
        Some(old)
    }

    pub fn put(&mut self, at: u64, bytes: Bytes, seq: u64) {
        if bytes.is_empty() {
            return;
        }
        let end = at + bytes.len() as u64;
        // One that begins before may reach into it, or beyond.
        let before = self.map.range(..at).next_back();
        let before = before.and_then(|(&from, old)| {
            let reaches = from + old.bytes.len() as u64 > at;
            reaches.then_some(from)
        });
        if let Some(from) = before {
            if let Some(old) = self.remove(from) {
                self.add(from, old.bytes.slice(..(at - from) as usize), old.seq);
                if from + old.bytes.len() as u64 > end {
                    let rest = old.bytes.slice((end - from) as usize..);
                    self.add(end, rest, old.seq);
                }
            }
        }
        while let Some(from) = self.map.range(at..end).next().map(|(&from, _)| from) {
            if let Some(old) = self.remove(from) {
                if from + old.bytes.len() as u64 > end {
                    let rest = old.bytes.slice((end - from) as usize..);
                    self.add(end, rest, old.seq);
                }
            }
        }
        self.add(at, bytes, seq);
    }

    fn keep(&mut self, stays: impl Fn(u64) -> bool) {
        let mut gone = 0;
        self.map.retain(|_, extent| {
            let stay = stays(extent.seq);
            if !stay {
                gone += extent.cost();
            }
            stay
        });
        self.cost -= gone;
    }

    /// Forget what was written up to this change.
    pub fn forget_to(&mut self, seq: u64) {
        self.keep(|n| n > seq);
    }

    /// Forget what this one change wrote.
    pub fn forget_one(&mut self, seq: u64) {
        self.keep(|n| n != seq);
    }

    /// The pieces of changes after this one, with place and number, in the order
    /// of their places.
    pub fn after(&self, seq: u64) -> impl Iterator<Item = (u64, Bytes, u64)> + '_ {
        self.map
            .iter()
            .filter(move |(_, extent)| extent.seq > seq)
            .map(|(&at, extent)| (at, extent.bytes.clone(), extent.seq))
    }

    /// What of the bytes `from..to` is remembered, cut to them.
    pub fn over(&self, from: u64, to: u64) -> Vec<(u64, Bytes)> {
        let mut out = Vec::new();
        if from >= to {
            return out;
        }
        let before = self.map.range(..from).next_back();
        for (&at, extent) in before.into_iter().chain(self.map.range(from..to)) {
            let end = at + extent.bytes.len() as u64;
            let (a, b) = (at.max(from), end.min(to));
            if a < b {
                let piece = extent.bytes.slice((a - at) as usize..(b - at) as usize);
                out.push((a, piece));
            }
        }
        out
    }
}

/// The smallest range that holds all of `from..to` that `pieces` do not cover.
pub(super) fn hole(pieces: &[(u64, Bytes)], from: u64, to: u64) -> Option<(u64, u64)> {
    let (mut first, mut last) = (None, from);
    let mut at = from;
    for (begin, bytes) in pieces {
        if *begin >= to {
            break;
        }
        if *begin > at {
            first.get_or_insert(at);
            last = *begin;
        }
        at = at.max(begin + bytes.len() as u64);
    }
    if at < to {
        first.get_or_insert(at);
        last = to;
    }
    first.map(|first| (first, last))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::Random;

    #[test]
    fn pieces_read_like_a_plain_file() {
        const SIZE: u64 = 200;
        let mut random = Random(5);
        for _ in 0..200 {
            let mut extents = Extents::default();
            let mut plain: Vec<Option<(u8, u64)>> = vec![None; SIZE as usize];
            for seq in 1..=30_u64 {
                let at = random.below(SIZE);
                let length = random.below(40).min(SIZE - at);
                extents.put(at, Bytes::from(vec![seq as u8; length as usize]), seq);
                plain[at as usize..(at + length) as usize].fill(Some((seq as u8, seq)));
                if seq % 10 == 0 {
                    let upto = random.below(seq);
                    extents.forget_to(upto);
                    for byte in &mut plain {
                        *byte = byte.filter(|(_, n)| *n > upto);
                    }
                }
                let (a, b) = (random.below(SIZE), random.below(SIZE + 1));
                let pieces = extents.over(a, b);
                let mut read = vec![None; SIZE as usize];
                for (at, bytes) in &pieces {
                    for (n, byte) in bytes.iter().enumerate() {
                        read[*at as usize + n] = Some(*byte);
                    }
                }
                let mut empty = Vec::new();
                for n in a..b {
                    let should = plain[n as usize].map(|(byte, _)| byte);
                    assert_eq!(read[n as usize], should, "byte {n}");
                    if should.is_none() {
                        empty.push(n);
                    }
                }
                let around = empty.first().zip(empty.last()).map(|(a, b)| (*a, b + 1));
                assert_eq!(hole(&pieces, a, b.max(a)), around);
            }
            let cost: u64 = extents.map.values().map(Extent::cost).sum();
            assert_eq!(extents.cost(), cost);
        }
    }
}
