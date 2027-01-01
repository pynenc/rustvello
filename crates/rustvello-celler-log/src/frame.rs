//! One frame: a batch of changes that is on the disk as a whole or not at all.
//!
//! The bytes, all numbers little-endian:
//!
//! | At | Size | What |
//! | --- | --- | --- |
//! | 0 | 8 | `CELLRFR` and the number of this layout |
//! | 8 | 8 | checksum of bytes 16 to 144, so a wrong length is seen as damage |
//! | 16 | 16 | hash of everything from byte 32 to the end |
//! | 32 | 16 | length of the changes, length of the bodies |
//! | 48 | 96 | the [`Head`] |
//! | 144 | | the bodies, then the changes |
//!
//! The bodies come first, so that the place of a body follows from the place of
//! its frame alone.

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::error::{LogError, LogResult};

/// 128 bits of XXH3. It finds damage; it is no defence against an attacker.
pub type Hash = [u8; 16];

pub fn hash(bytes: &[u8]) -> Hash {
    xxhash_rust::xxh3::xxh3_128(bytes).to_le_bytes()
}

/// Bytes of a frame before its bodies.
pub const HEADER: usize = 144;

const MAGIC: [u8; 8] = *b"CELLRFR1";
const CHECKED_FROM: usize = 16;
const HASHED_FROM: usize = 32;

/// Where a log ends: the position of its last frame and that frame's hash.
/// An empty log ends at position 0 with a hash of zeros.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub struct End {
    pub position: u64,
    pub hash: Hash,
}

/// What every frame says about itself. Positions start at 1 and have no gaps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Head {
    pub store: [u8; 16],
    /// Number of the record formats in `changes`.
    pub format: u32,
    /// The epoch of the writer that made the frame.
    pub epoch: u64,
    pub position: u64,
    /// Hash of the frame before it.
    pub prev: Hash,
    /// Up to here the writer knew frames to be accepted when it made this one.
    pub accepted: u64,
    /// The sum over all live records after this frame ([`Hash`] as a number).
    pub state: Hash,
    /// The store's own time and the guarded wall time, microseconds.
    pub store_time: i64,
    pub wall_time: i64,
}

/// A frame and its exact bytes. Cheap to clone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub head: Head,
    /// The encoded changes.
    pub changes: Bytes,
    /// Arguments, results and other texts that records point into with
    /// (position, offset in `bodies`, length).
    pub bodies: Bytes,
    hash: Hash,
    bytes: Bytes,
}

pub(crate) fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(array_at(bytes, at))
}

pub(crate) fn array_at<const N: usize>(bytes: &[u8], at: usize) -> [u8; N] {
    let mut out = [0; N];
    out.copy_from_slice(&bytes[at..at + N]);
    out
}

pub(crate) fn all_zero(bytes: &[u8]) -> bool {
    // Comparing with a block of zeros is fast in debug builds too.
    static ZEROS: [u8; 4096] = [0; 4096];
    bytes.chunks(ZEROS.len()).all(|c| c == &ZEROS[..c.len()])
}

fn damaged(message: &str) -> LogError {
    LogError::damage("a frame", message)
}

/// The two lengths, if the header is whole and right. `None`: zeros or cut.
fn lengths(bytes: &[u8]) -> LogResult<Option<(u64, u64)>> {
    let start = &bytes[..bytes.len().min(HEADER)];
    if all_zero(start) {
        return Ok(None);
    }
    let right = start.len() == HEADER
        && u64_at(start, 8) == xxhash_rust::xxh3::xxh3_64(&start[CHECKED_FROM..]);
    let magic = &start[..start.len().min(MAGIC.len())];
    if magic != &MAGIC[..magic.len()] {
        // A higher number is a newer layout, unless the rest is a header of this one.
        let newer = magic.len() == MAGIC.len() && magic[..7] == MAGIC[..7] && magic[7] > MAGIC[7];
        if newer && !right {
            return Err(LogError::Refused(format!(
                "a frame has layout {:?}, this program reads layout 1",
                char::from(magic[7])
            )));
        }
        return Err(damaged("it does not begin like a frame"));
    }
    if start.len() < HEADER {
        return Ok(None);
    }
    if !right {
        return Err(damaged("the checksum of its header is wrong"));
    }
    Ok(Some((u64_at(start, 32), u64_at(start, 40))))
}

impl Frame {
    /// The hash covers the length, the head (so the store, the epoch, the
    /// position and the hash before it), the changes and the bodies.
    pub fn new(head: Head, changes: &[u8], bodies: &[u8]) -> Self {
        let mut out = Vec::with_capacity(HEADER + bodies.len() + changes.len());
        out.extend_from_slice(&MAGIC);
        out.extend_from_slice(&[0; HASHED_FROM - 8]);
        out.extend_from_slice(&(changes.len() as u64).to_le_bytes());
        out.extend_from_slice(&(bodies.len() as u64).to_le_bytes());
        out.extend_from_slice(&head.store);
        out.extend_from_slice(&head.epoch.to_le_bytes());
        out.extend_from_slice(&head.position.to_le_bytes());
        out.extend_from_slice(&head.accepted.to_le_bytes());
        out.extend_from_slice(&head.prev);
        out.extend_from_slice(&head.state);
        out.extend_from_slice(&head.store_time.to_le_bytes());
        out.extend_from_slice(&head.wall_time.to_le_bytes());
        out.extend_from_slice(&head.format.to_le_bytes());
        out.extend_from_slice(&[0; 4]);
        debug_assert_eq!(out.len(), HEADER);
        out.extend_from_slice(bodies);
        out.extend_from_slice(changes);

        let hash = hash(&out[HASHED_FROM..]);
        out[CHECKED_FROM..HASHED_FROM].copy_from_slice(&hash);
        let check = xxhash_rust::xxh3::xxh3_64(&out[CHECKED_FROM..HEADER]);
        out[8..CHECKED_FROM].copy_from_slice(&check.to_le_bytes());

        let bytes = Bytes::from(out);
        let split = HEADER + bodies.len();
        Self {
            head,
            changes: bytes.slice(split..),
            bodies: bytes.slice(HEADER..split),
            hash,
            bytes,
        }
    }

    /// How many bytes the frame at the start of `bytes` has, from its header.
    /// `Ok(None)`: the header itself is not whole (zeros, or cut short).
    pub fn length(bytes: &[u8]) -> LogResult<Option<u64>> {
        let Some((changes, bodies)) = lengths(bytes)? else {
            return Ok(None);
        };
        (HEADER as u64)
            .checked_add(changes)
            .and_then(|n| n.checked_add(bodies))
            .map(Some)
            .ok_or_else(|| damaged("its length is impossible"))
    }

    /// Read one frame from the start of `bytes`, which may go on after it.
    /// `Ok(None)`: there is no whole frame (zeros, or cut short).
    pub fn read(bytes: &Bytes) -> LogResult<Option<Self>> {
        let Some(length) = Self::length(bytes)? else {
            return Ok(None);
        };
        if length > bytes.len() as u64 {
            return Ok(None);
        }
        let bytes = bytes.slice(..length as usize);
        let stated: Hash = array_at(&bytes, CHECKED_FROM);
        if stated != hash(&bytes[HASHED_FROM..]) {
            return Err(damaged("its hash is wrong"));
        }
        let split = HEADER + u64_at(&bytes, 40) as usize;
        let head = Head {
            store: array_at(&bytes, 48),
            epoch: u64_at(&bytes, 64),
            position: u64_at(&bytes, 72),
            accepted: u64_at(&bytes, 80),
            prev: array_at(&bytes, 88),
            state: array_at(&bytes, 104),
            store_time: i64::from_le_bytes(array_at(&bytes, 120)),
            wall_time: i64::from_le_bytes(array_at(&bytes, 128)),
            format: u32::from_le_bytes(array_at(&bytes, 136)),
        };
        Ok(Some(Self {
            head,
            changes: bytes.slice(split..),
            bodies: bytes.slice(HEADER..split),
            hash: stated,
            bytes,
        }))
    }

    /// The bytes as they are on every disk, in a bucket and on the network.
    pub fn bytes(&self) -> &Bytes {
        &self.bytes
    }

    pub fn end(&self) -> End {
        End {
            position: self.head.position,
            hash: self.hash,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn head() -> Head {
        Head {
            store: [7; 16],
            format: 3,
            epoch: 9,
            position: 41,
            prev: [5; 16],
            accepted: 40,
            state: [6; 16],
            store_time: -12,
            wall_time: 1_700_000_000_000_000,
        }
    }

    #[test]
    fn a_frame_reads_back_as_it_was_written() {
        let frame = Frame::new(head(), b"changes", b"some bodies");
        let mut bytes = frame.bytes().to_vec();
        bytes.extend_from_slice(b"what comes after");
        let read = Frame::read(&Bytes::from(bytes)).unwrap().unwrap();
        assert_eq!(read, frame);
        assert_eq!(&read.changes[..], b"changes");
        assert_eq!(&read.bodies[..], b"some bodies");
        assert_eq!(read.end(), frame.end());
        assert_eq!(
            Frame::length(frame.bytes()).unwrap(),
            Some(frame.bytes().len() as u64)
        );
        let empty = Frame::new(Head::default(), b"", b"");
        assert_eq!(Frame::read(empty.bytes()).unwrap().unwrap(), empty);
    }

    #[test]
    fn a_cut_frame_and_zeros_are_no_frame() {
        let whole = Frame::new(head(), b"changes", b"bodies").bytes().clone();
        for length in 0..whole.len() {
            assert_eq!(Frame::read(&whole.slice(..length)).unwrap(), None);
        }
        assert_eq!(Frame::read(&Bytes::from(vec![0; 4096])).unwrap(), None);
    }

    #[test]
    fn every_flipped_bit_is_found() {
        let whole = Frame::new(head(), b"changes", b"bodies").bytes().to_vec();
        for bit in 0..whole.len() * 8 {
            let mut bytes = whole.clone();
            bytes[bit / 8] ^= 1 << (bit % 8);
            assert!(
                Frame::read(&Bytes::from(bytes)).is_err(),
                "bit {bit} was flipped and nobody saw it"
            );
        }
    }

    #[test]
    fn the_hash_covers_every_field_of_the_head() {
        let base = Frame::new(head(), b"c", b"b").end().hash;
        let changes: [fn(&mut Head); 9] = [
            |h| h.store[0] ^= 1,
            |h| h.format += 1,
            |h| h.epoch += 1,
            |h| h.position += 1,
            |h| h.prev[0] ^= 1,
            |h| h.accepted += 1,
            |h| h.state[0] ^= 1,
            |h| h.store_time += 1,
            |h| h.wall_time += 1,
        ];
        for (n, change) in changes.iter().enumerate() {
            let mut other = head();
            change(&mut other);
            assert_ne!(Frame::new(other, b"c", b"b").end().hash, base, "field {n}");
        }
        // The border between changes and bodies counts too.
        assert_ne!(Frame::new(head(), b"", b"bc").end().hash, base);
    }

    #[test]
    fn a_frame_of_a_newer_layout_is_refused_and_not_called_cut() {
        let mut bytes = Frame::new(head(), b"c", b"b").bytes().to_vec();
        bytes[7] = b'2';
        assert!(matches!(
            Frame::read(&Bytes::from(bytes.clone())),
            Err(LogError::Damage { .. })
        ));
        bytes[HEADER - 1] = 1;
        assert!(matches!(
            Frame::read(&Bytes::from(bytes)),
            Err(LogError::Refused(_))
        ));
    }
}
