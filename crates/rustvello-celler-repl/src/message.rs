//! What keepers say to each other. Every message carries the sender's epoch: the
//! epoch it writes in, or the newest one it has seen. A place refuses everything
//! from a writer with an older one (rule 2).
//!
//! The driver carries messages without looking inside, with two exceptions: it
//! makes the [`Message::Frame`]s of an [`crate::Output::SendLog`], and it speaks
//! for a bucket (see the comment on [`crate::node`]).

use bytes::Bytes;
use rustvello_celler_log::End;
use serde::{Deserialize, Serialize};

use crate::referee::{Ground, KeeperId, Place};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Message {
    // ---- a writer to a place ----
    /// The next frame ([`rustvello_celler_log::Frame::bytes`]). The place answers
    /// [`Message::Mine`] when it has checked and synced it.
    Frame {
        epoch: u64,
        #[serde(with = "raw")]
        bytes: Bytes,
    },
    /// The writer serves, and accepted means up to here. With `at` (a time of the
    /// writer's clock) it is also its sign of life: the place answers
    /// [`Message::Mine`] with the same `at`.
    Accepted {
        epoch: u64,
        at: Option<u64>,
        end: End,
        /// The process of the receiver ([`Ground::life`]) that the writer heard
        /// last: a word to an earlier one says nothing about what this one lacks.
        life: u64,
        /// The writer heard the receiver a moment ago: messages arrive both ways.
        heard: bool,
    },
    /// A new writer that does not serve yet: how does your log end?
    Ask { epoch: u64, at: u64 },
    /// Your log ends with `end`, which mine does not have: set aside what comes
    /// after `after`. It names the end so that a late or repeated one cannot cut
    /// frames that came since.
    SetAside { epoch: u64, after: End, end: End },
    /// Your log, which ends with `end`, does not fit mine, or is too far behind:
    /// take a full copy. A place whose log ends elsewhere by now, or that started
    /// again since (`life` as in [`Self::Accepted`]), does nothing.
    CopyAll { epoch: u64, end: End, life: u64 },
    /// The writer of this epoch answers nobody any more: `next` may take over at
    /// once, and nobody has to wait out a time limit. `leaves`: it goes away.
    /// The keeper that it named says the same, with `leaves`, when it goes away
    /// too.
    Gone {
        epoch: u64,
        next: Option<KeeperId>,
        leaves: bool,
    },

    // ---- a place to a writer ----
    /// My log is synced up to `end` and holds nothing after it. This is the
    /// confirmation of a frame, the answer to a sign of life and to a question.
    Mine {
        epoch: u64,
        /// Copied from the message this answers.
        at: Option<u64>,
        end: End,
        /// The end before the last frame, when the log has it.
        before: Option<End>,
        /// The highest position this place knows to be accepted.
        accepted: u64,
        /// The state hash after `end`, worked out from this place's own records.
        state: Option<[u8; 16]>,
        /// What this word stands on. One that stands on memory counts only after
        /// the referee record says so.
        ground: Ground,
        /// For so many milliseconds this place follows no other writer. The writer
        /// counts with this number, not with its own: the two may have different
        /// settings.
        holds: u64,
        /// The last frame was not accepted, and never will be: two keepers work out
        /// different states from it (rule 13).
        refused: bool,
    },
    /// I have seen this newer epoch.
    Refused { epoch: u64 },
    /// A keeper that is not on the list wants the log, and then to be listed.
    Join { epoch: u64, place: Place },
    /// Take me off the list: I go away, or my disk failed.
    Leave { epoch: u64 },
    /// The frame at this position does not give the state hash it states, also
    /// not after I loaded my log again (rule 13).
    WrongState { epoch: u64, position: u64 },
}

impl Message {
    pub fn epoch(&self) -> u64 {
        match self {
            Self::Frame { epoch, .. }
            | Self::Accepted { epoch, .. }
            | Self::Ask { epoch, .. }
            | Self::SetAside { epoch, .. }
            | Self::CopyAll { epoch, .. }
            | Self::Gone { epoch, .. }
            | Self::Mine { epoch, .. }
            | Self::Refused { epoch }
            | Self::Join { epoch, .. }
            | Self::Leave { epoch }
            | Self::WrongState { epoch, .. } => *epoch,
        }
    }

    /// Only a writer says this. [`Self::Gone`] is not one of them: the keeper that it
    /// names says it too.
    pub fn is_from_writer(&self) -> bool {
        matches!(
            self,
            Self::Frame { .. }
                | Self::Accepted { .. }
                | Self::Ask { .. }
                | Self::SetAside { .. }
                | Self::CopyAll { .. }
        )
    }
}

/// Frame bytes as one block, not as a list of numbers.
mod raw {
    use std::fmt;

    use bytes::Bytes;
    use serde::de::{Error, Visitor};
    use serde::{Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &Bytes, to: S) -> Result<S::Ok, S::Error> {
        to.serialize_bytes(bytes)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<Bytes, D::Error> {
        struct Block;
        impl Visitor<'_> for Block {
            type Value = Bytes;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("the bytes of a frame")
            }
            fn visit_bytes<E: Error>(self, bytes: &[u8]) -> Result<Bytes, E> {
                Ok(Bytes::copy_from_slice(bytes))
            }
            fn visit_byte_buf<E: Error>(self, bytes: Vec<u8>) -> Result<Bytes, E> {
                Ok(Bytes::from(bytes))
            }
        }
        from.deserialize_byte_buf(Block)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::referee::PlaceKind;

    #[test]
    fn a_message_survives_the_way_over_the_network() {
        let message = Message::Frame {
            epoch: 7,
            bytes: Bytes::from_static(b"frame bytes"),
        };
        let bytes = postcard::to_allocvec(&message).unwrap();
        assert!(bytes.len() < 16, "the bytes go as one block");
        assert_eq!(postcard::from_bytes::<Message>(&bytes).unwrap(), message);
        assert_eq!(message.epoch(), 7);
    }

    /// Keepers of two versions read these by position. If this test fails, a new
    /// number for the keepers is needed as well (`KEEPERS` in `net/wire.rs` of the
    /// keeper program), or the bytes have to stay.
    #[test]
    fn each_message_has_the_same_bytes_for_ever() {
        let (ones, twos) = ("01".repeat(16), "02".repeat(16));
        let (epoch, life) = (7, 9);
        let end = End {
            position: 300,
            hash: [1; 16],
        };
        let after = End {
            position: 5,
            hash: [2; 16],
        };
        let ground = Ground {
            life,
            turn: 1,
            memory: true,
            lost: false,
        };
        let place = Place {
            id: [1; 16],
            kind: PlaceKind::Keeper,
            address: "a:1".to_owned(),
            ground,
        };
        let bytes = Bytes::from_static(b"ab");
        let all = [
            (Message::Frame { epoch, bytes }, "00 07 02 6162".to_owned()),
            (
                Message::Accepted {
                    epoch,
                    at: Some(3),
                    end,
                    life,
                    heard: true,
                },
                format!("01 07 01 03 ac02 {ones} 09 01"),
            ),
            (Message::Ask { epoch, at: 3 }, "02 07 03".to_owned()),
            (
                Message::SetAside { epoch, after, end },
                format!("03 07 05 {twos} ac02 {ones}"),
            ),
            (
                Message::CopyAll { epoch, end, life },
                format!("04 07 ac02 {ones} 09"),
            ),
            (
                Message::Gone {
                    epoch,
                    next: Some([1; 16]),
                    leaves: true,
                },
                format!("05 07 01 {ones} 01"),
            ),
            (
                Message::Mine {
                    epoch,
                    at: None,
                    end,
                    before: Some(after),
                    accepted: 4,
                    state: Some([2; 16]),
                    ground,
                    holds: 300,
                    refused: false,
                },
                format!("06 07 00 ac02 {ones} 01 05 {twos} 04 01 {twos} 09 01 01 00 ac02 00"),
            ),
            (Message::Refused { epoch }, "07 07".to_owned()),
            (
                Message::Join { epoch, place },
                format!("08 07 {ones} 00 03 613a31 09 01 01 00"),
            ),
            (Message::Leave { epoch }, "09 07".to_owned()),
            (
                Message::WrongState { epoch, position: 3 },
                "0a 07 03".to_owned(),
            ),
        ];
        for (message, bytes) in all {
            let sent = postcard::to_allocvec(&message).unwrap();
            let sent: String = sent.iter().map(|byte| format!("{byte:02x}")).collect();
            assert_eq!(sent, bytes.replace(' ', ""), "{message:?}");
        }
    }
}
