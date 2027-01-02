//! Messages on a connection: a small head that says what it is, and bytes.
//!
//! | Bytes | What |
//! | --- | --- |
//! | 4 | length of everything after these 16 bytes |
//! | 4 | length of the head |
//! | 8 | checksum over head and body |
//! | | the head (postcard), then the body |
//!
//! postcard writes no names, so a head has one form for ever: its variants are
//! never changed or moved. What a later version needs is a new variant at the end,
//! with its version in [`Head::since`]; a test holds the bytes of each. Bodies that
//! are MessagePack ([`crate::call::to_wire`]) name their fields: a new field with a
//! default is no new version.

use std::future::Future;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::OwnedSemaphorePermit;
use xxhash_rust::xxh3::Xxh3;

use super::secret::NONCE;
use crate::call::RequestId;

/// The ways to talk that one side knows, by their numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Versions {
    pub oldest: u32,
    pub newest: u32,
}

/// Between clients and keepers.
pub(crate) const CLIENTS: Versions = Versions {
    oldest: 1,
    newest: 1,
};
/// Between keepers: also what is inside [`Ask::Say`] and [`Ask::Seat`].
pub(crate) const KEEPERS: Versions = Versions {
    oldest: 1,
    newest: 1,
};

impl Versions {
    pub fn with(who: &Who) -> Self {
        match who {
            Who::Client => CLIENTS,
            Who::Keeper { .. } => KEEPERS,
        }
    }

    /// The newest version that both know, or why there is none.
    pub fn agree(self, theirs: Self) -> Result<u32, String> {
        let newest = self.newest.min(theirs.newest);
        if newest >= self.oldest.max(theirs.oldest) {
            return Ok(newest);
        }
        Err(format!(
            "it is Celler {} and talks in the versions {} to {}, you in {} to {}: update the \
             older side, and keepers before the workers",
            env!("CARGO_PKG_VERSION"),
            self.oldest,
            self.newest,
            theirs.oldest,
            theirs.newest
        ))
    }
}

/// How messages go one way on a connection.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Talk {
    /// The version that both sides agreed on.
    pub protocol: u32,
    /// The largest message that the side that reads takes.
    pub most: usize,
}

/// The greeting, before anything is agreed on. It is the same in all versions.
pub(crate) const GREETS: Talk = Talk {
    protocol: 1,
    most: LARGEST_HELLO,
};

/// The first part of a message.
pub(crate) trait Head: Serialize {
    /// The version that brought this message: an older side does not know it.
    fn since(&self) -> u32 {
        1
    }
}

impl Head for Hello {}
impl Head for Challenge {}
impl Head for Proof {}
impl Head for Welcome {}
impl Head for Ask {}
impl Head for Tell {}

/// One frame between keepers, or one answer, is not larger.
pub(crate) const LARGEST: usize = 256 << 20;
/// One call of a client. Larger payloads travel as files.
pub(crate) const LARGEST_CALL: usize = 64 << 20;
/// Before both sides have proved the secret.
pub(crate) const LARGEST_HELLO: usize = 4 << 10;
/// Files travel in pieces of this size.
pub(crate) const PIECE: usize = 1 << 20;
/// One question for work waits at most this long at the keeper.
pub(crate) const LONGEST_WAIT: Duration = Duration::from_secs(10);

const PREFIX: usize = 16;

// --- The handshake ---

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Who {
    Client,
    /// Another keeper: the id in its folder, and where it is reached. Zeros and no
    /// address: it only asks a seat of the referee.
    Keeper {
        id: [u8; 16],
        address: String,
        /// The newest format of rows that it reads ([`crate::rows::FORMAT`]).
        reads: u32,
    },
}

/// The first message, from the side that connects.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Hello {
    pub newest: u32,
    pub oldest: u32,
    pub who: Who,
    pub nonce: [u8; NONCE],
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum Challenge {
    Go { protocol: u32, nonce: [u8; NONCE] },
    Refused(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Proof(pub [u8; 32]);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum Welcome {
    Ready {
        proof: [u8; 32],
        /// The store this keeper has; `None` before it joined one.
        store: Option<[u8; 16]>,
        keeper: [u8; 16],
    },
    Refused(String),
    /// It takes no more connections at the moment: try again later.
    Full(String),
}

// --- Afterwards ---

/// Which file of a folder.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum WireKind {
    Snapshot,
    Payload,
    Cold,
}

/// From the side that connected.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum Ask {
    Ping,
    /// The body is the call ([`crate::call::to_wire`]).
    Call {
        no: u64,
        app: Option<String>,
        name: String,
        request: Option<RequestId>,
        /// A copy may answer, if this is a read.
        copy: bool,
        /// Nobody waits for the answer any more after so long.
        left_ms: u64,
    },
    /// The body is a [`crate::link::Wants`] ([`crate::call::to_wire`]). Without one
    /// this only asks who the writer is and what it has seen.
    WaitForWork {
        no: u64,
        seen: u64,
        at_most_ms: u64,
    },
    /// Pieces with the same number follow.
    PutFile {
        no: u64,
        kind: WireKind,
        name: String,
        note: Vec<u8>,
    },
    Piece {
        no: u64,
        last: bool,
    },
    GetFile {
        no: u64,
        kind: WireKind,
        name: String,
    },
    Status {
        no: u64,
    },
    /// The body is an [`super::AdminAsk`].
    Admin {
        no: u64,
    },
    /// Between keepers: the body is the time of the sender (8 bytes, microseconds since
    /// 1970), then a message of the node. No answer.
    Say,
    /// Between keepers: what the folder has. The answer is a
    /// [`super::FolderInfo`].
    LookAtFolder {
        no: u64,
    },
    /// Between keepers: the accepted frames after this position, one per piece;
    /// an empty piece when there is none.
    GetLog {
        no: u64,
        after: u64,
    },
    /// For the seat of the referee that this keeper holds: the body is a letter to
    /// it, and that of the answer what it says.
    Seat {
        no: u64,
    },
    /// End, as with SIGTERM: a newer program wants to run the keeper of this
    /// folder. The answer is a text.
    End {
        no: u64,
        note: String,
    },
}

/// The answer; `no` is the number of the question.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum Tell {
    Pong,
    /// The body is the answer of the call. A copy says how old its state may be. Only
    /// the answer to a submit says `memory`: see [`crate::call::Job::on_memory`].
    Answer {
        no: u64,
        age_ms: Option<u64>,
        memory: bool,
    },
    /// The body is a [`super::errors::WireError`].
    Failed {
        no: u64,
    },
    /// It was not done, or nobody can say yet: ask again with the same id.
    Again {
        no: u64,
        why: String,
    },
    /// Ask the keeper at this address.
    NotMe {
        no: u64,
        writer: Option<String>,
    },
    Work {
        no: u64,
        seen: u64,
    },
    Piece {
        no: u64,
        last: bool,
    },
    /// There is no such file.
    NoFile {
        no: u64,
    },
}

impl Tell {
    pub fn no(&self) -> Option<u64> {
        match self {
            Self::Pong => None,
            Self::Answer { no, .. }
            | Self::Failed { no }
            | Self::Again { no, .. }
            | Self::NotMe { no, .. }
            | Self::Work { no, .. }
            | Self::Piece { no, .. }
            | Self::NoFile { no } => Some(*no),
        }
    }
}

/// So many bytes of a body are written at once.
const STEP: usize = 64 << 10;

/// A message that is ready to leave: its first bytes, and its body.
pub(crate) struct Ready {
    start: Vec<u8>,
    body: Bytes,
    /// Its share of what may wait for this connection, until it is written.
    pub held: Option<OwnedSemaphorePermit>,
}

fn broken(what: impl std::fmt::Display) -> RustvelloError {
    RustvelloError::connection_err(format!("the connection to the store broke: {what}"))
}

fn checksum(head: &[u8], body: &[u8]) -> u64 {
    let mut sum = Xxh3::new();
    sum.update(head);
    sum.update(body);
    sum.digest()
}

impl Ready {
    /// An error when the other side does not know this message, or takes none of
    /// this size: it would only close the connection, under all other calls too.
    pub fn new<H: Head>(head: &H, body: Bytes, talk: Talk) -> RustvelloResult<Self> {
        if head.since() > talk.protocol {
            return Err(RustvelloError::Configuration {
                message: format!(
                    "the Celler program on the other side is too old for this: it talks in \
                     version {}, and this needs {}. Update it",
                    talk.protocol,
                    head.since()
                ),
            });
        }
        let head = crate::row::encode(head);
        let length = head.len() + body.len();
        if length > talk.most {
            return Err(RustvelloError::PayloadTooLarge {
                what: format!(
                    "one message to the store (never more than {} MiB: submit fewer tasks at \
                     once)",
                    talk.most >> 20
                ),
                size: length as u64,
                limit: talk.most as u64,
            });
        }
        let mut start = Vec::with_capacity(PREFIX + head.len());
        start.extend_from_slice(&(length as u32).to_le_bytes());
        start.extend_from_slice(&(head.len() as u32).to_le_bytes());
        start.extend_from_slice(&checksum(&head, &body).to_le_bytes());
        start.extend_from_slice(&head);
        Ok(Self {
            start,
            body,
            held: None,
        })
    }

    /// An error when the other side takes nothing for as long as `silence`.
    pub async fn write(
        &self,
        to: &mut (impl AsyncWrite + Unpin),
        silence: Duration,
    ) -> RustvelloResult<()> {
        some(silence, to.write_all(&self.start)).await?;
        for step in self.body.chunks(STEP) {
            some(silence, to.write_all(step)).await?;
        }
        Ok(())
    }
}

/// Send a message of the greeting.
pub(crate) async fn send<H: Head>(
    to: &mut (impl AsyncWrite + Unpin),
    head: &H,
) -> RustvelloResult<()> {
    // Whoever greets has a time limit of its own.
    Ready::new(head, Bytes::new(), GREETS)?
        .write(to, Duration::MAX)
        .await?;
    to.flush().await.map_err(broken)
}

/// Wait for bytes, but not longer than a living side stays silent.
pub(crate) async fn some<T>(
    silence: Duration,
    bytes: impl Future<Output = std::io::Result<T>>,
) -> RustvelloResult<T> {
    tokio::time::timeout(silence, bytes)
        .await
        .map_err(|_| broken("the other side is silent"))?
        .map_err(broken)
}

/// The next message; `None` when the other side closed between two messages. An
/// error when nothing comes for as long as `silence`.
pub(crate) async fn read<H: DeserializeOwned>(
    from: &mut (impl AsyncRead + Unpin),
    talk: Talk,
    silence: Duration,
) -> RustvelloResult<Option<(H, Bytes)>> {
    let mut prefix = [0; PREFIX];
    let first = some(silence, from.read(&mut prefix)).await?;
    if first == 0 {
        return Ok(None);
    }
    some(silence, from.read_exact(&mut prefix[first..])).await?;
    let number = |at: usize| {
        let mut bytes = [0; 4];
        bytes.copy_from_slice(&prefix[at..at + 4]);
        u32::from_le_bytes(bytes) as usize
    };
    let (length, head_length) = (number(0), number(4));
    let mut sum = [0; 8];
    sum.copy_from_slice(&prefix[8..]);
    if length > talk.most || head_length > length {
        return Err(broken("a message of an impossible size came"));
    }
    // The memory is taken as the bytes come, not as the length promises.
    let mut bytes = BytesMut::with_capacity(length.min(PIECE + PREFIX));
    let mut limited = from.take(length as u64);
    while bytes.len() < length {
        if some(silence, limited.read_buf(&mut bytes)).await? == 0 {
            return Err(broken("it ended in the middle of a message"));
        }
    }
    let mut head = bytes.freeze();
    let body = head.split_off(head_length);
    if checksum(&head, &body) != u64::from_le_bytes(sum) {
        return Err(broken("a message was changed on its way"));
    }
    let head = postcard::from_bytes(&head).map_err(|error| {
        broken(format!(
            "a message cannot be read as one of version {}: {error}",
            talk.protocol
        ))
    })?;
    Ok(Some((head, body)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keeper::hex;

    const SOON: Duration = Duration::from_secs(5);
    const TALK: Talk = Talk {
        protocol: CLIENTS.newest,
        most: LARGEST,
    };

    async fn bytes_of(head: &Ask, body: &'static [u8]) -> Vec<u8> {
        let mut bytes = Vec::new();
        let ready = Ready::new(head, Bytes::from_static(body), TALK).unwrap();
        ready.write(&mut bytes, SOON).await.unwrap();
        bytes
    }

    fn at_most(most: usize) -> Talk {
        Talk { most, ..TALK }
    }

    #[tokio::test]
    async fn a_message_comes_as_it_was_sent_and_a_changed_one_is_refused() {
        let ask = Ask::Piece { no: 7, last: true };
        let mut two = bytes_of(&ask, b"some bytes").await;
        two.extend(bytes_of(&Ask::Ping, b"").await);
        let mut from = &two[..];
        let (head, body) = read::<Ask>(&mut from, TALK, SOON).await.unwrap().unwrap();
        assert!(matches!(head, Ask::Piece { no: 7, last: true }));
        assert_eq!(&body[..], b"some bytes");
        let (head, _) = read::<Ask>(&mut from, TALK, SOON).await.unwrap().unwrap();
        assert!(matches!(head, Ask::Ping));
        assert!(read::<Ask>(&mut from, TALK, SOON).await.unwrap().is_none());

        let whole = bytes_of(&ask, b"some bytes").await;
        for n in 0..whole.len() {
            let mut bad = whole.clone();
            bad[n] ^= 1;
            assert!(
                read::<Ask>(&mut &bad[..], at_most(1 << 10), SOON)
                    .await
                    .is_err(),
                "byte {n}"
            );
            if n > 0 {
                assert!(
                    read::<Ask>(&mut &whole[..n], TALK, SOON).await.is_err(),
                    "cut at {n}"
                );
            }
        }
        assert!(
            read::<Ask>(&mut &whole[..], at_most(8), SOON)
                .await
                .is_err(),
            "over the limit"
        );
    }

    #[test]
    fn what_the_other_side_would_not_take_is_an_error_here() {
        /// A message of a version that nobody has yet.
        #[derive(Serialize)]
        struct Later;
        impl Head for Later {
            fn since(&self) -> u32 {
                TALK.protocol + 1
            }
        }
        let refused = |ready: RustvelloResult<Ready>| ready.err().expect("it is sent");
        let error = refused(Ready::new(&Later, Bytes::new(), TALK));
        assert!(error.to_string().contains("Update it"), "{error}");

        // The head counts too: a byte for each of its two values, and one for its kind.
        let ask = Ask::Piece { no: 7, last: true };
        let ten = || Bytes::from_static(b"some bytes");
        assert!(Ready::new(&ask, ten(), at_most(13)).is_ok());
        let error = refused(Ready::new(&ask, ten(), at_most(12)));
        let is_right = matches!(
            error,
            RustvelloError::PayloadTooLarge {
                size: 13,
                limit: 12,
                ..
            }
        );
        assert!(is_right, "{error}");
    }

    #[test]
    fn two_sides_talk_in_the_newest_version_that_both_know() {
        let versions = |oldest, newest| Versions { oldest, newest };
        for (ours, theirs, agreed) in [
            ((1, 1), (1, 1), Some(1)),
            ((1, 3), (1, 2), Some(2)),
            ((2, 3), (1, 5), Some(3)),
            ((2, 3), (1, 1), None),
            ((1, 1), (2, 3), None),
        ] {
            let ours = versions(ours.0, ours.1);
            let theirs = versions(theirs.0, theirs.1);
            assert_eq!(ours.agree(theirs).ok(), agreed, "{ours:?} {theirs:?}");
            assert_eq!(theirs.agree(ours).ok(), agreed, "{theirs:?} {ours:?}");
        }
        let why = versions(2, 3).agree(versions(1, 1)).unwrap_err();
        assert!(why.contains("versions 2 to 3, you in 1 to 1"), "{why}");
        assert!(why.contains("update the older side"), "{why}");
    }

    /// A side of another version reads by position. If this test fails, do not change
    /// the bytes: put a new variant at the end, with its version in [`Head::since`].
    #[test]
    fn each_message_has_the_same_bytes_for_ever() {
        fn check<H: Serialize + std::fmt::Debug>(all: &[(H, &str)]) {
            for (head, bytes) in all {
                let bytes = bytes.replace(' ', "");
                assert_eq!(hex(&crate::row::encode(head)), bytes, "{head:?}");
            }
        }
        let (ones, twos) = ("01".repeat(16), "02".repeat(32));
        let keeper = Who::Keeper {
            id: [1; 16],
            address: "a:1".into(),
            reads: 4,
        };
        let hello = Hello {
            newest: 3,
            oldest: 2,
            who: Who::Client,
            nonce: [2; NONCE],
        };
        check(&[(hello, &format!("03 02 00 {twos}"))]);
        check(&[(keeper, &format!("01 {ones} 03 613a31 04"))]);
        let go = Challenge::Go {
            protocol: 3,
            nonce: [2; NONCE],
        };
        check(&[
            (go, format!("00 03 {twos}").as_str()),
            (Challenge::Refused("no".into()), "01 02 6e6f"),
        ]);
        check(&[(Proof([2; 32]), &twos)]);
        let ready = |store| Welcome::Ready {
            proof: [2; 32],
            store,
            keeper: [1; 16],
        };
        check(&[
            (ready(None), format!("00 {twos} 00 {ones}").as_str()),
            (ready(Some([1; 16])), &format!("00 {twos} 01 {ones} {ones}")),
            (Welcome::Refused("no".into()), "01 02 6e6f"),
            (Welcome::Full("no".into()), "02 02 6e6f"),
        ]);

        let (no, last) = (7, true);
        let text = || "ab".to_owned();
        let request = Some(RequestId {
            client: 1,
            no: 2,
            open: 3,
        });
        check(&[
            (Ask::Ping, "00"),
            (
                Ask::Call {
                    no,
                    app: Some(text()),
                    name: text(),
                    request,
                    copy: true,
                    left_ms: 5,
                },
                "01 07 01 02 6162 02 6162 01 01 02 03 01 05",
            ),
            (
                Ask::WaitForWork {
                    no,
                    seen: 300,
                    at_most_ms: 4,
                },
                "02 07 ac02 04",
            ),
            (
                Ask::PutFile {
                    no,
                    kind: WireKind::Cold,
                    name: text(),
                    note: vec![9],
                },
                "03 07 02 02 6162 01 09",
            ),
            (Ask::Piece { no, last }, "04 07 01"),
            (
                Ask::GetFile {
                    no,
                    kind: WireKind::Payload,
                    name: text(),
                },
                "05 07 01 02 6162",
            ),
            (Ask::Status { no }, "06 07"),
            (Ask::Admin { no }, "07 07"),
            (Ask::Say, "08"),
            (Ask::LookAtFolder { no }, "09 07"),
            (Ask::GetLog { no, after: 1 }, "0a 07 01"),
            (Ask::Seat { no }, "0b 07"),
            (Ask::End { no, note: text() }, "0c 07 02 6162"),
        ]);
        check(&[
            (Tell::Pong, "00"),
            (
                Tell::Answer {
                    no,
                    age_ms: None,
                    memory: false,
                },
                "01 07 00 00",
            ),
            (
                Tell::Answer {
                    no,
                    age_ms: Some(1),
                    memory: true,
                },
                "01 07 01 01 01",
            ),
            (Tell::Failed { no }, "02 07"),
            (Tell::Again { no, why: text() }, "03 07 02 6162"),
            (
                Tell::NotMe {
                    no,
                    writer: Some(text()),
                },
                "04 07 01 02 6162",
            ),
            (Tell::Work { no, seen: 1 }, "05 07 01"),
            (Tell::Piece { no, last }, "06 07 01"),
            (Tell::NoFile { no }, "07 07"),
        ]);
    }
}
