//! The network: how clients reach a keeper, and keepers each other.
//!
//! One port for everything. Both sides prove that they know the shared secret;
//! nothing is encrypted: put it into a private network.
//!
//! - `wire`: messages and their form;
//! - `secret`: the proof;
//! - `errors`: errors that keep their meaning;
//! - `conn`: a connection from the side that opened it;
//! - `server`: the side that listens;
//! - `room`: how many it lets in;
//! - `ways`: where the keepers are, who writes, and the connections to them;
//! - `chance`: pauses that are not the same for all;
//! - `client`: asks the writer and repeats.

mod chance;
mod client;
pub(crate) mod conn;
pub(crate) mod errors;
pub(crate) mod handed;
mod room;
pub(crate) mod secret;
pub(crate) mod server;
#[cfg(test)]
mod tests;
mod ways;
pub(crate) mod wire;

use std::collections::BTreeSet;
use std::time::Duration;

use rustvello_celler_log::folder::{Kind, Named};
use rustvello_celler_log::End;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;

pub use client::{Client, ClientSettings};
pub use secret::Secret;

pub(crate) use client::{ask_one, begin_put, told, Tried};
pub(crate) use ways::Finds;

use crate::keeper::status::{KeeperRole, KeeperStatus, Line};
use conn::Conn;
use wire::{Ask, Who, WireKind};

const PATIENCE: Duration = Duration::from_secs(3);
/// How long a keeper that is asked how it is has for its answer, connection and all.
const LOOK: Duration = Duration::from_secs(2);

/// How many connections this process did not let in or cut before they had greeted,
/// by reason, since it started.
pub fn refused_connections() -> [(&'static str, u64); 5] {
    room::REFUSED.counts()
}

/// What a person can tell one keeper.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum AdminAsk {
    /// Become the writer with the log you have, although places are missing.
    TakeOver { note: String },
    /// Go on with the places that are left; answers to submits leave again.
    AcceptLoss { note: String },
    /// Only for the writer: let the copy at this address write from now on.
    HandOver { to: String, note: String },
    /// Only for the writer: write rows in the newest format from now on. There is no
    /// way back.
    Finalize { note: String },
}

/// What a folder has, for a new copy.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FolderInfo {
    pub store: Option<[u8; 16]>,
    pub format: u32,
    /// The end before the first frame of its log, and the last accepted position.
    pub before: End,
    pub accepted: u64,
    pub files: Vec<FileInfo>,
}

/// A file of a folder.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FileInfo {
    pub kind: WireKind,
    pub name: String,
    pub size: u64,
    pub hash: [u8; 16],
    pub note: Vec<u8>,
    pub proven: bool,
}

impl FileInfo {
    /// `None`: a kind that this protocol does not know.
    pub fn of(named: &Named) -> Option<Self> {
        Some(Self {
            kind: wire_kind(named.kind)?,
            name: named.name.clone(),
            size: named.size,
            hash: named.hash,
            note: named.note.clone(),
            proven: named.proven,
        })
    }
}

pub(crate) fn wire_kind(kind: Kind) -> Option<WireKind> {
    match kind {
        Kind::Snapshot => Some(WireKind::Snapshot),
        Kind::Payload => Some(WireKind::Payload),
        Kind::Cold => Some(WireKind::Cold),
        _ => None,
    }
}

/// The keepers and the secret in `celler://[secret@]host:port[,host:port]`.
pub(crate) fn parse_url(url: &str) -> RustvelloResult<(Vec<String>, Secret)> {
    // The url may hold a secret: no error repeats it.
    let wrong = |why: &str| RustvelloError::Configuration {
        message: format!(
            "the address of a store is celler://[secret@]host:port[,host:port]: {why}"
        ),
    };
    let rest = url
        .strip_prefix("celler://")
        .ok_or_else(|| wrong("it does not begin with celler://"))?;
    let rest = rest.strip_suffix('/').unwrap_or(rest);
    let (secret, hosts) = match rest.rsplit_once('@') {
        Some((secret, hosts)) => {
            let text = unquote(secret).ok_or_else(|| wrong("the secret has a wrong %"))?;
            (Secret::new(&text), hosts)
        }
        None => (Secret::none(), rest),
    };
    let mut addresses = Vec::new();
    for host in hosts.split(',').map(str::trim) {
        let port = host.rsplit_once(':').map(|(_, port)| port.parse::<u16>());
        if !matches!(port, Some(Ok(_))) || host.contains(['/', '?', '#']) {
            return Err(wrong(&format!("{host:?} is no host:port")));
        }
        addresses.push(host.to_owned());
    }
    Ok((addresses, secret))
}

/// `%40` and the like as the bytes they mean.
fn unquote(text: &str) -> Option<String> {
    let mut bytes = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let Some((&first, after)) = rest.split_first() {
        rest = after;
        if first == b'%' {
            let digits = std::str::from_utf8(rest.get(..2)?).ok()?;
            bytes.push(u8::from_str_radix(digits, 16).ok()?);
            rest = &rest[2..];
        } else {
            bytes.push(first);
        }
    }
    String::from_utf8(bytes).ok()
}

/// The status of all keepers of a store: those in the url, and those they name.
/// One that does not answer is in the list too, as away.
pub async fn keeper_status(url: &str, secret: Option<&str>) -> RustvelloResult<Vec<KeeperStatus>> {
    let (mut open, in_url) = parse_url(url)?;
    let secret = secret.map_or(in_url, Secret::new);
    let mut seen = BTreeSet::new();
    let mut all: Vec<KeeperStatus> = Vec::new();
    let mut refused = None;
    // All at once: one that is away does not hold up the others.
    let mut looks = JoinSet::new();
    loop {
        for address in open.drain(..) {
            if seen.insert(address.clone()) {
                let secret = secret.clone();
                looks.spawn(async move {
                    let status = one_status(&address, &secret, LOOK).await;
                    (address, status)
                });
            }
        }
        let Some(looked) = looks.join_next().await else {
            break;
        };
        let Ok((address, status)) = looked else {
            continue;
        };
        match status {
            Ok(status) => {
                // The same keeper can be reached by more than one address.
                if all.iter().any(|known| known.id == status.id) {
                    continue;
                }
                open.extend(status.writer.clone());
                open.extend(
                    status
                        .places
                        .iter()
                        .filter(|place| place.kind != "bucket" && place.id != status.id)
                        .map(|place| place.address.clone()),
                );
                all.push(status);
            }
            Err(error) => {
                all.push(KeeperStatus {
                    address,
                    role: KeeperRole::Away,
                    lines: vec![Line::Stopped {
                        why: error.to_string(),
                    }],
                    ..KeeperStatus::default()
                });
                refused.get_or_insert(error);
            }
        }
    }
    if all.iter().all(|status| status.role == KeeperRole::Away) {
        return Err(refused.unwrap_or_else(|| RustvelloError::connection_err("no keeper answers")));
    }
    all.sort_by(|a, b| a.address.cmp(&b.address));
    Ok(all)
}

/// What the keeper at this address says of itself, whether it writes or not. An error
/// when it has not answered after `at_most`, the time to connect to it included.
pub(crate) async fn one_status(
    address: &str,
    secret: &Secret,
    at_most: Duration,
) -> RustvelloResult<KeeperStatus> {
    let asked = async {
        let conn = to_keeper(address, secret).await?;
        ask_one(&conn, |no| Ask::Status { no }, &()).await
    };
    let silent = |_| RustvelloError::connection_err(format!("{address} does not answer"));
    tokio::time::timeout(at_most, asked).await.map_err(silent)?
}

/// Tell the keeper at this address what a person decided. Its answer is a text.
pub async fn ask_keeper(
    address: &str,
    secret: Option<&str>,
    ask: AdminAsk,
) -> RustvelloResult<String> {
    let secret = secret.map_or_else(Secret::none, Secret::new);
    tell_keeper(address, &secret, &ask).await
}

pub(crate) async fn tell_keeper(
    address: &str,
    secret: &Secret,
    ask: &AdminAsk,
) -> RustvelloResult<String> {
    let conn = to_keeper(address, secret).await?;
    ask_one(&conn, |no| Ask::Admin { no }, ask).await
}

async fn to_keeper(address: &str, secret: &Secret) -> RustvelloResult<std::sync::Arc<Conn>> {
    Conn::open(address, secret, Who::Client, PATIENCE, server::SILENCE)
        .await
        .map_err(conn::NoConn::error)
}
