//! Care for a store.
//!
//! What a keeper does for itself, without anybody:
//! - `own`: slower submits, a small cache, memory given back, a snapshot in a quiet time;
//! - `pace`: how submits are slowed, at the writer;
//! - `past`: which old files stay, and which go when the disk is nearly full;
//! - `machine`: how much memory a keeper may have, and how much is free.
//!
//! What the atomic service does in its turn, because it needs a look at all keepers:
//! ask every one how it is, decide what helps (`decide`), do it, and say so. What was
//! seen in earlier turns lies in the store itself, because the next turn is that of
//! another runner.

mod decide;
pub(crate) mod machine;
pub(crate) mod own;
pub(crate) mod pace;
pub(crate) mod past;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::store_story::{CareAction, CareReport, Risk, StoryEvent, StoryKind};
use tokio::task::JoinSet;
use tokio::time::{timeout_at, Instant};

use crate::call::Entry;
use crate::calls::story::{NoteStory, Told};
use crate::id::{micros, time};
use crate::keeper::folder_store::blocking;
use crate::keeper::{FolderStore, KeeperRole, KeeperStatus, PlaceStatus};
use crate::net::{one_status, tell_keeper, Place, Secret};
use crate::rows::state::AppInfo;
use crate::tx::Tx;
use crate::Link;

use decide::{decide, Do, Look, Memory};

pub(crate) const CALLS: &[Entry] = &[Entry::of::<GetCare>(), Entry::of::<KeepCare>()];

/// One turn takes at most this long, whatever hangs.
const TURN: Duration = Duration::from_secs(5);
/// A keeper that does not say in this time how it is counts as away.
const LOOK: Duration = Duration::from_secs(2);
/// To read what earlier turns saw, and to write it.
const KEEP: Duration = Duration::from_secs(1);

// --- What earlier turns saw ---

/// Where it lies, among what the apps say about themselves, but in the part of
/// the store that belongs to no app.
const KEY: &str = ".care";

crate::call! {
    /// The time of the store, and what was kept.
    Read GetCare {} -> (i64, Option<String>) = get_care
}

#[allow(clippy::unnecessary_wraps)] // Every call may fail.
fn get_care(_: &GetCare, tx: &mut Tx<'_>) -> RustvelloResult<(i64, Option<String>)> {
    let info = tx.get::<AppInfo>(&Arc::from(KEY));
    Ok((tx.now(), info.map(|info| info.json.into_string())))
}

crate::call! {
    /// Keep it, unless somebody else had a turn after the one it was decided on.
    Write KeepCare { after: u64, json: String } -> bool = keep_care
}

fn keep_care(call: &KeepCare, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    let kept = tx.get::<AppInfo>(&Arc::from(KEY));
    if read(kept.as_ref().map(|info| &*info.json)).turn != call.after {
        return Ok(false);
    }
    tx.put(AppInfo {
        app: Arc::from(KEY),
        json: call.json.as_str().into(),
    })?;
    Ok(true)
}

/// Of another version, or nothing yet: begin anew.
fn read(json: Option<&str>) -> Memory {
    json.and_then(|json| serde_json::from_str(json).ok())
        .unwrap_or_default()
}

// --- One turn ---

/// Who can be asked.
enum Way<'a> {
    /// The store is in a folder that this process has.
    Folder(&'a Arc<FolderStore>),
    /// The addresses that the client knows.
    Keepers(Vec<Place>, Secret),
}

/// One turn for the store behind `link`, by the runner `by`. `None`: nothing of it
/// needs care, now or later.
pub(crate) async fn care(link: &Link, by: &str) -> RustvelloResult<Option<CareReport>> {
    let way = match (link.folder(), link.keepers()) {
        (Some(folder), _) => Way::Folder(folder),
        (None, Some((addresses, secret))) => Way::Keepers(addresses, secret),
        (None, None) => return Ok(None),
    };
    let end = Instant::now() + TURN;
    let kept = within(end.min(Instant::now() + KEEP), link.store_call(GetCare {})).await;
    let (now, before) = match &kept {
        Ok((now, json)) => (time(*now), read(json.as_deref())),
        Err(_) => (Utc::now(), Memory::default()),
    };
    if before.is_fresh(now) {
        return Ok(Some(CareReport {
            keepers: before.keepers.len(),
            risk: before.risk,
            actions: Vec::new(),
        }));
    }
    let (looks, reached) = way.look(&before, now).await;
    let keepers = looks.iter().filter(|look| look.status.is_some()).count();
    let (dos, mut after, risk) = decide(now, &looks, &before);
    after.by = by.to_owned();
    after.risk = risk;
    let mut report = CareReport {
        keepers,
        risk,
        actions: Vec::new(),
    };
    if let Err(error) = kept {
        // Nobody writes: the keepers see to that themselves, and without what was
        // seen before nothing can be decided.
        tracing::warn!(keepers, ?risk, %error, "the store does not answer its care turn");
        return Ok(Some(report));
    }
    let json = serde_json::to_string(&after).map_err(|error| RustvelloError::Internal {
        message: format!("what was seen of the store cannot be written: {error}"),
    })?;
    // Before anything is done: a turn that ends in the middle must not do it twice.
    let keep = KeepCare {
        after: before.turn,
        json,
    };
    if !within(end.min(Instant::now() + KEEP), link.store_call(keep)).await? {
        return Ok(Some(report));
    }
    // The diary needs a moment too.
    let failed = way.act(&dos, &reached, end - KEEP).await;
    let mut events = Vec::new();
    for (done, failed) in dos.iter().zip(failed) {
        let action = CareAction {
            what: done.words(),
            why: done.why.clone(),
            failed,
        };
        events.push(event(now, by, done, &action));
        report.actions.push(action);
    }
    write_down(link, events, end).await;
    Ok(Some(report))
}

/// The answer, or an error when it is not here at `end`.
async fn within<T>(
    end: Instant,
    asked: impl Future<Output = RustvelloResult<T>>,
) -> RustvelloResult<T> {
    timeout_at(end, asked)
        .await
        .unwrap_or_else(|_| Err(RustvelloError::connection_err("no answer in time")))
}

fn event(at: DateTime<Utc>, by: &str, done: &Do, action: &CareAction) -> StoryEvent {
    let fact = |name: &str, value: &str| (name.to_owned(), value.to_owned());
    let mut facts = vec![fact("by", by)];
    facts.extend(action.failed.as_deref().map(|error| fact("failed", error)));
    let (what, why) = (&action.what, &action.why);
    StoryEvent {
        at,
        keeper: done.keeper().map(str::to_owned),
        kind: StoryKind::Care,
        risk: done.risk,
        text: if action.failed.is_some() {
            format!("did not work: {what}: {why}")
        } else {
            format!("{what}: {why}")
        },
        facts,
    }
}

/// Say what was done, in the log of this process and in the diary of the store.
async fn write_down(link: &Link, events: Vec<StoryEvent>, end: Instant) {
    if events.is_empty() {
        return;
    }
    for event in &events {
        let keeper = event.keeper.as_deref().unwrap_or_default();
        if event.risk == Risk::None {
            tracing::info!(keeper, facts = ?event.facts, "care for the store: {}", event.text);
        } else {
            tracing::warn!(keeper, facts = ?event.facts, "care for the store: {}", event.text);
        }
    }
    let seen = events.first().map_or(0, |event| micros(event.at));
    let told = (0..).zip(events);
    let note = NoteStory {
        by: None,
        seen,
        quiet_until: seen,
        told: told.map(|(no, event)| Told::Event { no, event }).collect(),
    };
    if let Err(error) = within(end, link.store_call(note)).await {
        tracing::warn!(%error, "what was done for the store is not in its diary");
    }
}

/// The address that a keeper answered at, by the one it gives itself.
type Reached = BTreeMap<String, String>;

impl Way<'_> {
    async fn look(&self, before: &Memory, now: DateTime<Utc>) -> (Vec<Look>, Reached) {
        let (addresses, secret) = match self {
            Self::Folder(folder) => {
                let folder = Arc::clone(folder);
                // It waits for the state thread.
                let status = blocking(move || folder_status(&folder)).await;
                let look = status.map_or_else(
                    |_| Look::away(HERE.to_owned()),
                    |status| Look::of(status, before, now),
                );
                return (vec![look], Reached::new());
            }
            Self::Keepers(addresses, secret) => (addresses, secret),
        };
        let mut asked = Asked {
            secret,
            known: BTreeSet::new(),
            open: JoinSet::new(),
        };
        asked.ask(addresses.iter().map(|place| place.address.clone()));
        let end = Instant::now() + LOOK;
        let mut found: Vec<Look> = Vec::new();
        let mut reached = Reached::new();
        let mut ids = BTreeSet::new();
        let mut heard = BTreeSet::new();
        while let Ok(Some(answer)) = timeout_at(end, asked.open.join_next()).await {
            let Ok((address, Ok(status))) = answer else {
                continue;
            };
            heard.insert(address.clone());
            // One keeper can have several addresses.
            if !ids.insert(status.id.clone()) {
                continue;
            }
            let places = status.places.iter();
            asked.ask(
                places
                    .map(|place| place.address.clone())
                    .chain(status.writer.clone()),
            );
            reached.insert(status.address.clone(), address);
            found.push(Look::of(status, before, now));
        }
        let silent = asked
            .known
            .into_iter()
            .filter(|address| !heard.contains(address) && !reached.contains_key(address));
        found.extend(silent.map(Look::away));
        found.sort_by(|a, b| a.address.cmp(&b.address));
        (found, reached)
    }

    /// Do all of it: for each the error, if there is one.
    async fn act(&self, dos: &[Do], reached: &Reached, end: Instant) -> Vec<Option<String>> {
        let mut failed: Vec<Option<String>> = vec![None; dos.len()];
        let Self::Keepers(_, secret) = self else {
            // In a folder there is no other keeper to ask for anything.
            return failed;
        };
        for (done, failed) in dos.iter().zip(&mut failed) {
            let Some((at, ask)) = done.ask() else {
                continue;
            };
            let at = reached.get(at).map_or(at, String::as_str);
            let answer = within(end, tell_keeper(at, secret, &ask)).await;
            *failed = answer.err().map(|error| error.to_string());
        }
        failed
    }
}

/// Keepers that are asked how they are, all at the same time.
struct Asked<'a> {
    secret: &'a Secret,
    known: BTreeSet<String>,
    open: JoinSet<(String, RustvelloResult<KeeperStatus>)>,
}

impl Asked<'_> {
    fn ask(&mut self, addresses: impl Iterator<Item = String>) {
        for address in addresses {
            if self.known.insert(address.clone()) {
                let secret = self.secret.clone();
                self.open.spawn(async move {
                    let status = one_status(&address, &secret, LOOK).await;
                    (address, status)
                });
            }
        }
    }
}

/// The address of a store that nobody else reaches.
const HERE: &str = "this process";

/// A store in this process as if it were a keeper, the only one.
fn folder_status(folder: &FolderStore) -> KeeperStatus {
    let store = folder.status();
    let id = crate::keeper::hex(&folder.store_files().reader().id());
    let address = HERE.to_owned();
    KeeperStatus {
        address: address.clone(),
        id: id.clone(),
        role: if folder.stopped().is_none() {
            KeeperRole::Writer
        } else {
            KeeperRole::Stopped
        },
        lines: store.lines.clone(),
        writer: Some(address.clone()),
        places: vec![PlaceStatus {
            id,
            address,
            kind: "disk".into(),
            position: Some(store.accepted),
            behind: Some(store.position.saturating_sub(store.accepted)),
        }],
        store,
        ..KeeperStatus::default()
    }
}
