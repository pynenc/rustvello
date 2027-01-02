//! Calls about the store itself, and the calls that it refuses to try again.
//!
//! A changing call that fails twice in the same way is set aside: refused until a
//! person releases it (rule 14). One that stops the process again and again is
//! refused for a while, longer each time. Nobody has to release that one, because
//! nobody can be sure: a process that is killed looks the same from outside, and
//! "give me the next run" is the same call for every worker. What is known of
//! such a call is a row of app 0, so it outlives the process and every keeper
//! knows it.

// Every call has a function of the same shape, also one that cannot fail.
#![allow(clippy::unnecessary_wraps)]

use rustvello_core::error::{RustvelloError, RustvelloResult};
use serde::{Deserialize, Serialize};

use crate::call::Entry;
use crate::engine::Engine;
use crate::row::{InTables, Row};
use crate::rows::format::raise;
use crate::rows::queue::Entry as Queued;
use crate::rows::store::{from_hex, hex, Canary, Mark, Stored, Suspect};
use crate::rows::{clear_table, AppName, Counters, FORMAT, TABLES};
use crate::state::{App, State, STORE_APP};
use crate::tx::{Times, Tx};

pub(crate) const CALLS: &[Entry] = &[
    Entry::of::<ListSetAside>(),
    Entry::of::<Release>(),
    Entry::of::<StoreStats>(),
    Entry::of::<DropApp>(),
];

/// Rows that one call deletes at most (rule 27).
const SLICE: usize = 1_000;
/// Rows that one list answers at most.
const PAGE: usize = 1_000;
/// How long one failure is remembered, in microseconds: an hour. A client
/// repeats a call for half an hour at most.
const FAILURE_KEPT: i64 = 3_600_000_000;

/// Delete rows of one table of the app, as long as there is room.
pub(crate) fn clear<R: Row>(tx: &mut Tx<'_>, room: &mut usize) -> RustvelloResult<()> {
    let mut keys: Vec<R::Key> = Vec::new();
    for row in tx.app().all::<R>() {
        if *room == 0 {
            break;
        }
        *room = room.saturating_sub(row.weight().max(1));
        keys.push(row.key());
    }
    for key in &keys {
        tx.delete::<R>(key)?;
    }
    Ok(())
}

// --- Calls that are set aside ---

/// Whether the error is a fault of the store and not a refusal that the caller
/// has to expect: a validator said no, or the call panicked.
pub(crate) fn is_fault(error: &RustvelloError) -> bool {
    matches!(error, RustvelloError::Internal { .. })
}

/// What to do with a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Trust {
    Usual,
    /// It began alone before, and nobody saw its end.
    RunAlone,
    /// `None`: until a person releases it. Else until this wall time.
    Refused(Option<i64>),
}

/// Asked before [`begin_alone`].
pub(crate) fn trust(state: &State, mark: u128, now: i64) -> Trust {
    let suspect = state
        .app(STORE_APP)
        .filter(|app| app.len::<Suspect>() > 0)
        .and_then(|app| app.get::<Suspect>(&mark.to_be_bytes()));
    match suspect {
        Some(row) if row.is_set_aside() => match row.next_try() {
            Some(at) if at <= now => Trust::RunAlone,
            until => Trust::Refused(until),
        },
        Some(row) if row.alone > 0 => Trust::RunAlone,
        _ => Trust::Usual,
    }
}

/// How many calls are refused now.
pub(crate) fn set_aside_count(state: &State) -> usize {
    state
        .app(STORE_APP)
        .map_or(0, |app| app.index().store.set_aside as usize)
}

/// How many calls failed once and are not set aside.
pub(crate) fn failures(state: &State) -> usize {
    state
        .app(STORE_APP)
        .map_or(0, |app| app.index().store.failures.len())
}

fn suspect(tx: &Tx<'_>, mark: u128, call: &str, app: Option<&str>) -> Suspect {
    let mark = mark.to_be_bytes();
    tx.get::<Suspect>(&mark).unwrap_or_else(|| Suspect {
        mark,
        call: Box::from(call),
        app: app.map(Box::from),
        failed: 0,
        alone: 0,
        why: Box::from(""),
        at: 0,
    })
}

/// Count a failure; how often it failed for this reason. At 2 it is set aside.
pub(crate) fn note_failure(
    tx: &mut Tx<'_>,
    mark: u128,
    call: &str,
    app: Option<&str>,
    why: &str,
) -> RustvelloResult<u32> {
    tx.enter_store();
    let mut row = suspect(tx, mark, call, app);
    if *row.why != *why {
        row.failed = 0;
    }
    row.failed = row.failed.saturating_add(1);
    row.why = Box::from(why);
    row.at = tx.now();
    let failed = row.failed;
    tx.put(row)?;
    Ok(failed)
}

/// The call went well after all: forget its failure.
pub(crate) fn note_success(tx: &mut Tx<'_>, mark: u128) -> RustvelloResult<()> {
    tx.enter_store();
    let mark = mark.to_be_bytes();
    if tx
        .get::<Suspect>(&mark)
        .is_some_and(|row| !row.is_set_aside())
    {
        tx.delete::<Suspect>(&mark)?;
    }
    Ok(())
}

/// Name a call that may stop the process, in a frame of its own before it runs.
pub(crate) fn begin_alone(
    tx: &mut Tx<'_>,
    mark: u128,
    call: &str,
    app: Option<&str>,
) -> RustvelloResult<()> {
    tx.enter_store();
    let mut row = suspect(tx, mark, call, app);
    row.alone = row.alone.saturating_add(1);
    row.at = tx.now();
    tx.put(row)
}

/// The call that ran alone did not stop the process.
pub(crate) fn end_alone(tx: &mut Tx<'_>, mark: u128) -> RustvelloResult<()> {
    tx.enter_store();
    let mark = mark.to_be_bytes();
    let Some(mut row) = tx.get::<Suspect>(&mark) else {
        return Ok(());
    };
    if row.failed == 0 {
        tx.delete::<Suspect>(&mark)?;
        return Ok(());
    }
    row.alone = 0;
    tx.put(row)
}

/// Failures from before this are forgotten.
fn end_of_failures(times: Times) -> (i64, Mark) {
    (times.wall.saturating_sub(FAILURE_KEPT), [0_u8; 16])
}

/// Whether a failure is that old.
pub(crate) fn has_old_failure(app: &App, times: Times) -> bool {
    let first = app.index().store.failures.first();
    first.is_some_and(|at| *at < end_of_failures(times))
}

/// Forget the calls that failed once and did not come back.
pub(crate) fn forget_failures(engine: &mut Engine) -> RustvelloResult<()> {
    let end = end_of_failures(engine.times());
    let Some(app) = engine.state.app(STORE_APP) else {
        return Ok(());
    };
    let failures = &app.index().store.failures;
    let old: Vec<Mark> = failures
        .range(..end)
        .take(SLICE)
        .map(|(_, mark)| *mark)
        .collect();
    if old.is_empty() {
        return Ok(());
    }
    engine.upkeep(|tx| {
        for mark in &old {
            tx.delete::<Suspect>(mark)?;
        }
        Ok(())
    })
}

/// A call that is refused until a person releases it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetAside {
    /// What the release command takes.
    pub hash: String,
    pub call: String,
    pub app: Option<String>,
    pub reason: String,
    /// Microseconds since 1970.
    pub at: i64,
    /// The process stopped while it ran.
    pub stopped: bool,
}

crate::call! {
    Read ListSetAside {} -> Vec<SetAside> = list_set_aside
}

fn list_set_aside(_: &ListSetAside, tx: &mut Tx<'_>) -> RustvelloResult<Vec<SetAside>> {
    let list = tx
        .app()
        .all::<Suspect>()
        .filter(Suspect::is_set_aside)
        .take(PAGE)
        .map(|row| SetAside {
            stopped: row.stops(),
            reason: if row.stops() {
                format!("the process stopped {} times while it ran", row.alone)
            } else {
                row.why.into()
            },
            hash: hex(&row.mark),
            call: row.call.into(),
            app: row.app.map(Into::into),
            at: row.at,
        });
    Ok(list.collect())
}

crate::call! {
    /// Let a call run again. `false`: there is no such call.
    Write Release { hash: String } -> bool = release
}

fn release(call: &Release, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    match from_hex(&call.hash) {
        Some(mark) => tx.delete::<Suspect>(&mark),
        None => Ok(false),
    }
}

// --- Numbers ---

/// What a store holds, for people.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreStatsAnswer {
    pub format: u32,
    /// The first one, without a name, is the store itself.
    pub apps: Vec<AppStats>,
    /// All live rows.
    pub rows: u64,
    pub payloads: u64,
    pub payload_bytes: u64,
    /// Calls that are refused until somebody releases them.
    pub set_aside: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppStats {
    pub name: String,
    /// Tables with rows, and how many.
    pub tables: Vec<(String, u64)>,
    pub rows: u64,
    pub payloads: u64,
    pub payload_bytes: u64,
}

crate::call! {
    Read StoreStats {} -> StoreStatsAnswer = store_stats
}

fn store_stats(_: &StoreStats, tx: &mut Tx<'_>) -> RustvelloResult<StoreStatsAnswer> {
    let names = tx.app();
    let apps: Vec<AppStats> = tx.state().apps().map(|app| app_stats(names, app)).collect();
    Ok(StoreStatsAnswer {
        format: tx.state().format(),
        rows: apps.iter().map(|app| app.rows).sum(),
        payloads: apps.iter().map(|app| app.payloads).sum(),
        payload_bytes: (apps.iter().map(|app| app.payload_bytes)).fold(0, u64::wrapping_add),
        set_aside: set_aside_count(tx.state()) as u64,
        apps,
    })
}

fn app_stats(names: &App, app: &App) -> AppStats {
    let tables: Vec<(String, u64)> = app
        .sizes()
        .into_iter()
        .filter(|(_, rows)| *rows > 0)
        .map(|(table, rows)| (table.to_owned(), rows as u64))
        .collect();
    AppStats {
        name: names
            .get::<AppName>(&app.no)
            .map_or_else(String::new, |row| row.name.to_string()),
        rows: tables.iter().map(|(_, rows)| rows).sum(),
        tables,
        payloads: app.len::<Stored>() as u64,
        payload_bytes: app.index().store.payload_bytes,
    }
}

crate::call! {
    /// Delete a slice of all that an app has, how many rows; 0: nothing is left.
    /// Its number and its counters stay, so no number ever means something else.
    Write DropApp { app: String } -> u64 = drop_app
}

fn drop_app(call: &DropApp, tx: &mut Tx<'_>) -> RustvelloResult<u64> {
    let Some(no) = tx.state().app_no(&call.app) else {
        return Ok(0);
    };
    tx.enter_no(no);
    let mut room = SLICE;
    super::payloads::purge(tx, &mut room)?;
    super::cold::drop_files(tx, &mut room)?;
    // A limit stays as long as a run stands in its line.
    clear::<Queued>(tx, &mut room)?;
    // Backwards: the names come last, when no row is left that uses one. The
    // counters stay: a late answer to an old delivery must not find a new entry.
    let tables = TABLES.iter().map(|(table, _)| *table);
    for table in tables.filter(|table| *table != Counters::TABLE).rev() {
        clear_table(tx, table, &mut room)?;
    }
    tx.enter_store();
    Ok((SLICE - room) as u64)
}

// --- Only from inside the process of the writer: they are not in the list above ---

crate::call! {
    /// See that a call gets through ([`crate::keeper`]): one row, always the same.
    Write TryWrite {} -> () = try_write, asks = true
}

fn try_write(_: &TryWrite, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    tx.put(Canary { at: tx.now() })
}

crate::call! {
    /// Write rows in the newest format from now on; what happened. The writer has made
    /// sure that every other keeper can read it.
    Write RaiseFormat {} -> String = raise_format
}

fn raise_format(_: &RaiseFormat, tx: &mut Tx<'_>) -> RustvelloResult<String> {
    raise(tx, FORMAT)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rustvello_core::payload::PayloadStore;
    use rustvello_core::trigger::TriggerStore;
    use rustvello_proto::payload::{Codec, PayloadRef};
    use rustvello_proto::rate::RatePolicy;
    use rustvello_proto::trigger::TriggerRunId;

    use super::*;
    use crate::id::Id;
    use crate::memory::MemoryStore;
    use crate::rows::queue::{InLine, LineKey, Prio, Rate, Shown};
    use crate::rows::NameKind;
    use crate::tx::Times;
    use crate::{CellerPayloadStore, CellerTriggerStore, Link};

    const MARK: u128 = 77;

    fn check(store: &MemoryStore) {
        let engine = store.engine();
        engine.state.audit().unwrap();
        assert_eq!(engine.state.recount(), engine.state.hash());
    }

    /// Work in a frame of its own.
    fn frame<T>(store: &MemoryStore, work: impl FnOnce(&mut Tx<'_>) -> RustvelloResult<T>) -> T {
        let mut engine = store.engine();
        let done = engine.upkeep(work).unwrap();
        let _ = engine.end();
        done
    }

    fn fail(store: &MemoryStore, why: &str) -> u32 {
        frame(store, |tx| {
            note_failure(tx, MARK, "Finish", Some("shop"), why)
        })
    }

    fn trusted(store: &MemoryStore, now: i64) -> Trust {
        trust(&store.engine().state, MARK, now)
    }

    fn refused(store: &MemoryStore) -> bool {
        trusted(store, i64::MAX) == Trust::Refused(None)
    }

    #[tokio::test]
    async fn a_call_that_fails_twice_in_the_same_way_is_refused_until_it_is_released() {
        let store = Arc::new(MemoryStore::new());
        let link = Link::here(Arc::<MemoryStore>::clone(&store), "app");
        assert_eq!(fail(&store, "a"), 1);
        assert_eq!(fail(&store, "b"), 1, "another reason counts anew");
        assert!(!refused(&store));
        assert_eq!(failures(&store.engine().state), 1);
        assert_eq!(fail(&store, "b"), 2);
        assert!(refused(&store));
        // A success of another run of it changes nothing any more.
        frame(&store, |tx| note_success(tx, MARK));
        assert!(refused(&store));
        let list = link.store_call(ListSetAside {}).await.unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!((&*list[0].call, &*list[0].reason), ("Finish", "b"));
        assert_eq!(list[0].app.as_deref(), Some("shop"));
        assert_eq!(set_aside_count(&store.engine().state), 1);
        let hash = list[0].hash.clone();
        check(&store);
        assert!(link
            .store_call(Release { hash: hash.clone() })
            .await
            .unwrap());
        assert!(!link.store_call(Release { hash }).await.unwrap());
        assert!(!refused(&store));
        check(&store);
    }

    #[test]
    fn a_failure_is_forgotten_after_a_success_or_an_hour() {
        let store = MemoryStore::new();
        fail(&store, "a");
        frame(&store, |tx| note_success(tx, MARK));
        assert_eq!(failures(&store.engine().state), 0);
        fail(&store, "a");
        let mut engine = store.engine();
        let wall = FAILURE_KEPT + 1;
        engine.begin(None, Times { wall, store: 0 });
        forget_failures(&mut engine).unwrap();
        assert_eq!(failures(&engine.state), 0);
        engine.state.audit().unwrap();
    }

    #[test]
    fn a_call_that_stops_the_process_again_and_again_is_refused_for_a_while() {
        const MINUTE: i64 = 60_000_000;
        let store = MemoryStore::new();
        // The process ends before the end of the call is written, `times` times.
        let stops = |times: usize, now: i64| {
            for _ in 0..times {
                let mut engine = store.engine();
                let wall = Times {
                    wall: now,
                    store: 0,
                };
                engine.begin(None, wall);
                engine
                    .upkeep(|tx| begin_alone(tx, MARK, "Finish", None))
                    .unwrap();
                let _ = engine.end();
            }
        };
        stops(2, 0);
        assert_eq!(trusted(&store, 0), Trust::RunAlone, "it may be chance");
        assert_eq!(set_aside_count(&store.engine().state), 0);
        frame(&store, |tx| end_alone(tx, MARK));
        assert_eq!(trusted(&store, 0), Trust::Usual, "it ended");

        // A failure from before is still counted, and forgotten like any other.
        fail(&store, "a");
        stops(1, 0);
        frame(&store, |tx| end_alone(tx, MARK));
        assert_eq!(failures(&store.engine().state), 1);

        stops(3, 0);
        assert_eq!(trusted(&store, 0), Trust::Refused(Some(MINUTE)));
        assert_eq!(set_aside_count(&store.engine().state), 1);
        assert_eq!(trusted(&store, MINUTE), Trust::RunAlone, "without a person");
        stops(1, MINUTE);
        assert_eq!(trusted(&store, MINUTE), Trust::Refused(Some(3 * MINUTE)));
        stops(200, 0);
        assert_eq!(trusted(&store, 0), Trust::Refused(Some(60 * MINUTE)));
        frame(&store, |tx| end_alone(tx, MARK));
        assert_eq!(set_aside_count(&store.engine().state), 0);
        check(&store);
    }

    #[test]
    fn an_expected_refusal_is_no_fault() {
        assert!(!is_fault(&RustvelloError::state_backend("no such run")));
        assert!(!is_fault(&RustvelloError::connection_err("again")));
        let message = String::new();
        assert!(is_fault(&RustvelloError::Internal { message }));
    }

    /// A run in the line of a rate limit; the limit cannot go before it.
    fn put_in_line(tx: &mut Tx<'_>) -> RustvelloResult<()> {
        let at = LineKey {
            task: Arc::from("shop.pay"),
            key: Arc::from(""),
        };
        let (rate, no) = (tx.next_seq()?, tx.next_seq()?);
        tx.put(Rate {
            at,
            no: rate,
            label: Box::from("pay"),
            policy: RatePolicy::new("10/s".parse().unwrap(), None).unwrap(),
            next_at: 0,
            called: 0,
            waiting: 1,
        })?;
        let queue = tx.sym(NameKind::Queue, "default")?;
        tx.put(Queued {
            no,
            run: Id::new("run-1"),
            task: None,
            lang: 0,
            queue,
            priority: Prio::new(0.0),
            delivered: 0,
            shown: Shown::Waiting,
            line: Some(Box::new(InLine {
                rate,
                since: 0,
                called: None,
            })),
        })
    }

    #[tokio::test]
    async fn dropping_an_app_leaves_the_others_and_no_file() {
        let store = Arc::new(MemoryStore::new());
        let link = |app| Link::here(Arc::<MemoryStore>::clone(&store), app);
        let meta = |bytes: &[u8]| PayloadRef {
            digest: "key".to_owned(),
            size: bytes.len() as u64,
            stored_size: bytes.len() as u64,
            codec: Codec::None,
        };
        for app in ["shop", "blog"] {
            let payloads = CellerPayloadStore::new(link(app));
            let bytes = app.as_bytes();
            payloads.put(&meta(bytes), bytes).await.unwrap();
            payloads.hold("run", &["key".to_owned()]).await.unwrap();
            let triggers = CellerTriggerStore::new(link(app));
            for n in 0..SLICE + 5 {
                let run = TriggerRunId::from(format!("run-{n}"));
                triggers.claim_trigger_run(&run).await.unwrap();
            }
            frame(&store, |tx| {
                tx.enter(app)?;
                put_in_line(tx)
            });
        }
        let shop = link("shop");
        let before = shop.store_call(StoreStats {}).await.unwrap();
        assert_eq!(before.payloads, 2);
        assert_eq!(before.apps.len(), 3);

        let mut dropped = 0;
        loop {
            let app = "shop".to_owned();
            let slice = shop.store_call(DropApp { app }).await.unwrap();
            assert!(slice <= SLICE as u64);
            dropped += slice;
            if slice == 0 {
                break;
            }
        }
        let after = shop.store_call(StoreStats {}).await.unwrap();
        assert_eq!(after.rows, before.rows - dropped);
        let name = |stats: &StoreStatsAnswer, app: &str| {
            let app = stats.apps.iter().find(|stats| stats.name == app);
            app.cloned().unwrap()
        };
        assert_eq!(name(&after, "shop").tables, [("counters".to_owned(), 1)]);
        assert_eq!(name(&after, "blog"), name(&before, "blog"));
        assert_eq!(after.payload_bytes, 4);
        check(&store);
        let blog = CellerPayloadStore::new(link("blog"));
        assert_eq!(blog.get("key").await.unwrap().bytes, b"blog");
        let app = "never".to_owned();
        assert_eq!(shop.store_call(DropApp { app }).await.unwrap(), 0);
    }
}
