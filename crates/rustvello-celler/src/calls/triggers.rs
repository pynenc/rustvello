//! Conditions, triggers, events and firings.
//!
//! A condition that came true is a row until an evaluation uses it. Claiming the
//! firings, writing their records and using up the conditions is one call, so a
//! condition is used exactly once ([`TriggerStore::atomic_trigger_claims`]).

// Every call has a function of the same shape, also one that cannot fail.
#![allow(clippy::unnecessary_wraps)]

use std::cmp::Reverse;
use std::collections::btree_set::Range;
use std::collections::{BTreeSet, HashSet};
use std::iter::{Peekable, Rev};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::failpoints::boundary;
use rustvello_core::page::{
    EventCursor, EventFilter, Page, PageSize, TriggerRunCursor, TriggerRunFilter,
};
use rustvello_core::trigger::{ReportNote, TriggerStore};
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::trigger::{
    ConditionId, EventRecord, TriggerCondition, TriggerDefinitionDTO, TriggerDefinitionId,
    TriggerRunId, TriggerRunRecord, ValidCondition,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::store::clear;
use crate::body::{Body, Files};
use crate::call::{Entry, Reply};
use crate::id::{micros, time, Id};
use crate::link::Link;
use crate::rows::store::{mark, Mark};
use crate::rows::trigger::{
    class, Condition, Consumed, CronLast, Event, EventKey, Firing, FiringKey, Note, Trigger, Valid,
};
use crate::rows::NameKind;
use crate::state::App;
use crate::tx::Tx;

pub(crate) const CALLS: &[Entry] = &[
    Entry::of::<SaveCondition>(),
    Entry::of::<GetCondition>(),
    Entry::of::<ListConditions>(),
    Entry::of::<SaveTrigger>(),
    Entry::of::<GetTrigger>(),
    Entry::of::<TriggersOf>(),
    Entry::of::<RemoveTriggers>(),
    Entry::of::<RecordValid>(),
    Entry::of::<Satisfied>(),
    Entry::of::<ValidConditions>(),
    Entry::of::<UseConditions>(),
    Entry::of::<ForgetConsumed>(),
    Entry::of::<NoteReport>(),
    Entry::of::<ClearReport>(),
    Entry::of::<OpenReports>(),
    Entry::of::<LastCron>(),
    Entry::of::<SaveCron>(),
    Entry::of::<ClaimFiring>(),
    Entry::of::<ClaimFirings>(),
    Entry::of::<SaveFiring>(),
    Entry::of::<GetFiring>(),
    Entry::of::<PendingFirings>(),
    Entry::of::<Firings>(),
    Entry::of::<SaveEvent>(),
    Entry::of::<GetEvent>(),
    Entry::of::<Events>(),
    Entry::of::<ForgetEvents>(),
    Entry::of::<PurgeTriggers>(),
];

/// Rows that one call answers or deletes at most (rule 27).
const SLICE: usize = 1_000;

/// Entries of an index that one call looks at to find its answer.
const STEPS: usize = 10_000;

/// A list ends early when its texts are larger than this.
const MUCH: usize = 4 * 1024 * 1024;

// --- Conditions and triggers ---

crate::call! {
    Write SaveCondition {
        id: String,
        json: String,
        tasks: Vec<TaskId>,
        code: Option<String>,
        cron: bool,
    } -> () = save_condition
}

fn save_condition(call: &SaveCondition, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let mut tasks = Vec::with_capacity(call.tasks.len());
    for task in &call.tasks {
        tasks.push(tx.task(task)?);
    }
    tx.put(Condition {
        id: Arc::from(&*call.id),
        json: Arc::from(&*call.json),
        tasks,
        code: call.code.as_deref().map(Arc::from),
        cron: call.cron,
    })
}

crate::call! {
    Read GetCondition { id: String } -> Option<String> = get_condition
}

fn get_condition(call: &GetCondition, tx: &mut Tx<'_>) -> RustvelloResult<Option<String>> {
    let row = tx.get::<Condition>(&Arc::from(&*call.id));
    Ok(row.map(|row| row.json.to_string()))
}

/// Which conditions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum Which {
    All,
    Cron,
    Event(String),
    Task(TaskId),
}

crate::call! {
    /// Conditions as id and JSON, in the order of the ids, after `after`. Asked for the
    /// task of a run at each change of its status: the usual answer is "none", with one
    /// look into an index, and it waits for changes of conditions only.
    Read ListConditions { which: Which, after: Option<String> } -> Vec<(String, String)> = list_conditions
}

/// The entries of an index that begin with `first`, after the one with `after`.
fn under<'a, K: Ord + Clone + 'a>(
    set: &'a BTreeSet<(K, Arc<str>)>,
    first: K,
    after: Option<&'a str>,
) -> impl Iterator<Item = &'a Arc<str>> + 'a {
    let from: (K, Arc<str>) = (first.clone(), Arc::from(after.unwrap_or_default()));
    set.range(from..)
        .take_while(move |(found, _)| *found == first)
        .map(|(_, id)| id)
        .filter(move |id| after != Some(&***id))
}

fn list_conditions(
    call: &ListConditions,
    tx: &mut Tx<'_>,
) -> RustvelloResult<Vec<(String, String)>> {
    let app = tx.table::<Condition>();
    let index = &app.index().trigger;
    let after = call.after.as_deref();
    let ids: Vec<Arc<str>> = match &call.which {
        Which::All => {
            let from: Arc<str> = Arc::from(after.unwrap_or_default());
            let rows = app.range::<Condition>(from..).map(|row| row.id);
            rows.filter(|id| after != Some(&**id)).take(SLICE).collect()
        }
        Which::Cron => {
            let from: Arc<str> = Arc::from(after.unwrap_or_default());
            let ids = index.cron_conditions.range(from..).map(Arc::clone);
            ids.filter(|id| after != Some(&**id)).take(SLICE).collect()
        }
        Which::Event(code) => under(&index.conditions_by_code, Arc::from(&**code), after)
            .take(SLICE)
            .map(Arc::clone)
            .collect(),
        Which::Task(task) => tx
            .task_of(task)
            .into_iter()
            .flat_map(|task| under(&index.conditions_by_task, task, after))
            .take(SLICE)
            .map(Arc::clone)
            .collect(),
    };
    Ok(ids
        .iter()
        .filter_map(|id| app.get::<Condition>(id))
        .map(|row| (row.id.to_string(), row.json.to_string()))
        .collect())
}

crate::call! {
    Write SaveTrigger {
        id: String,
        json: String,
        task: TaskId,
        conditions: Vec<String>,
    } -> () = save_trigger
}

fn save_trigger(call: &SaveTrigger, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let task = tx.task(&call.task)?;
    tx.put(Trigger {
        id: Arc::from(&*call.id),
        json: Arc::from(&*call.json),
        task,
        conditions: call.conditions.iter().map(|id| Arc::from(&**id)).collect(),
    })
}

crate::call! {
    Read GetTrigger { id: String } -> Option<String> = get_trigger
}

fn get_trigger(call: &GetTrigger, tx: &mut Tx<'_>) -> RustvelloResult<Option<String>> {
    let row = tx.get::<Trigger>(&Arc::from(&*call.id));
    Ok(row.map(|row| row.json.to_string()))
}

crate::call! {
    /// Triggers that a condition is part of, as id and JSON.
    Read TriggersOf { condition: String, after: Option<String> } -> Vec<(String, String)> = triggers_of
}

fn triggers_of(call: &TriggersOf, tx: &mut Tx<'_>) -> RustvelloResult<Vec<(String, String)>> {
    let app = tx.table::<Trigger>();
    let set = &app.index().trigger.triggers_by_condition;
    Ok(
        under(set, Arc::from(&*call.condition), call.after.as_deref())
            .take(SLICE)
            .filter_map(|id| app.get::<Trigger>(id))
            .map(|row| (row.id.to_string(), row.json.to_string()))
            .collect(),
    )
}

crate::call! {
    Write RemoveTriggers { task: TaskId } -> u32 = remove_triggers
}

fn remove_triggers(call: &RemoveTriggers, tx: &mut Tx<'_>) -> RustvelloResult<u32> {
    let app = tx.app();
    let ids: Vec<Arc<str>> = app
        .task_sym(&call.task)
        .into_iter()
        .flat_map(|task| under(&app.index().trigger.triggers_by_task, task, None))
        .map(Arc::clone)
        .collect();
    for id in &ids {
        tx.delete::<Trigger>(id)?;
    }
    Ok(u32::try_from(ids.len()).unwrap_or(u32::MAX))
}

// --- Conditions that came true ---

crate::call! {
    Write RecordValid { id: String, condition: String, context: String } -> () = record_valid
}

fn record_valid(call: &RecordValid, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let id: Arc<str> = Arc::from(&*call.id);
    // The same id again changes nothing, used or not.
    if tx.has::<Valid>(&id) || tx.has::<Consumed>(&mark(&id)) {
        return Ok(());
    }
    let context = tx.put_body(call.context.as_bytes())?;
    tx.put(Valid {
        id,
        condition: Arc::from(&*call.condition),
        context,
    })
}

crate::call! {
    /// Conditions that have a pending valid one, by id, with one look for each.
    Read Satisfied { after: Option<String>, size: PageSize } -> Page<String, String> = satisfied
}

fn satisfied(call: &Satisfied, tx: &mut Tx<'_>) -> RustvelloResult<Page<String, String>> {
    let valid = &tx.table::<Valid>().index().trigger.valid;
    // The first text after another one is that text with a zero byte behind it.
    let behind = |id: &str| -> Arc<str> { Arc::from(format!("{id}\0")) };
    let nothing: Arc<str> = Arc::from("");
    let mut from = call.after.as_deref().map_or(Arc::clone(&nothing), behind);
    let mut found = Vec::new();
    while found.len() < call.size.and_one() {
        let Some((condition, _)) = valid.range((from, Arc::clone(&nothing))..).next() else {
            break;
        };
        found.push(condition.to_string());
        from = behind(condition);
    }
    Ok(Page::of(found, call.size, String::clone))
}

/// Ids of conditions that came true with their contexts as JSON.
type ValidTexts = Page<(String, String), String>;

crate::call! {
    /// The pending valid ones of one condition, by their id. Fewer than asked for when
    /// their contexts are large.
    Read ValidConditions {
        condition: String,
        after: Option<String>,
        size: PageSize,
    } -> ValidTexts = valid_conditions
}

fn valid_conditions(call: &ValidConditions, tx: &mut Tx<'_>) -> RustvelloResult<Reply<ValidTexts>> {
    let app = tx.table::<Valid>();
    let condition: Arc<str> = Arc::from(&*call.condition);
    let ids = under(&app.index().trigger.valid, condition, call.after.as_deref());
    let (mut rows, mut bytes, mut next) = (Vec::<Valid>::new(), 0, None);
    for row in ids.filter_map(|id| app.get::<Valid>(id)) {
        if rows.len() == call.size.get() || bytes >= MUCH {
            next = rows.last().map(|last| last.id.to_string());
            break;
        }
        bytes += length(&row.context);
        rows.push(row);
    }
    Ok(Reply::later(move |files| {
        let texts = rows.iter().map(|row| {
            let context = text_of(files, &row.context)?;
            Ok((row.id.to_string(), context))
        });
        let items = texts.collect::<RustvelloResult<_>>()?;
        Ok(Page { items, next })
    }))
}

crate::call! {
    Write UseConditions { ids: Vec<String> } -> () = use_conditions
}

fn use_conditions(call: &UseConditions, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    consume(tx, &call.ids)
}

/// Delete conditions that came true and remember that they were used.
fn consume(tx: &mut Tx<'_>, ids: &[String]) -> RustvelloResult<()> {
    let at = tx.now();
    for id in ids {
        if tx.delete::<Valid>(&Arc::from(&**id))? {
            tx.put(Consumed { mark: mark(id), at })?;
        }
    }
    Ok(())
}

crate::call! {
    /// Forget a slice of the conditions used before `before`; how many. Fewer
    /// than [`SLICE`]: these were the last ones.
    Write ForgetConsumed { before: i64 } -> u64 = forget_consumed, asks = true
}

fn forget_consumed(call: &ForgetConsumed, tx: &mut Tx<'_>) -> RustvelloResult<u64> {
    let consumed = &tx.app().index().trigger.consumed;
    let old: Vec<Mark> = consumed
        .range(..(call.before, [0_u8; 16]))
        .take(SLICE)
        .map(|(_, mark)| *mark)
        .collect();
    for mark in &old {
        tx.delete::<Consumed>(mark)?;
    }
    Ok(old.len() as u64)
}

// --- Notes of changes to report ---

crate::call! {
    Write NoteReport { id: String, at: i64, json: String } -> () = note_report
}

fn note_report(call: &NoteReport, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let json = tx.put_body(call.json.as_bytes())?;
    tx.put(Note {
        id: Arc::from(&*call.id),
        at: call.at,
        json,
    })
}

crate::call! {
    Write ClearReport { id: String } -> () = clear_report
}

fn clear_report(call: &ClearReport, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    tx.delete::<Note>(&Arc::from(&*call.id))?;
    Ok(())
}

/// How many entries a slice passes over, up to `passes`, and at which one it ends.
/// When there are more to pass over, it takes none: the next slice goes on.
fn visits(skip: usize, passes: usize, take: usize, most: usize) -> (usize, usize) {
    if skip > passes {
        return (passes, passes);
    }
    (skip, skip + take.min(most))
}

/// Time and id of a note.
type NotePlace = (i64, String);

/// Notes as JSON, how many were passed over, and the place to go on after.
type Notes = (Vec<String>, u64, Option<NotePlace>);

crate::call! {
    /// Notes by age.
    Read OpenReports {
        before: i64,
        after: Option<NotePlace>,
        skip: u64,
        limit: u64,
    } -> Notes = open_reports
}

fn open_reports(call: &OpenReports, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Notes>> {
    let app = tx.table::<Note>();
    let from: (i64, Arc<str>) = call
        .after
        .as_ref()
        .map_or((i64::MIN, Arc::from("")), |(at, id)| {
            (*at, Arc::from(&**id))
        });
    let number = |n: u64| usize::try_from(n).unwrap_or(usize::MAX);
    let (skip, want) = visits(number(call.skip), STEPS, number(call.limit), SLICE);
    let places: Vec<&(i64, Arc<str>)> = app
        .index()
        .trigger
        .notes
        .range(from.clone()..)
        .filter(|place| call.after.is_none() || **place != from)
        .take_while(|(at, _)| *at <= call.before)
        .take(want)
        .collect();
    let next = places.last().filter(|_| places.len() == want);
    let next = next.map(|(at, id)| (*at, id.to_string()));
    let skipped = skip.min(places.len());
    let rows: Vec<Note> = places[skipped..]
        .iter()
        .filter_map(|(_, id)| app.get(id))
        .collect();
    Ok(Reply::later(move |files| {
        let texts = rows.iter().map(|row| text_of(files, &row.json));
        let texts = texts.collect::<RustvelloResult<_>>()?;
        Ok((texts, skipped as u64, next))
    }))
}

// --- Cron ---

crate::call! {
    Read LastCron { condition: String } -> Option<i64> = last_cron
}

fn last_cron(call: &LastCron, tx: &mut Tx<'_>) -> RustvelloResult<Option<i64>> {
    let row = tx.get::<CronLast>(&Arc::from(&*call.condition));
    Ok(row.map(|row| row.at))
}

crate::call! {
    /// Set the last time if it still is `expected`.
    Write SaveCron { condition: String, at: i64, expected: Option<i64> } -> bool = save_cron
}

fn save_cron(call: &SaveCron, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    let condition: Arc<str> = Arc::from(&*call.condition);
    let last = tx.get::<CronLast>(&condition).map(|row| row.at);
    if last != call.expected {
        return Ok(false);
    }
    tx.put(CronLast {
        condition,
        at: call.at,
    })?;
    Ok(true)
}

// --- Firings ---

/// A `TriggerRunRecord` as the store needs it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct NewFiring {
    id: String,
    at: i64,
    pending: bool,
    started: Option<Id>,
    events: Vec<Id>,
    sources: Vec<Id>,
    record: String,
}

impl NewFiring {
    fn new(run: &TriggerRunRecord) -> RustvelloResult<Self> {
        Ok(Self {
            id: run.trigger_run_id.to_string(),
            at: micros(run.claimed_at),
            pending: run.is_pending(),
            started: run.triggered_invocation_id.as_ref().map(Id::from),
            events: run.event_ids().into_iter().map(Id::new).collect(),
            sources: run
                .source_invocation_ids()
                .into_iter()
                .map(Id::from)
                .collect(),
            record: json(run)?,
        })
    }
}

fn save(tx: &mut Tx<'_>, new: &NewFiring, claimed: bool) -> RustvelloResult<()> {
    let record = tx.put_body(new.record.as_bytes())?;
    tx.put(Firing {
        mark: mark(&new.id),
        claimed,
        at: new.at,
        pending: new.pending,
        started: new.started.clone(),
        events: new.events.clone(),
        sources: new.sources.clone(),
        record: Some(record),
    })
}

crate::call! {
    /// Whether this is the first claim.
    Write ClaimFiring { id: String } -> bool = claim_firing
}

fn claim_firing(call: &ClaimFiring, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    let mark = mark(&call.id);
    let row = tx.get::<Firing>(&mark).unwrap_or(Firing {
        mark,
        claimed: false,
        at: tx.now(),
        pending: false,
        started: None,
        events: Vec::new(),
        sources: Vec::new(),
        record: None,
    });
    if row.claimed {
        return Ok(false);
    }
    tx.put(Firing {
        claimed: true,
        ..row
    })?;
    Ok(true)
}

crate::call! {
    /// Claim firings, write the records of the new ones and use up conditions.
    Write ClaimFirings { runs: Vec<NewFiring>, consumed: Vec<String> } -> Vec<bool> = claim_firings
}

fn claim_firings(call: &ClaimFirings, tx: &mut Tx<'_>) -> RustvelloResult<Vec<bool>> {
    let mut claimed = Vec::with_capacity(call.runs.len());
    for run in &call.runs {
        let old = tx.get::<Firing>(&mark(&run.id));
        let first = !old.as_ref().is_some_and(|row| row.claimed);
        // A claim without a record is completed; a record is never set back.
        if first || old.is_none_or(|row| row.record.is_none()) {
            save(tx, run, true)?;
        }
        claimed.push(first);
    }
    consume(tx, &call.consumed)?;
    Ok(claimed)
}

crate::call! {
    Write SaveFiring { run: NewFiring } -> () = save_firing
}

fn save_firing(call: &SaveFiring, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let old = tx.get::<Firing>(&mark(&call.run.id));
    save(tx, &call.run, old.is_some_and(|row| row.claimed))
}

crate::call! {
    Read GetFiring { id: String } -> Option<String> = get_firing
}

fn get_firing(call: &GetFiring, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Option<String>>> {
    let row = tx.get::<Firing>(&mark(&call.id));
    let record = row.and_then(|row| row.record);
    Ok(Reply::later(move |files| {
        record.map(|record| text_of(files, &record)).transpose()
    }))
}

crate::call! {
    /// Firings whose run is not queued yet, oldest claim first, and the place
    /// of the last one when there may be more.
    Read PendingFirings { after: Option<(i64, Mark)>, limit: u64 } -> Texts<(i64, Mark)> = pending_firings
}

fn pending_firings(
    call: &PendingFirings,
    tx: &mut Tx<'_>,
) -> RustvelloResult<Reply<Texts<(i64, Mark)>>> {
    let app = tx.table::<Firing>();
    let mut page = Pick::new(call.limit);
    let (at, mark) = call.after.unwrap_or((i64::MIN, [0; 16]));
    let any = FiringKey::Any(true);
    let pending = (any, at, mark)..=(any, i64::MAX, [u8::MAX; 16]);
    for (_, at, mark) in app.index().trigger.firings.range(pending) {
        let place = (*at, *mark);
        if call.after == Some(place) {
            continue;
        }
        let record = app.get::<Firing>(mark).and_then(|row| row.record);
        if page.take(record, &place) {
            break;
        }
    }
    Ok(page.reply())
}

// --- Lists, newest first ---

/// Texts of a list, and where to go on when there may be more.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Texts<P> {
    texts: Vec<String>,
    next: Option<P>,
}

/// A page while its rows are looked for.
struct Pick<P> {
    bodies: Vec<Body>,
    size: usize,
    steps: usize,
    limit: usize,
    next: Option<P>,
}

impl<P: Clone + Send + 'static> Pick<P> {
    fn new(limit: u64) -> Self {
        Self {
            bodies: Vec::new(),
            size: 0,
            steps: 0,
            limit: usize::try_from(limit).unwrap_or(SLICE).min(SLICE),
            next: None,
        }
    }

    /// Look at the entry at `place`, which may have nothing for the page.
    /// `true`: this call did enough.
    fn take(&mut self, body: Option<Body>, place: &P) -> bool {
        self.steps += 1;
        if let Some(body) = body {
            self.size += length(&body);
            self.bodies.push(body);
        }
        let enough = self.bodies.len() >= self.limit || self.size >= MUCH || self.steps >= STEPS;
        if enough {
            self.next = Some(place.clone());
        }
        enough
    }

    fn reply(self) -> Reply<Texts<P>> {
        Reply::later(move |files| {
            let texts = self.bodies.iter().map(|body| text_of(files, body));
            Ok(Texts {
                texts: texts.collect::<RustvelloResult<_>>()?,
                next: self.next,
            })
        })
    }
}

type Backward<'a, K, T> = Peekable<Rev<Range<'a, (K, i64, T)>>>;

/// Entries of an index by time under several keys, the newest first.
struct Newest<'a, K, T> {
    parts: Vec<Backward<'a, K, T>>,
}

impl<'a, K: Ord + Copy, T: Ord + Clone> Newest<'a, K, T> {
    /// From `start` to `end`, both included, but before `after` when the pages
    /// before ended there. `least` is the smallest `T`.
    fn new(
        set: &'a BTreeSet<(K, i64, T)>,
        keys: impl IntoIterator<Item = K>,
        (start, end): (Option<i64>, Option<i64>),
        after: Option<&(i64, T)>,
        least: &T,
    ) -> Self {
        let start = start.unwrap_or(i64::MIN);
        let end = end.map_or(i64::MAX, |end| end.saturating_add(1));
        let end = (end, least.clone());
        let last = after.map_or(end.clone(), |after| end.min(after.clone()));
        let parts = keys
            .into_iter()
            .filter(|_| (start, least) <= (last.0, &last.1))
            .map(|key| {
                let from = (key, start, least.clone());
                let to = (key, last.0, last.1.clone());
                set.range(from..to).rev().peekable()
            })
            .collect();
        Self { parts }
    }
}

impl<K: Ord + Copy, T: Ord + Clone> Iterator for Newest<'_, K, T> {
    type Item = (i64, T);
    fn next(&mut self) -> Option<(i64, T)> {
        let newest = self
            .parts
            .iter_mut()
            .enumerate()
            .filter_map(|(n, part)| part.peek().map(|(_, at, id)| (*at, id, n)))
            .max()?;
        let part = newest.2;
        self.parts[part].next().map(|(_, at, id)| (*at, id.clone()))
    }
}

crate::call! {
    Read Firings {
        event: Option<String>,
        source: Option<Id>,
        started: Option<Id>,
        start: Option<i64>,
        end: Option<i64>,
        after: Option<(i64, Mark)>,
        limit: u64,
    } -> Texts<(i64, Mark)> = firings
}

fn firings(call: &Firings, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Texts<(i64, Mark)>>> {
    let app = tx.app();
    let event = call.event.as_deref().map(Id::new);
    // The one that fits the fewest leads; the row is asked about the others.
    let keys = if let Some(run) = &call.started {
        vec![FiringKey::Started(run.short())]
    } else if let Some(event) = &event {
        vec![FiringKey::Event(event.short())]
    } else if let Some(run) = &call.source {
        vec![FiringKey::Source(run.short())]
    } else {
        vec![FiringKey::Any(false), FiringKey::Any(true)]
    };
    let fits = |row: &Firing| {
        event.as_ref().is_none_or(|id| row.events.contains(id))
            && call
                .source
                .as_ref()
                .is_none_or(|id| row.sources.contains(id))
            && (call.started.is_none() || row.started == call.started)
    };
    let mut page = Pick::new(call.limit);
    let time = (call.start, call.end);
    let set = &app.index().trigger.firings;
    for place in Newest::new(set, keys, time, call.after.as_ref(), &[0; 16]) {
        let row = app.get::<Firing>(&place.1).filter(fits);
        if page.take(row.and_then(|row| row.record), &place) {
            break;
        }
    }
    Ok(page.reply())
}

// --- Events ---

crate::call! {
    Write SaveEvent {
        id: String,
        code: String,
        at: i64,
        matched: bool,
        triggered: bool,
        emitter: Option<Id>,
        record: String,
    } -> () = save_event
}

fn save_event(call: &SaveEvent, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let code = tx.sym(NameKind::Word, &call.code)?;
    let record = tx.put_body(call.record.as_bytes())?;
    tx.put(Event {
        id: Id::new(&call.id),
        code,
        at: call.at,
        matched: call.matched,
        triggered: call.triggered,
        emitter: call.emitter.clone(),
        record,
    })
}

crate::call! {
    Read GetEvent { id: String } -> Option<String> = get_event
}

fn get_event(call: &GetEvent, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Option<String>>> {
    let row = tx.get::<Event>(&Id::new(&call.id));
    Ok(Reply::later(move |files| {
        row.map(|row| text_of(files, &row.record)).transpose()
    }))
}

crate::call! {
    Read Events {
        code: Option<String>,
        emitter: Option<Id>,
        start: Option<i64>,
        end: Option<i64>,
        matched: Option<bool>,
        triggered: Option<bool>,
        after: Option<(i64, Id)>,
        limit: u64,
    } -> Texts<(i64, Id)> = events
}

fn events(call: &Events, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Texts<(i64, Id)>>> {
    let app = tx.app();
    let mut page = Pick::new(call.limit);
    let code = match &call.code {
        Some(code) => match app.sym(NameKind::Word, code) {
            Some(code) => Some(code),
            // Never emitted.
            None => return Ok(page.reply()),
        },
        None => None,
    };
    let classes = [false, true]
        .into_iter()
        .filter(|matched| call.matched.is_none_or(|only| only == *matched))
        .flat_map(|matched| [(matched, false), (matched, true)])
        .filter(|(_, triggered)| call.triggered.is_none_or(|only| only == *triggered))
        .map(|(matched, triggered)| class(matched, triggered));
    let keys: Vec<EventKey> = match (&call.emitter, code) {
        (Some(run), _) => vec![EventKey::Emitter(run.short())],
        (None, Some(code)) => classes.map(|class| EventKey::Code(code, class)).collect(),
        (None, None) => classes.map(EventKey::Any).collect(),
    };
    let fits = |row: &Event| {
        call.emitter.is_none()
            || row.emitter == call.emitter
                && code.is_none_or(|code| code == row.code)
                && call.matched.is_none_or(|matched| matched == row.matched)
                && call
                    .triggered
                    .is_none_or(|triggered| triggered == row.triggered)
    };
    let time = (call.start, call.end);
    let set = &app.index().trigger.events;
    for place in Newest::new(set, keys, time, call.after.as_ref(), &Id::first()) {
        let row = app.get::<Event>(&place.1).filter(fits);
        if page.take(row.map(|row| row.record), &place) {
            break;
        }
    }
    Ok(page.reply())
}

crate::call! {
    /// Delete events and firings from before `before`, at most `limit` and a slice; how
    /// many. A firing that is pending stays.
    Write ForgetEvents { before: i64, limit: u64 } -> u64 = forget_events, asks = true
}

fn forget_events(call: &ForgetEvents, tx: &mut Tx<'_>) -> RustvelloResult<u64> {
    let room = usize::try_from(call.limit).unwrap_or(SLICE).min(SLICE);
    let index = &tx.app().index().trigger;
    let events: Vec<Id> = every_event()
        .flat_map(|key| older(&index.events, key, call.before, Id::first()))
        .map(|(_, _, id)| id.clone())
        .take(room)
        .collect();
    let firings: Vec<Mark> = older(&index.firings, FiringKey::Any(false), call.before, [0; 16])
        .map(|(_, _, mark)| *mark)
        .take(room - events.len())
        .collect();
    for id in &events {
        tx.delete::<Event>(id)?;
    }
    for mark in &firings {
        tx.delete::<Firing>(mark)?;
    }
    Ok((events.len() + firings.len()) as u64)
}

/// The keys under which an index has all events.
fn every_event() -> impl Iterator<Item = EventKey> {
    let all = [(false, false), (false, true), (true, false), (true, true)];
    all.into_iter()
        .map(|(matched, triggered)| EventKey::Any(class(matched, triggered)))
}

/// Entries of an index under a key, from before `before`, the oldest first. `least` is
/// the smallest `T`.
fn older<K: Ord + Copy, T: Ord + Clone>(
    set: &BTreeSet<(K, i64, T)>,
    key: K,
    before: i64,
    least: T,
) -> Range<'_, (K, i64, T)> {
    set.range((key, i64::MIN, least.clone())..(key, before, least))
}

// --- Their share of the memory (shares.rs) ---

/// What events, firings and used conditions take.
pub(super) fn memory(app: &App) -> u64 {
    app.memory_of::<Event>() + app.memory_of::<Firing>() + app.memory_of::<Consumed>()
}

/// Remove the oldest event, firing or used condition from before `before`. How many rows
/// went. A firing that is pending stays: its run is still to be queued.
pub(super) fn forget_oldest(tx: &mut Tx<'_>, before: i64) -> RustvelloResult<usize> {
    enum Old {
        Event(Id),
        Firing(Mark),
        Used(Mark),
    }
    let index = &tx.app().index().trigger;
    let event = every_event()
        .filter_map(|key| older(&index.events, key, before, Id::first()).next())
        .map(|(_, at, id)| (*at, Old::Event(id.clone())));
    let firing = older(&index.firings, FiringKey::Any(false), before, [0; 16]).next();
    let firing = firing.map(|(_, at, mark)| (*at, Old::Firing(*mark)));
    let used = index.consumed.first().filter(|(at, _)| *at < before);
    let used = used.map(|(at, mark)| (*at, Old::Used(*mark)));
    let oldest = event.chain(firing).chain(used).min_by_key(|(at, _)| *at);
    let gone = match oldest {
        Some((_, Old::Event(id))) => tx.delete::<Event>(&id)?,
        Some((_, Old::Firing(mark))) => tx.delete::<Firing>(&mark)?,
        Some((_, Old::Used(mark))) => tx.delete::<Consumed>(&mark)?,
        None => false,
    };
    Ok(usize::from(gone))
}

crate::call! {
    /// Delete a slice of everything about triggers. `true`: more may be left.
    Write PurgeTriggers {} -> bool = purge_triggers
}

fn purge_triggers(_: &PurgeTriggers, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    let mut room = SLICE;
    clear::<Firing>(tx, &mut room)?;
    clear::<Event>(tx, &mut room)?;
    clear::<CronLast>(tx, &mut room)?;
    clear::<Valid>(tx, &mut room)?;
    clear::<Consumed>(tx, &mut room)?;
    clear::<Note>(tx, &mut room)?;
    clear::<Trigger>(tx, &mut room)?;
    clear::<Condition>(tx, &mut room)?;
    Ok(room == 0)
}

// --- Texts ---

pub(super) fn length(body: &Body) -> usize {
    match body {
        Body::Here(bytes) => bytes.len(),
        Body::There(at) => at.length as usize,
    }
}

fn text_of(files: &dyn Files, body: &Body) -> RustvelloResult<String> {
    String::from_utf8(files.body(body)?.into())
        .map_err(|error| RustvelloError::payload_corrupt(format!("a stored text: {error}")))
}

fn json<T: Serialize>(value: &T) -> RustvelloResult<String> {
    serde_json::to_string(value).map_err(|error| not_json(&error))
}

fn from_json<T: DeserializeOwned>(text: &str) -> RustvelloResult<T> {
    serde_json::from_str(text).map_err(|error| not_json(&error))
}

fn not_json(error: &serde_json::Error) -> RustvelloError {
    RustvelloError::Serialization {
        message: error.to_string(),
    }
}

// --- The adapter ---

/// Triggers of one app.
#[derive(Clone)]
pub struct CellerTriggerStore {
    link: Link,
}

impl CellerTriggerStore {
    pub fn new(link: Link) -> Self {
        Self { link }
    }

    async fn conditions(
        &self,
        which: Which,
    ) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        let mut conditions = Vec::new();
        let mut after = None;
        loop {
            let which = which.clone();
            let page = self.link.call(ListConditions { which, after }).await?;
            for (id, text) in &page {
                conditions.push((ConditionId::from(&**id), from_json(text)?));
            }
            if page.len() < SLICE {
                return Ok(conditions);
            }
            after = page.into_iter().last().map(|(id, _)| id);
        }
    }
}

#[async_trait]
impl TriggerStore for CellerTriggerStore {
    async fn register_condition(
        &self,
        condition: &TriggerCondition,
    ) -> RustvelloResult<ConditionId> {
        let id = condition.condition_id();
        self.link
            .call(SaveCondition {
                id: id.to_string(),
                json: json(condition)?,
                tasks: condition.source_task_ids(),
                code: match condition {
                    TriggerCondition::Event(event) => Some(event.event_code.clone()),
                    _ => None,
                },
                cron: matches!(condition, TriggerCondition::Cron(_)),
            })
            .await?;
        Ok(id)
    }

    async fn get_condition(&self, id: &ConditionId) -> RustvelloResult<Option<TriggerCondition>> {
        let id = id.to_string();
        let text = self.link.call(GetCondition { id }).await?;
        text.as_deref().map(from_json).transpose()
    }

    async fn get_conditions_for_task(
        &self,
        task_id: &TaskId,
    ) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        self.conditions(Which::Task(task_id.clone())).await
    }

    async fn get_cron_conditions(&self) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        self.conditions(Which::Cron).await
    }

    async fn get_event_conditions(
        &self,
        event_code: &str,
    ) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        self.conditions(Which::Event(event_code.to_owned())).await
    }

    async fn register_trigger(&self, trigger: &TriggerDefinitionDTO) -> RustvelloResult<()> {
        // Each condition once, as a database with a key on the pair keeps them.
        let mut trigger = trigger.clone();
        let mut seen = BTreeSet::new();
        trigger
            .condition_ids
            .retain(|id| seen.insert(id.to_string()));
        self.link
            .call(SaveTrigger {
                id: trigger.trigger_id.to_string(),
                json: json(&trigger)?,
                conditions: trigger
                    .condition_ids
                    .iter()
                    .map(ToString::to_string)
                    .collect(),
                task: trigger.task_id,
            })
            .await
    }

    async fn get_trigger(
        &self,
        id: &TriggerDefinitionId,
    ) -> RustvelloResult<Option<TriggerDefinitionDTO>> {
        let id = id.to_string();
        let text = self.link.call(GetTrigger { id }).await?;
        text.as_deref().map(from_json).transpose()
    }

    async fn get_triggers_for_condition(
        &self,
        cond_id: &ConditionId,
    ) -> RustvelloResult<Vec<TriggerDefinitionDTO>> {
        let mut triggers = Vec::new();
        let mut after = None;
        loop {
            let condition = cond_id.to_string();
            let page = self.link.call(TriggersOf { condition, after }).await?;
            for (_, text) in &page {
                triggers.push(from_json(text)?);
            }
            if page.len() < SLICE {
                return Ok(triggers);
            }
            after = page.into_iter().last().map(|(id, _)| id);
        }
    }

    async fn remove_triggers_for_task(&self, task_id: &TaskId) -> RustvelloResult<u32> {
        let task = task_id.clone();
        self.link.call(RemoveTriggers { task }).await
    }

    async fn record_valid_condition(&self, vc: &ValidCondition) -> RustvelloResult<()> {
        self.link
            .call(RecordValid {
                id: vc.valid_condition_id.clone(),
                condition: vc.condition_id.to_string(),
                context: json(&vc.context)?,
            })
            .await
    }

    async fn satisfied_conditions(
        &self,
        after: Option<&ConditionId>,
        size: PageSize,
    ) -> RustvelloResult<Page<ConditionId, ConditionId>> {
        let after = after.map(ToString::to_string);
        let page = self.link.call(Satisfied { after, size }).await?;
        Ok(Page {
            items: page.items.into_iter().map(ConditionId::from).collect(),
            next: page.next.map(ConditionId::from),
        })
    }

    async fn valid_conditions(
        &self,
        condition: &ConditionId,
        after: Option<&str>,
        size: PageSize,
    ) -> RustvelloResult<Page<ValidCondition, String>> {
        let page = self
            .link
            .call(ValidConditions {
                condition: condition.to_string(),
                after: after.map(str::to_owned),
                size,
            })
            .await?;
        let valid = page.items.into_iter().map(|(valid_condition_id, context)| {
            Ok(ValidCondition {
                valid_condition_id,
                condition_id: condition.clone(),
                context: from_json(&context)?,
            })
        });
        Ok(Page {
            items: valid.collect::<RustvelloResult<_>>()?,
            next: page.next,
        })
    }

    async fn clear_valid_conditions(&self, ids: &[String]) -> RustvelloResult<()> {
        for ids in ids.chunks(SLICE) {
            self.link.call(UseConditions { ids: ids.to_vec() }).await?;
        }
        Ok(())
    }

    async fn forget_consumed_conditions(
        &self,
        consumed_before: DateTime<Utc>,
    ) -> RustvelloResult<u64> {
        let before = micros(consumed_before);
        let mut forgotten = 0;
        loop {
            let slice = self.link.call(ForgetConsumed { before }).await?;
            forgotten += slice;
            if slice < SLICE as u64 {
                return Ok(forgotten);
            }
        }
    }

    async fn forget_events(&self, before: DateTime<Utc>, limit: usize) -> RustvelloResult<usize> {
        let before = micros(before);
        let mut forgotten = 0;
        while forgotten < limit {
            let slice = (limit - forgotten).min(SLICE);
            let call = ForgetEvents {
                before,
                limit: slice as u64,
            };
            let gone = usize::try_from(self.link.call(call).await?).unwrap_or(slice);
            forgotten += gone;
            if gone < slice {
                break;
            }
        }
        Ok(forgotten)
    }

    async fn note_report(&self, note: &ReportNote) -> RustvelloResult<()> {
        self.link
            .call(NoteReport {
                id: note.note_id.clone(),
                at: micros(note.noted_at),
                json: json(note)?,
            })
            .await
    }

    async fn clear_report(&self, note_id: &str) -> RustvelloResult<()> {
        let id = note_id.to_owned();
        self.link.call(ClearReport { id }).await
    }

    async fn open_reports(
        &self,
        noted_before: DateTime<Utc>,
        skip: usize,
        limit: usize,
    ) -> RustvelloResult<Vec<ReportNote>> {
        let mut notes = Vec::new();
        let mut skip = skip as u64;
        let mut after = None;
        while notes.len() < limit {
            let (texts, skipped, next) = self
                .link
                .call(OpenReports {
                    before: micros(noted_before),
                    after,
                    skip,
                    limit: (limit - notes.len()) as u64,
                })
                .await?;
            for text in &texts {
                notes.push(from_json(text)?);
            }
            skip = skip.saturating_sub(skipped);
            after = next;
            if after.is_none() {
                break;
            }
        }
        Ok(notes)
    }

    async fn get_last_cron_execution(
        &self,
        cond_id: &ConditionId,
    ) -> RustvelloResult<Option<DateTime<Utc>>> {
        let condition = cond_id.to_string();
        Ok(self.link.call(LastCron { condition }).await?.map(time))
    }

    async fn store_cron_execution(
        &self,
        cond_id: &ConditionId,
        time: DateTime<Utc>,
        expected_last: Option<DateTime<Utc>>,
    ) -> RustvelloResult<bool> {
        self.link
            .call(SaveCron {
                condition: cond_id.to_string(),
                at: micros(time),
                expected: expected_last.map(micros),
            })
            .await
    }

    async fn claim_trigger_run(&self, run_id: &TriggerRunId) -> RustvelloResult<bool> {
        let id = run_id.to_string();
        self.link.call(ClaimFiring { id }).await
    }

    async fn store_event(&self, event: &EventRecord) -> RustvelloResult<()> {
        self.link
            .call(SaveEvent {
                id: event.event_id.clone(),
                code: event.event_code.clone(),
                at: micros(event.timestamp),
                matched: event.is_matched(),
                triggered: event.is_triggered(),
                emitter: event.emitted_by_invocation_id.as_ref().map(Id::from),
                record: json(event)?,
            })
            .await
    }

    async fn get_event(&self, event_id: &str) -> RustvelloResult<Option<EventRecord>> {
        let id = event_id.to_owned();
        let text = self.link.call(GetEvent { id }).await?;
        text.as_deref().map(from_json).transpose()
    }

    async fn list_events(
        &self,
        filter: &EventFilter,
        after: Option<&EventCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<EventRecord, EventCursor>> {
        let after = after.map(|after| (micros(after.at), Id::new(&after.id)));
        let events = self.events(filter, after, size.and_one()).await?;
        Ok(Page::of(events, size, |event| {
            EventCursor::new(event.timestamp, event.event_id.clone())
        }))
    }

    async fn store_trigger_run(&self, run: &TriggerRunRecord) -> RustvelloResult<()> {
        let run = NewFiring::new(run)?;
        self.link.call(SaveFiring { run }).await
    }

    async fn get_trigger_run(
        &self,
        run_id: &TriggerRunId,
    ) -> RustvelloResult<Option<TriggerRunRecord>> {
        let id = run_id.to_string();
        let text = self.link.call(GetFiring { id }).await?;
        text.as_deref().map(from_json).transpose()
    }

    /// The index has a hash of each id, not the id. So those of one moment come in any
    /// order, and get theirs here: all of the moment of `after` are read again, and all
    /// of the last moment on the page. [`Self::pending_trigger_runs`] does the same.
    async fn list_trigger_runs(
        &self,
        filter: &TriggerRunFilter,
        after: Option<&TriggerRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<TriggerRunRecord, TriggerRunCursor>> {
        let mut runs: Vec<TriggerRunRecord> = Vec::new();
        let mut place = after.map(|after| (micros(after.claimed).saturating_add(1), [0; 16]));
        loop {
            // The line of `after`, the page, and two lines more: one that says there is a
            // next page, and one of an earlier moment. So one call is enough as a rule.
            let (some, next) = self.firings(filter, place, size.get() + 3).await?;
            let is_later =
                |run: &TriggerRunRecord| after.is_none_or(|after| place_of(run) < *after);
            runs.extend(some.into_iter().filter(is_later));
            place = next;
            let Some((last, _)) = place else {
                break;
            };
            let whole = runs.iter().filter(|run| micros(run.claimed_at) > last);
            if whole.count() > size.get() {
                break;
            }
        }
        runs.sort_by_cached_key(|run| Reverse(place_of(run)));
        Ok(Page::of(runs, size, place_of))
    }

    async fn claim_trigger_runs_with_records(
        &self,
        records: &[TriggerRunRecord],
        consumed: &[String],
    ) -> RustvelloResult<Vec<bool>> {
        let runs = records
            .iter()
            .map(NewFiring::new)
            .collect::<RustvelloResult<Vec<_>>>()?;
        let subject = records
            .first()
            .map_or("", |record| record.trigger_run_id.as_str());
        boundary("trigger.claim.before_commit", subject).await?;
        let claimed = if fires_for_each(records, consumed) {
            self.claim_in_slices(runs, consumed).await?
        } else {
            let consumed = consumed.to_vec();
            self.link.call(ClaimFirings { runs, consumed }).await?
        };
        boundary("trigger.claim.after_commit", subject).await?;
        Ok(claimed)
    }

    async fn pending_trigger_runs(
        &self,
        after: Option<&TriggerRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<TriggerRunRecord, TriggerRunCursor>> {
        let mut runs: Vec<TriggerRunRecord> = Vec::new();
        let mut place = after.map(|after| (micros(after.claimed), [0; 16]));
        loop {
            let call = PendingFirings {
                after: place,
                limit: size.get() as u64 + 3,
            };
            let found = self.link.call(call).await?;
            for text in &found.texts {
                let run = from_json(text)?;
                if after.is_none_or(|after| place_of(&run) > *after) {
                    runs.push(run);
                }
            }
            place = found.next;
            let Some((last, _)) = place else {
                break;
            };
            let whole = runs.iter().filter(|run| micros(run.claimed_at) < last);
            if whole.count() > size.get() {
                break;
            }
        }
        runs.sort_by_cached_key(place_of);
        Ok(Page::of(runs, size, place_of))
    }

    fn atomic_trigger_claims(&self) -> bool {
        true
    }

    async fn purge(&self) -> RustvelloResult<()> {
        while self.link.call(PurgeTriggers {}).await? {}
        Ok(())
    }
}

fn place_of(run: &TriggerRunRecord) -> TriggerRunCursor {
    TriggerRunCursor::new(run.claimed_at, run.trigger_run_id.clone())
}

/// Whether every used condition stands for a firing of its own: the id of the
/// firing names it. When a process dies after it claimed only some of them, the
/// next evaluation comes to the same firings. This is not so for a trigger that
/// needs all its conditions, which has to use them up in the call that claims it.
fn fires_for_each(records: &[TriggerRunRecord], consumed: &[String]) -> bool {
    let ids: HashSet<&str> = (records.iter().flat_map(|record| &record.participants))
        .map(|used| used.valid_condition_id.as_str())
        .collect();
    records.iter().all(|record| record.participants.len() == 1)
        && consumed.iter().all(|id| ids.contains(&**id))
}

impl CellerTriggerStore {
    /// Events that fit, the newest first, before the place `after`.
    async fn events(
        &self,
        filter: &EventFilter,
        mut after: Option<(i64, Id)>,
        limit: usize,
    ) -> RustvelloResult<Vec<EventRecord>> {
        let mut events = Vec::new();
        while events.len() < limit {
            let found = self
                .link
                .call(Events {
                    code: filter.event_code.clone(),
                    emitter: filter.emitted_by.as_ref().map(Id::from),
                    start: filter.start.map(micros),
                    end: filter.end.map(micros),
                    matched: filter.matched,
                    triggered: filter.triggered,
                    after,
                    limit: (limit - events.len()) as u64,
                })
                .await?;
            for text in &found.texts {
                events.push(from_json(text)?);
            }
            after = found.next;
            if after.is_none() {
                break;
            }
        }
        Ok(events)
    }

    /// Some firings that fit, up to `limit`, the newest first, before the place `after`,
    /// and where to go on.
    async fn firings(
        &self,
        filter: &TriggerRunFilter,
        after: Option<(i64, Mark)>,
        limit: usize,
    ) -> RustvelloResult<(Vec<TriggerRunRecord>, Option<(i64, Mark)>)> {
        let found = self
            .link
            .call(Firings {
                event: filter.event_id.clone(),
                source: filter.source.as_ref().map(Id::from),
                started: filter.started.as_ref().map(Id::from),
                start: filter.start.map(micros),
                end: filter.end.map(micros),
                after,
                limit: limit as u64,
            })
            .await?;
        let runs = found.texts.iter().map(|text| from_json(text));
        Ok((runs.collect::<RustvelloResult<_>>()?, found.next))
    }

    /// Claim many firings (rule 27): all of them before any condition is used up.
    async fn claim_in_slices(
        &self,
        mut runs: Vec<NewFiring>,
        consumed: &[String],
    ) -> RustvelloResult<Vec<bool>> {
        let mut claimed = Vec::with_capacity(runs.len());
        while runs.len() > SLICE {
            let rest = runs.split_off(SLICE);
            let slice = ClaimFirings {
                runs: std::mem::replace(&mut runs, rest),
                consumed: Vec::new(),
            };
            claimed.extend(self.link.call(slice).await?);
        }
        let mut used = consumed.chunks(SLICE);
        let last = ClaimFirings {
            runs,
            consumed: used.next().unwrap_or_default().to_vec(),
        };
        claimed.extend(self.link.call(last).await?);
        for ids in used {
            self.link.call(UseConditions { ids: ids.to_vec() }).await?;
        }
        Ok(claimed)
    }
}

#[cfg(test)]
#[path = "triggers_tests.rs"]
mod tests;
