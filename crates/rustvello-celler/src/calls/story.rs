//! The diary that the store keeps of itself: keepers tell what they are, how fast
//! their disks are and what happens, and the monitor reads it.
//!
//! It is written like everything else, by frames, so every copy has it and it
//! outlives the processes. Nothing is decided on it.

// Every call has a function of the same shape, also one that cannot fail.
#![allow(clippy::unnecessary_wraps)]

use std::collections::btree_map::Entry as Place;
use std::collections::BTreeMap;
use std::ops::Bound;

use chrono::{DateTime, Utc};
use rustvello_core::error::RustvelloResult;
use rustvello_core::store_story::{
    Footing, KeeperSample, KeeperSpan, KeeperTrack, StateLine, StoreStory, StoryEvent, StoryQuery,
    StoryRole,
};
use serde::{Deserialize, Serialize};

use crate::call::{Entry, Reply};
use crate::engine::Engine;
use crate::id::{micros, time};
use crate::link::Link;
use crate::rows::story::{
    risk_no, risk_of, About, Block, Event, Keeper, Line, Role, Sample, Span, Stands, BLOCK,
};
use crate::state::{App, STORE_APP};
use crate::tx::{Times, Tx};

pub(crate) const CALLS: &[Entry] = &[
    Entry::of::<NoteStory>(),
    Entry::of::<ReadStory>(),
    Entry::of::<ReadSamples>(),
];

const SECOND: i64 = 1_000_000;
const HOUR: i64 = 3_600 * SECOND;
/// How long samples stay.
const KEPT: i64 = 48 * HOUR;
/// A keeper that is silent for longer than it said, and this, is away.
const SILENT: i64 = 30 * SECOND;
/// Entries that one call takes at most.
pub(crate) const BATCH: usize = 200;
/// Rows that go at once (rule 27).
const SLICE: usize = 1_000;
/// From so many on the oldest slice goes: there are never 20,000.
const EVENTS: usize = 19_000;
const SPANS: usize = 19_000;
/// The same for the bytes of all their texts.
const EVENT_BYTES: u64 = 3 << 20;
/// Keepers that are known at most. An address with a drawn port is a new one
/// with every process.
const KEEPERS: usize = 200;
/// Samples of one keeper in two minutes; there are twelve.
const IN_BLOCK: usize = 64;
/// What one answer has at most: events, spans of a keeper, blocks, and samples of
/// a keeper after all.
const EVENTS_READ: usize = 2_000;
const SPANS_READ: usize = 1_000;
const BLOCKS_READ: usize = 1_000;
/// Blocks that come with the diary itself: the last hours of three keepers.
const BLOCKS_WITH_IT: usize = 300;
const SAMPLES_READ: usize = 2_000;
/// Letters of a name, a text and one fact; facts of one event.
const NAME: usize = 120;
const TEXT: usize = 240;
const FACT: usize = 120;
const FACTS: usize = 8;
/// State lines of one sample.
const LINES: usize = 16;
/// The teller of what a worker tells; keepers count from 1.
const WORKER: u64 = 0;

fn cut(text: &str, letters: usize) -> &str {
    let end = text.char_indices().nth(letters);
    end.map_or(text, |(end, _)| &text[..end])
}

// --- Telling ---

/// The keeper that tells.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Card {
    /// Its address.
    pub(crate) name: String,
    pub(crate) host: String,
    pub(crate) pid: u32,
    pub(crate) folder: String,
    /// When its process began, microseconds since 1970: tells two of them apart.
    pub(crate) life: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) enum Told {
    /// `no`: tells events of one moment apart.
    Event {
        no: u32,
        event: StoryEvent,
    },
    /// What the teller is from this moment on.
    Span {
        from: i64,
        role: StoryRole,
        footing: Footing,
        epoch: u64,
    },
    Sample(KeeperSample),
}

crate::call! {
    /// Entries for the diary, at most [`BATCH`]. Told twice, they count once: the
    /// key of each is its teller, its moment and its number.
    Write NoteStory {
        /// None: a worker tells, and only events.
        by: Option<Card>,
        /// The teller's time now.
        seen: i64,
        /// Its next word may take until then.
        quiet_until: i64,
        told: Vec<Told>,
    } -> () = note
}

fn note(call: &NoteStory, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let teller = match &call.by {
        Some(card) => heard(card, call.seen, call.quiet_until, tx)?,
        None => WORKER,
    };
    let name = call.by.as_ref().map(|card| card.name.as_str());
    // A clock that is far ahead must not fill the diary with what never goes.
    let latest = tx.now().saturating_add(HOUR);
    let samples_from = tx.now().saturating_sub(KEPT);
    let mut blocks: BTreeMap<(i64, u64), Vec<(i64, &KeeperSample)>> = BTreeMap::new();
    for told in call.told.iter().take(BATCH) {
        match told {
            Told::Event { no, event } => {
                if micros(event.at) <= latest {
                    tx.put(event_row(event, name, teller, *no))?;
                }
            }
            Told::Span {
                from,
                role,
                footing,
                epoch,
            } => {
                if teller != WORKER && *from <= latest {
                    tx.put(Span {
                        keeper: teller,
                        from: *from,
                        role: Role::from(*role),
                        stands: Stands::from(*footing),
                        epoch: *epoch,
                    })?;
                }
            }
            Told::Sample(sample) => {
                let at = micros(sample.at);
                if teller != WORKER && (samples_from..=latest).contains(&at) {
                    let from = at - at.rem_euclid(BLOCK);
                    let block = blocks.entry((from, teller)).or_default();
                    block.push((at - from, sample));
                }
            }
        }
    }
    for ((from, keeper), new) in blocks {
        let block = tx.get::<Block>(&(from, keeper));
        let mut block = block.unwrap_or_else(|| Block::new(from, keeper));
        for (after, sample) in new {
            let sample = sample_row(sample, after, &mut block);
            match block
                .samples
                .binary_search_by_key(&sample.after, |known| known.after)
            {
                Ok(at) => block.samples[at] = sample,
                Err(at) if block.samples.len() < IN_BLOCK => block.samples.insert(at, sample),
                Err(_) => {}
            }
        }
        tx.put(block)?;
    }
    Ok(())
}

/// Note a sign of life; the number of the keeper.
fn heard(card: &Card, seen: i64, quiet_until: i64, tx: &mut Tx<'_>) -> RustvelloResult<u64> {
    let name = cut(&card.name, NAME);
    let seen = seen.min(tx.now());
    let quiet_until = quiet_until.clamp(seen, tx.now().saturating_add(HOUR));
    let no = tx.app().index().story.keepers.get(name).copied();
    let known = no.and_then(|no| tx.get::<Keeper>(&no));
    let (no, since) = match &known {
        // Late words of a process that is gone, or of a moment before.
        Some(old) if (card.life, seen) < (old.life, old.seen) => return Ok(old.no),
        Some(old) => {
            if card.life > old.life {
                silence(old, card.life, tx)?;
            }
            (old.no, old.since)
        }
        None => (tx.next_seq()?, card.life.min(seen)),
    };
    tx.put(Keeper {
        no,
        name: Box::from(name),
        host: Box::from(cut(&card.host, NAME)),
        pid: card.pid,
        folder: Box::from(cut(&card.folder, TEXT)),
        life: card.life,
        since,
        seen,
        quiet_until,
    })?;
    Ok(no)
}

/// The process of this keeper is a new one since `life`. When the one before ended
/// without a word, nobody was there in between.
fn silence(old: &Keeper, life: i64, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    if life <= old.quiet_until.saturating_add(SILENT) {
        return Ok(());
    }
    let last = last_span(tx.app(), old.no);
    match last {
        Some(last) if !matches!(last.role, Role::Stopped | Role::Away) => tx.put(Span {
            keeper: old.no,
            from: old.seen.max(last.from + 1),
            role: Role::Away,
            stands: Stands::Nothing,
            epoch: last.epoch,
        }),
        _ => Ok(()),
    }
}

fn last_span(app: &App, keeper: u64) -> Option<Span> {
    let mut spans = app.range::<Span>((keeper, i64::MIN)..=(keeper, i64::MAX));
    spans.next_back()
}

fn event_row(event: &StoryEvent, by: Option<&str>, teller: u64, no: u32) -> Event {
    let facts = event.facts.iter().take(FACTS);
    Event {
        at: micros(event.at),
        teller,
        no,
        what: event.kind.into(),
        risk: risk_no(event.risk),
        about: match event.keeper.as_deref() {
            None => About::Store,
            keeper if keeper == by => About::Teller,
            Some(other) => About::Other(Box::from(cut(other, NAME))),
        },
        text: Box::from(cut(&event.text, TEXT)),
        facts: facts
            .map(|(name, value)| (Box::from(cut(name, FACT)), Box::from(cut(value, FACT))))
            .collect(),
    }
}

/// The row of a sample. The block keeps each of its state lines once.
fn sample_row(sample: &KeeperSample, after: i64, block: &mut Block) -> Sample {
    let lines = sample.lines.iter().take(LINES);
    let lines = lines.filter_map(|line| {
        block.line(Line {
            text: Box::from(cut(&line.text, TEXT)),
            what_to_do: Box::from(cut(&line.what_to_do, TEXT)),
            risk: risk_no(line.risk),
        })
    });
    Sample {
        lines: lines.collect(),
        after: u32::try_from(after / 1_000).unwrap_or(0),
        flush: sample.flush_micros,
        worst_flush: sample.worst_flush_micros,
        flushes: sample.flushes,
        calls: sample.calls,
        memory: sample.memory_bytes,
        budget: sample.memory_budget,
        disk: sample.disk_bytes,
        disk_free: sample.disk_free,
        refuge: sample.refuge_bytes,
        behind: sample.behind,
        waiting: sample.waiting_calls,
        machine_free: sample.machine_free_permille,
    }
}

// --- Forgetting ---

fn too_many_events(app: &App) -> bool {
    app.len::<Event>() > EVENTS || app.index().story.event_bytes > EVENT_BYTES
}

/// Whether a slice of the diary has to go.
pub(crate) fn has_old(app: &App, times: Times) -> bool {
    if app.no != STORE_APP {
        return false;
    }
    // An hour late, so that a quiet store does not write for every single one.
    let end = times.wall.saturating_sub(KEPT + HOUR);
    let first = app.next_key::<Block>(&(i64::MIN, 0));
    too_many_events(app)
        || app.len::<Span>() > SPANS
        || app.len::<Keeper>() > KEEPERS
        || first.is_some_and(|first| first.0 < end)
}

/// Let the oldest slice go.
pub(crate) fn forget_old(engine: &mut Engine) -> RustvelloResult<()> {
    let times = engine.times();
    let app = engine.state.app(STORE_APP);
    let Some(app) = app.filter(|app| has_old(app, times)) else {
        return Ok(());
    };
    let mut events = Vec::new();
    if too_many_events(app) {
        events.extend(app.all::<Event>().take(SLICE).map(|row| row_key(&row)));
    }
    let end = (times.wall.saturating_sub(KEPT), 0);
    let blocks = app.range::<Block>(..end).take(SLICE);
    let blocks: Vec<(i64, u64)> = blocks.map(|row| (row.from, row.keeper)).collect();
    let mut spans = Vec::new();
    if app.len::<Span>() > SPANS {
        spans = oldest_spans(app);
    }
    let mut silent = None;
    if app.len::<Keeper>() > KEEPERS {
        silent = app.all::<Keeper>().min_by_key(|row| row.quiet_until);
    }
    if let Some(keeper) = &silent {
        let all = app.range::<Span>((keeper.no, i64::MIN)..=(keeper.no, i64::MAX));
        let all: Vec<_> = all.take(SLICE).map(|row| (row.keeper, row.from)).collect();
        // It goes with its last spans.
        silent = silent.filter(|_| all.len() < SLICE);
        spans.extend(all);
    }
    engine.upkeep(|tx| {
        for key in &events {
            tx.delete::<Event>(key)?;
        }
        for key in &blocks {
            tx.delete::<Block>(key)?;
        }
        for key in &spans {
            tx.delete::<Span>(key)?;
        }
        if let Some(keeper) = &silent {
            tx.delete::<Keeper>(&keeper.no)?;
        }
        Ok(())
    })
}

fn row_key(row: &Event) -> (i64, u64, u32) {
    (row.at, row.teller, row.no)
}

/// A slice of the oldest ones, but never the last one of a keeper: it still is that.
fn oldest_spans(app: &App) -> Vec<(u64, i64)> {
    let mut old = Vec::new();
    let mut spans = app.all::<Span>().peekable();
    while let Some(span) = spans.next() {
        if spans.peek().is_some_and(|next| next.keeper == span.keeper) {
            old.push((span.from, span.keeper));
        }
    }
    old.sort_unstable();
    old.truncate(SLICE);
    old.into_iter().map(|(from, no)| (no, from)).collect()
}

// --- Reading ---

/// A keeper in an answer; its samples come after it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Track {
    no: u64,
    since: i64,
    seen: i64,
    quiet_until: i64,
    track: KeeperTrack,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Page {
    at: DateTime<Utc>,
    keepers: Vec<Track>,
    events: Vec<StoryEvent>,
    cut: bool,
    /// The first of its samples, and how to ask for the others.
    samples: Vec<(u64, i64, KeeperSample)>,
    rest: Option<ReadSamples>,
}

crate::call! {
    /// The diary, with its samples when they are few: on a slow disk each question waits
    /// for a flush. `None`: no keeper ever told anything.
    Read ReadStory {
        from: i64,
        to: i64,
        max_events: usize,
        max_samples: usize,
    } -> Option<Page> = read_story
}

fn read_story(call: &ReadStory, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Option<Page>>> {
    let page = gather(tx.app(), call, tx.now());
    let to = call.to;
    Ok(Reply::later(move |_| {
        Ok(page.map(|page| page.told_at(Utc::now(), to)))
    }))
}

fn gather(app: &App, call: &ReadStory, now: i64) -> Option<Page> {
    if app.len::<Keeper>() == 0 {
        return None;
    }
    let to = call.to.max(call.from);
    // In the order of their names.
    let keepers = app.index().story.keepers.values();
    let keepers: Vec<Track> = keepers
        .filter_map(|no| app.see::<Keeper>(no))
        .filter_map(|keeper| track(app, keeper, call.from, to))
        .collect();
    let (samples, rest) = first_samples(app, call, now, &keepers);
    let most = call.max_events.min(EVENTS_READ);
    let mut events: Vec<StoryEvent> = app
        .range::<Event>((call.from, 0, 0)..=(to, u64::MAX, u32::MAX))
        .rev()
        .take(most + 1)
        .map(|row| event_of(app, row))
        .collect();
    let cut = events.len() > most;
    events.truncate(most);
    events.reverse();
    Some(Page {
        at: DateTime::<Utc>::UNIX_EPOCH,
        keepers,
        events,
        cut,
        samples,
        rest,
    })
}

fn first_samples(
    app: &App,
    call: &ReadStory,
    now: i64,
    keepers: &[Track],
) -> (Vec<(u64, i64, KeeperSample)>, Option<ReadSamples>) {
    let most = call.max_samples.min(SAMPLES_READ);
    // The parts are cut from the time that can have samples, not from all that
    // was asked for: a week of a store that is an hour old is not one dot.
    let Some(since) = keepers.iter().map(|keeper| keeper.since).min() else {
        return (Vec::new(), None);
    };
    let from = call.from.max(since).max(now.saturating_sub(KEPT + HOUR));
    let to = call.to.min(now);
    if most == 0 || from > to {
        return (Vec::new(), None);
    }
    let mut ask = ReadSamples {
        from,
        to,
        width: (to - from) / i64::try_from(most).unwrap_or(i64::MAX) + 1,
        after: None,
    };
    let (samples, after) = samples_of(app, &ask, BLOCKS_WITH_IT);
    ask.after = after;
    (samples, after.map(|_| ask))
}

fn event_of(app: &App, row: Event) -> StoryEvent {
    let facts = row.facts.into_vec().into_iter();
    StoryEvent {
        at: time(row.at),
        keeper: match row.about {
            About::Store => None,
            About::Teller => app
                .see::<Keeper>(&row.teller)
                .map(|keeper| keeper.name.to_string()),
            About::Other(name) => Some(name.into()),
        },
        kind: row.what.into(),
        risk: risk_of(row.risk),
        text: row.text.into(),
        facts: facts
            .map(|(name, value)| (name.into(), value.into()))
            .collect(),
    }
}

/// What a keeper was in this time; `None` when it was not there.
fn track(app: &App, keeper: &Keeper, from: i64, to: i64) -> Option<Track> {
    let after = to.saturating_add(1);
    let mut end = app
        .next_key::<Span>(&(keeper.no, after))
        .filter(|next| next.0 == keeper.no)
        .map(|next| next.1);
    let mut spans = Vec::new();
    let rows = app.range::<Span>((keeper.no, i64::MIN)..=(keeper.no, to));
    for row in rows.rev().take(SPANS_READ) {
        spans.push(KeeperSpan {
            from: time(row.from),
            to: end.map(time),
            role: row.role.into(),
            footing: row.stands.into(),
            epoch: row.epoch,
        });
        end = Some(row.from);
        // The first one began before the range.
        if row.from <= from {
            break;
        }
    }
    spans.reverse();
    let gone = match spans.as_slice() {
        [] => true,
        [only] => only.role == StoryRole::Stopped && micros(only.from) < from,
        _ => false,
    };
    // One that never came back is shown as away for as long as samples stay.
    if gone || keeper.quiet_until.saturating_add(KEPT) < from {
        return None;
    }
    Some(Track {
        no: keeper.no,
        since: keeper.since,
        seen: keeper.seen,
        quiet_until: keeper.quiet_until,
        track: KeeperTrack {
            name: keeper.name.to_string(),
            host: keeper.host.to_string(),
            pid: Some(keeper.pid),
            folder: keeper.folder.to_string(),
            spans,
            samples: Vec::new(),
            lines: Vec::new(),
        },
    })
}

impl Page {
    /// The answer at this moment: a keeper that is silent for too long is away
    /// since its last word.
    fn told_at(mut self, at: DateTime<Utc>, to: i64) -> Self {
        self.at = at;
        for keeper in &mut self.keepers {
            let silent = micros(at) > keeper.quiet_until.saturating_add(SILENT);
            if !silent || keeper.seen > to {
                continue;
            }
            let spans = &mut keeper.track.spans;
            let Some(last) = spans.last_mut().filter(|last| last.to.is_none()) else {
                continue;
            };
            if matches!(last.role, StoryRole::Stopped | StoryRole::Away) {
                continue;
            }
            let from = time(keeper.seen).max(last.from);
            last.to = Some(from);
            let epoch = last.epoch;
            spans.push(KeeperSpan {
                from,
                to: None,
                role: StoryRole::Away,
                footing: Footing::Nothing,
                epoch,
            });
        }
        self
    }
}

/// Samples by keeper and by which part of the range they stand for.
type Thinned = BTreeMap<(u64, i64), KeeperSample>;
/// Some of them, and the block to go on after when there may be more.
type Samples = (Vec<(u64, i64, KeeperSample)>, Option<(i64, u64)>);

crate::call! {
    /// The samples of all keepers, one for each `width` microseconds.
    Read ReadSamples {
        from: i64,
        to: i64,
        width: i64,
        after: Option<(i64, u64)>,
    } -> Samples = read_samples
}

fn read_samples(call: &ReadSamples, tx: &mut Tx<'_>) -> RustvelloResult<Samples> {
    Ok(samples_of(tx.app(), call, BLOCKS_READ))
}

fn samples_of(app: &App, call: &ReadSamples, most: usize) -> Samples {
    let first = call.from.div_euclid(BLOCK).saturating_mul(BLOCK);
    let start = call
        .after
        .map_or(Bound::Included((first, 0)), Bound::Excluded);
    let mut thinned = Thinned::new();
    let mut last = None;
    let mut read = 0;
    for block in app
        .range::<Block>((start, Bound::Unbounded))
        .take_while(|block| block.from <= call.to)
        .take(most)
    {
        read += 1;
        last = Some((block.from, block.keeper));
        for sample in &block.samples {
            let at = block.from + i64::from(sample.after) * 1_000;
            if (call.from..=call.to).contains(&at) {
                let part = at.saturating_sub(call.from) / call.width.max(1);
                add(
                    &mut thinned,
                    (block.keeper, part),
                    sample_of(&block, sample, at),
                );
            }
        }
    }
    let samples = thinned.into_iter();
    (
        samples
            .map(|((keeper, part), sample)| (keeper, part, sample))
            .collect(),
        last.filter(|_| read == most),
    )
}

fn sample_of(block: &Block, row: &Sample, at: i64) -> KeeperSample {
    let line = |line: &Line| StateLine {
        text: line.text.to_string(),
        what_to_do: line.what_to_do.to_string(),
        risk: risk_of(line.risk),
    };
    KeeperSample {
        at: time(at),
        lines: block.lines_of(row).map(line).collect(),
        flush_micros: row.flush,
        worst_flush_micros: row.worst_flush,
        flushes: row.flushes,
        calls: row.calls,
        memory_bytes: row.memory,
        memory_budget: row.budget,
        disk_bytes: row.disk,
        disk_free: row.disk_free,
        refuge_bytes: row.refuge,
        behind: row.behind,
        waiting_calls: row.waiting,
        machine_free_permille: row.machine_free,
    }
}

fn add(thinned: &mut Thinned, part: (u64, i64), sample: KeeperSample) {
    match thinned.entry(part) {
        Place::Vacant(place) => {
            place.insert(sample);
        }
        Place::Occupied(mut place) => {
            let both = one_for_both(place.get(), &sample);
            place.insert(both);
        }
    }
}

/// One sample that stands for two: counts are added, sizes and lines are those at the end,
/// and of everything that can be bad it keeps the worst.
pub(crate) fn one_for_both(before: &KeeperSample, after: &KeeperSample) -> KeeperSample {
    let flush_micros = match (before.flush_micros, after.flush_micros) {
        (Some(one), Some(other)) => {
            let all = before.flushes.saturating_add(after.flushes);
            let sum = one
                .saturating_mul(before.flushes)
                .saturating_add(other.saturating_mul(after.flushes));
            Some(sum.checked_div(all).unwrap_or_else(|| one.max(other)))
        }
        (one, other) => one.or(other),
    };
    let free = [before.machine_free_permille, after.machine_free_permille];
    KeeperSample {
        at: after.at,
        flush_micros,
        worst_flush_micros: before.worst_flush_micros.max(after.worst_flush_micros),
        flushes: before.flushes.saturating_add(after.flushes),
        calls: before.calls.saturating_add(after.calls),
        memory_bytes: after.memory_bytes,
        memory_budget: after.memory_budget,
        disk_bytes: after.disk_bytes,
        disk_free: after.disk_free.or(before.disk_free),
        refuge_bytes: before.refuge_bytes.max(after.refuge_bytes),
        behind: before.behind.max(after.behind),
        waiting_calls: before.waiting_calls.max(after.waiting_calls),
        machine_free_permille: free.into_iter().flatten().min(),
        lines: after.lines.clone(),
    }
}

/// The diary for a query. `None`: this store has none, because no keeper process
/// ever held it.
pub(crate) async fn read(link: &Link, query: &StoryQuery) -> RustvelloResult<Option<StoreStory>> {
    let call = ReadStory {
        from: micros(query.from),
        to: micros(query.to),
        max_events: query.max_events,
        max_samples: query.max_samples,
    };
    let Some(page) = link.store_call(call).await? else {
        return Ok(None);
    };
    let mut thinned = Thinned::new();
    let mut keep = |samples: Vec<(u64, i64, KeeperSample)>| {
        for (keeper, part, sample) in samples {
            add(&mut thinned, (keeper, part), sample);
        }
    };
    keep(page.samples);
    let mut rest = page.rest;
    while let Some(call) = rest {
        let (samples, after) = link.store_call(call.clone()).await?;
        keep(samples);
        rest = after.map(|_| ReadSamples { after, ..call });
    }
    let keepers = page.keepers.into_iter().map(|keeper| {
        let mut track = keeper.track;
        let samples = thinned.range((keeper.no, i64::MIN)..=(keeper.no, i64::MAX));
        track.samples = samples.map(|(_, sample)| sample.clone()).collect();
        let last = track.samples.last();
        track.lines = last.map_or_else(Vec::new, |last| last.lines.clone());
        track
    });
    Ok(Some(StoreStory {
        store: "Celler".to_owned(),
        at: page.at,
        keepers: keepers.collect(),
        events: page.events,
        cut: page.cut,
    }))
}

#[cfg(test)]
#[path = "story_tests.rs"]
mod tests;
