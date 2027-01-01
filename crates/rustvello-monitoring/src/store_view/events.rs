//! What happened: the signs in the drawing, and the list below it.

use chrono::Duration;
use rustvello_core::store_story::{Risk, StoreStory, StoryEvent, StoryKind};
use rustvello_proto::payload::human_size;

use super::{px, risk_class, time, words, At, Reading};
use crate::runs::TimeRange;
use crate::util::formatting::short_id;

/// Events closer than this are one sign, and a sign never stands for a longer time
/// than [`WIDEST_PX`].
const CLOSE_PX: f64 = 22.0;
const WIDEST_PX: f64 = 66.0;
/// Rows of the list.
const MAX_LINES: usize = 200;
/// Names in the tip of a sign for many events.
const MAX_NAMES: usize = 6;
/// How far the clocks of two machines may be apart.
const CLOCKS: Duration = Duration::seconds(5);

/// The name of an event in the page and in its address. It stays the same when the
/// page is read again.
fn key(event: &StoryEvent, same_before: usize) -> String {
    let name = event
        .kind
        .event_name()
        .rsplit('.')
        .next()
        .unwrap_or("event");
    format!("{name}-{}-{same_before}", event.at.timestamp_micros())
}

/// The events in the range with their keys, oldest first.
fn inside<'a>(reading: &Reading<'a>) -> Vec<(String, &'a StoryEvent)> {
    let mut events: Vec<&StoryEvent> = reading
        .story
        .events
        .iter()
        .filter(|event| reading.frame.has(event.at))
        .collect();
    events.sort_by_key(|event| event.at);
    events
        .iter()
        .enumerate()
        .map(|(index, event)| {
            let same = events[..index].iter().rev();
            let same = same
                .take_while(|before| before.at == event.at)
                .filter(|before| before.kind == event.kind)
                .count();
            (key(event, same), *event)
        })
        .collect()
}

/// What the timeline of the runs shows: not each start and each snapshot.
pub(super) fn is_important(event: &StoryEvent) -> bool {
    event.risk != Risk::None
        || matches!(
            event.kind,
            StoryKind::WriterChanged
                | StoryKind::KeeperStopped
                | StoryKind::Reconciled
                | StoryKind::CopiesBack
                | StoryKind::Care
        )
}

/// One event on the time axis, or some that happened almost together.
#[derive(Debug, Clone, PartialEq)]
pub struct Sign {
    /// Where it belongs, in percent. The browser moves signs apart for its width.
    pub at: f64,
    pub class: String,
    pub long: String,
    pub short: String,
    pub title: String,
    /// Key of its newest event, and of all its events with blanks between.
    pub key: String,
    pub keys: String,
}

pub(super) fn signs(reading: &Reading<'_>, wanted: fn(&StoryEvent) -> bool) -> Vec<Sign> {
    /// From, to, and what happened between them.
    type Group<'a> = (f64, f64, Vec<(String, &'a StoryEvent)>);

    let mut groups: Vec<Group<'_>> = Vec::new();
    for (key, event) in inside(reading) {
        if !wanted(event) {
            continue;
        }
        let left = reading.frame.left(event.at);
        match groups.last_mut() {
            Some((first, last, group))
                if left - *last < px(CLOSE_PX) && left - *first < px(WIDEST_PX) =>
            {
                *last = left;
                group.push((key, event));
            }
            _ => groups.push((left, left, vec![(key, event)])),
        }
    }
    groups
        .into_iter()
        .filter_map(|(at, _, group)| sign(reading, at, &group))
        .collect()
}

fn sign(reading: &Reading<'_>, at: f64, group: &[(String, &StoryEvent)]) -> Option<Sign> {
    let clock = |at: At| time::clock(at, reading.frame.end);
    let (_, first) = group.first()?;
    let (key, last) = group.last()?;
    let risk = group.iter().map(|(_, event)| event.risk).max()?;
    // The first of the most serious ones gives the sign its shape.
    let (_, lead) = group.iter().find(|(_, event)| event.risk == risk)?;
    let kind = words::kind(lead.kind);
    let (long, short, title) = if group.len() == 1 {
        let who = last
            .keeper
            .as_deref()
            .map_or_else(String::new, |keeper| format!(", {}", reading.short(keeper)));
        (
            format!("{} {}", kind.sign, kind.name),
            kind.sign.to_owned(),
            format!("{}{who}\n{} UTC\n{}", kind.name, clock(last.at), last.text),
        )
    } else {
        let count = group.len();
        let mut names: Vec<&str> = Vec::new();
        for (_, event) in group {
            let name = words::kind(event.kind).name;
            if !names.contains(&name) {
                names.push(name);
            }
        }
        names.truncate(MAX_NAMES);
        (
            format!("{} {count}", kind.sign),
            format!("{} {count}", kind.sign),
            format!(
                "{count} events together\n{}\n{}",
                reading.frame.between(first.at, last.at),
                names.join(", ")
            ),
        )
    };
    Some(Sign {
        at,
        class: risk_class(risk).to_owned(),
        long,
        short,
        title,
        key: key.clone(),
        keys: group
            .iter()
            .map(|(key, _)| key.as_str())
            .collect::<Vec<_>>()
            .join(" "),
    })
}

/// A row of the list.
#[derive(Debug, Clone)]
pub struct Line {
    pub key: String,
    /// Its place on the time axis, in percent.
    pub left: f64,
    pub clock: String,
    pub stamp: String,
    pub sign: &'static str,
    pub name: &'static str,
    pub risk: &'static str,
    pub risk_class: &'static str,
    /// Empty when it is about the whole store.
    pub keeper: String,
    pub keeper_name: String,
    pub text: String,
    pub facts: Vec<(String, String)>,
    /// The first facts on one line.
    pub brief: String,
    pub means: &'static str,
    pub can_do: &'static str,
    /// The runs around this moment.
    pub timeline_url: String,
}

/// A part of the range around a moment, for the timeline of the runs.
fn around(at: At, range_seconds: f64) -> TimeRange {
    let half = Duration::milliseconds((range_seconds * 1000.0 / 20.0) as i64)
        .clamp(Duration::seconds(5), Duration::minutes(10));
    TimeRange::fixed(at - half, at + half)
}

/// A fact of an event with the unit that a person reads.
fn in_words(name: &str, value: &str) -> (String, String) {
    let number = value.parse::<u64>().ok();
    let (name, unit) = match name.rsplit_once('_') {
        Some((name, unit @ ("ms" | "bytes"))) => (name, unit),
        _ if name == "bytes" => ("in memory", name),
        _ => (name, ""),
    };
    let value = match (unit, number) {
        ("ms", Some(ms)) => crate::runs::words::duration(ms as f64 / 1e3),
        ("bytes", Some(bytes)) => human_size(bytes),
        _ => value.to_owned(),
    };
    (name.replace('_', " "), value)
}

fn line(reading: &Reading<'_>, key: String, event: &StoryEvent) -> Line {
    let frame = &reading.frame;
    let kind = words::kind(event.kind);
    let facts: Vec<(String, String)> = event
        .facts
        .iter()
        .map(|(name, value)| in_words(name, value))
        .collect();
    let brief: Vec<String> = facts
        .iter()
        // The text says it already.
        .filter(|(_, value)| !event.text.contains(value.as_str()))
        .take(3)
        // The whole name of a worker would push the text aside; it is in the details.
        .map(|(name, value)| match name.as_str() {
            "by" => format!("by {}", short_id(value)),
            _ => format!("{name} {value}"),
        })
        .collect();
    let seconds = time::seconds_between(frame.start, frame.end);
    Line {
        key,
        left: frame.left(event.at),
        clock: time::clock_ms(event.at, frame.end),
        stamp: format!("{} UTC", event.at.format("%Y-%m-%d %H:%M:%S%.3f")),
        sign: kind.sign,
        name: kind.name,
        risk: words::risk(event.risk),
        risk_class: risk_class(event.risk),
        keeper: event
            .keeper
            .as_deref()
            .map_or_else(String::new, |keeper| reading.short(keeper)),
        keeper_name: event.keeper.clone().unwrap_or_default(),
        text: event.text.clone(),
        brief: brief.join(" · "),
        facts,
        means: kind.means,
        can_do: kind.can_do,
        timeline_url: format!(
            "/invocations/timeline?{}",
            around(event.at, seconds).query()
        ),
    }
}

/// The newest events first, and how many older ones have no row.
pub(super) fn lines(reading: &Reading<'_>) -> (Vec<Line>, usize) {
    let events = inside(reading);
    let older = events.len().saturating_sub(MAX_LINES);
    let lines = events
        .into_iter()
        .rev()
        .take(MAX_LINES)
        .map(|(key, event)| line(reading, key, event))
        .collect();
    (lines, older)
}

/// The newest events of one keeper.
pub(super) fn lines_of(reading: &Reading<'_>, keeper: &str, most: usize) -> Vec<Line> {
    inside(reading)
        .into_iter()
        .rev()
        .filter(|(_, event)| event.keeper.as_deref() == Some(keeper))
        .take(most)
        .map(|(key, event)| line(reading, key, event))
        .collect()
}

/// What the atomic service did for the store in one turn of the runner `by`. An event
/// that names another runner is not of this turn; one that names it may have the
/// clock of another machine.
pub fn care_between<'a>(
    story: &'a StoreStory,
    by: &str,
    start: At,
    end: At,
) -> Vec<&'a StoryEvent> {
    story
        .events
        .iter()
        .filter(|event| event.kind == StoryKind::Care)
        .filter(|event| {
            let names = event.facts.iter().find(|(name, _)| name == "by");
            match names {
                Some((_, runner)) => {
                    runner == by && event.at >= start - CLOCKS && event.at <= end + CLOCKS
                }
                None => event.at >= start && event.at <= end,
            }
        })
        .collect()
}
