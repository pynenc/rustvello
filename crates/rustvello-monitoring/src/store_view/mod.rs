//! What the store did, as a drawing: from the diary of its keepers to lanes, signs
//! and words.
//!
//! Nothing here reads anything. All places are in percent of one time axis, as on the
//! timeline, so the drawing fits any width; `templates/store/` draws it and
//! `routes::store` reads the diary.

mod events;
mod flow;
mod lanes;
mod now;
mod panel;
mod says;
#[cfg(test)]
mod tests;
mod words;

use chrono::{DateTime, Utc};
use rustvello_core::orchestrator::AtomicServiceExecution;
use rustvello_core::store_story::{Footing, KeeperSample, Risk, StoreStory, StoryKind, StoryRole};
use serde::Serialize;

pub use events::{care_between, Line, Sign};
pub use flow::{Area, Cell, Peak};
pub use lanes::{Band, Lane, Move, Shade, ThinLane};
pub use now::Now;
pub use panel::{keeper_panel, Panel};
pub use says::{own, Own, Said};
pub(crate) use words::risk_class;

use self::lanes::Stretch;
use crate::runs::{words as time, TimeRange, Worker};
use crate::timeline::{ticks, Mark, Tick};

type At = DateTime<Utc>;

/// Width that the layout assumes for the track, as the timeline does: only "too close
/// to tell apart" is decided with it.
const TRACK_PX: f64 = 1_100.0;
/// Height of a lane, and of the middle of its band. The same as in `store.css`.
const LANE_PX: usize = 48;
const BAND_MIDDLE_PX: usize = 11;

/// Pixels of the assumed track as percent.
fn px(pixels: f64) -> f64 {
    pixels * 100.0 / TRACK_PX
}

fn style(left: f64, width: f64) -> String {
    format!("left:{left:.3}%;width:{width:.3}%")
}

/// The time that is drawn. Nothing is known after `until`, the moment of the diary.
#[derive(Debug, Clone, Copy)]
struct Frame {
    start: At,
    end: At,
    until: At,
}

impl Frame {
    fn new(range: &TimeRange, story: &StoreStory) -> Self {
        Self {
            start: range.start,
            end: range.end,
            until: story.at.min(range.end).max(range.start),
        }
    }

    fn left(&self, at: At) -> f64 {
        time::position(at, self.start, self.end)
    }

    /// Left and width; `None` when it lies outside.
    fn place(&self, from: At, to: At) -> Option<(f64, f64)> {
        if from > self.until || to < self.start || (to == self.start && from < to) {
            return None;
        }
        let left = self.left(from);
        Some((left, self.left(to.min(self.until)) - left))
    }

    fn has(&self, at: At) -> bool {
        at >= self.start && at <= self.end
    }

    /// `10:02:00 to 10:05:00 UTC, 3 min`.
    fn between(&self, from: At, to: At) -> String {
        format!(
            "{} to {} UTC, {}",
            time::clock(from, self.end),
            time::clock(to, self.end),
            time::duration(time::seconds_between(from, to))
        )
    }
}

/// Times that may overlap, as times that do not.
fn union(mut times: Vec<(At, At)>) -> Vec<(At, At)> {
    times.sort_unstable();
    let mut joined: Vec<(At, At)> = Vec::new();
    for (from, to) in times {
        match joined.last_mut() {
            Some((_, end)) if from <= *end => *end = to.max(*end),
            _ => joined.push((from, to)),
        }
    }
    joined
}

/// What `times`, which are sorted and do not overlap, leave free between two moments.
fn holes(times: &[(At, At)], from: At, to: At) -> Vec<(At, At)> {
    let mut free = Vec::new();
    let mut at = from;
    for (start, end) in times {
        if *start > at {
            free.push((at, (*start).min(to)));
        }
        at = at.max(*end);
        if at >= to {
            return free;
        }
    }
    if at < to {
        free.push((at, to));
    }
    free
}

/// A turn of the atomic service.
#[derive(Debug, Clone, PartialEq)]
pub struct Turn {
    pub left: f64,
    pub width: f64,
    pub title: String,
}

impl Turn {
    pub fn style(&self) -> String {
        style(self.left, self.width)
    }
}

/// The whole drawing of the page of the store.
#[derive(Debug, Clone)]
pub struct Picture {
    pub store: String,
    pub now: Option<Now>,
    pub ticks: Vec<Tick>,
    pub lanes: Vec<Lane>,
    pub moves: Vec<Move>,
    /// Of all lanes together, in pixels.
    pub height: usize,
    /// Times for the whole store: on memory, nobody wrote, submits slowed.
    pub shades: Vec<Shade>,
    pub signs: Vec<Sign>,
    pub care: Vec<Sign>,
    pub turns: Vec<Turn>,
    pub calls: Option<Area>,
    /// Newest first.
    pub lines: Vec<Line>,
    /// Events of the time that are not in `lines`.
    pub older: usize,
    /// The diary itself had more events than were read.
    pub cut: bool,
    data: Data,
}

impl Picture {
    /// The text of a `<script type="application/json">`. A name in it must not end it.
    pub fn json(&self) -> String {
        json(&self.data)
    }

    /// `6 turns`, for the lane of the care.
    pub fn turns_words(&self) -> String {
        match (self.turns.len(), self.care.is_empty()) {
            (0, true) => "no turn".to_owned(),
            (0, false) => String::new(),
            (turns, _) => time::count(turns, "turn", "turns"),
        }
    }
}

fn json(data: &impl Serialize) -> String {
    serde_json::to_string(data)
        .unwrap_or_else(|_| "{}".to_owned())
        .replace('<', "\\u003c")
}

/// What `store.js` reads to say what was at the moment under the pointer. One number
/// for each of [`flow::CELLS`] equal parts of the time; `None` where nothing is known.
#[derive(Debug, Clone, Serialize)]
struct Data {
    from: i64,
    to: i64,
    until: i64,
    calls: Vec<Option<f64>>,
    keepers: Vec<KeeperData>,
}

#[derive(Debug, Clone, Serialize)]
struct KeeperData {
    name: String,
    short: String,
    /// From and to in milliseconds, role, footing, epoch.
    is: Vec<(i64, i64, &'static str, &'static str, u64)>,
    /// Longest flush, microseconds.
    flush: Vec<Option<u64>>,
    /// Bytes that only the memory has.
    refuge: Vec<Option<u64>>,
    behind: Vec<Option<u64>>,
}

/// The diary with what all drawings need of it.
struct Reading<'a> {
    story: &'a StoreStory,
    frame: Frame,
    /// Of each keeper, without gaps, up to `frame.until`.
    lanes: Vec<Vec<Stretch>>,
    names: Vec<String>,
}

impl<'a> Reading<'a> {
    fn new(story: &'a StoreStory, range: &TimeRange) -> Self {
        let frame = Frame::new(range, story);
        let names: Vec<&str> = story.keepers.iter().map(|k| k.name.as_str()).collect();
        Self {
            story,
            frame,
            lanes: story
                .keepers
                .iter()
                .map(|keeper| lanes::stretches(keeper, frame.until))
                .collect(),
            names: words::short_names(&names),
        }
    }

    /// The short name of a keeper. One that has no lane keeps its whole name.
    fn short(&self, keeper: &str) -> String {
        let lane = self.story.keepers.iter().position(|k| k.name == keeper);
        lane.and_then(|lane| self.names.get(lane))
            .map_or_else(|| keeper.to_owned(), Clone::clone)
    }

    /// When answers stood on the memory of some machine.
    fn on_memory(&self) -> Vec<(At, At)> {
        union(
            self.lanes
                .iter()
                .flatten()
                .filter(|stretch| {
                    matches!(stretch.role, StoryRole::Writer | StoryRole::Copy)
                        && matches!(stretch.footing, Footing::Memory | Footing::CatchingUp)
                })
                .map(|stretch| (stretch.from, stretch.to))
                .collect(),
        )
    }

    /// When no keeper was the writer, from the first thing that is known on.
    fn no_writer(&self) -> Vec<(At, At)> {
        let Some(first) = self.lanes.iter().flatten().map(|s| s.from).min() else {
            return Vec::new();
        };
        let writers = self.lanes.iter().flatten();
        let writers = writers
            .filter(|stretch| stretch.role == StoryRole::Writer)
            .map(|stretch| (stretch.from, stretch.to))
            .collect();
        holes(&union(writers), first, self.frame.until)
            .into_iter()
            .filter(|(from, to)| *to - *from >= lanes::SHORTEST_GAP)
            .collect()
    }

    fn slowed(&self) -> Vec<(At, At)> {
        let events = &self.story.events;
        events
            .iter()
            .filter(|event| event.kind == StoryKind::SubmitsSlowed)
            .map(|event| {
                let end = events
                    .iter()
                    .filter(|end| end.kind == StoryKind::SubmitsNormal && end.at >= event.at)
                    .map(|end| end.at)
                    .min();
                (event.at, end.unwrap_or(self.frame.until))
            })
            .collect()
    }

    fn shades(&self) -> Vec<Shade> {
        let kinds = [
            (self.on_memory(), "on-memory", "Answers stood on memory"),
            (self.no_writer(), "no-writer", "Nobody wrote: calls waited"),
            (union(self.slowed()), "slowed", "Submits were slowed"),
        ];
        let mut shades = Vec::new();
        for (times, class, words) in kinds {
            for (from, to) in times {
                if let Some((left, width)) = self.frame.place(from, to) {
                    shades.push(Shade {
                        left,
                        width,
                        class,
                        title: format!("{words}\n{}", self.frame.between(from, to)),
                    });
                }
            }
        }
        shades
    }

    fn turns(&self, rounds: &[AtomicServiceExecution]) -> Vec<Turn> {
        let mut rounds: Vec<&AtomicServiceExecution> = rounds.iter().collect();
        rounds.sort_by_key(|round| round.start);
        let mut turns: Vec<(f64, f64, At, At, usize)> = Vec::new();
        for round in rounds {
            let Some((left, width)) = self.frame.place(round.start, round.end) else {
                continue;
            };
            let right = left + width.max(px(3.0));
            match turns.last_mut() {
                Some((_, end, _, to, many)) if left - *end < px(2.0) => {
                    *end = right.max(*end);
                    *to = round.end.max(*to);
                    *many += 1;
                }
                _ => turns.push((left, right, round.start, round.end, 1)),
            }
        }
        turns
            .into_iter()
            .map(|(left, right, from, to, many)| {
                let what = if many == 1 {
                    "A turn of the atomic service".to_owned()
                } else {
                    format!("{many} turns of the atomic service")
                };
                Turn {
                    left: left.min(100.0 - (right - left)),
                    width: right - left,
                    title: format!("{what}\n{}", self.frame.between(from, to)),
                }
            })
            .collect()
    }

    fn data(&self, calls: Vec<Option<f64>>) -> Data {
        let keepers = self
            .story
            .keepers
            .iter()
            .zip(&self.lanes)
            .zip(&self.names)
            .map(|((keeper, stretches), short)| {
                let peaks = |value: fn(&KeeperSample) -> Option<u64>| {
                    flow::peaks(&keeper.samples, &self.frame, value)
                };
                KeeperData {
                    name: keeper.name.clone(),
                    short: short.clone(),
                    is: stretches
                        .iter()
                        .filter(|s| s.to >= self.frame.start)
                        .map(|s| {
                            (
                                s.from.timestamp_millis(),
                                s.to.timestamp_millis(),
                                words::role(s.role),
                                words::footing(s.role, s.footing),
                                s.epoch,
                            )
                        })
                        .collect(),
                    flush: peaks(flow::longest_flush),
                    refuge: peaks(|sample| Some(sample.refuge_bytes)),
                    behind: peaks(|sample| Some(sample.behind)),
                }
            })
            .collect();
        Data {
            from: self.frame.start.timestamp_millis(),
            to: self.frame.end.timestamp_millis(),
            until: self.frame.until.timestamp_millis(),
            calls,
            keepers,
        }
    }
}

/// `rounds`: the turns of the atomic service, of any time.
pub fn picture(
    story: &StoreStory,
    range: &TimeRange,
    rounds: &[AtomicServiceExecution],
) -> Picture {
    let reading = Reading::new(story, range);
    let calls = flow::calls(&story.keepers, &reading.frame);
    let (lines, older) = events::lines(&reading);
    Picture {
        store: story.store.clone(),
        now: now::now(&reading),
        ticks: ticks(range),
        lanes: lanes::lanes(&reading),
        moves: lanes::moves(&reading),
        height: reading.lanes.len() * LANE_PX,
        shades: reading.shades(),
        signs: events::signs(&reading, |event| event.kind != StoryKind::Care),
        care: events::signs(&reading, |event| event.kind == StoryKind::Care),
        turns: reading.turns(rounds),
        calls: flow::calls_area(&calls, &reading.frame),
        lines,
        older,
        cut: story.cut,
        data: reading.data(calls),
    }
}

/// The store on the timeline of the runs: thin lanes above those of the workers.
#[derive(Debug, Clone)]
pub struct Group {
    pub store: String,
    /// What answers stand on: `on 3 disks`.
    pub stands: String,
    pub risk: &'static str,
    pub risk_class: &'static str,
    /// The page of the store for the same time.
    pub href: String,
    pub shades: Vec<Shade>,
    pub signs: Vec<Mark>,
    pub lanes: Vec<ThinLane>,
}

pub fn group(story: &StoreStory, range: &TimeRange, workers: &[Worker]) -> Group {
    let reading = Reading::new(story, range);
    let now = now::now(&reading);
    let href = format!("/store?{}", range.query());
    let signs = events::signs(&reading, events::is_important)
        .into_iter()
        .map(|sign| Mark {
            left: sign.at,
            at: sign.at,
            class: format!("ev-store {}", sign.class),
            href: format!("{href}&event={}#{0}", sign.key),
            text: sign.short.clone(),
            long: sign.long,
            short: sign.short,
            title: sign.title,
            ..Mark::default()
        })
        .collect();
    let risk = now.as_ref().map_or(Risk::None, |now| now.risk);
    Group {
        store: story.store.clone(),
        stands: now.map(|now| now.stands).unwrap_or_default(),
        risk: words::risk(risk),
        risk_class: risk_class(risk),
        shades: reading.shades(),
        signs,
        lanes: lanes::thin_lanes(&reading, workers),
        href,
    }
}

/// The risk of this moment with one sentence: for the menu.
pub fn glance(story: &StoreStory) -> Option<(Risk, String)> {
    let range = TimeRange::fixed(story.at - chrono::Duration::minutes(15), story.at);
    let now = now::now(&Reading::new(story, &range))?;
    let worst = now.says.first().map_or("", |said| said.text.as_str());
    let text = format!("{}. {} {worst}", words::risk(now.risk), now.sentence);
    Some((now.risk, text.trim_end().to_owned()))
}

/// Whether a keeper and a worker are on one machine. One of them may write only the
/// first part of its name.
pub fn same_host(one: &str, other: &str) -> bool {
    let short =
        |name: &str, whole: &str| !name.contains('.') && whole.split('.').next() == Some(name);
    let (one, other) = (one.to_ascii_lowercase(), other.to_ascii_lowercase());
    !one.is_empty() && (one == other || short(&one, &other) || short(&other, &one))
}
