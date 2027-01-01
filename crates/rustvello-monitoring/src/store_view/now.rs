//! What answers stand on at one moment, and what can be lost.

use chrono::Duration;
use rustvello_core::store_story::{Footing, KeeperTrack, Risk, StateLine, StoryRole};
use rustvello_proto::payload::human_size;

use super::lanes::Stretch;
use super::says::{said, worst, Said};
use super::{flow, risk_class, time, words, At, Reading};

/// A copy that misses more frames than this does not count as a place. Fewer are on
/// their way, and nobody got an answer for them yet.
const LAGS: u64 = 1_000;
/// Moments that are looked at to find since when the risk is what it is.
const MOST_STEPS: usize = 500;

/// The keepers at one moment, by the number of their lane.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Look {
    pub writer: Option<usize>,
    pub epoch: u64,
    pub copies: usize,
    pub disks: Vec<usize>,
    pub memories: Vec<usize>,
    pub away: Vec<usize>,
    /// Copies that are too far behind to count, with their frames.
    pub behind: Vec<(usize, u64)>,
    pub known: usize,
    /// Those that are heard, whatever they are.
    pub heard: Vec<usize>,
    /// Of these, the ones whose status page tells of a risk, and the worst of it.
    pub in_trouble: Vec<usize>,
    pub worst: Risk,
}

/// `behind`: frames that each keeper misses; empty when it is not asked. `lines`: what
/// the status page of each says.
fn look(lanes: &[Vec<Stretch>], at: At, behind: &[u64], lines: &[&[StateLine]]) -> Look {
    let mut look = Look::default();
    let is: Vec<(usize, &Stretch)> = lanes
        .iter()
        .enumerate()
        .filter_map(|(lane, all)| Some((lane, all.iter().rev().find(|s| s.from <= at)?)))
        .collect();
    // One that did not hear yet that it is over does not write any more.
    let writer = is
        .iter()
        .filter(|(_, stretch)| stretch.role == StoryRole::Writer)
        .max_by_key(|(_, stretch)| stretch.epoch);
    if let Some((lane, stretch)) = writer {
        look.writer = Some(*lane);
        look.epoch = stretch.epoch;
    }
    for (lane, stretch) in is {
        look.known += usize::from(stretch.role != StoryRole::Stopped);
        // What it said last is not true any more when nobody hears it.
        if !matches!(stretch.role, StoryRole::Away | StoryRole::Stopped) {
            look.heard.push(lane);
            let risk = lines.get(lane).map_or(Risk::None, |lines| worst(lines));
            if risk != Risk::None {
                look.in_trouble.push(lane);
                look.worst = look.worst.max(risk);
            }
        }
        match stretch.role {
            StoryRole::Away => look.away.push(lane),
            StoryRole::Copy => {
                look.copies += 1;
                let misses = behind.get(lane).copied().unwrap_or(0);
                if misses > LAGS {
                    look.behind.push((lane, misses));
                    continue;
                }
            }
            StoryRole::Writer if look.writer == Some(lane) => {}
            _ => continue,
        }
        match stretch.footing {
            Footing::Disk => look.disks.push(lane),
            Footing::Memory | Footing::CatchingUp => look.memories.push(lane),
            _ => {}
        }
    }
    look
}

/// What the status page of a keeper said at a moment.
fn lines_at(keeper: &KeeperTrack, at: At) -> &[StateLine] {
    let until_then = keeper.samples.partition_point(|sample| sample.at <= at);
    match keeper.samples.get(until_then.saturating_sub(1)) {
        Some(sample) => &sample.lines,
        None => &keeper.lines,
    }
}

/// The worst of what the footing of the keepers means and of what they say.
fn risk_of(look: &Look) -> Risk {
    let places = look.disks.len() + look.memories.len();
    let own = match (look.disks.len(), look.memories.len()) {
        _ if look.writer.is_none() => Risk::High,
        (0, 0 | 1) => Risk::High,
        (0, _) | (_, 1..) => Risk::Watch,
        (1, 0) if look.known > 1 => Risk::Watch,
        _ if !look.away.is_empty() && places <= 2 => Risk::Watch,
        _ => Risk::None,
    };
    own.max(look.worst)
}

/// `2 disks`, `1 disk and 2 memories`.
fn places(look: &Look, and: &str) -> String {
    let disks = time::count(look.disks.len(), "disk", "disks");
    let memories = time::count(look.memories.len(), "memory", "memories");
    match (look.disks.len(), look.memories.len()) {
        (_, 0) => disks,
        (0, _) => memories,
        _ => format!("{disks}{and}{memories}"),
    }
}

/// One sentence or two: where the answers are, and what may go without a loss.
pub(super) fn sentence(look: &Look, names: &[String]) -> String {
    let name = |lane: &usize| names.get(*lane).map_or("a keeper", String::as_str);
    let list = |lanes: &[usize], word: &str| lanes.iter().map(name).collect::<Vec<_>>().join(word);
    let of = |lanes: &[usize]| list(lanes, " or ");
    // Then nobody can promise what may go. That a keeper is on memory is a risk too, but
    // the sentences for it already say what it means.
    let in_doubt =
        look.worst == Risk::High || (look.memories.is_empty() && !look.in_trouble.is_empty());
    let mut text = if look.writer.is_none() {
        let before = match look.disks.len() + look.memories.len() {
            0 => String::new(),
            _ => format!(" What was answered before is on {}.", places(look, " and ")),
        };
        format!("Nobody writes: calls to the store wait until a keeper takes over.{before}")
    } else {
        match (look.disks.as_slice(), look.memories.as_slice()) {
            ([], []) => "It is not known what answers stand on.".to_owned(),
            ([], [one]) => format!(
                "New answers are only in the memory of {}. If that machine goes down now, they are lost.",
                name(one)
            ),
            ([one], []) => format!(
                "Everything answered now is on 1 disk, that of {}. Losing that disk loses the data.",
                name(one)
            ),
            _ if in_doubt => format!(
                "Everything answered now is on {}. But {} {} trouble.",
                places(look, " and "),
                list(&look.in_trouble, " and "),
                if look.in_trouble.len() == 1 { "reports" } else { "report" }
            ),
            ([], all) => format!(
                "New answers are in {} memories and on no disk. Losing one machine loses nothing, losing all of them does.",
                all.len()
            ),
            ([one], memories) => format!(
                "Everything answered now is on {}. Losing {} loses nothing. Losing {} too would lose the newest answers.",
                places(look, " and "),
                of(memories),
                name(one)
            ),
            (disks, []) => format!(
                "Everything answered now is on {} disks. Losing any one keeper loses nothing.",
                disks.len()
            ),
            (_, memories) => format!(
                "Everything answered now is on {}. Losing {} loses nothing.",
                places(look, " and "),
                of(memories)
            ),
        }
    };
    if !look.away.is_empty() {
        let is = if look.away.len() == 1 { "is" } else { "are" };
        text.push_str(&format!(" {} {is} away.", list(&look.away, " and ")));
    }
    for (lane, frames) in &look.behind {
        text.push_str(&format!(
            " {} misses {frames} changes and does not count yet.",
            name(lane)
        ));
    }
    text
}

/// The top of the page.
#[derive(Debug, Clone)]
pub struct Now {
    pub risk: Risk,
    pub sentence: String,
    /// All that the status pages say beside `OK`, the worst first.
    pub says: Vec<Said>,
    /// `on 2 disks, 1 in memory`.
    pub stands: String,
    /// `keeper-2 writes, 2 copies`.
    pub who: String,
    /// Name, value, and more about it.
    pub facts: Vec<(&'static str, String, String)>,
}

impl Now {
    pub fn risk_words(&self) -> &'static str {
        words::risk(self.risk)
    }

    pub fn risk_class(&self) -> &'static str {
        risk_class(self.risk)
    }
}

/// Since when the risk is what it is; `None`: for all the time that is known.
fn since(reading: &Reading<'_>, risk: Risk) -> Option<At> {
    let until = reading.frame.until;
    let first = reading.lanes.iter().flatten().map(|s| s.from).min()?;
    let keepers = &reading.story.keepers;
    let said_else = keepers.iter().flat_map(|keeper| {
        let pairs = keeper.samples.windows(2);
        pairs
            .filter(|two| two[0].lines != two[1].lines)
            .map(|two| two[1].at)
    });
    let mut moments: Vec<At> = reading
        .lanes
        .iter()
        .flatten()
        .map(|stretch| stretch.from)
        .chain(said_else)
        .filter(|at| *at > first && *at <= until)
        .collect();
    moments.sort_unstable();
    moments.dedup();
    moments.into_iter().rev().take(MOST_STEPS).find(|at| {
        let before = *at - Duration::microseconds(1);
        let lines: Vec<&[StateLine]> = keepers.iter().map(|k| lines_at(k, before)).collect();
        risk_of(&look(&reading.lanes, before, &[], &lines)) != risk
    })
}

/// `None` when no keeper is known.
pub(super) fn now(reading: &Reading<'_>) -> Option<Now> {
    let at = reading.frame.until;
    let last: Vec<_> = reading
        .story
        .keepers
        .iter()
        .map(|keeper| {
            let known = keeper.samples.iter().filter(|sample| sample.at <= at);
            known.max_by_key(|sample| sample.at)
        })
        .collect();
    let behind: Vec<u64> = last.iter().map(|s| s.map_or(0, |s| s.behind)).collect();
    let keepers = &reading.story.keepers;
    let lines: Vec<&[StateLine]> = keepers.iter().map(|k| k.lines.as_slice()).collect();
    let look = look(&reading.lanes, at, &behind, &lines);
    if look.known == 0 {
        return None;
    }
    let risk = risk_of(&look);
    let nothing = || "–".to_owned();
    let name = |lane: usize| reading.names.get(lane).map_or_else(nothing, Clone::clone);
    let clock = |at: At| time::clock(at, reading.frame.end);

    let copies = time::count(look.copies, "copy", "copies");
    let writer = look.writer.map(name);
    let stands = match (look.disks.len(), look.memories.len()) {
        (0, 0) => "on nothing".to_owned(),
        (0, memories) => format!(
            "in {}, on no disk",
            time::count(memories, "memory", "memories")
        ),
        (_, 0) => format!("on {}", places(&look, "")),
        (disks, memories) => {
            format!(
                "on {}, {memories} in memory",
                time::count(disks, "disk", "disks")
            )
        }
    };
    let since = since(reading, risk);
    let of_writer = look.writer.and_then(|lane| {
        let keeper = reading.story.keepers.get(lane)?;
        Some((keeper, *last.get(lane)?))
    });
    let memory = of_writer
        .and_then(|(_, sample)| sample)
        .filter(|sample| sample.memory_bytes > 0);
    let least_disk = last
        .iter()
        .enumerate()
        .filter_map(|(lane, sample)| Some(((*sample)?.disk_free?, lane)))
        .min();
    let facts = vec![
        (
            "Writes",
            writer.clone().unwrap_or_else(|| "nobody".to_owned()),
            format!("Epoch {}: it goes up with each new writer", look.epoch),
        ),
        (
            "Copies",
            look.copies.to_string(),
            "Keepers that confirm every change".to_owned(),
        ),
        (
            "Answers stand",
            stands.clone(),
            "Where everything is that the store has answered".to_owned(),
        ),
        (
            "This risk since",
            since.map_or_else(
                || "all of this time".to_owned(),
                |since| {
                    let long = time::seconds_between(since, at);
                    format!("{}, {}", clock(since), time::duration(long))
                },
            ),
            "UTC".to_owned(),
        ),
        (
            "Flush of the writer",
            of_writer
                .and_then(|(keeper, _)| flow::last_flush(keeper, &reading.frame))
                .map_or_else(nothing, words::micros),
            "How long its disk takes to keep a change for good".to_owned(),
        ),
        (
            "Live state",
            memory.map_or_else(nothing, |sample| {
                let used = human_size(sample.memory_bytes);
                match sample.memory_budget {
                    0 => used,
                    budget => format!("{used} of {}", human_size(budget)),
                }
            }),
            "Memory of the writer against its budget".to_owned(),
        ),
        (
            "Least free disk",
            least_disk.map_or_else(nothing, |(free, lane)| {
                format!("{}, {}", human_size(free), name(lane))
            }),
            "The disk with the least room".to_owned(),
        ),
    ];
    let mut told: Vec<(usize, &StateLine)> = look
        .heard
        .iter()
        .flat_map(|lane| lines[*lane].iter().map(move |line| (*lane, line)))
        .collect();
    told.sort_by_key(|(_, line)| std::cmp::Reverse(line.risk));
    let says = told
        .into_iter()
        .flat_map(|(lane, line)| said(&name(lane), std::slice::from_ref(line)))
        .collect();
    Some(Now {
        risk,
        sentence: sentence(&look, &reading.names),
        says,
        who: match writer {
            Some(writer) => format!("{writer} writes, {copies}"),
            None => format!("nobody writes, {copies}"),
        },
        stands,
        facts,
    })
}
