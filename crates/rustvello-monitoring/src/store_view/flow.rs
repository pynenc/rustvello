//! The samples of the keepers in equal parts of the time: flush times, what only a
//! memory has, calls.

use chrono::Duration;
use rustvello_core::store_story::{KeeperSample, KeeperTrack};
use rustvello_proto::payload::human_size;

use super::{style, time, words, At, Frame};

/// Parts of the time. `store.js` reads one number for each.
pub(super) const CELLS: usize = 120;
/// A sample stands for the time since the one before, but not for more than so many
/// usual pauses: in a longer one the keeper was away.
const PAUSES: i32 = 3;
/// The pause that is assumed when there is one sample only.
const ONE_PAUSE: Duration = Duration::seconds(10);
/// Flush times in microseconds where the next level begins.
const LEVELS: [u64; 5] = [1_000, 5_000, 25_000, 100_000, 1_000_000];
/// Peaks further right than this are written at the left of their place.
const TURN_AT: f64 = 82.0;

/// From, to and the sample that stands for this time, oldest first.
fn covers(samples: &[KeeperSample]) -> Vec<(At, At, &KeeperSample)> {
    let mut sorted: Vec<&KeeperSample> = samples.iter().collect();
    sorted.sort_by_key(|sample| sample.at);
    let mut pauses: Vec<Duration> = sorted.windows(2).map(|two| two[1].at - two[0].at).collect();
    pauses.sort_unstable();
    let usual = pauses.get(pauses.len() / 2).copied().unwrap_or(ONE_PAUSE);
    let mut before: Option<At> = None;
    sorted
        .into_iter()
        .map(|sample| {
            let earliest = sample.at - usual * PAUSES;
            let from = before.map_or(sample.at - usual, |before| before.max(earliest));
            before = Some(sample.at);
            (from, sample.at, sample)
        })
        .collect()
}

/// The cells that a time touches, with the seconds it takes of each.
fn cells_of(frame: &Frame, from: At, to: At) -> Vec<(usize, f64)> {
    let whole = time::seconds_between(frame.start, frame.end);
    let from = time::seconds_between(frame.start, from.max(frame.start));
    let to = time::seconds_between(frame.start, to.min(frame.until));
    if whole <= 0.0 || to <= from {
        return Vec::new();
    }
    let size = whole / CELLS as f64;
    let first = (from / size) as usize;
    (first..CELLS)
        .map(|cell| {
            let begin = cell as f64 * size;
            (cell, to.min(begin + size) - from.max(begin))
        })
        .take_while(|(cell, _)| (*cell as f64 * size) < to)
        .filter(|(_, seconds)| *seconds > 0.0)
        .collect()
}

pub(super) fn longest_flush(sample: &KeeperSample) -> Option<u64> {
    sample.worst_flush_micros.or(sample.flush_micros)
}

/// The usual flush of the last sample in the time that has one.
pub(super) fn last_flush(keeper: &KeeperTrack, frame: &Frame) -> Option<u64> {
    keeper
        .samples
        .iter()
        .filter(|sample| sample.at <= frame.until)
        .filter_map(|sample| {
            Some((
                sample.at,
                sample.flush_micros.or_else(|| longest_flush(sample))?,
            ))
        })
        .max_by_key(|(at, _)| *at)
        .map(|(_, micros)| micros)
}

/// The largest value of each cell; `None` where no sample says anything.
pub(super) fn peaks(
    samples: &[KeeperSample],
    frame: &Frame,
    value: fn(&KeeperSample) -> Option<u64>,
) -> Vec<Option<u64>> {
    let mut cells = vec![None; CELLS];
    for (from, to, sample) in covers(samples) {
        let Some(value) = value(sample) else {
            continue;
        };
        for (cell, _) in cells_of(frame, from, to) {
            if let Some(most) = cells.get_mut(cell) {
                *most = Some(most.map_or(value, |most: u64| most.max(value)));
            }
        }
    }
    cells
}

/// Calls per second of all keepers together.
pub(super) fn calls(keepers: &[KeeperTrack], frame: &Frame) -> Vec<Option<f64>> {
    let mut all: Vec<Option<f64>> = vec![None; CELLS];
    for keeper in keepers {
        // Calls and the seconds that are known, of this keeper.
        let mut cells = vec![(0.0_f64, 0.0_f64); CELLS];
        for (from, to, sample) in covers(&keeper.samples) {
            let whole = time::seconds_between(from, to);
            if whole <= 0.0 {
                continue;
            }
            for (cell, seconds) in cells_of(frame, from, to) {
                if let Some((calls, known)) = cells.get_mut(cell) {
                    *calls += sample.calls as f64 * seconds / whole;
                    *known += seconds;
                }
            }
        }
        for (sum, (calls, known)) in all.iter_mut().zip(cells) {
            if known > 0.0 {
                *sum = Some(sum.unwrap_or(0.0) + calls / known);
            }
        }
    }
    all
}

/// Flush times of one level, side by side.
#[derive(Debug, Clone, PartialEq)]
pub struct Cell {
    pub left: f64,
    pub width: f64,
    /// 1 to 6: its height and its colour.
    pub level: usize,
    pub title: String,
}

impl Cell {
    pub fn style(&self) -> String {
        style(self.left, self.width)
    }
}

pub(super) fn level(micros: u64) -> usize {
    LEVELS.iter().filter(|limit| micros >= **limit).count() + 1
}

fn cell_left(cell: usize) -> f64 {
    cell as f64 * 100.0 / CELLS as f64
}

/// The moment where a cell begins.
fn cell_start(frame: &Frame, cell: usize) -> At {
    frame.start + (frame.end - frame.start) / CELLS as i32 * cell as i32
}

pub(super) fn heat(flush: &[Option<u64>], frame: &Frame) -> Vec<Cell> {
    // First cell, one past the last, level, longest.
    let mut runs: Vec<(usize, usize, usize, u64)> = Vec::new();
    for (cell, micros) in flush.iter().enumerate() {
        let Some(micros) = *micros else { continue };
        let level = level(micros);
        match runs.last_mut() {
            Some((_, end, same, longest)) if *end == cell && *same == level => {
                *end += 1;
                *longest = micros.max(*longest);
            }
            _ => runs.push((cell, cell + 1, level, micros)),
        }
    }
    runs.into_iter()
        .map(|(first, end, level, longest)| Cell {
            left: cell_left(first),
            width: cell_left(end) - cell_left(first),
            level,
            title: format!(
                "Longest flush to its disk: {}\n{}",
                words::micros(longest),
                frame.between(
                    cell_start(frame, first),
                    cell_start(frame, end).min(frame.until)
                )
            ),
        })
        .collect()
}

/// A number written at its place.
#[derive(Debug, Clone, PartialEq)]
pub struct Peak {
    pub text: String,
    /// Percent from the left, or from the right with `turn`.
    pub at: f64,
    pub turn: bool,
}

impl Peak {
    /// Beside the cells `first..end`.
    fn beside(first: usize, end: usize, text: String) -> Self {
        let turn = cell_left(end) > TURN_AT;
        Self {
            text,
            at: if turn {
                100.0 - cell_left(first)
            } else {
                cell_left(end)
            },
            turn,
        }
    }

    pub fn style(&self) -> String {
        let side = if self.turn { "right" } else { "left" };
        format!("{side}:{:.3}%", self.at)
    }
}

/// The first of the largest values, in words.
pub(super) fn peak(values: &[Option<u64>], words: fn(u64) -> String) -> Option<Peak> {
    let most = values.iter().flatten().max()?;
    let cell = values
        .iter()
        .position(|value| value.as_ref() == Some(most))?;
    Some(Peak::beside(cell, cell + 1, words(*most)))
}

/// A quantity over the time, with its peak in words.
#[derive(Debug, Clone, PartialEq)]
pub struct Area {
    /// In a box of 100 by 100.
    pub path: String,
    pub peak: Peak,
    pub title: String,
}

/// Steps from the base line up, one for each cell. `values` are shares of 0 to 1.
fn steps(values: &[Option<f64>]) -> String {
    let mut path = String::new();
    let mut is_open = false;
    for (cell, value) in values.iter().enumerate() {
        match value {
            Some(share) => {
                if !is_open {
                    path.push_str(&format!("M{:.2} 100", cell_left(cell)));
                }
                path.push_str(&format!(
                    "V{:.1}H{:.2}",
                    100.0 - share.clamp(0.0, 1.0) * 100.0,
                    cell_left(cell + 1)
                ));
                is_open = true;
            }
            None if is_open => {
                path.push_str("V100Z");
                is_open = false;
            }
            None => {}
        }
    }
    if is_open {
        path.push_str("V100Z");
    }
    path
}

/// `None` when nothing was only in memory. `most`: the largest of all lanes.
pub(super) fn refuge_area(values: &[Option<u64>], most: u64, frame: &Frame) -> Option<Area> {
    let some: Vec<Option<u64>> = values
        .iter()
        .map(|bytes| bytes.filter(|bytes| *bytes > 0))
        .collect();
    let first = some.iter().position(Option::is_some)?;
    let end = some.iter().rposition(Option::is_some)? + 1;
    let own = some.iter().flatten().copied().max()?;
    let shares: Vec<Option<f64>> = some
        .iter()
        .map(|bytes| bytes.map(|bytes| bytes as f64 / most.max(1) as f64))
        .collect();
    Some(Area {
        path: steps(&shares),
        peak: Peak::beside(first, end, format!("{} only in memory", human_size(own))),
        title: format!(
            "Only in the memory of its machine: at most {}\n{}",
            human_size(own),
            frame.between(
                cell_start(frame, first),
                cell_start(frame, end).min(frame.until)
            )
        ),
    })
}

/// `None` without a sample in the time.
pub(super) fn calls_area(rates: &[Option<f64>], frame: &Frame) -> Option<Area> {
    let known = rates.iter().flatten();
    let most = known.copied().max_by(f64::total_cmp)?;
    let cell = rates.iter().position(|rate| *rate == Some(most))?;
    let shares: Vec<Option<f64>> = rates
        .iter()
        .map(|rate| rate.map(|rate| if most > 0.0 { rate / most } else { 0.0 }))
        .collect();
    Some(Area {
        path: steps(&shares),
        peak: Peak::beside(cell, cell + 1, format!("{}/s", time::number(most))),
        title: format!(
            "Calls to the store: at most {} per second\n{}",
            time::number(most),
            frame.between(frame.start, frame.until)
        ),
    })
}
