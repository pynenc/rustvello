//! Many overlapping stretches as one line of colour, with a few numbers.

use chrono::{DateTime, Utc};

use super::range::TimeRange;
use super::words::position;

/// Buckets of a strip over the whole range.
pub const STRIP_BUCKETS: usize = 120;

/// Fixed steps, the same for every row, so that dark means the same everywhere.
const LEVELS: &[usize] = &[1, 5, 10, 20, 35];

/// Neighbours of one colour, as one piece.
#[derive(Debug, Clone, PartialEq)]
pub struct StripPiece {
    /// Percent of the range.
    pub left: f64,
    pub width: f64,
    /// 1 (light) to 5 (dark): the CSS classes `w1` to `w5`.
    pub level: usize,
    /// Most at the same time in this piece.
    pub most: usize,
}

/// A number written on the strip, at a peak or a real change.
#[derive(Debug, Clone, PartialEq)]
pub struct StripLabel {
    pub left: f64,
    pub value: usize,
    /// Of the bucket below it, for the colour of the text.
    pub level: usize,
}

/// How many stretches there were at the same time, over a range.
#[derive(Debug, Clone, PartialEq)]
pub struct Strip {
    /// The most at the same time in each bucket.
    pub buckets: Vec<usize>,
    pub peak: usize,
    pub peak_at: DateTime<Utc>,
    /// At the end of the range.
    pub now: usize,
}

impl Strip {
    /// Exact: counts at every start and end, not only at the edges of the buckets.
    pub fn new(spans: &[(DateTime<Utc>, DateTime<Utc>)], range: &TimeRange) -> Self {
        let mut changes: Vec<(DateTime<Utc>, i64)> = Vec::with_capacity(spans.len() * 2);
        for (start, end) in spans {
            if *end <= range.start || *start > range.end || end <= start {
                continue;
            }
            changes.push(((*start).max(range.start), 1));
            if *end < range.end {
                changes.push((*end, -1));
            }
        }
        // An end before a start at the same time: one took the place of the other.
        changes.sort_unstable();
        let bucket = |at| {
            let share = position(at, range.start, range.end) / 100.0;
            ((share * STRIP_BUCKETS as f64) as usize).min(STRIP_BUCKETS - 1)
        };
        let mut buckets = vec![0_usize; STRIP_BUCKETS];
        let (mut now, mut peak, mut peak_at, mut filled) = (0_i64, 0, range.start, 0);
        for (at, change) in changes {
            let index = bucket(at);
            let before = usize::try_from(now).unwrap_or(0);
            for value in &mut buckets[filled..=index] {
                *value = (*value).max(before);
            }
            now += change;
            let current = usize::try_from(now).unwrap_or(0);
            buckets[index] = buckets[index].max(current);
            if current > peak {
                (peak, peak_at) = (current, at);
            }
            filled = index;
        }
        let now = usize::try_from(now).unwrap_or(0);
        for value in &mut buckets[filled..] {
            *value = (*value).max(now);
        }
        Self {
            buckets,
            peak,
            peak_at,
            now,
        }
    }

    pub fn level(value: usize) -> usize {
        LEVELS.iter().filter(|from| value >= **from).count()
    }

    /// Words of the legend: `1+`, `5+`, …
    pub fn legend() -> Vec<(usize, String)> {
        LEVELS
            .iter()
            .enumerate()
            .map(|(index, from)| (index + 1, format!("{from}+")))
            .collect()
    }

    /// Level of `value` out of `limit`, in fifths: for busy slots.
    pub fn share_level(value: usize, limit: usize) -> usize {
        if value == 0 || limit == 0 {
            0
        } else {
            (value * 5).div_ceil(limit).min(5)
        }
    }

    pub fn pieces(&self) -> Vec<StripPiece> {
        self.pieces_by(Self::level)
    }

    /// Pieces with another rule for the colour. Level 0 is not drawn.
    pub fn pieces_by(&self, level: impl Fn(usize) -> usize) -> Vec<StripPiece> {
        let step = 100.0 / STRIP_BUCKETS as f64;
        let mut pieces: Vec<StripPiece> = Vec::new();
        let mut last_index = usize::MAX;
        for (index, value) in self.buckets.iter().enumerate() {
            let level = level(*value);
            if level == 0 {
                continue;
            }
            match pieces.last_mut() {
                Some(piece) if piece.level == level && last_index + 1 == index => {
                    piece.width += step;
                    piece.most = piece.most.max(*value);
                }
                _ => pieces.push(StripPiece {
                    left: index as f64 * step,
                    width: step,
                    level,
                    most: *value,
                }),
            }
            last_index = index;
        }
        pieces
    }

    /// The peak, then other tops and changes of a third or more, never two closer
    /// than `gap` buckets.
    pub fn labels(&self, gap: usize) -> Vec<StripLabel> {
        let value = |index: usize| self.buckets[index];
        let mut wanted: Vec<(usize, usize)> = Vec::new();
        for index in 0..STRIP_BUCKETS {
            let before = if index == 0 { 0 } else { value(index - 1) };
            let current = value(index);
            let change = current.abs_diff(before);
            if current > 0 && change * 3 >= current.max(before) && change > 0 {
                wanted.push((change.max(current), index));
            }
        }
        // Largest first; the earlier one of two equals.
        wanted.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
        let mut chosen: Vec<usize> = Vec::new();
        for (_, index) in wanted {
            if chosen
                .iter()
                .all(|other| other.abs_diff(index) >= gap.max(1))
            {
                chosen.push(index);
            }
        }
        chosen.sort_unstable();
        chosen
            .into_iter()
            .map(|index| StripLabel {
                left: index as f64 * 100.0 / STRIP_BUCKETS as f64,
                value: value(index),
                level: Self::level(value(index)),
            })
            .collect()
    }
}
