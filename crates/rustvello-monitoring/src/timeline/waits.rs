//! Why runs wait: one strip for all reasons, then one per reason.

use std::collections::HashMap;

use crate::runs::{words, Activity, RunWindow, Strip, WaitReason};

/// Reasons with a row of their own. The rows grow with the reasons, never with
/// the runs, and with many keys under a limit only the longest lines get one.
pub const MAX_REASONS: usize = 12;
/// Buckets between two numbers on a strip: room for three digits.
const NUMBER_GAP: usize = 5;

/// A stretch of one colour.
#[derive(Debug, Clone, PartialEq)]
pub struct Piece {
    pub left: f64,
    pub width: f64,
    pub class: String,
    pub title: String,
}

impl Piece {
    pub fn style(&self) -> String {
        super::bars::place(self.left, self.width)
    }
}

/// A number on the strip.
#[derive(Debug, Clone, PartialEq)]
pub struct Number {
    pub left: f64,
    pub class: String,
    pub value: usize,
}

impl Number {
    /// The last one stays inside the track.
    pub fn style(&self) -> String {
        format!("left:min({:.3}%, 100% - 24px)", self.left)
    }
}

/// One row: how many at the same time.
#[derive(Debug, Clone)]
pub struct StripRow {
    pub kind: &'static str,
    pub what: String,
    /// "in use of limit"; empty when there is none, or when it is not known.
    pub limit: String,
    pub title: String,
    pub now: usize,
    pub peak: usize,
    pub pieces: Vec<Piece>,
    pub numbers: Vec<Number>,
    /// One reason of this row and a task that has it, to look its limit up.
    pub source: Option<(String, WaitReason)>,
}

impl StripRow {
    fn new(
        window: &RunWindow,
        kind: &'static str,
        what: String,
        strip: &Strip,
        noun: &str,
        family: char,
        level: impl Fn(usize) -> usize,
    ) -> Self {
        let pieces = strip
            .pieces_by(&level)
            .into_iter()
            .map(|piece| Piece {
                left: piece.left,
                width: piece.width,
                class: format!("{family}{}", piece.level),
                title: format!("up to {} {noun}", piece.most),
            })
            .collect();
        let numbers = strip
            .labels(NUMBER_GAP)
            .into_iter()
            .map(|label| Number {
                left: label.left,
                class: format!("{family}{}", level(label.value)),
                value: label.value,
            })
            .collect();
        Self {
            title: if strip.peak == 0 {
                format!("{kind}, {what}")
            } else {
                format!(
                    "{kind}, {what}: at most {} at the same time, at {} UTC",
                    strip.peak,
                    words::clock(strip.peak_at, window.as_of())
                )
            },
            kind,
            what,
            limit: String::new(),
            now: strip.now,
            peak: strip.peak,
            pieces,
            numbers,
            source: None,
        }
    }
}

/// The waiting part of the page.
#[derive(Debug, Clone)]
pub struct Waits {
    pub all: StripRow,
    pub busy: StripRow,
    pub reasons: Vec<StripRow>,
    /// Reasons without a row.
    pub more: usize,
}

/// `filtered`: the window holds only some runs, so "busy" is not the whole picture.
pub fn waits(window: &RunWindow, filtered: bool) -> Waits {
    let by_reason = window.waits();
    let spans: Vec<_> = by_reason.values().flatten().copied().collect();
    let all = Strip::new(&spans, &window.range);
    let peak = if all.peak == 0 {
        "nothing waited".to_owned()
    } else {
        format!(
            "all reasons, peak {} at {}",
            all.peak,
            words::clock(all.peak_at, window.as_of())
        )
    };
    let all = StripRow::new(window, "Waiting", peak, &all, "waiting", 'w', Strip::level);

    let alive = window.slots_alive();
    let slots = if alive > 0 {
        alive
    } else {
        // Nobody answers any more: the slots that were there.
        window
            .workers
            .iter()
            .map(crate::runs::Worker::own_slots)
            .sum()
    };
    let what = if filtered { "these runs" } else { "all tasks" };
    let mut busy = StripRow::new(
        window,
        "Busy slots",
        what.to_owned(),
        &Strip::new(&window.busy(), &window.range),
        "running",
        'u',
        |value| Strip::share_level(value, slots),
    );
    if alive > 0 {
        busy.limit = format!("of {alive}");
    }

    let mut sources: HashMap<(&'static str, String), (&str, &WaitReason)> = HashMap::new();
    for run in &window.runs {
        for segment in &run.segments {
            if let Activity::Waits(reason) = &segment.activity {
                sources
                    .entry((reason.kind(), reason.what(run.task_id())))
                    .or_insert((run.task_id(), reason));
            }
        }
    }
    let mut reasons: Vec<StripRow> = by_reason
        .into_iter()
        .filter_map(|((_, kind, what), spans)| {
            let strip = Strip::new(&spans, &window.range);
            // Waits of no length are no line.
            (strip.peak > 0).then(|| {
                let source = sources
                    .get(&(kind, what.clone()))
                    .map(|(task, reason)| ((*task).to_owned(), (*reason).clone()));
                let row = StripRow::new(window, kind, what, &strip, "waiting", 'w', Strip::level);
                StripRow { source, ..row }
            })
        })
        .collect();
    let more = reasons.len().saturating_sub(MAX_REASONS);
    if more > 0 {
        let mut peaks: Vec<(usize, usize)> = reasons
            .iter()
            .enumerate()
            .map(|(index, row)| (row.peak, index))
            .collect();
        // Highest first, the earlier one of two equals.
        peaks.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
        let mut kept: Vec<usize> = peaks
            .into_iter()
            .take(MAX_REASONS)
            .map(|(_, index)| index)
            .collect();
        kept.sort_unstable();
        let mut index = 0;
        reasons.retain(|_| {
            index += 1;
            kept.binary_search(&(index - 1)).is_ok()
        });
    }
    Waits {
        all,
        busy,
        reasons,
        more,
    }
}
