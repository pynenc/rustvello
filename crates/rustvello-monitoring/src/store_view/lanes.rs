//! One lane for each keeper: what it was, on what footing, and who took over.

use chrono::Duration;
use rustvello_core::store_story::{Footing, KeeperTrack, StoryRole};

use super::flow::{self, Area, Cell, Peak};
use super::{px, same_host, style, time, words, At, Frame, Reading, BAND_MIDDLE_PX, LANE_PX};
use crate::runs::Worker;

/// A shorter silence, or time without a writer, is the time between two reports.
pub(super) const SHORTEST_GAP: Duration = Duration::milliseconds(200);
/// Bands narrower than this join when they touch.
const SMALL_PX: f64 = 3.0;
/// From this width on the epoch fits into the band of a writer.
const TEXT_PX: f64 = 64.0;

/// A time in which a keeper was one thing. Unlike a span of the diary it has an end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Stretch {
    pub from: At,
    pub to: At,
    pub role: StoryRole,
    pub footing: Footing,
    pub epoch: u64,
}

/// The spans of a keeper up to `until`, one after the other. A time without a span is
/// one in which nobody heard it. What still goes on ends at `until`.
pub(super) fn stretches(keeper: &KeeperTrack, until: At) -> Vec<Stretch> {
    let mut spans: Vec<_> = keeper.spans.iter().filter(|s| s.from <= until).collect();
    spans.sort_by_key(|span| span.from);
    let mut all: Vec<Stretch> = Vec::with_capacity(spans.len());
    let mut add = |stretch: Stretch| match all.last_mut() {
        Some(last)
            if (last.role, last.footing, last.epoch)
                == (stretch.role, stretch.footing, stretch.epoch) =>
        {
            last.to = stretch.to;
        }
        _ => all.push(stretch),
    };
    for (index, span) in spans.iter().enumerate() {
        let next = spans.get(index + 1).map_or(until, |next| next.from);
        let end = span.to.unwrap_or(next).clamp(span.from, next);
        let silent = next - end > SHORTEST_GAP;
        add(Stretch {
            from: span.from,
            to: if silent { end } else { next },
            role: span.role,
            footing: span.footing,
            epoch: span.epoch,
        });
        if silent {
            let stopped = span.role == StoryRole::Stopped;
            add(Stretch {
                from: end,
                to: next,
                role: if stopped { span.role } else { StoryRole::Away },
                footing: if stopped {
                    span.footing
                } else {
                    Footing::Nothing
                },
                epoch: span.epoch,
            });
        }
    }
    all
}

/// A stretch on the track, or many short ones together.
#[derive(Debug, Clone, PartialEq)]
pub struct Band {
    pub left: f64,
    pub width: f64,
    /// Its role and its footing: `r-writer f-disk`.
    pub class: String,
    pub text: String,
    pub title: String,
}

impl Band {
    pub fn style(&self) -> String {
        style(self.left, self.width)
    }
}

/// Which one is shown when many share a place: the one a person must not miss.
fn weight(stretch: &Stretch) -> u8 {
    match (stretch.role, stretch.footing) {
        (StoryRole::Away, _) => 5,
        (_, Footing::Memory) => 4,
        (_, Footing::CatchingUp) => 3,
        (StoryRole::Writer, _) => 2,
        (StoryRole::Copy, _) => 1,
        _ => 0,
    }
}

pub(super) fn bands(stretches: &[Stretch], frame: &Frame) -> Vec<Band> {
    struct Piece<'a> {
        left: f64,
        right: f64,
        shown: &'a Stretch,
        from: At,
        to: At,
        many: usize,
    }
    let mut pieces: Vec<Piece<'_>> = Vec::new();
    for stretch in stretches {
        let Some((left, width)) = frame.place(stretch.from, stretch.to) else {
            continue;
        };
        let small = width < px(SMALL_PX);
        match pieces.last_mut() {
            Some(last) if small && last.right - last.left < px(SMALL_PX) => {
                last.right = left + width;
                last.to = stretch.to;
                last.many += 1;
                if weight(stretch) > weight(last.shown) {
                    last.shown = stretch;
                }
            }
            _ => pieces.push(Piece {
                left,
                right: left + width,
                shown: stretch,
                from: stretch.from,
                to: stretch.to,
                many: 1,
            }),
        }
    }
    pieces
        .into_iter()
        .map(|piece| {
            let (role, footing) = (piece.shown.role, piece.shown.footing);
            let width = piece.right - piece.left;
            let is_writer = role == StoryRole::Writer;
            let mut what = words::is(role, footing);
            if is_writer || role == StoryRole::Copy {
                what = format!("{what}, epoch {}", piece.shown.epoch);
            }
            if piece.many > 1 {
                what = format!("{} changes in a short time, also: {what}", piece.many);
            }
            Band {
                left: piece.left,
                width,
                class: format!(
                    "{} {}",
                    words::role_class(role),
                    words::footing_class(footing)
                ),
                text: if is_writer && width >= px(TEXT_PX) {
                    format!("epoch {}", piece.shown.epoch)
                } else {
                    String::new()
                },
                title: format!("{what}\n{}", frame.between(piece.from, piece.to)),
            }
        })
        .collect()
}

/// A keeper on the page of the store.
#[derive(Debug, Clone)]
pub struct Lane {
    pub name: String,
    pub short: String,
    pub host: String,
    pub role: &'static str,
    pub role_class: &'static str,
    pub footing: &'static str,
    /// Its last flush, in words; empty when none is known.
    pub flush: String,
    pub bands: Vec<Band>,
    pub heat: Vec<Cell>,
    pub peak: Option<Peak>,
    pub refuge: Option<Area>,
}

/// What a keeper is at the end of the time.
fn last(stretches: &[Stretch]) -> (StoryRole, Footing) {
    stretches
        .last()
        .map_or((StoryRole::Away, Footing::Nothing), |s| (s.role, s.footing))
}

pub(super) fn lanes(reading: &Reading<'_>) -> Vec<Lane> {
    let frame = &reading.frame;
    let refuge: Vec<Vec<Option<u64>>> = reading
        .story
        .keepers
        .iter()
        .map(|keeper| flow::peaks(&keeper.samples, frame, |sample| Some(sample.refuge_bytes)))
        .collect();
    // One scale for all, so that two lanes can be compared.
    let most = refuge
        .iter()
        .flatten()
        .flatten()
        .copied()
        .max()
        .unwrap_or(0);
    reading
        .story
        .keepers
        .iter()
        .zip(&reading.lanes)
        .zip(&reading.names)
        .zip(&refuge)
        .map(|(((keeper, stretches), short), refuge)| {
            let flush = flow::peaks(&keeper.samples, frame, flow::longest_flush);
            let (role, footing) = last(stretches);
            Lane {
                name: keeper.name.clone(),
                short: short.clone(),
                host: keeper.host.clone(),
                role: words::role(role),
                role_class: words::role_class(role),
                footing: words::footing(role, footing),
                flush: flow::last_flush(keeper, frame).map_or_else(String::new, words::micros),
                bands: bands(stretches, frame),
                heat: flow::heat(&flush, frame),
                peak: flow::peak(&flush, words::micros),
                refuge: flow::refuge_area(refuge, most, frame),
            }
        })
        .collect()
}

/// The writer moved from one lane to another.
#[derive(Debug, Clone, PartialEq)]
pub struct Move {
    /// Places of the two ends in percent, and in pixels from the top of the lanes.
    pub left: f64,
    pub top: usize,
    pub to_left: f64,
    pub to_top: usize,
    pub title: String,
}

impl Move {
    /// The line in a box of 100 by the height of all lanes.
    pub fn path(&self) -> String {
        format!(
            "M{:.3} {}L{:.3} {}",
            self.left, self.top, self.to_left, self.to_top
        )
    }

    pub fn goes_down(&self) -> bool {
        self.to_top > self.top
    }
}

pub(super) fn moves(reading: &Reading<'_>) -> Vec<Move> {
    let frame = &reading.frame;
    let mut writers: Vec<(usize, &Stretch)> = reading
        .lanes
        .iter()
        .enumerate()
        .flat_map(|(lane, stretches)| stretches.iter().map(move |stretch| (lane, stretch)))
        .filter(|(_, stretch)| stretch.role == StoryRole::Writer)
        .collect();
    writers.sort_by_key(|(_, stretch)| (stretch.from, stretch.epoch));
    let name = |lane: usize| reading.names.get(lane).map_or("", String::as_str);
    let top = |lane: usize| lane * LANE_PX + BAND_MIDDLE_PX;
    writers
        .windows(2)
        .filter_map(|pair| {
            let [(before, old), (after, new)] = pair else {
                return None;
            };
            if before == after || !frame.has(new.from) || new.from > frame.until {
                return None;
            }
            // The old one may not have known yet that it is over.
            let left_at = old.to.min(new.from);
            let without = time::seconds_between(left_at, new.from);
            let gap = if new.from - left_at >= SHORTEST_GAP {
                format!("{} without a writer", time::duration(without))
            } else {
                "without a gap".to_owned()
            };
            Some(Move {
                left: frame.left(left_at),
                top: top(*before),
                to_left: frame.left(new.from),
                to_top: top(*after),
                title: format!(
                    "{} took over from {}\n{} UTC, epoch {}, {gap}",
                    name(*after),
                    name(*before),
                    time::clock_ms(new.from, frame.end),
                    new.epoch
                ),
            })
        })
        .collect()
}

/// A time that concerns the whole store.
#[derive(Debug, Clone, PartialEq)]
pub struct Shade {
    pub left: f64,
    pub width: f64,
    /// `on-memory`, `no-writer` or `slowed`.
    pub class: &'static str,
    pub title: String,
}

impl Shade {
    pub fn style(&self) -> String {
        style(self.left, self.width)
    }
}

/// A keeper on the timeline of the runs.
#[derive(Debug, Clone)]
pub struct ThinLane {
    pub name: String,
    pub short: String,
    pub role: &'static str,
    pub role_class: &'static str,
    pub footing: &'static str,
    /// The tip of its label.
    pub title: String,
    pub bands: Vec<Band>,
}

pub(super) fn thin_lanes(reading: &Reading<'_>, workers: &[Worker]) -> Vec<ThinLane> {
    reading
        .story
        .keepers
        .iter()
        .zip(&reading.lanes)
        .zip(&reading.names)
        .map(|((keeper, stretches), short)| {
            let (role, footing) = last(stretches);
            let mates: Vec<String> = workers
                .iter()
                .filter(|worker| same_host(&worker.host, &keeper.host))
                .map(Worker::name)
                .collect();
            let mut title = format!("{}\n{}", keeper.name, words::is(role, footing));
            if !mates.is_empty() {
                title = format!("{title}\nOn the machine of worker {}", mates.join(", "));
            }
            ThinLane {
                name: keeper.name.clone(),
                short: short.clone(),
                role: words::role(role),
                role_class: words::role_class(role),
                footing: words::footing(role, footing),
                title,
                bands: bands(stretches, &reading.frame),
            }
        })
        .collect()
}
