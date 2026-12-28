//! What happened: the marks under the time axis.

use std::collections::{BTreeSet, HashMap};

use chrono::{DateTime, Utc};
use rustvello_proto::status::InvocationStatus;
use rustvello_proto::trigger::EventRecord;

use super::bars::{px, zoom_to};
use super::Scope;
use crate::runs::{words, RunState, RunWindow, Worker};

/// Events of one kind closer than this are one mark.
const CLOSE_PX: f64 = 26.0;
/// Width of a character of a mark, and of its border and padding.
const CHAR_PX: f64 = 6.2;
const EDGE_PX: f64 = 12.0;

#[derive(Debug, Clone, PartialEq)]
pub struct Mark {
    pub left: f64,
    /// `ev-fail`, `ev-dead`, `ev-back` or `ev-emit`.
    pub class: String,
    pub text: String,
    pub title: String,
    pub href: String,
    /// The run it is about, if it is one: a click opens it in the page.
    pub run: String,
}

/// Runs of one kind of event that happened at almost the same time.
struct Cluster<'a> {
    first: DateTime<Utc>,
    last: DateTime<Utc>,
    left: f64,
    runs: BTreeSet<&'a str>,
}

fn clusters<'a>(window: &RunWindow, mut events: Vec<(DateTime<Utc>, &'a str)>) -> Vec<Cluster<'a>> {
    let range = &window.range;
    events.retain(|(at, _)| *at >= range.start && *at <= range.end);
    events.sort_unstable();
    let mut clusters: Vec<Cluster<'a>> = Vec::new();
    let mut last_left = f64::NEG_INFINITY;
    for (at, run) in events {
        let left = words::position(at, range.start, range.end);
        match clusters.last_mut() {
            Some(cluster) if left - last_left < px(CLOSE_PX) => {
                cluster.last = at;
                cluster.runs.insert(run);
            }
            _ => clusters.push(Cluster {
                first: at,
                last: at,
                left,
                runs: BTreeSet::from([run]),
            }),
        }
        last_left = left;
    }
    clusters
}

impl Cluster<'_> {
    fn time(&self, window: &RunWindow) -> String {
        let now = window.as_of();
        if self.first == self.last {
            format!("at {} UTC", words::clock(self.first, now))
        } else {
            format!(
                "{} to {} UTC",
                words::clock(self.first, now),
                words::clock(self.last, now)
            )
        }
    }

    fn only_run(&self) -> String {
        match (self.runs.len(), self.runs.first()) {
            (1, Some(run)) => (*run).to_owned(),
            _ => String::new(),
        }
    }

    /// The page of the run, or the list of the runs.
    fn href(&self, query: &str) -> String {
        match (self.runs.len(), self.runs.first()) {
            (1, Some(run)) => format!("/invocations/{run}"),
            _ => format!(
                "/invocations?{query}{}",
                zoom_to(self.first, self.last).query()
            ),
        }
    }
}

/// `died`: the workers that died in the range, and when.
pub(super) fn marks(window: &RunWindow, died: &[(&Worker, DateTime<Utc>)]) -> Vec<Mark> {
    let range = &window.range;
    let now = window.as_of();
    // Each with its short text.
    let mut marks: Vec<(Mark, String)> = Vec::new();
    for (worker, at) in died {
        let name = if worker.pid == 0 {
            worker.name()
        } else {
            worker.pid.to_string()
        };
        let mark = Mark {
            left: words::position(*at, range.start, range.end),
            class: "ev-dead".to_owned(),
            text: format!("✕ worker {name} died"),
            title: format!(
                "{} died, last sign of life at {} UTC",
                worker.name(),
                words::clock_ms(*at, now)
            ),
            href: format!("/runners/{}", worker.id),
            run: String::new(),
        };
        marks.push((mark, "✕".to_owned()));
    }
    let recovered = window
        .runs
        .iter()
        .flat_map(|run| run.history.iter().map(move |entry| (run, entry)))
        .filter(|(_, entry)| {
            matches!(
                entry.status_record.status,
                InvocationStatus::RunningRecovery | InvocationStatus::PendingRecovery
            )
        })
        .map(|(run, entry)| (entry.status_record.timestamp, run.id.as_str()))
        .collect();
    for cluster in clusters(window, recovered) {
        let count = cluster.runs.len();
        let text = format!("{} recovered", words::count(count, "run", "runs"));
        let mark = Mark {
            left: cluster.left,
            class: "ev-back".to_owned(),
            title: format!(
                "{text} {}: taken from a worker that gave no sign of life, and queued again",
                cluster.time(window)
            ),
            text: format!("↻ {text}"),
            href: cluster.href("status=PendingRecovery,RunningRecovery&status_mode=history&"),
            run: cluster.only_run(),
        };
        marks.push((mark, format!("↻ {count}")));
    }
    let failed = window
        .runs
        .iter()
        .filter(|run| run.state == RunState::Failed)
        .map(|run| (run.since, run.id.as_str()))
        .collect();
    for cluster in clusters(window, failed) {
        let count = cluster.runs.len();
        let text = format!("! {count}");
        let mark = Mark {
            left: cluster.left,
            class: "ev-fail".to_owned(),
            text: text.clone(),
            title: format!(
                "{} failed {}",
                words::count(count, "run", "runs"),
                cluster.time(window)
            ),
            href: cluster.href("status=Failed&"),
            run: cluster.only_run(),
        };
        marks.push((mark, text));
    }
    side_by_side(marks)
}

/// The events that the app emitted. A filtered page shows those of its runs.
pub(super) fn emitted(window: &RunWindow, scope: &Scope<'_>) -> Vec<Mark> {
    let codes: HashMap<&str, &EventRecord> = scope
        .events
        .iter()
        .filter(|event| {
            let runs = event
                .emitted_by_invocation_id
                .iter()
                .chain(&event.triggered_invocation_ids);
            !scope.filtered || runs.into_iter().any(|id| window.run(id.as_str()).is_some())
        })
        .map(|event| (event.event_id.as_str(), event))
        .collect();
    let events = codes
        .values()
        .map(|event| (event.timestamp, event.event_id.as_str()))
        .collect();
    let marks = clusters(window, events)
        .into_iter()
        .map(|cluster| {
            let count = cluster.runs.len();
            let one = cluster.runs.first().and_then(|id| codes.get(id));
            let (text, about, href) = match one.filter(|_| count == 1) {
                Some(event) => {
                    let started = event.triggered_invocation_ids.len();
                    let about = if started == 0 {
                        "it started no run".to_owned()
                    } else {
                        format!("it started {}", words::count(started, "run", "runs"))
                    };
                    let href = format!("/events/{}", event.event_id);
                    (event.event_code.clone(), about, href)
                }
                None => {
                    let names: BTreeSet<&str> = cluster
                        .runs
                        .iter()
                        .filter_map(|id| Some(codes.get(id)?.event_code.as_str()))
                        .collect();
                    let names: Vec<&str> = names.into_iter().take(6).collect();
                    (
                        format!("{count} events"),
                        format!("{}\nClick to zoom in", names.join(", ")),
                        scope.link(&zoom_to(cluster.first, cluster.last)),
                    )
                }
            };
            let mark = Mark {
                left: cluster.left,
                class: "ev-emit".to_owned(),
                title: format!("Event {text} {}\n{about}", cluster.time(window)),
                text: format!("◆ {text}"),
                href,
                run: String::new(),
            };
            (mark, "◆".to_owned())
        })
        .collect();
    side_by_side(marks)
}

/// Sort the marks and move them apart, so that none covers another one. A mark
/// takes its short text when the long one does not fit before the next mark.
fn side_by_side(mut marks: Vec<(Mark, String)>) -> Vec<Mark> {
    let width = |text: &str| px(text.chars().count() as f64 * CHAR_PX + EDGE_PX);
    marks.sort_by(|a, b| a.0.left.total_cmp(&b.0.left));
    let lefts: Vec<f64> = marks.iter().map(|(mark, _)| mark.left).collect();
    let mut taken = 0.0_f64;
    let mut placed: Vec<Mark> = Vec::with_capacity(marks.len());
    for (index, (mut mark, short)) in marks.into_iter().enumerate() {
        mark.left = mark.left.max(taken);
        let next = lefts.get(index + 1).copied().unwrap_or(f64::INFINITY);
        if mark.left + width(&mark.text) > next {
            mark.text = short;
        }
        taken = mark.left + width(&mark.text);
        placed.push(mark);
    }
    // What went over the right end moves back, from the last one on.
    let mut limit = 100.0_f64;
    for mark in placed.iter_mut().rev() {
        let room = limit - width(&mark.text);
        if mark.left <= room {
            break;
        }
        mark.left = room.max(0.0);
        limit = mark.left;
    }
    placed
}
