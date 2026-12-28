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
const EDGE_PX: f64 = 14.0;

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Mark {
    /// Where it stands, in percent: moved aside when another one is in the way.
    pub left: f64,
    /// Where it belongs. The browser places the marks again for its own width.
    pub at: f64,
    /// `ev-fail`, `ev-dead`, `ev-back` or `ev-emit`.
    pub class: String,
    pub text: String,
    /// The whole text.
    pub long: String,
    /// What stays of the text where there is no room.
    pub short: String,
    pub title: String,
    pub href: String,
    /// The run it is about, if it is one: a click opens it in the page.
    pub run: String,
    /// The event it is, if it is one: a click opens it in the page.
    pub event: String,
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
    let mut marks: Vec<Mark> = Vec::new();
    for (worker, at) in died {
        let name = if worker.pid == 0 {
            worker.name()
        } else {
            worker.pid.to_string()
        };
        marks.push(Mark {
            left: words::position(*at, range.start, range.end),
            class: "ev-dead".to_owned(),
            text: format!("✕ worker {name} died"),
            short: "✕".to_owned(),
            title: format!(
                "{} died, last sign of life at {} UTC",
                worker.name(),
                words::clock_ms(*at, now)
            ),
            href: format!("/runners/{}", worker.id),
            ..Mark::default()
        });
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
        marks.push(Mark {
            left: cluster.left,
            class: "ev-back".to_owned(),
            title: format!(
                "{text} {}: taken from a worker that gave no sign of life, and queued again",
                cluster.time(window)
            ),
            text: format!("↻ {text}"),
            short: format!("↻ {count}"),
            href: cluster.href("status=PendingRecovery,RunningRecovery&status_mode=history&"),
            run: cluster.only_run(),
            ..Mark::default()
        });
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
        marks.push(Mark {
            left: cluster.left,
            class: "ev-fail".to_owned(),
            text: text.clone(),
            short: text,
            title: format!(
                "{} failed {}",
                words::count(count, "run", "runs"),
                cluster.time(window)
            ),
            href: cluster.href("status=Failed&"),
            run: cluster.only_run(),
            ..Mark::default()
        });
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
            let (text, about, href, id) = match one.filter(|_| count == 1) {
                Some(event) => {
                    let started = event.triggered_invocation_ids.len();
                    let about = if started == 0 {
                        "it started no run".to_owned()
                    } else {
                        format!("it started {}", words::count(started, "run", "runs"))
                    };
                    let href = format!("/events/{}", event.event_id);
                    let id = event.event_id.clone();
                    (event.event_code.clone(), about, href, id)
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
                        String::new(),
                    )
                }
            };
            Mark {
                left: cluster.left,
                class: "ev-emit".to_owned(),
                title: format!("Event {text} {}\n{about}", cluster.time(window)),
                text: format!("◆ {text}"),
                short: "◆".to_owned(),
                href,
                event: id,
                ..Mark::default()
            }
        })
        .collect();
    side_by_side(marks)
}

/// Sort the marks and move them apart, so that none covers another one. A mark
/// takes its short text when the long one does not fit before the next mark.
fn side_by_side(mut marks: Vec<Mark>) -> Vec<Mark> {
    let width = |text: &str| px(text.chars().count() as f64 * CHAR_PX + EDGE_PX);
    for mark in &mut marks {
        mark.at = mark.left;
        mark.long.clone_from(&mark.text);
    }
    marks.sort_by(|a, b| a.at.total_cmp(&b.at));
    let lefts: Vec<f64> = marks.iter().map(|mark| mark.at).collect();
    let mut taken = 0.0_f64;
    for (index, mark) in marks.iter_mut().enumerate() {
        mark.left = mark.at.max(taken);
        let next = lefts.get(index + 1).copied().unwrap_or(f64::INFINITY);
        if mark.left + width(&mark.text) > next {
            mark.text.clone_from(&mark.short);
        }
        taken = mark.left + width(&mark.text);
    }
    // What went over the right end moves back, from the last one on.
    let mut limit = 100.0_f64;
    for mark in marks.iter_mut().rev() {
        let room = limit - width(&mark.text);
        if mark.left <= room {
            break;
        }
        mark.left = room.max(0.0);
        limit = mark.left;
    }
    marks
}
