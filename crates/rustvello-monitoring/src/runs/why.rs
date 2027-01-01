//! Why a run got each of its states, in plain words.
//!
//! The text comes from the history notes, the segments, the worker records and the
//! neighbours of an entry. What is not known is left out: an entry of an older
//! version gets less text, never a guess.

use chrono::{DateTime, Utc};
use rustvello_core::history_note::HistoryNote;
use rustvello_core::suspension::Waiting;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::payload::human_size;
use rustvello_proto::status::InvocationStatus;

use super::words::{self, seconds_between};
use super::{history_note, Activity, Outcome, Run, Segment, WaitReason};

/// Two times closer than this are the same moment for a person.
const SAME: f64 = 0.001;
/// A retry taken this soon after its planned time started as planned.
const ON_TIME: f64 = 1.0;

/// Who submitted a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    /// Another run. The page puts its name behind the text.
    Run,
    /// The end of this many runs, through `then` or `when_all`.
    Steps(usize),
    /// A program that is no worker.
    Outside,
    /// No run did, for example a trigger.
    Unknown,
}

impl Origin {
    pub fn text(self) -> String {
        match self {
            Self::Run => "started by".to_owned(),
            Self::Steps(1) => "started after 1 run ended".to_owned(),
            Self::Steps(count) => format!("started after {count} runs ended"),
            Self::Outside => "called from outside a task".to_owned(),
            Self::Unknown => "not started by a run".to_owned(),
        }
    }
}

/// What the text needs besides the run itself.
pub struct Facts<'a> {
    /// Name of the worker process behind a slot: `3826`.
    pub worker: &'a dyn Fn(&str) -> String,
    /// Silence after which a worker counts as dead, in seconds.
    pub dead_after: f64,
    pub origin: Origin,
    /// What it waits for now, for a history without notes.
    pub waiting: Option<&'a Waiting>,
    /// Options of the task, if known.
    pub config: Option<&'a TaskConfig>,
    /// Most recoveries, if known and if there is a limit.
    pub max_recoveries: Option<u32>,
    /// Bytes of the result, if there is one.
    pub result_size: Option<u64>,
    /// Type of the stored error, if there is one.
    pub error_type: Option<&'a str>,
}

/// Why `run` got the state of the history entry at `index`; empty when nothing is
/// known besides the state itself.
pub fn why(run: &Run, index: usize, facts: &Facts<'_>) -> String {
    let Some(entry) = run.history.get(index) else {
        return String::new();
    };
    use InvocationStatus as S;
    let text = match entry.status_record.status {
        S::Registered if index == 0 => facts.origin.text(),
        S::Pending => taken(run, index),
        S::Running => running(run, index, facts),
        S::Retry => will_retry(run, index, facts),
        S::RunningRecovery | S::PendingRecovery => recovered(run, index, facts),
        S::Rerouted => queued_again(run, index, facts),
        S::ConcurrencyControlled => no_place(facts),
        S::ConcurrencyControlledFinal => "refused by its concurrency limit".to_owned(),
        S::Success => facts.result_size.map_or_else(
            || "ended".to_owned(),
            |size| format!("returned a result, {}", human_size(size)),
        ),
        S::Failed => failed(run, index, facts),
        _ => String::new(),
    };
    // A message that is no note was written by the app or by a newer version.
    match entry.message.as_deref().map(str::trim) {
        Some(message) if !message.is_empty() && history_note(entry).is_none() => {
            if text.is_empty() {
                message.to_owned()
            } else {
                format!("{text}; {message}")
            }
        }
        _ => text,
    }
}

/// Whether a `Retry` entry is a sleep or a wait for a signal, and no failed attempt.
pub fn is_wait(run: &Run, index: usize, waiting: Option<&Waiting>) -> bool {
    matches!(
        note_at(run, index, waiting),
        Some(HistoryNote::Sleep { .. } | HistoryNote::Signal { .. })
    )
}

/// The number of the attempt at the entry at `index`. The last one is
/// [`Run::attempts`].
pub fn attempt(run: &Run, index: usize) -> usize {
    super::model::attempts(&run.history[..=index], run.gap)
}

/// `attempt 5`, or `an attempt` after states that were not read: nobody counted them.
pub fn attempt_words(run: &Run, index: usize) -> String {
    if is_after_gap(run, index) {
        "an attempt".to_owned()
    } else {
        format!("attempt {}", attempt(run, index))
    }
}

pub(super) fn is_after_gap(run: &Run, index: usize) -> bool {
    run.gap.is_some_and(|gap| index >= gap)
}

/// A duration that somebody chose, without zeros that say nothing: `3 s`, `16 s`.
/// The history is written a moment after the plan, so it is rounded to 0.1 s.
pub fn planned(seconds: f64) -> String {
    let rounded = if seconds >= 1.0 {
        (seconds * 10.0).round() / 10.0
    } else {
        seconds
    };
    words::duration(rounded)
        .replace(".00 s", " s")
        .replace(".0 s", " s")
}

fn time_of(entry: &InvocationHistory) -> DateTime<Utc> {
    entry.status_record.timestamp
}

/// The state before it, if it was read.
fn before(run: &Run, index: usize) -> Option<&InvocationHistory> {
    if run.gap == Some(index) {
        return None;
    }
    run.history.get(index.checked_sub(1)?)
}

/// The note of an entry. The last entry of an older history has none, but the store
/// knows what the run waits for now.
fn note_at(run: &Run, index: usize, waiting: Option<&Waiting>) -> Option<HistoryNote> {
    history_note(run.history.get(index)?).or_else(|| {
        let is_last = index + 1 == run.history.len();
        waiting.filter(|_| is_last).map(HistoryNote::suspended)
    })
}

fn taken(run: &Run, index: usize) -> String {
    let Some(previous) = before(run, index) else {
        return String::new();
    };
    let (from, to) = (time_of(previous), time_of(&run.history[index]));
    if let Some(HistoryNote::Rated { since, key }) = history_note(&run.history[index]) {
        let waited = words::duration(seconds_between(since, to));
        return match key {
            Some(key) if !key.is_empty() => format!("waited {waited} for its rate limit, {key}"),
            _ => format!("waited {waited} for its rate limit"),
        };
    }
    let waits: Vec<(&WaitReason, f64)> = run
        .segments
        .iter()
        .filter(|segment| segment.start >= from && segment.end <= to)
        .filter_map(|segment| match &segment.activity {
            Activity::Waits(reason) => Some((reason, segment.seconds())),
            _ => None,
        })
        .collect();
    let queue = waits
        .iter()
        .rev()
        .find_map(|(reason, seconds)| match reason {
            WaitReason::Queue(queue) => Some((queue, *seconds)),
            _ => None,
        });
    let other = waits
        .iter()
        .find(|(reason, _)| !matches!(reason, WaitReason::Queue(_)));
    match (other, queue) {
        (None, Some((queue, seconds))) => {
            format!("left queue {queue} after {}", words::duration(seconds))
        }
        (Some((WaitReason::NextAttempt, _)), Some((queue, late))) if late < ON_TIME => format!(
            "left queue {queue} after {}, as planned",
            words::duration(seconds_between(from, to))
        ),
        (Some((WaitReason::NextAttempt, _)), Some((queue, late))) => format!(
            "left queue {queue} {} after the planned time",
            words::duration(late)
        ),
        (Some((WaitReason::Sleep(name), _)), Some((queue, late))) => format!(
            "sleep {name} ended, left queue {queue} after {}",
            words::duration(late)
        ),
        (Some((WaitReason::Sleep(name), seconds)), None) => {
            format!("slept {}, {name}", words::duration(*seconds))
        }
        (Some((WaitReason::Signal(name), seconds)), _) => {
            format!("waited {} for signal {name}", words::duration(*seconds))
        }
        (Some((WaitReason::Place, seconds)), _) => {
            format!("waited {} for a free place", words::duration(*seconds))
        }
        (Some((_, seconds)), _) => format!("taken after {}", words::duration(*seconds)),
        (None, None) => String::new(),
    }
}

fn running(run: &Run, index: usize, facts: &Facts<'_>) -> String {
    let started = time_of(&run.history[index]);
    let which = attempt_words(run, index);
    let place = run.segments.iter().rposition(|segment| {
        segment.start == started && matches!(segment.activity, Activity::Runs(_))
    });
    let Some(place) = place else {
        return which;
    };
    // What ran before the gap says nothing about a start after it.
    let read_from = run
        .gap
        .filter(|gap| index >= *gap)
        .map(|gap| time_of(&run.history[gap]));
    let resumed = run.segments[..place]
        .iter()
        .rev()
        .take_while(|segment| read_from.is_none_or(|from| segment.start >= from))
        .find_map(|segment| match segment.activity {
            Activity::Runs(outcome) => Some(outcome),
            _ => None,
        })
        == Some(Outcome::Suspended);
    let goes_on = if resumed {
        ", goes on after its wait"
    } else {
        ""
    };
    let segment = &run.segments[place];
    let cut = if segment.activity == Activity::Runs(Outcome::CutOff) {
        let silent = run.segments.get(place + 1).map_or(0.0, Segment::seconds);
        if silence_is_known(silent, facts) {
            format!(
                ", cut off: last sign of life at {}",
                words::clock_ms(segment.end, run.submitted)
            )
        } else {
            ", cut off: its worker died".to_owned()
        }
    } else {
        String::new()
    };
    format!("{which}{goes_on}{cut}")
}

/// Without a record of the worker the segments assume the shortest possible
/// silence. Only a longer one was measured.
fn silence_is_known(silent: f64, facts: &Facts<'_>) -> bool {
    silent > facts.dead_after + SAME
}

fn will_retry(run: &Run, index: usize, facts: &Facts<'_>) -> String {
    let at = time_of(&run.history[index]);
    let clock = |until: DateTime<Utc>| words::clock(until, at);
    match note_at(run, index, facts.waiting) {
        Some(HistoryNote::NextAttempt { at: next, error }) => {
            let which = attempt_words(run, index);
            // The type is short; the whole error is in the title of the row.
            let error = error
                .as_deref()
                .and_then(|error| error.split(": ").next())
                .map_or_else(|| " failed".to_owned(), |kind| format!(": {kind}"));
            let next = next.map_or_else(
                || "back in its queue".to_owned(),
                |next| format!("next in {}", planned(seconds_between(at, next).max(0.0))),
            );
            format!("{which}{error}, {next}")
        }
        Some(HistoryNote::Sleep { name, until }) => {
            format!("sleeps until {}, {name}", clock(until))
        }
        Some(HistoryNote::Signal { name, until }) => until.map_or_else(
            || format!("waits for signal {name}"),
            |until| format!("waits for signal {name} until {}", clock(until)),
        ),
        _ => String::new(),
    }
}

fn recovered(run: &Run, index: usize, facts: &Facts<'_>) -> String {
    let at = time_of(&run.history[index]);
    let lost = run
        .segments
        .iter()
        .rev()
        .find(|segment| {
            segment.end == at && matches!(segment.activity, Activity::Silent | Activity::Taken)
        })
        .and_then(|segment| Some((segment, segment.slot.as_deref()?)));
    let Some((segment, slot)) = lost else {
        return "its worker died".to_owned();
    };
    let worker = (facts.worker)(slot);
    let seconds = segment.seconds();
    if segment.activity == Activity::Taken {
        return format!(
            "worker process {worker} had it for {} and did not start it",
            words::duration(seconds)
        );
    }
    let limit = planned(facts.dead_after);
    if silence_is_known(seconds, facts) {
        format!(
            "worker process {worker} silent for {}, limit {limit}",
            words::duration(seconds)
        )
    } else {
        format!("worker process {worker} silent for more than {limit}")
    }
}

fn queued_again(run: &Run, index: usize, facts: &Facts<'_>) -> String {
    use InvocationStatus as S;
    let Some(previous) = before(run, index) else {
        return String::new();
    };
    match previous.status_record.status {
        S::RunningRecovery | S::PendingRecovery if is_after_gap(run, index) => {
            "same run, same id".to_owned()
        }
        S::RunningRecovery | S::PendingRecovery => {
            let count = run.history[..index]
                .iter()
                .filter(|entry| {
                    matches!(
                        entry.status_record.status,
                        S::RunningRecovery | S::PendingRecovery
                    )
                })
                .count();
            let most = facts
                .max_recoveries
                .map_or_else(String::new, |most| format!(" of at most {most}"));
            format!("same run, same id; recovery {count}{most}")
        }
        S::ConcurrencyControlled => format!(
            "a place came free after {}",
            words::duration(seconds_between(
                time_of(previous),
                time_of(&run.history[index])
            ))
        ),
        _ => "put back into its queue".to_owned(),
    }
}

fn no_place(facts: &Facts<'_>) -> String {
    facts.config.map_or_else(
        || "no free place under its concurrency limit".to_owned(),
        |config| {
            format!(
                "no free place, at most {} at once",
                config.running_concurrency.unwrap_or(1)
            )
        },
    )
}

fn failed(run: &Run, index: usize, facts: &Facts<'_>) -> String {
    use InvocationStatus as S;
    let ran = before(run, index).is_some_and(|entry| entry.status_record.status == S::Running);
    if !ran && run.gap != Some(index) {
        return facts.error_type.map_or_else(
            || "ended without another attempt".to_owned(),
            |kind| format!("ended without another attempt: {kind}"),
        );
    }
    if is_after_gap(run, index) {
        // Nobody counted its retries.
        return format!("{} failed", attempt_words(run, index));
    }
    let number = attempt(run, index);
    let mut retries = 0;
    for entry in &run.history[..index] {
        match history_note(entry) {
            Some(HistoryNote::NextAttempt { .. }) => retries += 1,
            // It may be a retry or a wait, so the retries cannot be counted.
            None if entry.status_record.status == S::Retry => {
                return format!("attempt {number} failed");
            }
            _ => {}
        }
    }
    let Some(most) = facts.config.map(|config| config.max_retries as usize) else {
        return format!("attempt {number} failed");
    };
    if most == 0 {
        format!("attempt {number} failed, the task has no retries")
    } else if retries >= most {
        format!("attempt {} of {} failed, none left", retries + 1, most + 1)
    } else {
        format!("attempt {number} failed and is not tried again")
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use chrono::{Duration, TimeZone};
    use rustvello_core::suspension::WaitKind;
    use rustvello_proto::identifiers::{InvocationId, RunnerId};
    use rustvello_proto::status::{InvocationStatus as S, InvocationStatusRecord};

    use super::super::load::finish_run;
    use super::super::model::LifeContext;
    use super::super::{build_segments, RunIdentity};
    use super::*;

    fn at(ms: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap() + Duration::milliseconds(ms)
    }

    /// `(status, time in ms, slot, message)` for each entry; every worker was last
    /// seen at 6 s.
    fn run(entries: &[(S, i64, &str, Option<HistoryNote>)]) -> Run {
        run_with_gap(entries, None)
    }

    fn run_with_gap(entries: &[(S, i64, &str, Option<HistoryNote>)], gap: Option<usize>) -> Run {
        let id = InvocationId::from("run");
        let history: Vec<InvocationHistory> = entries
            .iter()
            .map(|(status, ms, slot, note)| {
                let slot = (!slot.is_empty()).then(|| RunnerId::from_string(*slot));
                let mut record = InvocationStatusRecord::new(*status, slot);
                record.timestamp = at(*ms);
                let message = note.as_ref().map(ToString::to_string);
                InvocationHistory::new(id.clone(), record, message)
            })
            .collect();
        let last_seen = HashMap::from([("known".to_owned(), at(6_000))]);
        let segments = build_segments(
            &history,
            &LifeContext {
                now: at(60_000),
                queue: None,
                rate_wait: None,
                last_seen: &last_seen,
                dead_after: 16,
                gap,
            },
        );
        let identity = RunIdentity {
            task_id: "rust::shop.sync".to_owned(),
            call_id: "rust::shop.sync:1".to_owned(),
            parent: None,
            workflow: None,
        };
        finish_run(
            id.to_string(),
            Arc::new(identity),
            history,
            gap,
            segments,
            None,
        )
    }

    fn name(slot: &str) -> String {
        let pid = if slot == "known" { "3826" } else { "3827" };
        pid.to_owned()
    }

    fn facts(config: Option<&TaskConfig>) -> Facts<'_> {
        Facts {
            worker: &name,
            dead_after: 16.0,
            origin: Origin::Outside,
            waiting: None,
            config,
            max_recoveries: Some(3),
            result_size: Some(54),
            error_type: Some("ConnectionError"),
        }
    }

    fn all(run: &Run, facts: &Facts<'_>) -> Vec<String> {
        (0..run.history.len())
            .map(|index| why(run, index, facts))
            .collect()
    }

    fn retry(next_ms: i64) -> HistoryNote {
        HistoryNote::NextAttempt {
            at: Some(at(next_ms)),
            error: Some("ConnectionError: reset by shop: 1".to_owned()),
        }
    }

    #[test]
    fn a_recovered_run_says_who_died_and_how_it_was_noticed() {
        let run = run(&[
            (S::Registered, 0, "", None),
            (S::Pending, 6, "known", None),
            (S::Running, 6, "known", None),
            (S::RunningRecovery, 22_100, "", None),
            (S::Rerouted, 22_100, "", None),
            (S::Pending, 22_107, "other", None),
            (S::Running, 22_108, "other", None),
            (S::Success, 31_500, "other", None),
        ]);
        assert_eq!(
            all(&run, &facts(None)),
            [
                "called from outside a task",
                "left queue default after 6 ms",
                "attempt 1, cut off: last sign of life at 12:00:06.000",
                "worker process 3826 silent for 16.1 s, limit 16 s",
                "same run, same id; recovery 1 of at most 3",
                "left queue default after 7 ms",
                "attempt 2",
                "returned a result, 54 B",
            ]
        );
    }

    #[test]
    fn a_silence_that_was_not_measured_is_not_given_as_a_number() {
        let run = run(&[
            (S::Registered, 0, "", None),
            (S::Pending, 0, "gone", None),
            (S::PendingRecovery, 5_000, "", None),
            (S::Rerouted, 5_000, "", None),
            (S::Running, 6_000, "gone", None),
            (S::RunningRecovery, 40_000, "", None),
        ]);
        let words = all(&run, &facts(None));
        assert_eq!(
            words[2],
            "worker process 3827 had it for 5.00 s and did not start it"
        );
        assert_eq!(words[4], "attempt 1, cut off: its worker died");
        assert_eq!(words[5], "worker process 3827 silent for more than 16 s");
    }

    #[test]
    fn a_failed_run_counts_its_attempts() {
        let mut config = TaskConfig::default();
        config.max_retries = 1;
        let run = run(&[
            (S::Registered, 0, "", None),
            (S::Running, 0, "known", None),
            (S::Retry, 427, "known", Some(retry(3_420))),
            (S::Pending, 3_440, "known", None),
            (S::Running, 3_440, "known", None),
            (S::Failed, 3_900, "known", None),
        ]);
        let words = all(&run, &facts(Some(&config)));
        assert_eq!(words[2], "attempt 1: ConnectionError, next in 3 s");
        assert_eq!(words[3], "left queue default after 3.01 s, as planned");
        assert_eq!(words[5], "attempt 2 of 2 failed, none left");
        config.max_retries = 0;
        assert_eq!(
            why(&run, 5, &facts(Some(&config))),
            "attempt 2 failed, the task has no retries"
        );
        config.max_retries = 5;
        assert_eq!(
            why(&run, 5, &facts(Some(&config))),
            "attempt 2 failed and is not tried again"
        );
        assert_eq!(why(&run, 5, &facts(None)), "attempt 2 failed");
    }

    /// The first states and the last ones: nobody knows how many attempts lie between.
    #[test]
    fn after_a_gap_nothing_is_counted() {
        let mut config = TaskConfig::default();
        config.max_retries = 1;
        let run = run_with_gap(
            &[
                (S::Registered, 0, "", None),
                (S::Running, 10, "known", None),
                (S::Pending, 5_000, "known", None),
                (S::Running, 5_000, "known", None),
                (S::Retry, 5_100, "known", Some(retry(8_100))),
                (S::Running, 5_200, "known", None),
                (S::RunningRecovery, 25_000, "", None),
                (S::Rerouted, 25_000, "", None),
                (S::Running, 25_100, "known", None),
                (S::Failed, 25_200, "known", None),
            ],
            Some(2),
        );
        let words = all(&run, &facts(Some(&config)));
        assert_eq!(words[1], "attempt 1");
        assert_eq!(words[2], "", "what it waited for was not read");
        assert_eq!(words[3], "an attempt");
        assert_eq!(words[4], "an attempt: ConnectionError, next in 3 s");
        assert_eq!(words[7], "same run, same id");
        assert_eq!(words[9], "an attempt failed");
        // The first start after the gap may go on after a sleep.
        assert_eq!((run.attempts, run.recovered), (3, 1));
        let places: Vec<_> = run.segments.iter().map(|one| one.start).collect();
        assert!(!places.contains(&at(10)), "no bar over the gap");
        assert_eq!(run.waited_to_start(), Some(0.01));

        let run = run_with_gap(&[(S::Running, 0, "other", None)], Some(0));
        assert_eq!(why(&run, 0, &facts(None)), "an attempt");
        assert_eq!((run.attempts, run.waited_to_start()), (1, None));
    }

    #[test]
    fn a_retry_that_waits_for_a_worker_is_late() {
        let run = run(&[
            (S::Running, 0, "known", None),
            (S::Retry, 1_000, "known", Some(retry(4_000))),
            (S::Pending, 9_000, "known", None),
        ]);
        assert_eq!(
            why(&run, 2, &facts(None)),
            "left queue default 5.00 s after the planned time"
        );
    }

    #[test]
    fn waits_say_what_they_were_for() {
        let run = run(&[
            (
                S::Registered,
                0,
                "",
                Some(HistoryNote::Queue("media".into())),
            ),
            (
                S::Pending,
                12_100,
                "known",
                Some(HistoryNote::Rated {
                    since: at(2_000),
                    key: Some("customer 42".into()),
                }),
            ),
            (S::Running, 12_100, "known", None),
            (
                S::Retry,
                13_000,
                "known",
                Some(HistoryNote::Sleep {
                    name: "pause".into(),
                    until: at(15_000),
                }),
            ),
            (S::Pending, 15_010, "known", None),
            (S::Running, 15_010, "known", None),
            (
                S::Retry,
                16_000,
                "known",
                Some(HistoryNote::Signal {
                    name: "approval".into(),
                    until: None,
                }),
            ),
            (S::Pending, 18_000, "known", None),
        ]);
        let words = all(&run, &facts(None));
        assert_eq!(
            words[1..],
            [
                "waited 10.1 s for its rate limit, customer 42",
                "attempt 1",
                "sleeps until 12:00:15, pause",
                "sleep pause ended, left queue media after 10 ms",
                "attempt 1, goes on after its wait",
                "waits for signal approval",
                "waited 2.00 s for signal approval",
            ]
        );
        assert!(is_wait(&run, 3, None) && !is_wait(&run, 4, None));
    }

    #[test]
    fn an_older_history_says_less() {
        let run = run(&[
            (S::Registered, 0, "", None),
            (S::Running, 10, "known", None),
            (S::Retry, 1_000, "known", None),
            (S::Pending, 4_000, "known", None),
            (S::Running, 4_000, "known", None),
            (S::Retry, 5_000, "known", None),
        ]);
        let words = all(&run, &facts(None));
        assert_eq!(words[2], "");
        assert_eq!(words[3], "taken after 3.00 s");
        assert_eq!(words[5], "");
        // The store knows what it waits for now, so the last entry can say it.
        let waiting = Waiting {
            kind: WaitKind::Signal,
            name: "approval".to_owned(),
            until: None,
            since: at(5_000),
            attempt: 1,
        };
        let mut facts = facts(None);
        facts.waiting = Some(&waiting);
        assert_eq!(why(&run, 5, &facts), "waits for signal approval");
        assert_eq!(why(&run, 2, &facts), "");
        assert!(is_wait(&run, 5, Some(&waiting)));
    }

    #[test]
    fn a_message_of_the_app_stays() {
        let mut run = run(&[(S::Registered, 0, "", None), (S::Cancelled, 9, "", None)]);
        run.history[1].message = Some("order 7 was withdrawn".to_owned());
        assert_eq!(why(&run, 1, &facts(None)), "order 7 was withdrawn");
        run.history[0].message = Some("imported".to_owned());
        assert_eq!(
            why(&run, 0, &facts(None)),
            "called from outside a task; imported"
        );
        assert_eq!(why(&run, 9, &facts(None)), "");
    }

    #[test]
    fn concurrency_and_final_failures_without_an_attempt() {
        let mut config = TaskConfig::default();
        config.running_concurrency = Some(2);
        let run = run(&[
            (S::Registered, 0, "", None),
            (S::ConcurrencyControlled, 10, "", None),
            (S::Rerouted, 3_010, "", None),
            (S::Failed, 4_000, "", None),
        ]);
        let words = all(&run, &facts(Some(&config)));
        assert_eq!(words[1], "no free place, at most 2 at once");
        assert_eq!(words[2], "a place came free after 3.00 s");
        assert_eq!(words[3], "ended without another attempt: ConnectionError");
    }

    #[test]
    fn a_chosen_duration_has_no_empty_digits() {
        for (seconds, words) in [
            (2.9931, "3 s"),
            (16.0, "16 s"),
            (2.53, "2.50 s"),
            (0.25, "250 ms"),
            (300.0, "5 min"),
        ] {
            assert_eq!(planned(seconds), words);
        }
    }
}
