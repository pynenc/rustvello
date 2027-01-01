//! The status of a keeper as numbers for Prometheus. A number that is not known
//! is left out, never a zero.

use rustvello_core::prometheus::PrometheusText;

use super::flow::STEPS;
use super::status::{FlowStatus, KeeperRole, KeeperStatus, Line, StoreStatus};
use super::story::Numbers;
use crate::rows::TABLES;

pub(super) fn metrics(page: &KeeperStatus) -> String {
    let mut text = PrometheusText::new();
    text.gauge(
        "celler_info",
        "Always 1; the label has the version of the program.",
        &[(&[("version", page.version.as_str())], 1.0)],
    );
    let writes = u64::from(page.role == KeeperRole::Writer);
    one(
        &mut text,
        "celler_writer",
        "1: this keeper is the writer.",
        writes,
    );
    let states: Vec<(&str, u64)> = Line::KINDS
        .iter()
        .map(|kind| {
            let shown = page.lines.iter().any(|line| line.kind() == *kind);
            (*kind, u64::from(shown))
        })
        .collect();
    each(
        &mut text,
        "celler_state",
        "1: the status shows this state line.",
        "line",
        &states,
    );
    // Without an id it has no folder at the moment.
    if !page.id.is_empty() {
        if !page.referee.is_empty() {
            one(
                &mut text,
                "celler_epoch",
                "Goes up with each new writer.",
                page.epoch,
            );
        }
        one(
            &mut text,
            "celler_places",
            "Places on the list: each has every answered change.",
            page.places.len() as u64,
        );
    }
    each(
        &mut text,
        "celler_copy_behind_frames",
        "Frames (groups of changes) that this keeper lacks.",
        "keeper",
        &behind(page),
    );
    one(
        &mut text,
        "celler_clients",
        "Clients with a connection.",
        page.clients,
    );
    let refused = crate::net::refused_connections();
    let refused = refused.map(|(why, count)| (vec![("why", why)], count as f64));
    text.counter(
        "celler_connections_refused_total",
        "Connections that did not get in, by reason.",
        &by_ref(&refused),
    );
    if let Some(canary) = &page.canary {
        if let Some(took) = canary.took_micros {
            text.gauge(
                "celler_canary_seconds",
                "How long the last small write took that the keeper makes every 10 s to see that \
                 calls get through.",
                &[(&[], took as f64 / 1e6)],
            );
        }
        text.gauge(
            "celler_canary_last_success_age_seconds",
            "How long ago one worked; without one, for how long this keeper writes.",
            &[(&[], canary.age_ms as f64 / 1e3)],
        );
    }
    // Empty: the store did not say anything yet.
    if !page.store.lines.is_empty() {
        text.gauge(
            "celler_status_age_seconds",
            "How long ago the thread that decides showed a sign of life. The numbers of the \
             store are as old.",
            &[(&[], page.silent_ms as f64 / 1e3)],
        );
        store(&mut text, &page.store);
        flow(&mut text, &page.flow);
    }
    text.finish()
}

type Sample<'a> = (Vec<(&'a str, &'a str)>, f64);

fn by_ref<'a>(samples: &'a [Sample<'a>]) -> Vec<(&'a [(&'a str, &'a str)], f64)> {
    let samples = samples.iter();
    samples
        .map(|(labels, value)| (labels.as_slice(), *value))
        .collect()
}

/// Where the calls are and where their time goes.
fn flow(text: &mut PrometheusText, flow: &FlowStatus) {
    let calls = flow.calls.iter();
    let calls: Vec<Sample<'_>> = calls
        .map(|(line, count)| (vec![("line", line.as_str())], *count as f64))
        .collect();
    text.counter(
        "celler_calls_total",
        "Calls whose turn came, by the line they waited in: what ends something goes first.",
        &by_ref(&calls),
    );
    text.counter(
        "celler_calls_dropped_total",
        "Calls that were not decided, because nobody waited for the answer any more.",
        &[(&[], flow.dropped as f64)],
    );
    one(
        text,
        "celler_waiting_callers",
        "Callers that wait outside, because too many calls wait already.",
        flow.callers_waiting,
    );
    // As Prometheus has a histogram, with how many calls took at most so long.
    let ends = STEPS.iter().map(|end| (*end as f64 / 1e6).to_string());
    let ends: Vec<String> = ends.chain(["+Inf".to_owned()]).collect();
    let (mut steps, mut sums, mut counts) = (Vec::new(), Vec::new(), Vec::new());
    for stage in &flow.stages {
        let name = ("stage", stage.stage.as_str());
        let mut all = 0_u64;
        for (end, calls) in ends.iter().zip(&stage.calls) {
            all += calls;
            steps.push((vec![name, ("le", end.as_str())], all as f64));
        }
        sums.push((vec![name], stage.micros as f64 / 1e6));
        counts.push((vec![name], all as f64));
    }
    text.counter(
        "celler_call_seconds_bucket",
        "Calls by how long each part of their way took. queue: until their turn, decide, accept: \
         until every place has what the answer shows.",
        &by_ref(&steps),
    );
    text.counter(
        "celler_call_seconds_sum",
        "The time of all calls in this part of their way.",
        &by_ref(&sums),
    );
    text.counter(
        "celler_call_seconds_count",
        "The calls in this part of their way.",
        &by_ref(&counts),
    );
    let long = flow.long_steps.iter();
    let (times, seconds): (Vec<Sample<'_>>, Vec<Sample<'_>>) = long
        .map(|long| {
            let step = || vec![("step", long.step.as_str())];
            (
                (step(), long.times as f64),
                (step(), long.micros as f64 / 1e6),
            )
        })
        .unzip();
    text.counter(
        "celler_long_steps_total",
        "Steps of the thread that decides of 0.1 s or more, by what it did: no answers meanwhile.",
        &by_ref(&times),
    );
    text.counter(
        "celler_long_steps_seconds_total",
        "How long they took together.",
        &by_ref(&seconds),
    );
    let waiting = flow.workers_waiting.iter();
    let waiting: Vec<Sample<'_>> = waiting
        .map(|queue| {
            let labels = vec![
                ("app", queue.app.as_str()),
                ("queue", queue.queue.as_str()),
                ("language", queue.language.as_str()),
            ];
            (labels, queue.workers as f64)
        })
        .collect();
    text.gauge(
        "celler_waiting_workers",
        "Workers that wait for work in a queue.",
        &by_ref(&waiting),
    );
}

/// What the keeper wrote into the diary since it started. The same numbers go to
/// OpenTelemetry as `rustvello.store.*`.
pub(super) fn diary_metrics(diary: &Numbers) -> String {
    let mut text = PrometheusText::new();
    if let Some(footing) = diary.footing {
        one(
            &mut text,
            "celler_footing",
            "What answers stand on. 0: the disk, 1: memory while the disk catches up, 2: memory.",
            u64::from(footing),
        );
    }
    one(
        &mut text,
        "celler_refuge_bytes",
        "What only the memory of the machine has.",
        diary.refuge_bytes,
    );
    one(
        &mut text,
        "celler_risk",
        "0: none, 1: one more fault can lose something, 2: something is lost or on one memory only.",
        u64::from(diary.risk),
    );
    if let Some(worst) = diary.worst_flush {
        text.gauge(
            "celler_worst_flush_seconds",
            "The longest flush to the disk in the last ten seconds.",
            &[(&[], worst as f64 / 1e6)],
        );
    }
    let labels: Vec<[(&str, &str); 1]> = (diary.events.iter())
        .map(|(kind, _)| [("kind", *kind)])
        .collect();
    let samples: Vec<(&[(&str, &str)], f64)> = labels
        .iter()
        .zip(&diary.events)
        .map(|(labels, (_, count))| (&labels[..], *count as f64))
        .collect();
    text.counter(
        "celler_events_total",
        "What happened to this keeper and what it saw, by kind.",
        &samples,
    );
    text.finish()
}

/// On the writer, how far the others are; on a copy, how far it is itself.
fn behind(page: &KeeperStatus) -> Vec<(&str, u64)> {
    let others = page.places.iter().filter(|place| place.id != page.id);
    let mut all: Vec<(&str, u64)> = others
        .filter_map(|place| Some((place.address.as_str(), place.behind?)))
        .collect();
    // Without an age it does not hear the writer, and cannot know.
    if page.role == KeeperRole::Copy && page.age_ms.is_some() {
        all.push((page.address.as_str(), page.behind));
    }
    all
}

fn store(text: &mut PrometheusText, store: &StoreStatus) {
    one(
        text,
        "celler_accepted_position",
        "Number of the last frame that every place has.",
        store.accepted,
    );
    one(
        text,
        "celler_memory_bytes",
        "Estimated memory of what is not finished.",
        store.memory_bytes,
    );
    one(
        text,
        "celler_memory_budget_bytes",
        "Above this, new submits are refused.",
        store.memory_budget,
    );
    one(
        text,
        "celler_disk_bytes",
        "Size of all files of the store.",
        store.disk_bytes,
    );
    if store.disk_budget > 0 {
        one(
            text,
            "celler_disk_budget_bytes",
            "From 85% of this, new submits are refused.",
            store.disk_budget,
        );
    }
    // Before the first look at the disk, or when it cannot tell.
    if store.disk_free != u64::MAX {
        one(
            text,
            "celler_disk_free_bytes",
            "Free space on the disk of the store.",
            store.disk_free,
        );
    }
    one(
        text,
        "celler_waiting_calls",
        "Calls that wait for their turn.",
        store.calls_waiting,
    );
    one(
        text,
        "celler_waiting_answers",
        "Answers that wait until every place has their frame.",
        store.answers_waiting,
    );
    // All kinds, so that a number that falls to 0 does not vanish.
    let rows: Vec<(&str, u64)> = TABLES
        .iter()
        .map(|(_, kind)| {
            let row = store.rows.iter().find(|(name, _)| name == kind);
            (*kind, row.map_or(0, |(_, count)| *count))
        })
        .collect();
    each(
        text,
        "celler_rows",
        "Live rows over all apps.",
        "kind",
        &rows,
    );
    one(
        text,
        "celler_large_payload_bytes",
        "Size of the arguments and results that lie in files of their own.",
        store.payload_bytes,
    );
    let aside = store.lines.iter().find_map(|line| match line {
        Line::SetAside { calls } => Some(*calls),
        _ => None,
    });
    one(
        text,
        "celler_set_aside_calls",
        "Calls that are refused until a person releases them.",
        aside.unwrap_or(0),
    );
    let failing = store.lines.iter().filter_map(|line| match line {
        Line::OwnWorkFails { work, .. } => Some((work.as_str(), 1)),
        _ => None,
    });
    each(
        text,
        "celler_own_work_failing",
        "1: this work of the store itself failed more than once in a row. The status says why.",
        "work",
        &failing.collect::<Vec<_>>(),
    );
    text.counter(
        "celler_flushes_total",
        "How often the log was brought to the disk.",
        &[(&[], store.flushes as f64)],
    );
    text.counter(
        "celler_flush_seconds_total",
        "Time that this took, all together.",
        &[(&[], store.flush_micros as f64 / 1e6)],
    );
    text.counter(
        "celler_calls_answered_total",
        "Calls that got their answer, also when it was a refusal.",
        &[(&[], store.calls_answered as f64)],
    );
}

fn one(text: &mut PrometheusText, name: &str, help: &str, value: u64) {
    text.gauge(name, help, &[(&[], value as f64)]);
}

fn each(text: &mut PrometheusText, name: &str, help: &str, label: &str, values: &[(&str, u64)]) {
    let labels: Vec<[(&str, &str); 1]> = values.iter().map(|(of, _)| [(label, *of)]).collect();
    let samples: Vec<(&[(&str, &str)], f64)> = labels
        .iter()
        .zip(values)
        .map(|(labels, (_, value))| (&labels[..], *value as f64))
        .collect();
    text.gauge(name, help, &samples);
}

#[cfg(test)]
mod tests {
    use rustvello_proto::identifiers::TaskLanguage;

    use super::*;
    use crate::keeper::status::{CanaryStatus, LongSteps, PlaceStatus, QueueWaiting, StageStatus};

    fn place(id: &str, behind: Option<u64>) -> PlaceStatus {
        PlaceStatus {
            id: id.into(),
            address: format!("{id}.example.org:7717"),
            kind: "keeper".into(),
            position: behind,
            behind,
        }
    }

    #[test]
    fn a_keeper_without_a_folder_tells_no_numbers_of_a_store() {
        let page = KeeperStatus {
            version: "1.2.3".into(),
            lines: vec![Line::WaitingFor {
                places: vec!["other.example.org:7717".into()],
            }],
            ..KeeperStatus::default()
        };
        let text = metrics(&page);
        assert!(
            text.contains("celler_info{version=\"1.2.3\"} 1\n"),
            "{text}"
        );
        assert!(text.contains("celler_writer 0\n"), "{text}");
        assert!(
            text.contains("celler_state{line=\"WAITING FOR\"} 1\n"),
            "{text}"
        );
        assert!(!text.contains("example.org"), "{text}");
        for unknown in [
            "celler_epoch",
            "celler_places",
            "celler_canary",
            "celler_status_age",
            "celler_call",
            "celler_flush",
            "bytes",
        ] {
            assert!(!text.contains(unknown), "{unknown}: {text}");
        }
    }

    #[test]
    fn the_numbers_say_where_calls_wait_and_that_one_gets_through() {
        let mut page = KeeperStatus {
            role: KeeperRole::Writer,
            clients: 12,
            silent_ms: 1_500,
            store: StoreStatus {
                lines: vec![Line::OwnWorkFails {
                    work: "a snapshot".into(),
                    why: "no room".into(),
                }],
                ..StoreStatus::default()
            },
            flow: FlowStatus {
                calls: vec![("ends".into(), 5), ("claims".into(), 0)],
                dropped: 3,
                callers_waiting: 7,
                stages: vec![StageStatus {
                    stage: "accept".into(),
                    micros: 2_500_000,
                    calls: vec![1, 0, 2, 0, 0, 0, 0, 0, 1],
                }],
                long_steps: vec![LongSteps {
                    step: "a frame".into(),
                    times: 2,
                    micros: 750_000,
                }],
                workers_waiting: vec![QueueWaiting {
                    app: "shop".into(),
                    queue: "mail".into(),
                    language: TaskLanguage::Python,
                    workers: 4,
                }],
            },
            canary: Some(CanaryStatus {
                took_micros: None,
                age_ms: 30_500,
            }),
            ..KeeperStatus::default()
        };
        let text = metrics(&page);
        for line in [
            "celler_clients 12\n",
            "celler_connections_refused_total{why=\"full\"} ",
            "celler_status_age_seconds 1.5\n",
            "celler_own_work_failing{work=\"a snapshot\"} 1\n",
            "celler_calls_total{line=\"ends\"} 5\n",
            "celler_calls_total{line=\"claims\"} 0\n",
            "celler_calls_dropped_total 3\n",
            "celler_long_steps_total{step=\"a frame\"} 2\n",
            "celler_long_steps_seconds_total{step=\"a frame\"} 0.75\n",
            "celler_waiting_callers 7\n",
            "celler_call_seconds_bucket{stage=\"accept\",le=\"0.0001\"} 1\n",
            "celler_call_seconds_bucket{stage=\"accept\",le=\"0.005\"} 3\n",
            "celler_call_seconds_bucket{stage=\"accept\",le=\"10\"} 3\n",
            "celler_call_seconds_bucket{stage=\"accept\",le=\"+Inf\"} 4\n",
            "celler_call_seconds_sum{stage=\"accept\"} 2.5\n",
            "celler_call_seconds_count{stage=\"accept\"} 4\n",
            "celler_waiting_workers{app=\"shop\",queue=\"mail\",language=\"python\"} 4\n",
            "celler_canary_last_success_age_seconds 30.5\n",
        ] {
            assert!(text.contains(line), "{line}: {text}");
        }
        assert!(!text.contains("celler_canary_seconds"), "none has worked");
        page.canary = Some(CanaryStatus {
            took_micros: Some(2_000),
            age_ms: 0,
        });
        let text = metrics(&page);
        assert!(text.contains("celler_canary_seconds 0.002\n"), "{text}");
    }

    #[test]
    fn the_diary_tells_every_kind_and_a_flush_only_when_there_was_one() {
        let mut diary = Numbers {
            footing: Some(2),
            risk: 1,
            refuge_bytes: 4_096,
            worst_flush: None,
            events: vec![("on_memory", 3), ("disk_back", 0)],
        };
        let text = diary_metrics(&diary);
        for line in [
            "celler_footing 2\n",
            "celler_risk 1\n",
            "celler_refuge_bytes 4096\n",
            "celler_events_total{kind=\"on_memory\"} 3\n",
            "celler_events_total{kind=\"disk_back\"} 0\n",
        ] {
            assert!(text.contains(line), "{line}: {text}");
        }
        assert!(!text.contains("celler_worst_flush_seconds"), "{text}");
        diary.worst_flush = Some(250_000);
        let text = diary_metrics(&diary);
        assert!(text.contains("celler_worst_flush_seconds 0.25\n"), "{text}");
    }

    #[test]
    fn the_writer_tells_how_far_the_others_are_and_only_what_it_knows() {
        let mut page = KeeperStatus {
            id: "one".into(),
            address: "one.example.org:7717".into(),
            role: KeeperRole::Writer,
            lines: vec![Line::SetAside { calls: 2 }],
            epoch: 4,
            places: vec![
                place("one", Some(0)),
                place("two", Some(7)),
                place("three", None),
            ],
            referee: "a file".into(),
            store: StoreStatus {
                lines: vec![Line::SetAside { calls: 2 }],
                disk_free: u64::MAX,
                flushes: 4,
                flush_micros: 500_000,
                ..StoreStatus::default()
            },
            ..KeeperStatus::default()
        };
        let text = metrics(&page);
        let behind = "celler_copy_behind_frames{keeper=";
        assert_eq!(text.matches(behind).count(), 1, "{text}");
        for line in [
            "celler_copy_behind_frames{keeper=\"two.example.org:7717\"} 7\n",
            "celler_epoch 4\n",
            "celler_places 3\n",
            "celler_set_aside_calls 2\n",
            "celler_flushes_total 4\n",
            "celler_flush_seconds_total 0.5\n",
            "celler_rows{kind=\"runs\"} 0\n",
        ] {
            assert!(text.contains(line), "{line}: {text}");
        }
        // No budget is set, and the disk cannot tell.
        assert!(!text.contains("celler_disk_budget_bytes"), "{text}");
        assert!(!text.contains("celler_disk_free_bytes"), "{text}");

        page.store.disk_budget = 1_000;
        page.store.disk_free = 10;
        let text = metrics(&page);
        assert!(text.contains("celler_disk_budget_bytes 1000\n"), "{text}");
        assert!(text.contains("celler_disk_free_bytes 10\n"), "{text}");
    }
}
