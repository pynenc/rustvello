//! What the log page shows: a row per line, the picture, and a list of what the lines
//! name.

use std::collections::{BTreeSet, HashSet};

use chrono::{DateTime, Utc};

use super::parser::{self, ParsedLogLine};
use super::picture::{self, Picture};
use super::refs::{is_uuid, EntityRef, Target};
use super::render::{self, NOT_STORED};
use super::resolve::{self, Known, Lookup};
use crate::histogram::HistogramCategory;
use crate::runs::words;
use crate::util::formatting::truncate_chars;
use crate::util::status_colors::hex_color;
use crate::AppInstance;

/// Most lines shown for one paste.
const MAX_LINES: usize = 2_000;
/// Lines of a traceback that are open from the start.
const OPEN_LINES: usize = 5;

/// A run beside a line or in the list of runs.
pub struct RunMark {
    pub id: String,
    pub short: String,
    pub title: String,
    /// `None`: there is no page, because the store has no such run.
    pub url: Option<String>,
    pub timeline_url: String,
    /// Word and colour of the status it has now.
    pub status: Option<(&'static str, &'static str)>,
    pub task: Option<TaskMark>,
    pub note: &'static str,
}

#[derive(Clone)]
pub struct TaskMark {
    pub id: String,
    pub name: String,
    pub url: String,
}

/// A runner or a worker.
pub struct WorkerMark {
    pub id: String,
    /// `PTR`, `W`.
    pub label: String,
    pub short: String,
    pub title: String,
    pub url: Option<String>,
    pub class: String,
    pub host: String,
    pub process: String,
    pub note: &'static str,
}

/// An event, a trigger run, a condition… with a word about it.
pub struct NameMark {
    pub kind: String,
    pub id: String,
    pub url: Option<String>,
    pub about: String,
}

pub struct LineView {
    pub time: String,
    pub time_title: String,
    pub level: String,
    pub level_class: &'static str,
    /// Logger and app, for the title.
    pub origin: String,
    pub workers: Vec<WorkerMark>,
    pub run: Option<RunMark>,
    /// The task of a line that names no run.
    pub task: Option<TaskMark>,
    pub message_html: String,
    /// The lines after the first, as those of a traceback.
    pub more_html: String,
    pub more_lines: usize,
    pub more_open: bool,
    /// A log line in which nothing could be linked.
    pub unlinked: bool,
    /// Not a log line.
    pub plain: bool,
}

pub struct Analysis {
    pub fact: String,
    pub notes: Vec<String>,
    pub lines: Vec<LineView>,
    /// Some line is of another day, so the times need room for a date.
    pub dated: bool,
    pub picture: Option<Picture>,
    pub runs: Vec<RunMark>,
    pub workers: Vec<WorkerMark>,
    pub tasks: Vec<TaskMark>,
    pub names: Vec<NameMark>,
}

pub async fn analyse(
    app: &AppInstance,
    text: &str,
    categories: BTreeSet<HistogramCategory>,
) -> Analysis {
    let mut lines = parser::parse_log_lines(text);
    let all_lines = lines.len();
    lines.truncate(MAX_LINES);
    let known = resolve::resolve(app, &mut lines).await;
    let picture = picture::draw(app, &known, &lines, categories).await;

    let now = Utc::now();
    let rows: Vec<LineView> = lines
        .iter()
        .map(|line| line_view(line, &known, now))
        .collect();
    let references = references(&lines, &known);
    let ids_of = |target: Target| {
        let of_target = move |reference: &&EntityRef| Target::of(&reference.kind) == target;
        references.iter().filter(of_target)
    };
    let runs: Vec<RunMark> = ids_of(Target::Run)
        .map(|run| run_mark(&run.value, None, &known))
        .collect();
    let workers: Vec<WorkerMark> = ids_of(Target::Runner)
        .map(|runner| worker_mark("", &runner.value, &known))
        .collect();
    let tasks = tasks(&lines, &runs);
    let names = [
        Target::Workflow,
        Target::Event,
        Target::TriggerRun,
        Target::Other,
    ]
    .into_iter()
    .flat_map(ids_of)
    .map(|reference| name_mark(reference, &known))
    .collect();

    Analysis {
        fact: [
            words::count(rows.len(), "line", "lines"),
            words::count(runs.len(), "run", "runs"),
            words::count(workers.len(), "worker", "workers"),
        ]
        .join(", "),
        notes: notes(app, all_lines, &lines, &rows, &known),
        dated: rows.iter().any(|row| row.time.len() > 12),
        lines: rows,
        picture,
        runs,
        workers,
        tasks,
        names,
    }
}

// ── A line ──────────────────────────────────────────────────────────────────

fn line_view(line: &ParsedLogLine, known: &Known, now: DateTime<Utc>) -> LineView {
    let own_run = line.invocation_id.as_deref();
    let (first, more) = line
        .message
        .split_once('\n')
        .unwrap_or((line.message.as_str(), ""));
    let more_lines = more.lines().count();
    let found_id = line.bare_ids.iter().any(|id| known.kind_of(id).is_some());
    let mut workers: Vec<WorkerMark> = line
        .runners
        .iter()
        .map(|runner| worker_mark(&runner.cls_abbr, &runner.partial_id, known))
        .collect();
    workers.extend(
        line.worker_id
            .as_deref()
            .map(|id| worker_mark("W", id, known)),
    );
    let raw_time = line.timestamp.clone().unwrap_or_default();
    LineView {
        time: line
            .time()
            .map_or_else(|| raw_time.clone(), |time| words::clock_ms(time, now)),
        time_title: raw_time,
        level: line.level.clone().unwrap_or_default(),
        level_class: level_class(line.level.as_deref()),
        origin: [
            line.app_id.as_deref(),
            line.module.as_deref(),
            line.system.as_deref(),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(" · "),
        workers,
        run: own_run.map(|id| run_mark(id, line.task_key.as_deref(), known)),
        task: line
            .task_key
            .as_deref()
            .filter(|_| own_run.is_none())
            .map(task_mark),
        message_html: render::message_html(first, known, own_run),
        more_html: render::message_html(more, known, own_run),
        more_lines,
        more_open: more_lines <= OPEN_LINES,
        unlinked: line.is_log() && !line.is_valid && !found_id,
        plain: !line.is_log(),
    }
}

fn level_class(level: Option<&str>) -> &'static str {
    match level {
        Some("ERROR" | "CRITICAL") => "lx-error",
        Some("WARNING") => "lx-warning",
        Some("DEBUG" | "TRACE") => "lx-debug",
        _ => "",
    }
}

// ── Marks ───────────────────────────────────────────────────────────────────

fn short(id: &str) -> String {
    truncate_chars(id, 8).to_owned()
}

/// `task` is what the log says; the store knows better.
fn run_mark(id: &str, task: Option<&str>, known: &Known) -> RunMark {
    let run = known.run(id);
    let missing = known.is_missing(Target::Run, id);
    let status = run.map(|run| (words::status(run.status), hex_color(&run.status)));
    let task = run
        .map(|run| task_mark(&run.task.to_string()))
        .or_else(|| task.map(task_mark));
    let title = match (&task, status) {
        _ if missing => format!("{id}: {NOT_STORED}"),
        (Some(task), Some((status, _))) => format!("{}, {status}: {id}", task.id),
        _ => id.to_owned(),
    };
    RunMark {
        id: id.to_owned(),
        short: short(id),
        title,
        url: (!missing)
            .then(|| render::page_of("invocation", id, known))
            .flatten(),
        timeline_url: render::timeline_link(id),
        status,
        task,
        note: if missing { NOT_STORED } else { "" },
    }
}

fn task_mark(id: &str) -> TaskMark {
    TaskMark {
        id: id.to_owned(),
        name: words::task(id).to_owned(),
        url: super::refs::page_of("task", id).unwrap_or_default(),
    }
}

fn worker_mark(label: &str, id: &str, known: &Known) -> WorkerMark {
    let stored = known.runner(id);
    let missing = known.is_missing(Target::Runner, id);
    let id = stored.map_or(id, |runner| runner.runner_id.as_str());
    let (class, host, process) = stored.map_or_else(Default::default, |runner| {
        (
            runner.runner_cls.clone(),
            runner.hostname.clone(),
            runner.pid.to_string(),
        )
    });
    WorkerMark {
        id: id.to_owned(),
        label: label.to_owned(),
        short: short(id),
        title: if stored.is_some() {
            format!("{class} on {host}, process {process}: {id}")
        } else if missing {
            format!("{id}: {NOT_STORED}")
        } else {
            id.to_owned()
        },
        // A short id that could not be completed has no page.
        url: (stored.is_some() || (!missing && is_uuid(id)))
            .then(|| super::refs::page_of("runner", id))
            .flatten(),
        class,
        host,
        process,
        note: if missing { NOT_STORED } else { "" },
    }
}

fn name_mark(reference: &EntityRef, known: &Known) -> NameMark {
    let EntityRef { kind, value } = reference;
    let target = Target::of(kind);
    let missing = known.is_missing(target, value);
    let about = match target {
        Target::Event => known.events.get(value).and_then(Lookup::found).cloned(),
        Target::TriggerRun => known
            .trigger_runs
            .get(value)
            .and_then(Lookup::found)
            .map(|task| format!("starts {}", words::task(task))),
        Target::Workflow => known.run(value).map(|run| run.task.to_string()),
        _ => None,
    };
    NameMark {
        kind: kind.clone(),
        id: value.clone(),
        url: (!missing)
            .then(|| render::page_of(kind, value, known))
            .flatten(),
        about: if missing {
            NOT_STORED.to_owned()
        } else {
            about.unwrap_or_default()
        },
    }
}

// ── All lines together ──────────────────────────────────────────────────────

/// What the lines name, each thing once: a run that is a parent in one line and a
/// child in another is one run.
fn references(lines: &[ParsedLogLine], known: &Known) -> Vec<EntityRef> {
    let mut seen: HashSet<(Target, String)> = HashSet::new();
    let mut references = Vec::new();
    let mut add = |kind: &str, id: &str| {
        let target = Target::of(kind);
        let id = match target {
            Target::Runner => known
                .runner(id)
                .map_or(id, |runner| runner.runner_id.as_str()),
            _ => id,
        };
        // Conditions and triggers share no ids, but they share a target.
        let key = if target == Target::Other {
            format!("{kind}:{id}")
        } else {
            id.to_owned()
        };
        if seen.insert((target, key)) {
            references.push(EntityRef {
                kind: kind.to_owned(),
                value: id.to_owned(),
            });
        }
    };
    for line in lines {
        if let Some(id) = &line.invocation_id {
            add("invocation", id);
        }
        for runner in &line.runners {
            add("runner", &runner.partial_id);
        }
        if let Some(id) = &line.worker_id {
            add("worker", id);
        }
        for reference in &line.entity_refs {
            add(&reference.kind, &reference.value);
        }
        for id in &line.bare_ids {
            if let Some(kind) = known.kind_of(id) {
                add(kind, id);
            }
        }
    }
    references
}

/// The tasks that the lines name, and those of the runs in them.
fn tasks(lines: &[ParsedLogLine], runs: &[RunMark]) -> Vec<TaskMark> {
    let mut seen = HashSet::new();
    let of_runs = runs.iter().filter_map(|run| run.task.clone());
    let named = lines
        .iter()
        // The task beside a known run is the task of that run.
        .flat_map(|line| line.ids(Target::Task))
        .map(task_mark);
    of_runs
        .chain(named)
        .filter(|task| seen.insert(task.id.clone()))
        .collect()
}

/// What the reader must know about these lines, in plain words.
fn notes(
    app: &AppInstance,
    all_lines: usize,
    lines: &[ParsedLogLine],
    rows: &[LineView],
    known: &Known,
) -> Vec<String> {
    let mut notes = Vec::new();
    if all_lines > rows.len() {
        notes.push(format!(
            "Only the first {MAX_LINES} of {all_lines} lines are shown."
        ));
    }
    let others: BTreeSet<&str> = lines
        .iter()
        .filter_map(|line| line.app_id.as_deref())
        .filter(|id| *id != app.app_id)
        .collect();
    if !others.is_empty() {
        let others: Vec<&str> = others.into_iter().collect();
        notes.push(format!(
            "Some lines are of another app: {}. This page looks up the ids in {}. \
             The menu at the top changes the app.",
            others.join(", "),
            app.app_id
        ));
    }
    let unlinked = rows.iter().filter(|row| row.unlinked).count();
    if unlinked > 0 {
        notes.push(format!(
            "{} no run or worker that this page knows, so there is nothing to link. \
             Workers older than 0.20.0 leave both out when they log only warnings or errors.",
            if unlinked == 1 {
                "1 line names".to_owned()
            } else {
                format!("{unlinked} lines name")
            }
        ));
    }
    let plain = rows.iter().filter(|row| row.plain).count();
    if plain > 0 {
        notes.push(format!(
            "{} with a time and a level, so shown as text.",
            if plain == 1 {
                "1 line does not begin".to_owned()
            } else {
                format!("{plain} lines do not begin")
            }
        ));
    }
    let missing = known
        .runs
        .values()
        .filter(|run| matches!(run, Lookup::Missing))
        .count();
    if missing > 0 {
        notes.push(format!(
            "{} not stored here: deleted after the time the app keeps runs, or of another app.",
            if missing == 1 {
                "1 run is".to_owned()
            } else {
                format!("{missing} runs are")
            }
        ));
    }
    if known.left_out > 0 {
        notes.push(format!(
            "{} not looked up: the lines name too many.",
            words::count(known.left_out, "id was", "ids were")
        ));
    }
    if known.unclear() > 0 {
        notes.push(format!(
            "{} could not be looked up: the store did not answer, or a short id fits several workers.",
            words::count(known.unclear(), "id", "ids")
        ));
    }
    notes
}
