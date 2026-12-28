//! Looks up every id of the pasted lines once, with a bound on the number of reads.

use std::collections::{HashMap, HashSet};

use futures_util::{stream, StreamExt};
use rustvello_core::error::RustvelloError;
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::InvocationStatus;
use rustvello_proto::trigger::TriggerRunId;

use super::parser::ParsedLogLine;
use super::refs::{is_uuid, Target};
use crate::AppInstance;

/// Most runs read for one paste.
pub const MAX_RUNS: usize = 200;
/// Most runners and workers read for one paste.
const MAX_RUNNERS: usize = 200;
/// Most UUIDs without a kind that are looked up.
pub const MAX_BARE: usize = 50;
/// Most events, and most trigger runs.
const MAX_TRIGGERS: usize = 50;
/// Most parents, grandparents… read for the picture.
const MAX_PARENTS: usize = 30;
/// Reads at the same time.
const PARALLEL: usize = 16;

/// The answer to one question to the store.
#[derive(Debug, Clone)]
pub enum Lookup<T> {
    Found(T),
    /// The store answered that it has no such thing.
    Missing,
    /// The store did not answer, or the short id fits several things.
    Unclear,
}

impl<T> Lookup<T> {
    pub fn found(&self) -> Option<&T> {
        match self {
            Self::Found(value) => Some(value),
            _ => None,
        }
    }
}

/// A run as the monitor knows it.
#[derive(Debug, Clone)]
pub struct KnownRun {
    pub id: String,
    pub task: TaskId,
    pub status: InvocationStatus,
    pub parent: Option<InvocationId>,
    /// Type and id of the workflow it belongs to.
    pub workflow: Option<(String, String)>,
    /// Oldest first.
    pub history: Vec<InvocationHistory>,
}

/// What the store says about the ids. An id that is in no map was not looked up.
#[derive(Debug, Default)]
pub struct Known {
    pub runs: HashMap<String, Lookup<KnownRun>>,
    pub runners: HashMap<String, Lookup<StoredRunnerContext>>,
    /// The code of each event.
    pub events: HashMap<String, Lookup<String>>,
    /// The task that each trigger run starts.
    pub trigger_runs: HashMap<String, Lookup<String>>,
    /// Parents of the runs above that no line names, nearest first.
    pub parents: Vec<KnownRun>,
    /// Ids that were not looked up because there are too many.
    pub left_out: usize,
}

impl Known {
    pub fn run(&self, id: &str) -> Option<&KnownRun> {
        self.runs.get(id).and_then(Lookup::found)
    }

    pub fn runner(&self, id: &str) -> Option<&StoredRunnerContext> {
        self.runners.get(id).and_then(Lookup::found)
    }

    /// What a UUID without a kind is, once it was looked up.
    pub fn kind_of(&self, id: &str) -> Option<&'static str> {
        if self.run(id).is_some() {
            Some("invocation")
        } else if self.runner(id).is_some() {
            Some("runner")
        } else {
            None
        }
    }

    /// Whether the store said that it does not have this.
    pub fn is_missing(&self, target: Target, id: &str) -> bool {
        match target {
            Target::Run => matches!(self.runs.get(id), Some(Lookup::Missing)),
            Target::Runner => matches!(self.runners.get(id), Some(Lookup::Missing)),
            Target::Event => matches!(self.events.get(id), Some(Lookup::Missing)),
            Target::TriggerRun => matches!(self.trigger_runs.get(id), Some(Lookup::Missing)),
            Target::Task | Target::Workflow | Target::Other => false,
        }
    }

    /// Ids that the store gave no clear answer about.
    pub fn unclear(&self) -> usize {
        fn count<T>(answers: &HashMap<String, Lookup<T>>) -> usize {
            let unclear = |answer: &&Lookup<T>| matches!(answer, Lookup::Unclear);
            answers.values().filter(unclear).count()
        }
        count(&self.runs) + count(&self.runners) + count(&self.events) + count(&self.trigger_runs)
    }

    /// Cuts a list of ids to `most` and remembers how many were left out.
    fn cut(&mut self, mut ids: Vec<String>, most: usize) -> Vec<String> {
        self.left_out += ids.len().saturating_sub(most);
        ids.truncate(most);
        ids
    }
}

/// Looks up what `lines` name. Short runner ids in them become whole ones.
pub async fn resolve(app: &AppInstance, lines: &mut [ParsedLogLine]) -> Known {
    let mut known = Known::default();
    complete_runner_ids(app, lines, &mut known).await;

    let mut runs = distinct(lines, Target::Run);
    // The id of a workflow is the id of its first run.
    let mut workflows = distinct(lines, Target::Workflow);
    workflows.retain(|id| !runs.contains(id));
    runs.append(&mut workflows);
    let runs = known.cut(runs, MAX_RUNS);
    known.runs.extend(load_runs(app, runs).await);

    let mut runners = distinct(lines, Target::Runner);
    runners.retain(|id| !known.runners.contains_key(id));
    let runners = known.cut(runners, MAX_RUNNERS);
    known.runners.extend(load_runners(app, runners).await);

    look_up_bare_ids(app, lines, &mut known).await;
    load_triggers(app, lines, &mut known).await;
    load_parents(app, &mut known).await;
    known
}

/// The ids of one kind of thing in all lines, each once, in the order of the lines.
fn distinct(lines: &[ParsedLogLine], target: Target) -> Vec<String> {
    let mut seen = HashSet::new();
    lines
        .iter()
        .flat_map(|line| line.ids(target))
        .filter(|id| seen.insert(*id))
        .map(str::to_owned)
        .collect()
}

/// The text format cuts runner ids to 8 characters; the store has the whole ones.
async fn complete_runner_ids(app: &AppInstance, lines: &mut [ParsedLogLine], known: &mut Known) {
    let mut short = distinct(lines, Target::Runner);
    short.retain(|id| !is_uuid(id));
    let short = known.cut(short, MAX_RUNNERS);
    let answers: Vec<_> = stream::iter(short.into_iter().map(|id| async move {
        let answer = app.state_backend.get_matching_runner_contexts(&id).await;
        (id, answer)
    }))
    .buffer_unordered(PARALLEL)
    .collect()
    .await;
    let mut whole: HashMap<String, String> = HashMap::new();
    for (id, answer) in answers {
        let answer = match answer {
            Ok(mut contexts) => {
                // The store also finds the text in the middle of an id.
                contexts.retain(|context| context.runner_id.starts_with(&id));
                match (contexts.pop(), contexts.is_empty()) {
                    (Some(context), true) => {
                        whole.insert(id, context.runner_id.clone());
                        known
                            .runners
                            .insert(context.runner_id.clone(), Lookup::Found(context));
                        continue;
                    }
                    (Some(_), false) => Lookup::Unclear,
                    (None, _) => Lookup::Missing,
                }
            }
            Err(error) => {
                tracing::warn!(%error, "log page: cannot look up a runner");
                Lookup::Unclear
            }
        };
        known.runners.insert(id, answer);
    }
    for line in lines {
        let of_message = line
            .entity_refs
            .iter_mut()
            .filter(|reference| Target::of(&reference.kind) == Target::Runner)
            .map(|reference| &mut reference.value);
        let of_context = line
            .runners
            .iter_mut()
            .map(|runner| &mut runner.partial_id)
            .chain(line.worker_id.as_mut());
        for id in of_context.chain(of_message) {
            if let Some(full) = whole.get(id.as_str()) {
                full.clone_into(id);
            }
        }
    }
    // A short id in the message itself is found by the short id too.
    for (short, full) in whole {
        if let Some(context) = known.runner(&full).cloned() {
            known.runners.insert(short, Lookup::Found(context));
        }
    }
}

async fn load_runs(app: &AppInstance, ids: Vec<String>) -> Vec<(String, Lookup<KnownRun>)> {
    stream::iter(ids.into_iter().map(|id| async move {
        let run = load_run(app, &id).await;
        (id, run)
    }))
    .buffer_unordered(PARALLEL)
    .collect()
    .await
}

async fn load_run(app: &AppInstance, id: &str) -> Lookup<KnownRun> {
    let typed = InvocationId::from(id);
    let run = match app.state_backend.get_invocation(&typed).await {
        Ok(run) => run,
        Err(RustvelloError::InvocationNotFound { .. }) => return Lookup::Missing,
        Err(error) => {
            tracing::warn!(%error, invocation_id = %id, "log page: cannot read a run");
            return Lookup::Unclear;
        }
    };
    let mut history = app
        .state_backend
        .get_history(&typed)
        .await
        .unwrap_or_default();
    history.sort_by_key(|entry| entry.status_record.timestamp);
    Lookup::Found(KnownRun {
        id: id.to_owned(),
        // The record of the run may be older than its last status.
        status: history
            .last()
            .map_or(run.status, |last| last.status_record.status),
        task: run.task_id,
        parent: run.parent_invocation_id,
        workflow: run.workflow.map(|workflow| {
            (
                workflow.workflow_type.to_string(),
                workflow.workflow_id.to_string(),
            )
        }),
        history,
    })
}

async fn load_runners(
    app: &AppInstance,
    ids: Vec<String>,
) -> Vec<(String, Lookup<StoredRunnerContext>)> {
    stream::iter(ids.into_iter().map(|id| async move {
        let runner = load_runner(app, &id).await;
        (id, runner)
    }))
    .buffer_unordered(PARALLEL)
    .collect()
    .await
}

async fn load_runner(app: &AppInstance, id: &str) -> Lookup<StoredRunnerContext> {
    answer(app.state_backend.get_runner_context(id).await)
}

/// A read that says "nothing there" with `None`.
fn answer<T>(read: Result<Option<T>, RustvelloError>) -> Lookup<T> {
    match read {
        Ok(Some(value)) => Lookup::Found(value),
        Ok(None) => Lookup::Missing,
        Err(error) => {
            tracing::warn!(%error, "log page: cannot look up an id");
            Lookup::Unclear
        }
    }
}

/// A UUID alone in a message is a run or a runner. What is neither stays text.
async fn look_up_bare_ids(app: &AppInstance, lines: &[ParsedLogLine], known: &mut Known) {
    let mut seen = HashSet::new();
    let ids: Vec<String> = lines
        .iter()
        .flat_map(|line| &line.bare_ids)
        .filter(|id| !known.runs.contains_key(*id) && !known.runners.contains_key(*id))
        .filter(|id| seen.insert(id.as_str()))
        .cloned()
        .collect();
    let ids = known.cut(ids, MAX_BARE);
    let mut others = Vec::new();
    for (id, run) in load_runs(app, ids).await {
        if run.found().is_some() {
            known.runs.insert(id, run);
        } else {
            others.push(id);
        }
    }
    let runners = load_runners(app, others).await;
    let found = runners
        .into_iter()
        .filter(|(_, runner)| runner.found().is_some());
    known.runners.extend(found);
}

async fn load_triggers(app: &AppInstance, lines: &[ParsedLogLine], known: &mut Known) {
    let Some(store) = &app.trigger_store else {
        return;
    };
    let events = known.cut(distinct(lines, Target::Event), MAX_TRIGGERS);
    for id in events {
        let event = answer(
            store
                .get_event(&id)
                .await
                .map(|event| event.map(|event| event.event_code)),
        );
        known.events.insert(id, event);
    }
    let runs = known.cut(distinct(lines, Target::TriggerRun), MAX_TRIGGERS);
    for id in runs {
        let run = store.get_trigger_run(&TriggerRunId::from(id.clone())).await;
        let run = answer(run.map(|run| run.map(|run| run.task_id.to_string())));
        known.trigger_runs.insert(id, run);
    }
}

/// The parents of the runs, their parents and so on, up to [`MAX_PARENTS`].
async fn load_parents(app: &AppInstance, known: &mut Known) {
    let mut asked: HashSet<String> = known.runs.keys().cloned().collect();
    let mut wanted: Vec<String> = known
        .runs
        .values()
        .filter_map(Lookup::found)
        .filter_map(|run| run.parent.as_ref())
        .map(ToString::to_string)
        .collect();
    loop {
        wanted.sort();
        wanted.retain(|id| asked.insert(id.clone()));
        wanted.truncate(MAX_PARENTS.saturating_sub(known.parents.len()));
        if wanted.is_empty() {
            return;
        }
        let loaded = load_runs(app, std::mem::take(&mut wanted)).await;
        for (_, run) in loaded {
            if let Lookup::Found(run) = run {
                wanted.extend(run.parent.as_ref().map(ToString::to_string));
                known.parents.push(run);
            }
        }
    }
}
