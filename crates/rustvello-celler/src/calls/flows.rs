//! Workflows: their runs, members and data; lists of runs by what they
//! belong to; app infos.
//!
//! How a page of a list is made: [`super::pages`].

// Every call has a function of the same shape, also one that cannot fail.
#![allow(clippy::unnecessary_wraps)]

use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::sync::Arc;

use async_trait::async_trait;
use rustvello_core::error::RustvelloResult;
use rustvello_core::page::{
    Count, Page, PageSize, RunCursor, RunsOf, WorkflowRun, WorkflowRunCursor,
};
use rustvello_core::state_backend::StateBackendQuery;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, WorkflowIdentity};
use rustvello_proto::payload::Payload;

use super::cold;
use super::pages::{
    keys_of, numbers, run_cursor, submit, walk, with_values, Kept, Largest, Names, Tally, VISITS,
};
use super::runs::{CellerStateBackend, ROWS};
use super::shared::{flow_data, run_dto_of, save_flow_data, save_flow_run};
use crate::call::{Entry, Reply};
use crate::cold::merge::{row_in, List, Submit};
use crate::cold::{ColdRun, ColdView};
use crate::id::{time, Id, Sym};
use crate::rows::state::AppInfo;
use crate::rows::{FlowData, FlowRun, Run, Stat};
use crate::state::App;
use crate::tx::Tx;

pub(crate) const CALLS: &[Entry] = &[
    Entry::of::<ListRelated>(),
    Entry::of::<CountRelated>(),
    Entry::of::<SaveFlow>(),
    Entry::of::<FlowTypes>(),
    Entry::of::<ListFlowRuns>(),
    Entry::of::<CountFlowRuns>(),
    Entry::of::<SetFlowData>(),
    Entry::of::<GetFlowData>(),
    Entry::of::<ListFlowData>(),
    Entry::of::<SaveAppInfo>(),
    Entry::of::<GetAppInfos>(),
];

// ---------------------------------------------------------------------------
// Members and children
// ---------------------------------------------------------------------------

/// The runs in memory that belong to another one, before `before`, the newest first.
///
/// Members of a workflow are found by 64 bits of its id. Two workflows that
/// share them would show each other's runs; with ten million workflows the
/// chance of one such pair is about 1 to 400,000.
fn related<'a>(
    app: &'a App,
    of: &RunsOf,
    before: Option<&Submit>,
) -> Box<dyn Iterator<Item = Reverse<Submit>> + 'a> {
    let base = &app.index().base;
    match of {
        RunsOf::Parent(parent) => {
            let keys = base.by_parent.range(keys_of(&Id::from(parent), before));
            Box::new(keys.rev().map(|key| Reverse((key.1, key.2.clone()))))
        }
        RunsOf::Workflow(flow) => {
            let flow = Id::from(flow);
            let members = base.by_flow.range(keys_of(&flow.short(), before));
            let members = members.rev().map(|key| (key.1, key.2.clone()));
            // The index leaves out the workflow's own first run.
            let first = app
                .get::<Run>(&flow)
                .filter(|run| run.flow.as_ref().is_some_and(|of| of.id == flow))
                .map(|run| (run.created, run.id))
                .filter(|first| before.is_none_or(|before| first < before));
            let lists: Vec<Box<dyn Iterator<Item = Submit> + 'a>> =
                vec![Box::new(members), Box::new(first.into_iter())];
            Box::new(Largest::new(lists).map(Reverse))
        }
    }
}

/// The same list in the files of finished runs.
fn in_files(of: &RunsOf) -> List {
    match of {
        RunsOf::Parent(parent) => List::parent(&Id::from(parent)),
        RunsOf::Workflow(flow) => List::flow(&Id::from(flow)),
    }
}

type Related = Page<InvocationDTO, RunCursor>;

crate::call! {
    /// One page of the runs that belong to another one, the newest submitted first.
    Read ListRelated { of: RunsOf, after: Option<RunCursor>, size: PageSize } -> Related = list_related
}

fn list_related(call: &ListRelated, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Related>> {
    let app = tx.app();
    let before = call.after.as_ref();
    let before = before.map(|after| submit(after.submitted, &after.id));
    let mut names = Names::default();
    let entries = related(app, &call.of, before.as_ref());
    let live = walk(entries, call.size, |Reverse((_, id))| {
        let run = app.get::<Run>(id)?;
        names.add_run(app, &run);
        Some(Kept::Live((run, app.get::<Stat>(id))))
    });
    let (view, list, size) = (ColdView::of(app), in_files(&call.of), call.size);
    Ok(Reply::later(move |files| {
        let sources = list.sources_down(&view, files, before.as_ref());
        let sources = with_values(sources, Kept::File);
        live.page(sources, size, run_cursor, |Reverse((_, id)), kept| {
            if let Kept::Live((run, stat)) = kept {
                return run_dto_of(&run, stat.as_ref(), |task| names.task(task)).map(Some);
            }
            let Some(rows) = view.run(files, id)? else {
                return Ok(None);
            };
            let run = rows.get::<Run>();
            run.map(|run| run_dto_of(&run, rows.stat().as_ref(), |task| rows.task(task)))
                .transpose()
        })
    }))
}

crate::call! {
    /// How many runs belong to another one, counted no further than `most`.
    Read CountRelated { of: RunsOf, most: u64 } -> Count = count_related
}

fn count_related(call: &CountRelated, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Count>> {
    let app = tx.app();
    let mut tally = Tally::new(call.most);
    tally.walk(related(app, &call.of, None).map(|_| Ok(true)), VISITS)?;
    let view = ColdView::of(app);
    if !tally.goes_on() || view.is_empty() {
        return Ok(Reply::Now(tally.count()));
    }
    let list = in_files(&call.of);
    Ok(Reply::later(move |files| {
        tally.add(list.count(&view, files)? as u64);
        Ok(tally.count())
    }))
}

// ---------------------------------------------------------------------------
// Workflow runs
// ---------------------------------------------------------------------------

crate::call! {
    Write SaveFlow { flow: WorkflowIdentity } -> () = save_flow
}

fn save_flow(call: &SaveFlow, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    cold::wake(tx, &Id::from(&call.flow.workflow_id))?;
    save_flow_run(tx, &call.flow)
}

crate::call! {
    /// Tasks that started workflows, by their id as text.
    Read FlowTypes { after: Option<TaskId>, size: PageSize } -> Page<TaskId, TaskId> = flow_types
}

fn flow_types(call: &FlowTypes, tx: &mut Tx<'_>) -> RustvelloResult<Page<TaskId, TaskId>> {
    let app = tx.app();
    let flows = &app.index().base.flows_by_type;
    let live = numbers(|from| {
        let first = flows.range((from, i64::MIN, Id::first())..).next();
        first.map(|key| key.0)
    });
    let in_files = app.index().cold.flows.keys().copied();
    let kinds: BTreeSet<Sym> = live.into_iter().chain(in_files).collect();
    let types = kinds.into_iter().map(|kind| app.task(kind));
    let mut types = types.collect::<RustvelloResult<Vec<TaskId>>>()?;
    types.sort_by_cached_key(TaskId::to_string);
    if let Some(after) = call.after.as_ref().map(TaskId::to_string) {
        types.retain(|task| task.to_string() > after);
    }
    Ok(Page::of(types, call.size, TaskId::clone))
}

type FlowRuns = Page<WorkflowRun, WorkflowRunCursor>;

crate::call! {
    /// One page of the runs of a workflow type, the last started first.
    Read ListFlowRuns {
        kind: TaskId,
        after: Option<WorkflowRunCursor>,
        size: PageSize,
    } -> FlowRuns = list_flow_runs
}

fn list_flow_runs(call: &ListFlowRuns, tx: &mut Tx<'_>) -> RustvelloResult<Reply<FlowRuns>> {
    let app = tx.app();
    // A task that this app never saw.
    let Some(kind) = app.task_sym(&call.kind) else {
        return Ok(Reply::Now(Page::empty()));
    };
    let before = call.after.as_ref();
    let before = before.map(|after| submit(after.started, &after.id));
    let flows = &app.index().base.flows_by_type;
    let entries = flows.range(keys_of(&kind, before.as_ref())).rev();
    let entries = entries.map(|key| Reverse((key.1, key.2.clone())));
    let live = walk(entries, call.size, |Reverse((_, id))| {
        app.get::<FlowRun>(id).map(Kept::Live)
    });
    let (view, task, size) = (ColdView::of(app), call.kind.clone(), call.size);
    Ok(Reply::later(move |files| {
        let list = List::kind(kind);
        let sources = list.sources_down(&view, files, before.as_ref());
        let sources = with_values(sources, Kept::File);
        let cursor =
            |Reverse((at, id)): Reverse<Submit>| WorkflowRunCursor::new(time(at), id.run());
        live.page(sources, size, cursor, |_, kept| {
            let flow = match kept {
                Kept::Live(flow) => flow,
                Kept::File(row) => row_in::<FlowRun>(&row)?,
            };
            let workflow = WorkflowIdentity {
                workflow_id: flow.id.run(),
                workflow_type: task.clone(),
                parent_id: flow.parent.as_ref().map(Id::run),
                depth: flow.depth,
            };
            let started = time(flow.started);
            Ok(Some(WorkflowRun { workflow, started }))
        })
    }))
}

crate::call! {
    /// How many runs a workflow type has, counted no further than `most`.
    Read CountFlowRuns { kind: TaskId, most: u64 } -> Count = count_flow_runs
}

fn count_flow_runs(call: &CountFlowRuns, tx: &mut Tx<'_>) -> RustvelloResult<Count> {
    let app = tx.app();
    let mut tally = Tally::new(call.most);
    if let Some(kind) = app.task_sym(&call.kind) {
        // For those in files the number is kept.
        let in_files = app.index().cold.flows.get(&kind);
        tally.add(in_files.copied().unwrap_or(0));
        let live = app.index().base.flows_by_type.range(keys_of(&kind, None));
        tally.walk(live.map(|_| Ok(true)), VISITS)?;
    }
    Ok(tally.count())
}

// ---------------------------------------------------------------------------
// Data, infos
// ---------------------------------------------------------------------------

/// Keys of the saved values of a workflow.
pub(super) fn data_keys<'a>(app: &'a App, flow: &Id) -> impl Iterator<Item = (Id, Arc<str>)> + 'a {
    let flow = flow.clone();
    app.range::<FlowData>((flow.clone(), Arc::from(""))..)
        .take_while(move |data| data.flow == flow)
        .map(|data| (data.flow, data.name))
}

crate::call! {
    /// With `guard`, only while that value is still what is saved under that
    /// name. Answers whether it was written.
    Write SetFlowData {
        flow: Id,
        name: String,
        value: Payload,
        guard: Option<(String, Payload)>,
    } -> bool = set_data
}

fn set_data(call: &SetFlowData, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    cold::wake(tx, &call.flow)?;
    if let Some((name, value)) = &call.guard {
        if flow_data(tx, &call.flow, name)?.as_ref() != Some(value) {
            return Ok(false);
        }
    }
    save_flow_data(tx, call.flow.clone(), &call.name, &call.value)?;
    Ok(true)
}

crate::call! {
    Read GetFlowData { flow: Id, name: String } -> Option<Payload> = get_data
}

fn get_data(call: &GetFlowData, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Option<Payload>>> {
    let key = (call.flow.clone(), Arc::from(call.name.as_str()));
    let live = tx.get::<FlowData>(&key);
    Ok(cold::later(tx, &call.flow, move |run, files| {
        let saved = || {
            run?.all::<FlowData>()
                .into_iter()
                .find(|row| row.name == key.1)
        };
        let row = live.or_else(saved);
        row.map(|row| files.payload(&row.value)).transpose()
    }))
}

crate::call! {
    /// The names of the saved values, in the order of their bytes.
    Read ListFlowData { flow: Id, after: Option<String>, size: PageSize } -> Page<String, String>
        = list_data
}

fn list_data(call: &ListFlowData, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Page<String, String>>> {
    let (flow, size) = (call.flow.clone(), call.size);
    let first = Arc::from(call.after.as_deref().unwrap_or_default());
    let after = call.after.clone();
    let behind = move |name: &str| after.as_deref().is_none_or(|after| name > after);
    let live: BTreeSet<String> = tx
        .app()
        .range::<FlowData>((flow.clone(), first)..)
        .take_while(|row| row.flow == flow)
        .filter(|row| behind(&row.name))
        .map(|row| row.name.to_string())
        .take(size.and_one())
        .collect();
    Ok(cold::later(tx, &flow, move |run, _| {
        let mut names = live;
        let saved = run.map(ColdRun::all::<FlowData>).unwrap_or_default();
        let saved = saved.into_iter().map(|row| row.name.to_string());
        names.extend(saved.filter(|name| behind(name)));
        let names = names.into_iter().take(size.and_one()).collect();
        Ok(Page::of(names, size, String::clone))
    }))
}

crate::call! {
    Write SaveAppInfo { app: String, json: String } -> () = save_app_info
}

fn save_app_info(call: &SaveAppInfo, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    tx.put(AppInfo {
        app: Arc::from(call.app.as_str()),
        json: Box::from(call.json.as_str()),
    })
}

crate::call! {
    /// One app, or all of them: a store part rarely holds more than its own.
    Read GetAppInfos { app: Option<String> } -> Vec<(String, String)> = app_infos
}

fn app_infos(call: &GetAppInfos, tx: &mut Tx<'_>) -> RustvelloResult<Vec<(String, String)>> {
    let pair = |info: AppInfo| (info.app.to_string(), info.json.into_string());
    Ok(match &call.app {
        Some(app) => tx
            .get::<AppInfo>(&Arc::from(app.as_str()))
            .map(pair)
            .into_iter()
            .collect(),
        None => tx.app().all::<AppInfo>().take(ROWS).map(pair).collect(),
    })
}

#[async_trait]
impl StateBackendQuery for CellerStateBackend {
    async fn list_related(
        &self,
        of: &RunsOf,
        after: Option<&RunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationDTO, RunCursor>> {
        self.link
            .call(ListRelated {
                of: of.clone(),
                after: after.cloned(),
                size,
            })
            .await
    }

    async fn count_related(&self, of: &RunsOf, most: u64) -> RustvelloResult<Count> {
        let of = of.clone();
        self.link.call(CountRelated { of, most }).await
    }

    async fn store_workflow_run(&self, workflow: &WorkflowIdentity) -> RustvelloResult<()> {
        self.link
            .call(SaveFlow {
                flow: workflow.clone(),
            })
            .await
    }

    async fn workflow_types(
        &self,
        after: Option<&TaskId>,
        size: PageSize,
    ) -> RustvelloResult<Page<TaskId, TaskId>> {
        let after = after.cloned();
        self.link.call(FlowTypes { after, size }).await
    }

    async fn list_workflow_runs(
        &self,
        workflow_type: &TaskId,
        after: Option<&WorkflowRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<WorkflowRun, WorkflowRunCursor>> {
        self.link
            .call(ListFlowRuns {
                kind: workflow_type.clone(),
                after: after.cloned(),
                size,
            })
            .await
    }

    async fn count_runs_of_type(
        &self,
        workflow_type: &TaskId,
        most: u64,
    ) -> RustvelloResult<Count> {
        let kind = workflow_type.clone();
        self.link.call(CountFlowRuns { kind, most }).await
    }

    async fn set_workflow_data(
        &self,
        workflow_id: &InvocationId,
        key: &str,
        value: &Payload,
    ) -> RustvelloResult<()> {
        self.link
            .call(SetFlowData {
                flow: workflow_id.into(),
                name: key.to_owned(),
                value: value.clone(),
                guard: None,
            })
            .await?;
        Ok(())
    }

    async fn get_workflow_data(
        &self,
        workflow_id: &InvocationId,
        key: &str,
    ) -> RustvelloResult<Option<Payload>> {
        self.link
            .call(GetFlowData {
                flow: workflow_id.into(),
                name: key.to_owned(),
            })
            .await
    }

    async fn set_workflow_data_if(
        &self,
        workflow_id: &InvocationId,
        guard: (&str, &Payload),
        key: &str,
        value: &Payload,
    ) -> RustvelloResult<bool> {
        self.link
            .call(SetFlowData {
                flow: workflow_id.into(),
                name: key.to_owned(),
                value: value.clone(),
                guard: Some((guard.0.to_owned(), guard.1.clone())),
            })
            .await
    }

    async fn list_workflow_data(
        &self,
        workflow_id: &InvocationId,
        after: Option<&str>,
        size: PageSize,
    ) -> RustvelloResult<Page<String, String>> {
        self.link
            .call(ListFlowData {
                flow: workflow_id.into(),
                after: after.map(str::to_owned),
                size,
            })
            .await
    }

    async fn store_app_info(&self, app_id: &str, info_json: &str) -> RustvelloResult<()> {
        self.link
            .call(SaveAppInfo {
                app: app_id.to_owned(),
                json: info_json.to_owned(),
            })
            .await
    }

    async fn get_app_info(&self, app_id: &str) -> RustvelloResult<Option<String>> {
        let infos = self
            .link
            .call(GetAppInfos {
                app: Some(app_id.to_owned()),
            })
            .await?;
        Ok(infos.into_iter().next().map(|(_, json)| json))
    }

    async fn get_all_app_infos(&self) -> RustvelloResult<Vec<(String, String)>> {
        self.link.call(GetAppInfos { app: None }).await
    }
}
