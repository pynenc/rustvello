//! Workers' contexts, the runs they worked on, history by time, and what the keepers
//! say of themselves.

// Every call has a function of the same shape, also one that cannot fail.
#![allow(clippy::unnecessary_wraps)]

use std::collections::BTreeSet;
use std::ops::Bound;
use std::time::Duration;

use async_trait::async_trait;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::page::{Count, HistoryCursor, Order, Page, PageSize, RunnerFilter, TimeRange};
use rustvello_core::state_backend::{StateBackendRunner, StoredRunnerContext};
use rustvello_core::store_story::{KeeperPage, StoreStory, StoryQuery};
use rustvello_proto::identifiers::RunnerId;
use rustvello_proto::invocation::InvocationHistory;

use super::runs::CellerStateBackend;
use super::shared::save_runner;
use super::workers::began_before;
use crate::call::{Entry, Reply};
use crate::cold::merge::List;
use crate::cold::ColdView;
use crate::id::Id;
use crate::keeper::status::{KeeperRole, KeeperStatus, Line};
use crate::keeper::story::page_of;
use crate::net::{one_status, Secret};
use crate::rows::work::Worker;
use crate::rows::RunnerInfo;
use crate::state::App;
use crate::tx::Tx;

pub(crate) const CALLS: &[Entry] = &[
    Entry::of::<SaveRunner>(),
    Entry::of::<GetRunner>(),
    Entry::of::<RemoveRunner>(),
    Entry::of::<RunnerIsNamed>(),
    Entry::of::<ContextsAlone>(),
];

/// Contexts that one look for old ones passes over.
const OLD_ROWS: usize = 1_000;
/// A keeper that says nothing for so long is away, for a page that people wait for.
const PATIENCE: Duration = Duration::from_secs(1);
/// And all of them together: such a page gives this list 1.5 s.
const ALL_KEEPERS: Duration = Duration::from_millis(1_300);

crate::call! {
    Write SaveRunner { runner: StoredRunnerContext } -> () = save
}

fn save(call: &SaveRunner, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    save_runner(tx, &call.runner)
}

pub(crate) fn read(info: &RunnerInfo) -> RustvelloResult<StoredRunnerContext> {
    serde_json::from_str(&info.json).map_err(|error| {
        RustvelloError::state_backend(format!("context of runner {}: {error}", info.id))
    })
}

crate::call! {
    Read GetRunner { runner: Id } -> Option<StoredRunnerContext> = get
}

fn get(call: &GetRunner, tx: &mut Tx<'_>) -> RustvelloResult<Option<StoredRunnerContext>> {
    tx.get::<RunnerInfo>(&call.runner)
        .map(|info| read(&info))
        .transpose()
}

crate::call! {
    Write RemoveRunner { runner: Id } -> () = remove
}

fn remove(call: &RemoveRunner, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    tx.delete::<RunnerInfo>(&call.runner)?;
    Ok(())
}

crate::call! {
    /// Whether the history of any run names this worker.
    Read RunnerIsNamed { runner: Id } -> bool = is_named
}

fn is_named(call: &RunnerIsNamed, tx: &mut Tx<'_>) -> RustvelloResult<Reply<bool>> {
    let app = tx.app();
    if is_named_by_a_live_run(app, &call.runner) {
        return Ok(Reply::Now(true));
    }
    let (view, list) = (ColdView::of(app), List::worker(&call.runner));
    Ok(Reply::later(move |files| list.any(&view, files)))
}

/// Whether a run in memory names this worker, in its history or because the worker has it.
pub(super) fn is_named_by_a_live_run(app: &App, runner: &Id) -> bool {
    let base = &app.index().base;
    if base.held_by.contains_key(runner) {
        return true;
    }
    let entries = &base.by_runner;
    let first = entries.range((runner.clone(), Id::first())..).next();
    first.is_some_and(|((of, _), _)| of == runner)
}

/// Those of `found` that no run in a file names either, and where to go on.
pub(super) fn unnamed<T: Send + 'static>(
    app: &App,
    found: Vec<Id>,
    go_on: T,
) -> Reply<(Vec<Id>, T)> {
    let view = ColdView::of(app);
    if view.is_empty() || found.is_empty() {
        return Reply::Now((found, go_on));
    }
    Reply::later(move |files| {
        let mut unnamed = Vec::new();
        for id in found {
            if !List::worker(&id).any(&view, files)? {
                unnamed.push(id);
            }
        }
        Ok((unnamed, go_on))
    })
}

crate::call! {
    /// Contexts without a sign of life, of workers that began more than so many
    /// microseconds ago and that no run names.
    Read ContextsAlone { older: i64, after: Option<Id> } -> (Vec<Id>, Option<Id>) = contexts_alone
}

fn contexts_alone(
    call: &ContextsAlone,
    tx: &mut Tx<'_>,
) -> RustvelloResult<Reply<(Vec<Id>, Option<Id>)>> {
    let before = tx.now().saturating_sub(call.older);
    let app = tx.app();
    let from = call.after.clone().map_or(Bound::Unbounded, Bound::Excluded);
    let (mut found, mut last, mut looked) = (Vec::new(), None, 0);
    let infos = app.range::<RunnerInfo>((from, Bound::Unbounded));
    for info in infos.take(OLD_ROWS) {
        looked += 1;
        last = Some(info.id.clone());
        let is_alone = !app.has::<Worker>(&info.id) && !is_named_by_a_live_run(app, &info.id);
        if is_alone && began_before(&info, before) {
            found.push(info.id);
        }
    }
    Ok(unnamed(app, found, last.filter(|_| looked == OLD_ROWS)))
}

/// What the keepers at these addresses say, and those that they name. Each is asked
/// once, all at the same time.
async fn pages_of(mut open: Vec<String>, secret: &Secret) -> Vec<KeeperPage> {
    let until = tokio::time::Instant::now() + ALL_KEEPERS;
    let (mut asked, mut known) = (BTreeSet::new(), BTreeSet::new());
    let mut pages = Vec::new();
    // They name each other: the second round has at most those that no url names.
    while !open.is_empty() {
        let mut looks = tokio::task::JoinSet::new();
        let left = until.saturating_duration_since(tokio::time::Instant::now());
        for address in open.drain(..) {
            if asked.insert(address.clone()) {
                let secret = secret.clone();
                looks.spawn(async move {
                    let said = one_status(&address, &secret, PATIENCE.min(left)).await;
                    said.unwrap_or_else(|error| away(address, &error))
                });
            }
        }
        while let Some(look) = looks.join_next().await {
            let Ok(status) = look else { continue };
            // One keeper can have several addresses. One that is away or just starts tells
            // no id.
            if !status.id.is_empty() && !known.insert(status.id.clone()) {
                continue;
            }
            let places = status.places.iter();
            let others = places.filter(|place| place.kind != "bucket" && place.id != status.id);
            open.extend(others.map(|place| place.address.clone()));
            open.extend(status.writer.clone());
            pages.push(page_of(&status));
        }
    }
    pages.sort_by(|a, b| a.name.cmp(&b.name));
    pages
}

fn away(address: String, error: &RustvelloError) -> KeeperStatus {
    KeeperStatus {
        address,
        role: KeeperRole::Away,
        lines: vec![Line::Stopped {
            why: error.to_string(),
        }],
        ..KeeperStatus::default()
    }
}

#[async_trait]
impl StateBackendRunner for CellerStateBackend {
    async fn store_runner_context(&self, context: &StoredRunnerContext) -> RustvelloResult<()> {
        self.link
            .call(SaveRunner {
                runner: context.clone(),
            })
            .await
    }

    async fn get_runner_context(
        &self,
        runner_id: &str,
    ) -> RustvelloResult<Option<StoredRunnerContext>> {
        self.link
            .call(GetRunner {
                runner: Id::new(runner_id),
            })
            .await
    }

    async fn get_runner_contexts(
        &self,
        runner_ids: &[String],
    ) -> RustvelloResult<Vec<StoredRunnerContext>> {
        self.runner_contexts(runner_ids).await
    }

    async fn list_runner_contexts(
        &self,
        filter: &RunnerFilter,
        after: Option<&RunnerId>,
        size: PageSize,
    ) -> RustvelloResult<Page<StoredRunnerContext, RunnerId>> {
        self.page_of_runners(filter, after, size).await
    }

    async fn list_attempts(
        &self,
        runner_id: &str,
        after: Option<&HistoryCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        self.page_of_attempts(runner_id, after, size).await
    }

    async fn count_attempts(&self, runner_id: &str, most: u64) -> RustvelloResult<Count> {
        self.how_many_attempts(runner_id, most).await
    }

    async fn history_page(
        &self,
        range: TimeRange,
        after: Option<&HistoryCursor>,
        size: PageSize,
        order: Order,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        self.page_of_history(range, after, size, order).await
    }

    async fn store_keepers(&self) -> RustvelloResult<Option<Vec<KeeperPage>>> {
        let Some((addresses, secret)) = self.link.keepers() else {
            return Ok(None);
        };
        Ok(Some(pages_of(addresses, &secret).await))
    }

    async fn care_for_store(
        &self,
        by: &str,
    ) -> RustvelloResult<Option<rustvello_core::store_story::CareReport>> {
        crate::care::care(&self.link, by).await
    }

    async fn remove_runner_context(&self, runner_id: &str) -> RustvelloResult<()> {
        self.link
            .call(RemoveRunner {
                runner: Id::new(runner_id),
            })
            .await
    }

    async fn runner_is_referenced(&self, runner_id: &str) -> RustvelloResult<bool> {
        self.link
            .call(RunnerIsNamed {
                runner: Id::new(runner_id),
            })
            .await
    }

    async fn store_story(&self, query: &StoryQuery) -> RustvelloResult<Option<StoreStory>> {
        super::story::read(&self.link, query).await
    }
}
