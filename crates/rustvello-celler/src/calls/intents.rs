//! Notes of the runs about to be queued, beside the statuses.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustvello_core::error::RustvelloResult;
use rustvello_core::queue_intent::{QueueIntent, QueueIntents};
use rustvello_proto::identifiers::InvocationId;

use crate::call::Entry;
use crate::id::{micros, time, Id};
use crate::link::Link;
use crate::rows::store::Intent;
use crate::rows::NameKind;
use crate::state::App;
use crate::tx::Tx;

pub(crate) const CALLS: &[Entry] = &[
    Entry::of::<NoteIntent>(),
    Entry::of::<ClearIntent>(),
    Entry::of::<TakeIntent>(),
    Entry::of::<OpenIntents>(),
];

/// Notes that one call answers at most (rule 27).
const PAGE: usize = 1_000;

crate::call! {
    Write NoteIntent { intent: QueueIntent } -> () = note
}

fn note(call: &NoteIntent, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    save(tx, &call.intent)
}

fn save(tx: &mut Tx<'_>, intent: &QueueIntent) -> RustvelloResult<()> {
    let task = tx.task(&intent.task_id)?;
    let queue = tx.sym(NameKind::Queue, &intent.queue)?;
    tx.put(Intent {
        run: Id::from(&intent.invocation_id),
        task,
        queue,
        priority: intent.priority,
        due: intent.due.map(micros),
        token: intent.token,
        at: micros(intent.noted_at),
    })
}

fn intent(app: &App, row: &Intent) -> RustvelloResult<QueueIntent> {
    Ok(QueueIntent::stored(
        row.run.run(),
        app.task(row.task)?,
        (app.text(row.queue).to_string(), row.priority),
        row.due.map(time),
        row.token,
        time(row.at),
    ))
}

/// The note goes with the other rows of its run.
pub(crate) fn drop_intent(tx: &mut Tx<'_>, run: &Id) -> RustvelloResult<()> {
    tx.delete::<Intent>(run)?;
    Ok(())
}

crate::call! {
    Write ClearIntent { run: Id, token: i64 } -> () = clear
}

fn clear(call: &ClearIntent, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    if has_token(tx, &call.run, call.token) {
        drop_intent(tx, &call.run)?;
    }
    Ok(())
}

fn has_token(tx: &Tx<'_>, run: &Id, token: i64) -> bool {
    tx.get::<Intent>(run).is_some_and(|row| row.token == token)
}

crate::call! {
    Write TakeIntent { token: i64, new: QueueIntent } -> bool = take_over
}

fn take_over(call: &TakeIntent, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    if !has_token(tx, &Id::from(&call.new.invocation_id), call.token) {
        return Ok(false);
    }
    save(tx, &call.new)?;
    Ok(true)
}

crate::call! {
    Read OpenIntents { before: i64, after: Option<(i64, Id)>, limit: u64 } -> Vec<QueueIntent> = open
}

fn open(call: &OpenIntents, tx: &mut Tx<'_>) -> RustvelloResult<Vec<QueueIntent>> {
    let app = tx.app();
    let from = call.after.clone().unwrap_or((i64::MIN, Id::first()));
    let limit = usize::try_from(call.limit).unwrap_or(PAGE).min(PAGE);
    app.index()
        .store
        .intents
        .range(from..)
        .filter(|place| Some(*place) != call.after.as_ref())
        .take_while(|(at, _)| *at <= call.before)
        .take(limit)
        .filter_map(|(_, run)| app.get::<Intent>(run))
        .map(|row| intent(app, &row))
        .collect()
}

/// The notes of one app.
#[derive(Clone)]
pub struct CellerIntents {
    link: Link,
}

impl CellerIntents {
    pub fn new(link: Link) -> Self {
        Self { link }
    }
}

#[async_trait]
impl QueueIntents for CellerIntents {
    async fn note(&self, intent: &QueueIntent) -> RustvelloResult<()> {
        self.link
            .call(NoteIntent {
                intent: intent.clone(),
            })
            .await
    }

    async fn clear(&self, invocation_id: &InvocationId, token: i64) -> RustvelloResult<()> {
        self.link
            .call(ClearIntent {
                run: invocation_id.into(),
                token,
            })
            .await
    }

    async fn take_over(&self, token: i64, new: &QueueIntent) -> RustvelloResult<bool> {
        self.link
            .call(TakeIntent {
                token,
                new: new.clone(),
            })
            .await
    }

    async fn open(
        &self,
        noted_before: DateTime<Utc>,
        after: Option<(DateTime<Utc>, InvocationId)>,
        limit: usize,
    ) -> RustvelloResult<Vec<QueueIntent>> {
        let mut after = after.map(|(at, run)| (micros(at), Id::from(&run)));
        let mut open = Vec::new();
        loop {
            let left = limit - open.len();
            let page = self
                .link
                .call(OpenIntents {
                    before: micros(noted_before),
                    after,
                    limit: left as u64,
                })
                .await?;
            let more = page.len() == PAGE && left > PAGE;
            after = page
                .last()
                .map(|last| (micros(last.noted_at), Id::from(&last.invocation_id)));
            open.extend(page);
            if !more {
                return Ok(open);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rustvello_proto::identifiers::TaskId;

    use super::*;
    use crate::memory::MemoryStore;

    fn noted(run: usize, at: i64) -> QueueIntent {
        QueueIntent::stored(
            InvocationId::from_string(format!("run-{run:05}")),
            TaskId::new("shop", "pay"),
            ("critical".to_owned(), 2.5),
            run.is_multiple_of(2).then(|| time(at + 7)),
            run as i64 - 3,
            time(at),
        )
    }

    #[tokio::test]
    async fn a_list_over_one_page_is_whole_and_in_order() {
        let store = Arc::new(MemoryStore::new());
        let notes = CellerIntents::new(Link::here(Arc::<MemoryStore>::clone(&store), "app"));
        let all: Vec<QueueIntent> = (0..PAGE + 3).map(|n| noted(n, 10 + n as i64 / 9)).collect();
        for intent in all.iter().rev() {
            notes.note(intent).await.unwrap();
        }
        assert_eq!(notes.open(Utc::now(), None, usize::MAX).await.unwrap(), all);
        assert_eq!(
            notes.open(Utc::now(), None, PAGE + 1).await.unwrap(),
            all[..=PAGE]
        );
        assert!(notes.open(time(9), None, 5).await.unwrap().is_empty());
        let last = (all[4].noted_at, all[4].invocation_id.clone());
        let next = notes.open(time(10), Some(last), 50).await.unwrap();
        assert_eq!(next, all[5..9]);
        let engine = store.engine();
        engine.state.audit().unwrap();
        assert_eq!(engine.state.recount(), engine.state.hash());
    }
}
