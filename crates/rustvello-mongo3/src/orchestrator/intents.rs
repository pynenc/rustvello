//! Notes of the runs about to be queued, beside the statuses.
//!
//! One document per run: `_id` is the run, and `token` names the note.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures_util::TryStreamExt;
use mongodb::bson::{doc, Document};
use mongodb::options::{FindOptions, UpdateOptions};
use mongodb::Collection;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::queue_intent::{QueueIntent, QueueIntents};
use rustvello_proto::identifiers::{InvocationId, TaskId};

use super::INTENTS_COL;
use crate::connection::{is_duplicate_key, mongo_err, MongoPool};

pub(super) struct MongoQueueIntents {
    pub(super) pool: Arc<MongoPool>,
}

impl MongoQueueIntents {
    async fn notes(&self) -> RustvelloResult<Collection<Document>> {
        Ok(self.pool.db().await?.collection(INTENTS_COL))
    }
}

/// BSON keeps milliseconds. The time of a note is cut everywhere, so that a page
/// starts exactly after the last note of the page before.
fn cut(at: DateTime<Utc>) -> mongodb::bson::DateTime {
    mongodb::bson::DateTime::from_millis(at.timestamp_millis())
}

/// Rounded up: a run is never due early.
fn rounded_up(at: DateTime<Utc>) -> mongodb::bson::DateTime {
    let is_exact = at.timestamp_subsec_nanos().is_multiple_of(1_000_000);
    mongodb::bson::DateTime::from_millis(at.timestamp_millis() + i64::from(!is_exact))
}

fn damaged(error: impl std::fmt::Display) -> RustvelloError {
    RustvelloError::Serialization {
        message: format!("stored queue intent: {error}"),
    }
}

fn time(at: mongodb::bson::DateTime) -> RustvelloResult<DateTime<Utc>> {
    DateTime::from_timestamp_millis(at.timestamp_millis())
        .ok_or_else(|| damaged("a time out of range"))
}

/// What is stored of a note beside its `_id`.
fn fields(intent: &QueueIntent) -> Document {
    doc! {
        "task_id": intent.task_id.to_string(),
        "queue": intent.queue.as_str(),
        "priority": intent.priority,
        "due": intent.due.map(rounded_up),
        "token": intent.token,
        "noted_at": cut(intent.noted_at),
    }
}

fn read(note: &Document) -> RustvelloResult<QueueIntent> {
    let text = |field: &str| note.get_str(field).map_err(damaged);
    let due = note.get_datetime("due").ok().copied();
    Ok(QueueIntent::stored(
        InvocationId::from_string(text("_id")?),
        text("task_id")?.parse::<TaskId>().map_err(damaged)?,
        (
            text("queue")?.to_owned(),
            note.get_f64("priority").map_err(damaged)?,
        ),
        due.map(time).transpose()?,
        note.get_i64("token").map_err(damaged)?,
        time(*note.get_datetime("noted_at").map_err(damaged)?)?,
    ))
}

#[async_trait]
impl QueueIntents for MongoQueueIntents {
    async fn note(&self, intent: &QueueIntent) -> RustvelloResult<()> {
        let notes = self.notes().await?;
        let mut is_retry = false;
        loop {
            let result = notes
                .update_one(
                    doc! { "_id": intent.invocation_id.as_str() },
                    doc! { "$set": fields(intent) },
                    UpdateOptions::builder().upsert(true).build(),
                )
                .await;
            match result {
                Ok(_) => return Ok(()),
                // Two processes noted the run at once. This server does not try
                // again by itself, and now there is a note to replace.
                Err(error) if is_duplicate_key(&error) && !is_retry => is_retry = true,
                Err(error) => return Err(mongo_err(error)),
            }
        }
    }

    async fn clear(&self, invocation_id: &InvocationId, token: i64) -> RustvelloResult<()> {
        self.notes()
            .await?
            .delete_one(doc! { "_id": invocation_id.as_str(), "token": token }, None)
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn take_over(&self, token: i64, new: &QueueIntent) -> RustvelloResult<bool> {
        let result = self
            .notes()
            .await?
            .update_one(
                doc! { "_id": new.invocation_id.as_str(), "token": token },
                doc! { "$set": fields(new) },
                None,
            )
            .await
            .map_err(mongo_err)?;
        Ok(result.matched_count > 0)
    }

    async fn open(
        &self,
        noted_before: DateTime<Utc>,
        after: Option<(DateTime<Utc>, InvocationId)>,
        limit: usize,
    ) -> RustvelloResult<Vec<QueueIntent>> {
        // For the server, 0 means no limit.
        if limit == 0 {
            return Ok(Vec::new());
        }
        let options = FindOptions::builder()
            .sort(doc! { "noted_at": 1, "_id": 1 })
            .limit(i64::try_from(limit).unwrap_or(i64::MAX))
            .build();
        let notes: Vec<Document> = self
            .notes()
            .await?
            .find(open_filter(noted_before, after), options)
            .await
            .map_err(mongo_err)?
            .try_collect()
            .await
            .map_err(mongo_err)?;
        notes.iter().map(read).collect()
    }
}

fn open_filter(
    noted_before: DateTime<Utc>,
    after: Option<(DateTime<Utc>, InvocationId)>,
) -> Document {
    let mut noted_at = doc! { "$lte": cut(noted_before) };
    let mut filter = Document::new();
    if let Some((at, id)) = after {
        noted_at.insert("$gte", cut(at));
        filter.insert(
            "$or",
            vec![
                doc! { "noted_at": { "$gt": cut(at) } },
                doc! { "_id": { "$gt": id.as_str() } },
            ],
        );
    }
    filter.insert("noted_at", noted_at);
    filter
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn a_due_time_is_rounded_up_and_the_time_of_a_note_down() {
        let at = DateTime::from_timestamp(1_700_000_000, 1_500_000).unwrap();
        assert_eq!(cut(at).timestamp_millis(), 1_700_000_000_001);
        assert_eq!(rounded_up(at).timestamp_millis(), 1_700_000_000_002);
        let exact = DateTime::from_timestamp(1_700_000_000, 2_000_000).unwrap();
        assert_eq!(cut(exact), rounded_up(exact));
    }

    #[test]
    fn a_note_without_a_due_time_is_read_back() {
        let intent = QueueIntent::new(
            InvocationId::new(),
            TaskId::new("shop", "order"),
            "critical",
            2.5,
            Duration::ZERO,
        );
        let mut note = fields(&intent);
        assert!(read(&note).is_err(), "it has no _id yet");
        note.insert("_id", intent.invocation_id.as_str());
        let back = read(&note).unwrap();
        assert_eq!(back.invocation_id, intent.invocation_id);
        assert_eq!(back.task_id, intent.task_id);
        assert_eq!((back.queue.as_str(), back.priority), ("critical", 2.5));
        assert_eq!((back.due, back.token), (None, intent.token));
    }
}
