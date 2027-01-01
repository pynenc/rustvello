//! Every transaction of this crate, and what to do when a dead worker left one open.
//!
//! MongoDB never waits for another transaction's document: the second writer gets
//! an error and starts again. It keeps the transaction of a killed client for a
//! minute or more, and its documents stay blocked that long. So whoever meets
//! conflicts for over a second looks for transactions of its own application that
//! nobody has used for [`ABANDONED_AFTER`], and ends them.

use std::time::Duration;

use futures_util::TryStreamExt;
use mongodb::bson::{doc, Document, RawBsonRef, RawDocument};
use mongodb::error::{
    Error, ErrorKind, WriteFailure, TRANSIENT_TRANSACTION_ERROR, UNKNOWN_TRANSACTION_COMMIT_RESULT,
};
use mongodb::options::{ReadConcern, TransactionOptions};
use mongodb::ClientSession;
use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};
use tokio::time::{timeout_at, Instant};

use crate::connection::{
    command_code, is_duplicate_key, mongo_err, primary, safe_writes, MongoPool,
};

/// How long one transaction is tried in all. More than [`ABANDONED_AFTER`], so
/// that a document blocked by a dead worker becomes free within one call.
const DEADLINE: Duration = Duration::from_secs(10);

/// Conflicts for longer than this are not the usual race of two workers.
const SUSPICIOUS_AFTER: Duration = Duration::from_secs(1);

/// A transaction that nobody used for this long has lost its worker. Ours never
/// pause between two statements; a worker that stalled anyway gets an error at
/// its next statement and starts again.
const ABANDONED_AFTER: Duration = Duration::from_secs(5);

/// A document that another transaction inserted meanwhile is found by the read of
/// the next try. More duplicates than this are a mistake in the caller's data.
const MAX_DUPLICATES: u32 = 3;

/// `maxTimeMS` was reached.
const MAX_TIME_EXPIRED: i32 = 50;

/// Why the body of a transaction stopped.
#[derive(Debug)]
pub(crate) enum TxError {
    /// Starts the transaction again if MongoDB says that this can help. Keep the
    /// driver's error (use `?`, not `mongo_err`): the answer is in its labels.
    Mongo(Error),
    /// Ends the transaction without any change; never tried again.
    Rustvello(RustvelloError),
}

impl From<Error> for TxError {
    fn from(error: Error) -> Self {
        Self::Mongo(error)
    }
}

impl From<RustvelloError> for TxError {
    fn from(error: RustvelloError) -> Self {
        Self::Rustvello(error)
    }
}

/// Run `body` in one transaction and commit it.
///
/// The body runs again from the start after a conflict, so it must not change
/// anything but the database, and it passes the session to every operation.
/// Give the closure (`async move`) copies of what it uses: with references to it
/// the compiler may fail to prove that the future can move between threads.
///
/// Reads see one snapshot. An error aborts the transaction even if the body goes
/// on: instead of "insert and ignore a duplicate", read first or upsert.
///
/// If the connection fails during the commit, the error says that the result is
/// unknown.
pub(crate) async fn run<T, F>(pool: &MongoPool, mut body: F) -> RustvelloResult<T>
where
    F: AsyncFnMut(&mut ClientSession) -> Result<T, TxError>,
{
    let client = pool.client().await?;
    let mut session = client.start_session().await.map_err(mongo_err)?;
    let options = TransactionOptions::builder()
        .read_concern(ReadConcern::snapshot())
        .write_concern(safe_writes())
        .selection_criteria(primary())
        .build();
    let deadline = Instant::now() + DEADLINE;
    let mut retries = Retries::default();
    loop {
        session
            .start_transaction()
            .with_options(options.clone())
            .await
            .map_err(mongo_err)?;
        let error = match timeout_at(deadline, body(&mut session)).await {
            Ok(Ok(value)) => match commit(&mut session, deadline).await? {
                None => return Ok(value),
                Some(error) => error,
            },
            Ok(Err(error)) => {
                // The driver reports nothing here: a failed abort means that the
                // server has ended the transaction already.
                let _ = session.abort_transaction().await;
                match error {
                    TxError::Mongo(error) => error,
                    TxError::Rustvello(error) => return Err(error),
                }
            }
            // Dropping the session aborts the transaction.
            Err(_) => {
                return Err(timed_out(
                    "a transaction took too long; nothing was changed",
                ))
            }
        };
        let now = Instant::now();
        let Some(pause) = retries.after(Failure::of(&error), now) else {
            return Err(mongo_err(error));
        };
        if now + pause >= deadline {
            return Err(timed_out(&format!(
                "a transaction met conflicts until its deadline; nothing was changed: {error}"
            )));
        }
        if retries.suspicious(now) {
            end_abandoned(pool).await;
        }
        tokio::time::sleep(pause).await;
    }
}

/// `None`: committed. `Some`: nothing was committed, and the error says whether
/// to try again.
async fn commit(session: &mut ClientSession, deadline: Instant) -> RustvelloResult<Option<Error>> {
    let mut attempt = 0;
    loop {
        match timeout_at(deadline, session.commit_transaction()).await {
            Ok(Ok(())) => return Ok(None),
            // Asking again is safe: the server knows if it has committed.
            Ok(Err(error))
                if error.contains_label(UNKNOWN_TRANSACTION_COMMIT_RESULT)
                    && Instant::now() < deadline =>
            {
                attempt += 1;
                tokio::time::sleep(backoff(attempt)).await;
            }
            Ok(Err(error)) if !error.contains_label(UNKNOWN_TRANSACTION_COMMIT_RESULT) => {
                return Ok(Some(error));
            }
            Ok(Err(_)) | Err(_) => {
                return Err(timed_out(
                    "the result of a commit is unknown; submitting the same ID again is safe",
                ));
            }
        }
    }
}

/// Run one `findAndModify` outside a transaction, on a document that a transaction
/// may also write: the server makes such a write wait until the transaction ends.
///
/// `write` sets the time it gets as the operation's `max_time`; without
/// transactions it gets none. When the time is up before the write, abandoned
/// transactions are ended, and it runs again with twice the time. When it is up
/// after the write, while the server waits for its disk or the other nodes, the
/// write counts: the start of a run is committed later, and that commit waits for
/// everything before it.
pub(crate) async fn single<F>(pool: &MongoPool, mut write: F) -> RustvelloResult<Option<Document>>
where
    F: AsyncFnMut(Option<Duration>) -> mongodb::error::Result<Option<Document>>,
{
    pool.client().await?;
    if !pool.transactions() {
        return write(None).await.map_err(mongo_err);
    }
    let mut time = SUSPICIOUS_AFTER;
    loop {
        match write(Some(time)).await {
            Err(error) if out_of_time(&error) && time < 16 * SUSPICIOUS_AFTER => {
                end_abandoned(pool).await;
                time *= 2;
            }
            Err(error) => return applied_late(&error).ok_or_else(|| mongo_err(error)),
            Ok(document) => return Ok(document),
        }
    }
}

/// Run one `update` command outside a transaction, on documents that a transaction may also
/// write, for no longer than [`SUSPICIOUS_AFTER`]. If that is too short, the rest stays as
/// it was, so this is only for changes that somebody makes again soon.
pub(crate) async fn brief(pool: &MongoPool, mut update: Document) -> RustvelloResult<()> {
    let db = pool.db().await?;
    let time = i64::try_from(SUSPICIOUS_AFTER.as_millis()).unwrap_or(i64::MAX);
    update.insert("maxTimeMS", time);
    match db.run_command(update).await {
        Ok(_) => Ok(()),
        Err(error) if out_of_time(&error) => {
            end_abandoned(pool).await;
            Ok(())
        }
        Err(error) => Err(mongo_err(error)),
    }
}

/// Only an error of the command itself: nothing was written. See [`applied_late`].
fn out_of_time(error: &Error) -> bool {
    command_code(error) == Some(MAX_TIME_EXPIRED)
}

/// The answer to a `findAndModify` that was applied before its time was up: then
/// only the write concern failed, and the server's response has the document.
fn applied_late(error: &Error) -> Option<Option<Document>> {
    let ErrorKind::Write(WriteFailure::WriteConcernError(concern)) = error.kind.as_ref() else {
        return None;
    };
    if concern.code != MAX_TIME_EXPIRED {
        return None;
    }
    answer(error.server_response()?)
}

/// The document of a `findAndModify` response; `None` if it is no such response.
fn answer(response: &RawDocument) -> Option<Option<Document>> {
    match response.get("value").ok()?? {
        RawBsonRef::Null => Some(None),
        RawBsonRef::Document(document) => document.try_into().ok().map(Some),
        _ => None,
    }
}

fn timed_out(message: &str) -> RustvelloError {
    RustvelloError::Infrastructure {
        kind: InfraErrorKind::Timeout,
        message: format!("MongoDB: {message}"),
        source: None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Failure {
    /// Another transaction was faster, or the connection failed before the commit.
    Transient,
    Duplicate,
    Permanent,
}

impl Failure {
    fn of(error: &Error) -> Self {
        if error.contains_label(TRANSIENT_TRANSACTION_ERROR) {
            Self::Transient
        } else if is_duplicate_key(error) {
            Self::Duplicate
        } else {
            Self::Permanent
        }
    }
}

#[derive(Default)]
struct Retries {
    attempts: u32,
    duplicates: u32,
    since: Option<Instant>,
}

impl Retries {
    /// How long to wait before the next try; `None`: give up.
    fn after(&mut self, failure: Failure, now: Instant) -> Option<Duration> {
        match failure {
            Failure::Permanent => return None,
            Failure::Duplicate => {
                self.duplicates += 1;
                if self.duplicates > MAX_DUPLICATES {
                    return None;
                }
            }
            Failure::Transient => {
                self.since.get_or_insert(now);
            }
        }
        self.attempts += 1;
        Some(backoff(self.attempts))
    }

    fn suspicious(&self, now: Instant) -> bool {
        self.since
            .is_some_and(|since| now.duration_since(since) >= SUSPICIOUS_AFTER)
    }
}

/// From 5 ms, doubled at each attempt up to 500 ms; half of it is random, so that
/// two workers do not meet again.
fn backoff(attempt: u32) -> Duration {
    let longest = 5_u64.saturating_mul(1 << attempt.min(10)).min(500);
    Duration::from_millis(rand::random_range(longest / 2..=longest))
}

/// End the transactions that dead workers of this application left open. At most
/// one look per second. Needs no rights beyond `readWrite`: a user may see and end
/// its own sessions.
async fn end_abandoned(pool: &MongoPool) {
    if !pool.may_look_for_abandoned() {
        return;
    }
    match try_end_abandoned(pool).await {
        Ok(0) => {}
        Ok(ended) => tracing::warn!(
            ended,
            "ended MongoDB transactions that a stopped worker left open"
        ),
        Err(error) => tracing::warn!("looking for abandoned MongoDB transactions failed: {error}"),
    }
}

async fn try_end_abandoned(pool: &MongoPool) -> RustvelloResult<usize> {
    let admin = pool.admin().await?;
    let open: Vec<Document> = admin
        .aggregate(abandoned_sessions(pool.app_name()))
        .await
        .map_err(mongo_err)?
        .try_collect()
        .await
        .map_err(mongo_err)?;
    let sessions: Vec<Document> = open
        .iter()
        .filter_map(|session| session.get_document("lsid").ok()?.get("id"))
        .map(|id| doc! { "id": id.clone() })
        .collect();
    if sessions.is_empty() {
        return Ok(0);
    }
    let ended = sessions.len();
    admin
        .run_command(doc! { "killSessions": sessions })
        .await
        .map_err(mongo_err)?;
    Ok(ended)
}

fn abandoned_sessions(app_name: &str) -> Vec<Document> {
    let idle_us = i64::try_from(ABANDONED_AFTER.as_micros()).unwrap_or(i64::MAX);
    vec![
        doc! { "$currentOp": { "allUsers": false, "idleSessions": true } },
        doc! { "$match": {
            "type": "idleSession",
            "appName": app_name,
            "transaction.timeInactiveMicros": { "$gt": idle_us },
        } },
        doc! { "$project": { "lsid": 1 } },
    ]
}

#[cfg(test)]
mod tests {
    use mongodb::bson::RawDocumentBuf;

    use super::*;

    #[test]
    fn a_transient_failure_is_tried_again_and_becomes_suspicious() {
        let start = Instant::now();
        let mut retries = Retries::default();
        assert!(retries.after(Failure::Transient, start).is_some());
        assert!(!retries.suspicious(start));
        let later = start + SUSPICIOUS_AFTER;
        assert!(retries.after(Failure::Transient, later).is_some());
        assert!(retries.suspicious(later));
    }

    #[test]
    fn a_duplicate_is_tried_three_times_more_and_is_no_conflict() {
        let now = Instant::now();
        let mut retries = Retries::default();
        for _ in 0..MAX_DUPLICATES {
            assert!(retries.after(Failure::Duplicate, now).is_some());
        }
        assert!(retries.after(Failure::Duplicate, now).is_none());
        assert!(!retries.suspicious(now + DEADLINE));
    }

    #[test]
    fn an_error_without_a_label_is_final() {
        let failure = Failure::of(&Error::custom("no label"));
        assert_eq!(failure, Failure::Permanent);
        assert!(Retries::default().after(failure, Instant::now()).is_none());
        assert!(!out_of_time(&Error::custom("no command")));
    }

    #[test]
    fn the_answer_of_a_write_that_was_applied_late_is_read_from_the_response() {
        let response = |document: Document| RawDocumentBuf::try_from(&document).unwrap();
        let changed = response(doc! { "ok": 1.0, "value": { "_id": "run" } });
        assert_eq!(answer(&changed), Some(Some(doc! { "_id": "run" })));
        let nothing = response(doc! { "ok": 1.0, "value": null });
        assert_eq!(answer(&nothing), Some(None));
        assert_eq!(answer(&response(doc! { "ok": 1.0 })), None);
        assert_eq!(applied_late(&Error::custom("no write")), None);
    }

    #[test]
    fn the_pause_grows_to_half_a_second() {
        for _ in 0..100 {
            assert!((5..=10).contains(&backoff(1).as_millis()));
            assert!((250..=500).contains(&backoff(40).as_millis()));
        }
    }

    #[test]
    fn a_dead_workers_document_is_free_before_the_deadline() {
        assert!(ABANDONED_AFTER + 2 * SUSPICIOUS_AFTER < DEADLINE);
    }

    #[test]
    fn only_own_idle_transactions_are_ended() {
        let pipeline = abandoned_sessions("rustvello-shop");
        let current = pipeline[0].get_document("$currentOp").unwrap();
        assert!(!current.get_bool("allUsers").unwrap());
        let wanted = pipeline[1].get_document("$match").unwrap();
        assert_eq!(wanted.get_str("appName").unwrap(), "rustvello-shop");
        assert_eq!(
            wanted
                .get_document("transaction.timeInactiveMicros")
                .unwrap()
                .get_i64("$gt")
                .unwrap(),
            5_000_000
        );
    }

    #[tokio::test]
    #[ignore = "requires Docker"]
    async fn a_conflict_runs_the_body_again_and_an_own_error_changes_nothing() {
        let (_server, pool) = crate::connection::testing::pool().await;
        if !pool.transactions() {
            return;
        }
        let runs = pool
            .db()
            .await
            .unwrap()
            .collection::<Document>("orch_status");
        runs.insert_one(doc! { "_id": "run", "n": 0 })
            .await
            .unwrap();

        let add = async || {
            let runs = runs.clone();
            run(&pool, async move |session| {
                runs.update_one(doc! { "_id": "run" }, doc! { "$inc": { "n": 1 } })
                    .session(session)
                    .await?;
                Ok(())
            })
            .await
        };
        futures_util::future::try_join_all((0..8).map(|_| add()))
            .await
            .unwrap();

        let refused = runs.clone();
        let result: RustvelloResult<()> = run(&pool, async move |session| {
            refused
                .update_one(doc! { "_id": "run" }, doc! { "$inc": { "n": 1 } })
                .session(session)
                .await?;
            Err(RustvelloError::state_backend("no").into())
        })
        .await;
        assert!(result.is_err());
        let stored = runs.find_one(doc! {}).await.unwrap().unwrap();
        assert_eq!(stored.get_i32("n").unwrap(), 8);
    }
}
