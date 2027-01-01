//! Who waits for whom: one document per run waited for, with its waiters.

use async_trait::async_trait;
use mongodb::bson::{doc, Bson, Document};
use mongodb::options::FindOneOptions;
use mongodb::Database;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{OrchestratorBlocking, MAX_WAITING_BLOCK};
use rustvello_core::page::{Page, PageSize};
use rustvello_proto::identifiers::InvocationId;

use super::{Mongo3Orchestrator, WAITERS_COL};
use crate::connection::mongo_err;
use crate::indexes;
use crate::page;

/// Somebody else created the same document at the same moment.
const DUPLICATE_KEY: i32 = 11000;

/// A page of the waiters in the one document of `waited_on`, and one more.
fn waiter_page(
    waited_on: &InvocationId,
    after: Option<&InvocationId>,
    size: PageSize,
) -> Vec<Document> {
    let after = after.map_or("", InvocationId::as_str);
    vec![
        doc! { "$match": { "_id": waited_on.as_str() } },
        doc! { "$unwind": "$waiters" },
        doc! { "$match": { "waiters": { "$gt": after } } },
        doc! { "$sort": { "waiters": 1 } },
        doc! { "$limit": size.and_one() as i64 },
        doc! { "$project": { "waiters": 1 } },
    ]
}

/// One `update` command that adds `waiter` to each of `waited_on`.
fn add_waiter(waiter: &InvocationId, waited_on: &[InvocationId]) -> Document {
    let updates: Vec<Document> = waited_on
        .iter()
        .map(|id| {
            doc! {
                "q": { "_id": id.as_str() },
                "u": { "$addToSet": { "waiters": waiter.as_str() } },
                "upsert": true,
            }
        })
        .collect();
    doc! { "update": WAITERS_COL, "updates": updates, "ordered": false }
}

/// Run one `update` command with updates by `_id`. False: some upserts were not written,
/// because others created and removed the document at the same moment. `doing` is for the
/// text of an error.
pub(crate) async fn update_all(
    db: &Database,
    command: Document,
    doing: &str,
) -> RustvelloResult<bool> {
    let answer = db
        .run_command(command.clone(), None)
        .await
        .map_err(mongo_err)?;
    if !must_repeat(&answer, doing)? {
        return Ok(true);
    }
    let answer = db.run_command(command, None).await.map_err(mongo_err)?;
    Ok(!must_repeat(&answer, doing)?)
}

/// The errors of single updates, which the driver does not look at in the answer
/// to a plain command. `Ok(true)`: only documents that somebody else created at the
/// same moment, so the same command works now.
fn must_repeat(answer: &Document, doing: &str) -> RustvelloResult<bool> {
    let mut repeat = false;
    let errors = answer.get_array("writeErrors").into_iter().flatten();
    for error in errors.filter_map(Bson::as_document) {
        if !error
            .get_i32("code")
            .is_ok_and(|code| code == DUPLICATE_KEY)
        {
            return Err(RustvelloError::state_backend(format!(
                "MongoDB: {doing}: {error}"
            )));
        }
        repeat = true;
    }
    Ok(repeat)
}

#[async_trait]
impl OrchestratorBlocking for Mongo3Orchestrator {
    async fn set_waiting_for(
        &self,
        waiter: &InvocationId,
        waited_on: &InvocationId,
    ) -> RustvelloResult<()> {
        self.set_waiting_for_many(waiter, std::slice::from_ref(waited_on))
            .await
    }

    async fn set_waiting_for_many(
        &self,
        waiter: &InvocationId,
        waited_on: &[InvocationId],
    ) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        for block in waited_on.chunks(MAX_WAITING_BLOCK) {
            let command = add_waiter(waiter, block);
            if !update_all(&db, command, "recording what a run waits for").await? {
                // Purged and created again in between: these lose their priority.
                tracing::debug!(%waiter, "some waits were not recorded");
            }
        }
        Ok(())
    }

    async fn clear_waiting(&self, waiter: &InvocationId) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        db.collection::<Document>(WAITERS_COL)
            .update_many(
                doc! { "waiters": waiter.as_str() },
                doc! { "$pull": { "waiters": waiter.as_str() } },
                None,
            )
            .await
            .map_err(mongo_err)?;
        Ok(())
    }

    async fn has_waiters(&self, waited_on: &InvocationId) -> RustvelloResult<bool> {
        let db = self.pool.db().await?;
        let waited_for = doc! { "_id": waited_on.as_str(), "waiters.0": { "$exists": true } };
        let only_id = FindOneOptions::builder()
            .projection(doc! { "_id": 1 })
            .build();
        let found = db
            .collection::<Document>(WAITERS_COL)
            .find_one(waited_for, only_id)
            .await
            .map_err(mongo_err)?;
        Ok(found.is_some())
    }

    async fn list_waiters(
        &self,
        waited_on: &InvocationId,
        after: Option<&InvocationId>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationId, InvocationId>> {
        let stages = waiter_page(waited_on, after, size);
        let found = page::aggregate(&self.pool, WAITERS_COL, indexes::by_id(), stages).await?;
        let waiters = found
            .iter()
            .filter_map(|line| line.get_str("waiters").ok())
            .map(|id| InvocationId::from_string(id.to_owned()))
            .collect();
        Ok(Page::of(waiters, size, InvocationId::clone))
    }

    async fn clear_waiters(&self, completed: &InvocationId) -> RustvelloResult<()> {
        let db = self.pool.db().await?;
        db.collection::<Document>(WAITERS_COL)
            .delete_one(doc! { "_id": completed.as_str() }, None)
            .await
            .map_err(mongo_err)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn many_waits_are_one_command() {
        let waiter = InvocationId::new();
        let targets = [InvocationId::new(), InvocationId::new()];
        let command = add_waiter(&waiter, &targets);
        assert_eq!(command.get_str("update").unwrap(), WAITERS_COL);
        assert_eq!(command.get_array("updates").unwrap().len(), 2);
        assert_eq!(command.keys().next().map(String::as_str), Some("update"));
    }

    #[test]
    fn only_a_race_to_create_the_document_is_repeated() {
        assert!(!must_repeat(&doc! { "ok": 1, "n": 2 }, "testing").unwrap());
        let race = doc! { "writeErrors": [{ "index": 0, "code": DUPLICATE_KEY }] };
        assert!(must_repeat(&race, "testing").unwrap());
        let refused = doc! { "writeErrors": [
            { "index": 0, "code": DUPLICATE_KEY },
            { "index": 1, "code": 13 },
        ] };
        assert!(must_repeat(&refused, "testing").is_err());
    }
}
