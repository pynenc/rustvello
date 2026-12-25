//! Who waits for whom: one document per run waited for, with its waiters.

use async_trait::async_trait;
use mongodb::bson::{doc, Bson, Document};

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{OrchestratorBlocking, MAX_WAITING_BLOCK};
use rustvello_proto::identifiers::InvocationId;

use super::{Mongo3Orchestrator, WAITERS_COL};
use crate::connection::mongo_err;

/// Two waiters created the same document at the same moment.
const DUPLICATE_KEY: i32 = 11000;

fn waiters(document: &Document) -> Vec<InvocationId> {
    document
        .get_array("waiters")
        .into_iter()
        .flatten()
        .filter_map(Bson::as_str)
        .map(|id| InvocationId::from_string(id.to_owned()))
        .collect()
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

/// The errors of single updates, which the driver does not look at in the answer
/// to a plain command. `Ok(true)`: only documents that another waiter created at
/// the same moment, so the same command works now.
fn must_repeat(answer: &Document) -> RustvelloResult<bool> {
    let mut repeat = false;
    let errors = answer.get_array("writeErrors").into_iter().flatten();
    for error in errors.filter_map(Bson::as_document) {
        if !error
            .get_i32("code")
            .is_ok_and(|code| code == DUPLICATE_KEY)
        {
            return Err(RustvelloError::state_backend(format!(
                "MongoDB: recording what a run waits for: {error}"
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
            let answer = db
                .run_command(command.clone(), None)
                .await
                .map_err(mongo_err)?;
            if must_repeat(&answer)? {
                let answer = db.run_command(command, None).await.map_err(mongo_err)?;
                if must_repeat(&answer)? {
                    // Purged and created again in between: these lose their priority.
                    tracing::debug!(%waiter, "some waits were not recorded");
                }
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

    async fn get_waiters(&self, waited_on: &InvocationId) -> RustvelloResult<Vec<InvocationId>> {
        let db = self.pool.db().await?;
        let document = db
            .collection::<Document>(WAITERS_COL)
            .find_one(doc! { "_id": waited_on.as_str() }, None)
            .await
            .map_err(mongo_err)?;
        Ok(document.as_ref().map(waiters).unwrap_or_default())
    }

    async fn release_waiters(
        &self,
        completed: &InvocationId,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let db = self.pool.db().await?;
        let document = db
            .collection::<Document>(WAITERS_COL)
            .find_one_and_delete(doc! { "_id": completed.as_str() }, None)
            .await
            .map_err(mongo_err)?;
        Ok(document.as_ref().map(waiters).unwrap_or_default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn many_waits_are_one_command() {
        let targets = [InvocationId::new(), InvocationId::new()];
        let command = add_waiter(&InvocationId::new(), &targets);
        assert_eq!(command.keys().next().map(String::as_str), Some("update"));
        assert_eq!(command.get_array("updates").unwrap().len(), 2);
    }

    #[test]
    fn only_a_race_to_create_the_document_is_repeated() {
        assert!(!must_repeat(&doc! { "ok": 1, "n": 2 }).unwrap());
        let race = doc! { "writeErrors": [{ "index": 0, "code": DUPLICATE_KEY }] };
        assert!(must_repeat(&race).unwrap());
        let refused = doc! { "writeErrors": [
            { "index": 0, "code": DUPLICATE_KEY },
            { "index": 1, "code": 13 },
        ] };
        assert!(must_repeat(&refused).is_err());
    }
}
