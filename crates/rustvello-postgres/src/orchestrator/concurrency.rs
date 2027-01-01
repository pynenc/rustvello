use async_trait::async_trait;

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{OrchestratorConcurrency, ParkedInvocation};
use rustvello_core::page::{Page, PageSize, SinceCursor};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::ConcurrencyControlType;

use super::{parking, places, PostgresOrchestrator};
use crate::db::pg_err;

#[async_trait]
impl OrchestratorConcurrency for PostgresOrchestrator {
    /// A look without a lock: two callers at the same moment can both find a free place.
    /// Workers use [`Self::try_acquire_concurrency_slot`], which takes one after the
    /// other.
    async fn check_running_concurrency(
        &self,
        task_id: &TaskId,
        task_config: &TaskConfig,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<bool> {
        if task_config.concurrency_control == ConcurrencyControlType::Unlimited {
            return Ok(true);
        }
        let limit = task_config.running_concurrency.unwrap_or(1);
        let pairs = cc_args.map_or_else(Vec::new, SerializedArguments::cc_arg_pairs);
        Ok(!places::is_busy(&self.db, &task_id.to_string(), &pairs, limit).await?)
    }

    async fn index_for_concurrency_control(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<()> {
        let Some(args) = cc_args else {
            return Ok(());
        };
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        let (task, id) = (task_id.to_string(), invocation_id.as_str());
        places::reserve(&tx, &task, &args.cc_arg_pairs(), id, None).await?;
        tx.commit().await
    }

    async fn remove_from_concurrency_index(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<()> {
        let client = self.db.conn().await?;

        client
            .execute(
                "DELETE FROM cc_arg_pairs WHERE invocation_id = $1",
                &[&invocation_id.as_str()],
            )
            .await
            .map_err(pg_err)?;

        Ok(())
    }

    /// Callers of the same task wait for each other.
    async fn try_acquire_concurrency_slot(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        task_config: &TaskConfig,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<bool> {
        if task_config.concurrency_control == ConcurrencyControlType::Unlimited {
            self.index_for_concurrency_control(invocation_id, task_id, cc_args)
                .await?;
            return Ok(true);
        }

        let limit = task_config.running_concurrency.unwrap_or(1);
        let pairs = cc_args.cloned().unwrap_or_default().cc_arg_pairs();
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        let (task, id) = (task_id.to_string(), invocation_id.as_str());
        parking::lock_admission(&tx, &task).await?;
        let is_free = places::reserve(&tx, &task, &pairs, id, Some(limit)).await?;
        tx.commit().await?;
        Ok(is_free)
    }

    async fn park_invocation(&self, parked: &ParkedInvocation) -> RustvelloResult<()> {
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        parking::park(&tx, parked).await?;
        tx.commit().await
    }

    async fn wake_next_parked(
        &self,
        task_id: &TaskId,
        cc_key: &str,
    ) -> RustvelloResult<Option<ParkedInvocation>> {
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        let woken = parking::reserve_next(&tx, &task_id.to_string(), cc_key).await?;
        tx.commit().await?;
        Ok(woken)
    }

    async fn has_parked(&self, task_id: &TaskId) -> RustvelloResult<bool> {
        parking::has_any(&self.db, &task_id.to_string()).await
    }

    async fn parked_keys(
        &self,
        task_id: Option<&TaskId>,
        after: Option<&(TaskId, String)>,
        size: PageSize,
    ) -> RustvelloResult<Page<(TaskId, String), (TaskId, String)>> {
        let keys = parking::keys(&self.db, task_id, after, size.and_one()).await?;
        Ok(Page::of(keys, size, Clone::clone))
    }

    async fn list_parked(
        &self,
        task_id: &TaskId,
        cc_key: &str,
        after: Option<&SinceCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<ParkedInvocation, SinceCursor>> {
        let line = parking::line(&task_id.to_string(), cc_key, after, size);
        let parked = parking::list(&self.db, line).await?;
        Ok(Page::of(parked, size, ParkedInvocation::cursor))
    }

    async fn raise_parked_limit(
        &self,
        task_id: &TaskId,
        cc_key: &str,
        limit: u32,
        most: usize,
    ) -> RustvelloResult<usize> {
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        let raised = parking::raise_limit(&tx, &task_id.to_string(), cc_key, limit, most).await?;
        tx.commit().await?;
        Ok(raised)
    }

    async fn remove_parked_invocation(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<bool> {
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await?;
        let removed = parking::unpark(&tx, invocation_id.as_str()).await?;
        tx.commit().await?;
        Ok(removed)
    }
}
