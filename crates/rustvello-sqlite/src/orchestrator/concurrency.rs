use std::sync::Arc;

use async_trait::async_trait;

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{OrchestratorConcurrency, ParkedInvocation};
use rustvello_core::page::{Page, PageSize, SinceCursor};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::ConcurrencyControlType;

use crate::db::{blocking, lock_err, sql_err};

use super::{parking, places, SqliteOrchestrator};

#[async_trait]
impl OrchestratorConcurrency for SqliteOrchestrator {
    async fn check_running_concurrency(
        &self,
        task_id: &TaskId,
        task_config: &TaskConfig,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<bool> {
        if task_config.concurrency_control == ConcurrencyControlType::Unlimited {
            return Ok(true);
        }
        let task = task_id.to_string();
        let limit = task_config.running_concurrency.unwrap_or(1);
        let pairs = cc_args.map_or_else(Vec::new, SerializedArguments::cc_arg_pairs);
        self.db
            .read(move |conn| Ok(!places::is_busy(conn, &task, &pairs, limit)?))
            .await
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
        let (task, id, pairs) = (
            task_id.to_string(),
            invocation_id.to_string(),
            args.cc_arg_pairs(),
        );
        self.db
            .write(move |tx| places::reserve(tx, &task, &pairs, &id))
            .await
    }

    async fn try_acquire_concurrency_slot(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        task_config: &TaskConfig,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<bool> {
        if task_config.concurrency_control == ConcurrencyControlType::Unlimited {
            return Ok(true);
        }

        let (task, id) = (task_id.to_string(), invocation_id.to_string());
        let limit = task_config.running_concurrency.unwrap_or(1);
        let pairs = cc_args.cloned().unwrap_or_default().cc_arg_pairs();
        self.db
            .write(move |tx| {
                // A run that is delivered again may have its place already, so only the
                // others count. Its `Pending` status still allows one owner only.
                if places::is_full(tx, &task, &pairs, &id, limit)? {
                    return Ok(false);
                }
                places::reserve(tx, &task, &pairs, &id)?;
                Ok(true)
            })
            .await
    }

    async fn remove_from_concurrency_index(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<()> {
        let id = invocation_id.to_string();
        self.db
            .write(move |tx| places::release(tx, &id).map(drop))
            .await
    }

    async fn park_invocation(&self, parked: &ParkedInvocation) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let parked = parked.clone();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            parking::park(&conn, &parked)
        })
        .await
    }

    async fn wake_next_parked(
        &self,
        task_id: &TaskId,
        cc_key: &str,
    ) -> RustvelloResult<Option<ParkedInvocation>> {
        let db = Arc::clone(&self.db);
        let task = task_id.to_string();
        let cc_key = cc_key.to_owned();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = rusqlite::Transaction::new_unchecked(
                &conn,
                rusqlite::TransactionBehavior::Immediate,
            )
            .map_err(sql_err)?;
            let woken = parking::reserve_next(&tx, &task, &cc_key)?;
            tx.commit().map_err(sql_err)?;
            Ok(woken)
        })
        .await
    }

    async fn has_parked(&self, task_id: &TaskId) -> RustvelloResult<bool> {
        let task = task_id.to_string();
        self.db
            .read(move |conn| parking::has_any(conn, &task))
            .await
    }

    async fn parked_keys(
        &self,
        task_id: Option<&TaskId>,
        after: Option<&(TaskId, String)>,
        size: PageSize,
    ) -> RustvelloResult<Page<(TaskId, String), (TaskId, String)>> {
        let (task_id, after) = (task_id.cloned(), after.cloned());
        self.db
            .read(move |conn| parking::keys_page(conn, task_id.as_ref(), after.as_ref(), size))
            .await
    }

    async fn list_parked(
        &self,
        task_id: &TaskId,
        cc_key: &str,
        after: Option<&SinceCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<ParkedInvocation, SinceCursor>> {
        let (task, cc_key, after) = (task_id.to_string(), cc_key.to_owned(), after.cloned());
        self.db
            .read(move |conn| parking::page(conn, &task, &cc_key, after.as_ref(), size))
            .await
    }

    async fn raise_parked_limit(
        &self,
        task_id: &TaskId,
        cc_key: &str,
        limit: u32,
        most: usize,
    ) -> RustvelloResult<usize> {
        let (task, cc_key) = (task_id.to_string(), cc_key.to_owned());
        self.db
            .write(move |tx| parking::raise_limit(tx, &task, &cc_key, limit, most))
            .await
    }

    async fn remove_parked_invocation(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<bool> {
        let db = Arc::clone(&self.db);
        let invocation_id = invocation_id.clone();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            parking::unpark(&conn, invocation_id.as_str())
        })
        .await
    }
}
