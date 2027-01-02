//! Runs, calls, results, errors, histories, workflows and workers on Redis.
//!
//! Records are JSON texts under keys of their own; what is listed is in the sorted sets
//! of [`crate::lists`]. Besides those, under the app prefix:
//!
//! - `state:child:<run>` and `state:wf:<workflow>`: the runs that belong to another one,
//!   by the time they were submitted;
//! - `state:wf_types`: the tasks that started workflows, by name; `state:wf_runs:<task>`:
//!   its workflows by the time they started; `state:wf_run:<id>`: one of them;
//! - `state:call_inv:<call>`: set of the runs of a call; the call goes with the last one.

use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use redis::AsyncCommands;
use serde::de::DeserializeOwned;

use rustvello_core::error::{RustvelloError, RustvelloResult, TaskError};
use rustvello_core::page::{
    Count, HistoryCursor, Order, Page, PageSize, RunCursor, RunnerFilter, RunsOf, TimeRange,
    WorkflowRun, WorkflowRunCursor,
};
use rustvello_core::state_backend::{
    StateBackendCore, StateBackendQuery, StateBackendRunner, StoredRunnerContext,
};
use rustvello_proto::call::CallDTO;
use rustvello_proto::identifiers::{CallId, InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, InvocationHistory, WorkflowIdentity};
use rustvello_proto::payload::Payload;

use crate::broker::list_script;
use crate::connection::{delete_all, redis_err, RedisPool};
use crate::lists::{decode, encode, length, names, place, texts, time, Listing, Place};

/// PURGE RECORDS (state, Redis): every key of a run and every line about it, removed in
/// one script. ARGV: prefix, run, then its call, workflow, workflow type and parent, each
/// empty if it has none. Stored payloads are released by holder, not here.
const PURGE_LUA: &str = r#"
local p, id, call, wf, wf_type, parent = ARGV[1], ARGV[2], ARGV[3], ARGV[4], ARGV[5], ARGV[6]
if call ~= '' then
    local users = p .. 'state:call_inv:' .. call
    redis.call('SREM', users, id)
    if redis.call('EXISTS', users) == 0 then redis.call('DEL', p .. 'state:call:' .. call) end
end
remove_history(p, id)
if wf ~= '' then
    redis.call('ZREM', p .. 'state:wf:' .. wf, id)
    if wf == id then remove_workflow_run(p, wf_type, id) end
end
if parent ~= '' then redis.call('ZREM', p .. 'state:child:' .. parent, id) end
redis.call('DEL',
    p .. 'state:inv:' .. id,
    p .. 'state:result:' .. id,
    p .. 'state:error:' .. id,
    p .. 'state:retry_carry:' .. id,
    p .. 'state:wf:' .. id,
    p .. 'state:wf_data:' .. id,
    p .. 'state:child:' .. id,
    p .. 'publication:submission:' .. id)
"#;

/// A single payload as text: `Payload::encode_text`.
pub(crate) fn decode_payload(text: Option<String>) -> RustvelloResult<Option<Payload>> {
    text.map(|t| {
        Payload::decode_text(&t).map_err(|e| RustvelloError::Serialization {
            message: e.to_string(),
        })
    })
    .transpose()
}

fn task_id(text: &str) -> RustvelloResult<TaskId> {
    text.parse::<TaskId>()
        .map_err(|e| RustvelloError::state_backend(format!("invalid task_id: {e}")))
}

/// When an entry was written, as its lists have it.
fn written(entry: &InvocationHistory) -> DateTime<Utc> {
    entry
        .history_timestamp
        .unwrap_or(entry.status_record.timestamp)
}

fn history_page(page: Page<InvocationHistory, Place>) -> Page<InvocationHistory, HistoryCursor> {
    Page {
        items: page.items,
        next: page
            .next
            .map(|(at, entry)| HistoryCursor::new(time(at), entry)),
    }
}

/// Redis-backed state backend. The module says where it keeps what.
#[non_exhaustive]
pub struct RedisStateBackend {
    pub(crate) pool: Arc<RedisPool>,
}

impl RedisStateBackend {
    pub fn new(pool: Arc<RedisPool>) -> Self {
        Self { pool }
    }

    /// The whole key of what `name` is in the state of this app.
    pub(crate) fn key(&self, name: &str) -> String {
        format!("{}state:{name}", self.pool.prefix())
    }

    async fn read(&self, name: &str) -> RustvelloResult<Option<String>> {
        let mut conn = self.pool.conn().await?;
        conn.get(self.key(name)).await.map_err(redis_err)
    }

    async fn write(&self, name: &str, text: String) -> RustvelloResult<()> {
        let mut conn = self.pool.conn().await?;
        conn.set::<_, _, ()>(self.key(name), text)
            .await
            .map_err(redis_err)
    }

    /// The records with these names, in their order, in one statement.
    async fn read_many<T: DeserializeOwned>(
        &self,
        names: impl Iterator<Item = String> + Send,
    ) -> RustvelloResult<Vec<Option<T>>> {
        let keys: Vec<String> = names.map(|name| self.key(&name)).collect();
        let mut conn = self.pool.conn().await?;
        texts(&mut conn, &keys)
            .await?
            .iter()
            .map(|record| record.as_deref().map(decode).transpose())
            .collect()
    }

    async fn count(&self, list: &str, most: u64) -> RustvelloResult<Count> {
        let mut conn = self.pool.conn().await?;
        let found = length(&mut conn, &self.key(list)).await?;
        Ok(Count::up_to(found, most))
    }
}

/// The list of the runs that belong to another one.
fn relatives(of: &RunsOf) -> String {
    match of {
        RunsOf::Parent(id) => format!("child:{id}"),
        RunsOf::Workflow(id) => format!("wf:{id}"),
    }
}

#[async_trait]
impl StateBackendCore for RedisStateBackend {
    fn backend_name(&self) -> &'static str {
        "Redis"
    }

    fn publication_domain(&self) -> Option<rustvello_core::publication::PublicationDomain> {
        Some(Arc::clone(&self.pool.domain))
    }

    /// One transaction: a purge of the last other run of the call sees this one, or the
    /// call is written again.
    async fn upsert_invocation(
        &self,
        invocation: &InvocationDTO,
        call: &CallDTO,
    ) -> RustvelloResult<()> {
        let id = invocation.invocation_id.as_str();
        let at = invocation.created_at.timestamp_micros();
        let mut pipe = redis::pipe();
        pipe.atomic()
            .set(
                self.key(&format!("inv:{id}")),
                encode(invocation, "invocation")?,
            )
            .ignore()
            .set(
                self.key(&format!("call:{}", call.call_id)),
                encode(call, "call")?,
            )
            .ignore()
            .sadd(self.key(&format!("call_inv:{}", call.call_id)), id)
            .ignore();
        if let Some(workflow) = &invocation.workflow {
            let list = self.key(&format!("wf:{}", workflow.workflow_id));
            pipe.zadd(list, id, at).ignore();
        }
        if let Some(parent) = &invocation.parent_invocation_id {
            pipe.zadd(self.key(&format!("child:{parent}")), id, at)
                .ignore();
        }
        let mut conn = self.pool.conn().await?;
        pipe.query_async::<()>(&mut conn).await.map_err(redis_err)
    }

    async fn get_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<InvocationDTO> {
        match self.read(&format!("inv:{invocation_id}")).await? {
            Some(json) => decode(&json),
            None => Err(RustvelloError::InvocationNotFound {
                invocation_id: invocation_id.clone(),
            }),
        }
    }

    async fn get_call(&self, call_id: &CallId) -> RustvelloResult<CallDTO> {
        match self.read(&format!("call:{call_id}")).await? {
            Some(json) => decode(&json),
            None => Err(RustvelloError::state_backend(format!(
                "call not found: {}",
                call_id
            ))),
        }
    }

    async fn get_invocations(&self, ids: &[InvocationId]) -> RustvelloResult<Vec<InvocationDTO>> {
        let names = ids.iter().map(|id| format!("inv:{id}"));
        Ok(self.read_many(names).await?.into_iter().flatten().collect())
    }

    async fn get_calls(&self, ids: &[CallId]) -> RustvelloResult<Vec<CallDTO>> {
        let names = ids.iter().map(|id| format!("call:{id}"));
        Ok(self.read_many(names).await?.into_iter().flatten().collect())
    }

    async fn store_result(
        &self,
        invocation_id: &InvocationId,
        result: &Payload,
    ) -> RustvelloResult<()> {
        self.write(&format!("result:{invocation_id}"), result.encode_text())
            .await
    }

    async fn get_result(&self, invocation_id: &InvocationId) -> RustvelloResult<Option<Payload>> {
        decode_payload(self.read(&format!("result:{invocation_id}")).await?)
    }

    async fn store_error(
        &self,
        invocation_id: &InvocationId,
        error: &TaskError,
    ) -> RustvelloResult<()> {
        self.write(
            &format!("error:{invocation_id}"),
            encode(error, "task error")?,
        )
        .await
    }

    async fn get_error(&self, invocation_id: &InvocationId) -> RustvelloResult<Option<TaskError>> {
        let error = self.read(&format!("error:{invocation_id}")).await?;
        error.as_deref().map(decode).transpose()
    }

    async fn get_errors(
        &self,
        ids: &[InvocationId],
    ) -> RustvelloResult<Vec<(InvocationId, TaskError)>> {
        let names = ids.iter().map(|id| format!("error:{id}"));
        let errors = self.read_many(names).await?;
        Ok(ids
            .iter()
            .zip(errors)
            .filter_map(|(id, error)| Some((id.clone(), error?)))
            .collect())
    }

    async fn add_history(&self, history: &InvocationHistory) -> RustvelloResult<()> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
            list_script("add_history(ARGV[1], ARGV[2], ARGV[3], ARGV[4], ARGV[5], ARGV[6])\n")
        });
        let record = &history.status_record;
        let runner = history.runner_id.as_ref().or(record.runner_id.as_ref());
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(history.invocation_id.as_str())
            .arg(encode(history, "invocation history")?)
            .arg(written(history).timestamp_micros())
            .arg(runner.map_or("", RunnerId::as_str))
            .arg(format!("{:?}", record.status))
            .invoke_async::<()>(&mut conn)
            .await
            .map_err(redis_err)
    }

    /// The history of a run is a list, and the cursor names an entry by its place in it.
    async fn list_history(
        &self,
        invocation_id: &InvocationId,
        after: Option<&HistoryCursor>,
        size: PageSize,
        order: Order,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        let key = self.key(&format!("history:{invocation_id}"));
        let after = after.and_then(|cursor| cursor.entry.parse::<usize>().ok());
        let mut conn = self.pool.conn().await?;
        // The places from `begin` on, before `end`.
        let (begin, end) = match (order, after) {
            (Order::OldestFirst, after) => {
                let begin = after.map_or(0, |place| place.saturating_add(1));
                (begin, begin.saturating_add(size.and_one()))
            }
            (Order::NewestFirst, Some(place)) => (place.saturating_sub(size.and_one()), place),
            (Order::NewestFirst, None) => {
                let end: usize = conn.llen(&key).await.map_err(redis_err)?;
                (end.saturating_sub(size.and_one()), end)
            }
        };
        if begin == end {
            return Ok(Page::empty());
        }
        let entries: Vec<String> = redis::cmd("LRANGE")
            .arg(&key)
            .arg(begin)
            .arg(end - 1)
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        let mut lines = entries
            .iter()
            .enumerate()
            .map(|(n, entry)| Ok((begin + n, decode(entry)?)))
            .collect::<RustvelloResult<Vec<(usize, InvocationHistory)>>>()?;
        if order == Order::NewestFirst {
            lines.reverse();
        }
        let page = Page::of(lines, size, |(place, entry)| {
            HistoryCursor::new(written(entry), place.to_string())
        });
        Ok(page.map(|(_, entry)| entry))
    }

    async fn get_histories(
        &self,
        ids: &[InvocationId],
        most: PageSize,
    ) -> RustvelloResult<Vec<(InvocationId, Vec<InvocationHistory>)>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut pipe = redis::pipe();
        for id in ids {
            pipe.cmd("LRANGE")
                .arg(self.key(&format!("history:{id}")))
                .arg(format!("-{}", most.get()))
                // short: the last `most` entries.
                .arg(-1);
        }
        let mut conn = self.pool.conn().await?;
        let found: Vec<Vec<String>> = pipe.query_async(&mut conn).await.map_err(redis_err)?;
        ids.iter()
            .zip(found)
            .filter(|(_, entries)| !entries.is_empty())
            .map(|(id, entries)| {
                let entries = entries
                    .iter()
                    .map(|entry| decode(entry))
                    .collect::<RustvelloResult<Vec<_>>>()?;
                Ok((id.clone(), entries))
            })
            .collect()
    }

    async fn set_retry_carry(
        &self,
        invocation_id: &InvocationId,
        carry: Option<&Payload>,
    ) -> RustvelloResult<()> {
        let name = format!("retry_carry:{invocation_id}");
        match carry {
            Some(carry) => self.write(&name, carry.encode_text()).await,
            None => {
                let mut conn = self.pool.conn().await?;
                conn.del::<_, ()>(self.key(&name)).await.map_err(redis_err)
            }
        }
    }

    async fn get_retry_carry(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<Option<Payload>> {
        decode_payload(self.read(&format!("retry_carry:{invocation_id}")).await?)
    }

    async fn purge_invocation(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<rustvello_core::purge::PurgedState> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| list_script(PURGE_LUA));
        // What it belongs to never changes, so it can be read before.
        let json = self.read(&format!("inv:{invocation_id}")).await?;
        let invocation: Option<InvocationDTO> = json.as_deref().and_then(|json| decode(json).ok());
        let call = invocation.as_ref().map(|run| run.call_id.to_string());
        let workflow = invocation.as_ref().and_then(|run| run.workflow.as_ref());
        let parent = invocation
            .as_ref()
            .and_then(|run| run.parent_invocation_id.as_ref());
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(invocation_id.as_str())
            .arg(call.unwrap_or_default())
            .arg(workflow.map_or("", |workflow| workflow.workflow_id.as_str()))
            .arg(workflow.map_or_else(String::new, |workflow| workflow.workflow_type.to_string()))
            .arg(parent.map_or("", InvocationId::as_str))
            .invoke_async::<()>(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(rustvello_core::purge::PurgedState::default())
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let mut conn = self.pool.conn().await?;
        // With the notes of what was submitted: those runs are gone.
        for part in ["state:", "publication:"] {
            delete_all(&mut conn, &format!("{}{part}", self.pool.prefix())).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl StateBackendQuery for RedisStateBackend {
    async fn list_related(
        &self,
        of: &RunsOf,
        after: Option<&RunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationDTO, RunCursor>> {
        let listing = Listing {
            list: format!("state:{}", relatives(of)),
            records: "state:inv:",
            order: Order::NewestFirst,
            start: None,
            end: None,
        };
        let after = after.map(|after| place(after.submitted, after.id.as_str()));
        let page = listing
            .page(&self.pool, after, size, |_: &InvocationDTO| true)
            .await?;
        Ok(Page {
            items: page.items,
            next: page
                .next
                .map(|(at, id)| RunCursor::new(time(at), InvocationId::from_string(id))),
        })
    }

    async fn count_related(&self, of: &RunsOf, most: u64) -> RustvelloResult<Count> {
        self.count(&relatives(of), most).await
    }

    async fn store_workflow_run(&self, workflow: &WorkflowIdentity) -> RustvelloResult<()> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
            list_script("add_workflow_run(ARGV[1], ARGV[2], ARGV[3], ARGV[4], ARGV[5])\n")
        });
        let run = WorkflowRun {
            workflow: workflow.clone(),
            started: Utc::now(),
        };
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(workflow.workflow_type.to_string())
            .arg(workflow.workflow_id.as_str())
            .arg(encode(&run, "workflow run")?)
            .arg(run.started.timestamp_micros())
            .invoke_async::<()>(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn workflow_types(
        &self,
        after: Option<&TaskId>,
        size: PageSize,
    ) -> RustvelloResult<Page<TaskId, TaskId>> {
        let after = after.map(TaskId::to_string);
        let mut conn = self.pool.conn().await?;
        let types = names(
            &mut conn,
            &self.key("wf_types"),
            "",
            after.as_deref(),
            size.and_one(),
        )
        .await?;
        let types = types
            .iter()
            .map(|task| task_id(task))
            .collect::<RustvelloResult<Vec<_>>>()?;
        Ok(Page::of(types, size, TaskId::clone))
    }

    async fn list_workflow_runs(
        &self,
        workflow_type: &TaskId,
        after: Option<&WorkflowRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<WorkflowRun, WorkflowRunCursor>> {
        let listing = Listing {
            list: format!("state:wf_runs:{workflow_type}"),
            records: "state:wf_run:",
            order: Order::NewestFirst,
            start: None,
            end: None,
        };
        let after = after.map(|after| place(after.started, after.id.as_str()));
        let page = listing
            .page(&self.pool, after, size, |_: &WorkflowRun| true)
            .await?;
        Ok(Page {
            items: page.items,
            next: page
                .next
                .map(|(at, id)| WorkflowRunCursor::new(time(at), InvocationId::from_string(id))),
        })
    }

    async fn count_runs_of_type(
        &self,
        workflow_type: &TaskId,
        most: u64,
    ) -> RustvelloResult<Count> {
        self.count(&format!("wf_runs:{workflow_type}"), most).await
    }

    async fn set_workflow_data(
        &self,
        workflow_id: &InvocationId,
        key: &str,
        value: &Payload,
    ) -> RustvelloResult<()> {
        let mut conn = self.pool.conn().await?;
        conn.hset::<_, _, _, ()>(
            self.key(&format!("wf_data:{workflow_id}")),
            key,
            value.encode_text(),
        )
        .await
        .map_err(redis_err)
    }

    /// The check and the write are one script, so an attempt that was replaced
    /// meanwhile saves nothing. Payload text has one form per value: comparing it is
    /// comparing the values.
    async fn set_workflow_data_if(
        &self,
        workflow_id: &InvocationId,
        guard: (&str, &Payload),
        key: &str,
        value: &Payload,
    ) -> RustvelloResult<bool> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
            redis::Script::new(
                r#"
                if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
                redis.call('HSET', KEYS[1], ARGV[3], ARGV[4])
                return 1
                "#,
            )
        });
        let mut conn = self.pool.conn().await?;
        let written: i32 = SCRIPT
            .key(self.key(&format!("wf_data:{workflow_id}")))
            .arg(guard.0)
            .arg(guard.1.encode_text())
            .arg(key)
            .arg(value.encode_text())
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(written == 1)
    }

    async fn get_workflow_data(
        &self,
        workflow_id: &InvocationId,
        key: &str,
    ) -> RustvelloResult<Option<Payload>> {
        let mut conn = self.pool.conn().await?;
        let text: Option<String> = conn
            .hget(self.key(&format!("wf_data:{workflow_id}")), key)
            .await
            .map_err(redis_err)?;
        decode_payload(text)
    }

    async fn list_workflow_data(
        &self,
        workflow_id: &InvocationId,
        after: Option<&str>,
        size: PageSize,
    ) -> RustvelloResult<Page<String, String>> {
        let mut conn = self.pool.conn().await?;
        let keys: Vec<String> = conn
            // short: what one workflow saved, and only the names.
            .hkeys(self.key(&format!("wf_data:{workflow_id}")))
            .await
            .map_err(redis_err)?;
        let after = after.map(str::to_owned);
        Ok(Page::pick(
            keys,
            after.as_ref(),
            size,
            Order::OldestFirst,
            String::clone,
        ))
    }

    async fn store_app_info(&self, app_id: &str, info_json: &str) -> RustvelloResult<()> {
        let mut conn = self.pool.conn().await?;
        conn.hset::<_, _, _, ()>(self.key("app_infos"), app_id, info_json)
            .await
            .map_err(redis_err)
    }

    async fn get_app_info(&self, app_id: &str) -> RustvelloResult<Option<String>> {
        let mut conn = self.pool.conn().await?;
        conn.hget(self.key("app_infos"), app_id)
            .await
            .map_err(redis_err)
    }

    async fn get_all_app_infos(&self) -> RustvelloResult<Vec<(String, String)>> {
        let mut conn = self.pool.conn().await?;
        // short: one per app.
        conn.hgetall(self.key("app_infos")).await.map_err(redis_err)
    }
}

#[async_trait]
impl StateBackendRunner for RedisStateBackend {
    async fn store_runner_context(&self, context: &StoredRunnerContext) -> RustvelloResult<()> {
        static SCRIPT: LazyLock<redis::Script> =
            LazyLock::new(|| list_script("save_runner(ARGV[1], ARGV[2], ARGV[3], ARGV[4])\n"));
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(&context.runner_id)
            .arg(encode(context, "runner context")?)
            .arg(context.parent_runner_id.as_deref().unwrap_or_default())
            .invoke_async::<()>(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn get_runner_context(
        &self,
        runner_id: &str,
    ) -> RustvelloResult<Option<StoredRunnerContext>> {
        let context = self.read(&format!("runner:{runner_id}")).await?;
        context.as_deref().map(decode).transpose()
    }

    async fn get_runner_contexts(
        &self,
        runner_ids: &[String],
    ) -> RustvelloResult<Vec<StoredRunnerContext>> {
        let names = runner_ids.iter().map(|id| format!("runner:{id}"));
        Ok(self.read_many(names).await?.into_iter().flatten().collect())
    }

    async fn list_runner_contexts(
        &self,
        filter: &RunnerFilter,
        after: Option<&RunnerId>,
        size: PageSize,
    ) -> RustvelloResult<Page<StoredRunnerContext, RunnerId>> {
        let list = match &filter.parent {
            Some(parent) => self.key(&format!("runner_slots:{parent}")),
            None => self.key("runners"),
        };
        let prefix = filter.id_prefix.as_deref().unwrap_or_default();
        let after = after.map(RunnerId::as_str);
        let mut conn = self.pool.conn().await?;
        let ids = names(&mut conn, &list, prefix, after, size.and_one()).await?;
        let ids = Page::of(ids, size, |id| RunnerId::from(id.as_str()));
        Ok(Page {
            items: self.get_runner_contexts(&ids.items).await?,
            next: ids.next,
        })
    }

    async fn list_attempts(
        &self,
        runner_id: &str,
        after: Option<&HistoryCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        let listing = Listing {
            list: format!("state:attempts:{runner_id}"),
            records: "",
            order: Order::NewestFirst,
            start: None,
            end: None,
        };
        let after = after.map(|after| place(after.at, after.entry.as_str()));
        let page = listing.page(&self.pool, after, size, |_| true).await?;
        Ok(history_page(page))
    }

    async fn count_attempts(&self, runner_id: &str, most: u64) -> RustvelloResult<Count> {
        self.count(&format!("attempts:{runner_id}"), most).await
    }

    async fn remove_runner_context(&self, runner_id: &str) -> RustvelloResult<()> {
        static SCRIPT: LazyLock<redis::Script> =
            LazyLock::new(|| list_script("drop_runner(ARGV[1], ARGV[2])\n"));
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.pool.prefix())
            .arg(runner_id)
            .invoke_async::<()>(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn runner_is_referenced(&self, runner_id: &str) -> RustvelloResult<bool> {
        let mut conn = self.pool.conn().await?;
        conn.hexists(self.key("runner_refs"), runner_id)
            .await
            .map_err(redis_err)
    }

    async fn history_page(
        &self,
        range: TimeRange,
        after: Option<&HistoryCursor>,
        size: PageSize,
        order: Order,
    ) -> RustvelloResult<Page<InvocationHistory, HistoryCursor>> {
        let listing = Listing {
            list: "state:history_ts".to_owned(),
            records: "",
            order,
            start: Some(range.start),
            end: Some(range.end),
        };
        let after = after.map(|after| place(after.at, after.entry.as_str()));
        let page = listing.page(&self.pool, after, size, |_| true).await?;
        Ok(history_page(page))
    }
}
