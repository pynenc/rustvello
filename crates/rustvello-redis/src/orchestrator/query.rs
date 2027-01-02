use std::sync::LazyLock;

use async_trait::async_trait;
use redis::aio::MultiplexedConnection;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::OrchestratorQuery;
use rustvello_core::page::{Count, Page, PageSize, RunCursor, RunFilter, RunRow, MAX_PAGE};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{CallId, InvocationId, TaskId};
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord, ALL_STATUSES};

use super::concurrency::{place_name, PLACES_LUA};
use super::{deserialize_status_record, RedisOrchestrator};
use crate::broker::list_script;
use crate::connection::redis_err;
use crate::lists::{decode, place, place_args, texts, time, MOST_LOOKS};

/// Ids per statement of `get_invocation_statuses`.
const STATUS_BLOCK: usize = 500;

/// Fewest runs of a place that [`RedisOrchestrator::existing`] looks at first: most often
/// the first one fits.
const FIRST_LOOKS: usize = 16;

/// One page out of several lists of runs, the last submitted first. KEYS: the lists; no
/// run is in two of them. ARGV: prefix, time and id of the place that the page begins
/// after, and how many. Each row: id, time, task, call and status record.
const RUNS_LUA: &str = r#"
local p, lines = ARGV[1], tonumber(ARGV[4])
local found = {}
for _, key in ipairs(KEYS) do
    local some = page_after(key, ARGV[2], ARGV[3], lines, true)
    for n = 1, #some, 2 do table.insert(found, {some[n], tonumber(some[n + 1])}) end
end
if #KEYS > 1 then
    table.sort(found, function(a, b)
        if a[2] ~= b[2] then return a[2] > b[2] end
        return is_before(b[1], a[1])
    end)
end
local rows = {}
for n = 1, math.min(#found, lines) do
    local id = found[n][1]
    local run = redis.call('HMGET', p .. 'orch:run:' .. id, 'task', 'call')
    local record = redis.call('GET', p .. 'orch:status:' .. id)
    table.insert(rows, {id, found[n][2], run[1], run[2], record})
end
return rows
"#;

/// The run that is first in any of KEYS.
const FIRST_LUA: &str = r#"
local first, at = nil, nil
for _, key in ipairs(KEYS) do
    local found = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    local id, score = found[1], tonumber(found[2])
    if id and (not first or score < at or (score == at and is_before(id, first))) then
        first, at = id, score
    end
end
return {first}
"#;

/// The first runs in the list of a place, the oldest first. KEYS: that list. ARGV:
/// prefix, time and id of the run to go on behind, how many, how many to look at, then
/// the statuses, or none for any. Returns the runs, then time and id of the last one it
/// looked at, or empty texts when there is no need to go on.
const EXISTING_LUA: &str = r#"
local p, most, looks, wanted, found = ARGV[1], tonumber(ARGV[4]), tonumber(ARGV[5]), {}, {}
for n = 6, #ARGV do wanted[ARGV[n]] = true end
local runs = page_after(KEYS[1], ARGV[2], ARGV[3], looks, false)
for n = 1, #runs, 2 do
    if #found >= most then break end
    local status = status_of(p, runs[n])
    if status and (#ARGV == 5 or wanted[status]) then table.insert(found, runs[n]) end
end
if #found >= most or #runs < 2 * looks then return {found, '', ''} end
return {found, runs[#runs], runs[#runs - 1]}
"#;

/// As the script returns a run.
type StoredRow = (String, i64, String, String, String);

fn row((id, at, task, call, record): StoredRow) -> RustvelloResult<RunRow> {
    let record: InvocationStatusRecord = decode(&record)?;
    let not_an_id = |what: &str, error: &dyn std::fmt::Display| RustvelloError::Serialization {
        message: format!("stored {what} of run {id}: {error}"),
    };
    Ok(RunRow {
        task_id: task
            .parse::<TaskId>()
            .map_err(|error| not_an_id("task", &error))?,
        call_id: call
            .parse::<CallId>()
            .map_err(|error| not_an_id("call", &error))?,
        invocation_id: InvocationId::from_string(id.as_str()),
        status: record.status,
        since: record.timestamp,
        runner_id: record.runner_id,
        submitted: time(at),
    })
}

impl RedisOrchestrator {
    /// Keys of the lists that together have the runs of a filter, each run once. The
    /// list of a call has its runs in every status. None at all: no run can fit.
    pub(super) fn lists(&self, filter: &RunFilter) -> Vec<String> {
        let prefix = self.pool.prefix();
        if let Some(call) = &filter.call {
            if filter
                .task
                .as_ref()
                .is_some_and(|task| *task != call.task_id)
            {
                return Vec::new();
            }
            return vec![format!("{prefix}orch:by_call:{call}")];
        }
        let of = match &filter.task {
            Some(task) => format!("{prefix}orch:by_task:{task}\x1f"),
            None => format!("{prefix}orch:by_status:"),
        };
        ALL_STATUSES
            .iter()
            .filter(|status| filter.takes(**status))
            .map(|status| format!("{of}{status:?}"))
            .collect()
    }

    /// How long each of these lists is.
    pub(super) async fn count_lists(&self, lists: &[String]) -> RustvelloResult<Vec<u64>> {
        if lists.is_empty() {
            return Ok(Vec::new());
        }
        let mut pipe = redis::pipe();
        for list in lists {
            pipe.cmd("ZCARD").arg(list);
        }
        let mut conn = self.pool.conn().await?;
        pipe.query_async(&mut conn).await.map_err(redis_err)
    }

    async fn read_runs(
        &self,
        conn: &mut MultiplexedConnection,
        lists: &[String],
        after: Option<&RunCursor>,
        lines: usize,
    ) -> RustvelloResult<Vec<RunRow>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| list_script(RUNS_LUA));
        let after = after.map(|after| place(after.submitted, after.id.as_str()));
        let (score, id) = place_args(after.as_ref());
        let mut invocation = SCRIPT.prepare_invoke();
        for list in lists {
            invocation.key(list);
        }
        let rows: Vec<StoredRow> = invocation
            .arg(self.pool.prefix())
            .arg(score)
            .arg(id)
            .arg(lines)
            .invoke_async(conn)
            .await
            .map_err(redis_err)?;
        rows.into_iter().map(row).collect()
    }

    /// At most `most` runs of `task` with a place for these limited arguments, the oldest
    /// first. It reads the list of the place in stretches until it has them.
    pub(super) async fn existing(
        &self,
        task: &TaskId,
        args: &SerializedArguments,
        statuses: &[InvocationStatus],
        most: usize,
    ) -> RustvelloResult<Vec<InvocationId>> {
        static SCRIPT: LazyLock<redis::Script> =
            LazyLock::new(|| list_script(&[PLACES_LUA, EXISTING_LUA].concat()));
        // As in a stored status record.
        let statuses: Vec<String> = statuses.iter().map(|s| format!("{s:?}")).collect();
        let key = format!("{}{}", self.cc_prefix, place_name(task, args));
        let mut found = Vec::new();
        let mut behind = (String::new(), String::new());
        let mut looks = most.clamp(FIRST_LOOKS, MAX_PAGE);
        let mut conn = self.pool.conn().await?;
        loop {
            let (ids, at, id): (Vec<String>, String, String) = SCRIPT
                .key(&key)
                .arg(self.pool.prefix())
                .arg(behind.0)
                .arg(behind.1)
                .arg(most - found.len())
                .arg(looks)
                .arg(&statuses)
                .invoke_async(&mut conn)
                .await
                .map_err(redis_err)?;
            found.extend(ids.into_iter().map(InvocationId::from_string));
            if at.is_empty() {
                return Ok(found);
            }
            behind = (at, id);
            looks = MAX_PAGE;
        }
    }
}

#[async_trait]
impl OrchestratorQuery for RedisOrchestrator {
    async fn list_runs(
        &self,
        filter: &RunFilter,
        after: Option<&RunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<RunRow, RunCursor>> {
        let lists = self.lists(filter);
        let mut conn = self.pool.conn().await?;
        let mut reached = after.cloned();
        let mut found = Vec::new();
        let (mut looked, mut lines) = (0, size.and_one());
        loop {
            let rows = self
                .read_runs(&mut conn, &lists, reached.as_ref(), lines)
                .await?;
            let is_last = rows.len() < lines;
            looked += rows.len();
            reached = rows.last().map(RunRow::cursor);
            // Only the list of a call has runs that do not fit.
            found.extend(rows.into_iter().filter(|row| filter.takes(row.status)));
            if is_last || found.len() > size.get() {
                return Ok(Page::of(found, size, RunRow::cursor));
            }
            if looked >= MOST_LOOKS {
                return Ok(Page {
                    items: found,
                    next: reached,
                });
            }
            lines = MAX_PAGE;
        }
    }

    async fn count_runs(&self, filter: &RunFilter, most: u64) -> RustvelloResult<Count> {
        if filter.call.is_none() || filter.statuses.is_empty() {
            let found = self.count_lists(&self.lists(filter)).await?;
            return Ok(Count::up_to(found.iter().sum(), most));
        }
        // No list has the runs of a call by status, and a task without arguments has one
        // call for all its runs. So this looks at no more lines than a page does.
        let lists = self.lists(filter);
        let (mut found, mut looked) = (0, 0);
        let mut reached = None;
        let mut conn = self.pool.conn().await?;
        while looked < MOST_LOOKS {
            let rows = self
                .read_runs(&mut conn, &lists, reached.as_ref(), MAX_PAGE)
                .await?;
            looked += rows.len();
            found += rows.iter().filter(|row| filter.takes(row.status)).count() as u64;
            if rows.len() < MAX_PAGE || found > most {
                return Ok(Count::up_to(found, most));
            }
            reached = rows.last().map(RunRow::cursor);
        }
        Ok(Count::AtLeast(found))
    }

    async fn count_by_status(
        &self,
        task: Option<&TaskId>,
        most: u64,
    ) -> RustvelloResult<Vec<(InvocationStatus, Count)>> {
        let filter = RunFilter {
            task: task.cloned(),
            ..RunFilter::default()
        };
        let found = self.count_lists(&self.lists(&filter)).await?;
        Ok(ALL_STATUSES
            .iter()
            .zip(found)
            .filter(|(_, found)| *found > 0)
            .map(|(status, found)| (*status, Count::up_to(found, most)))
            .collect())
    }

    async fn count_running(&self) -> RustvelloResult<Option<usize>> {
        let filter = RunFilter::default().with_statuses(&[InvocationStatus::Running]);
        let found: u64 = self.count_lists(&self.lists(&filter)).await?.iter().sum();
        Ok(Some(usize::try_from(found).unwrap_or(usize::MAX)))
    }

    async fn filter_by_status(
        &self,
        invocation_ids: &[InvocationId],
        statuses: &[InvocationStatus],
    ) -> RustvelloResult<Vec<InvocationId>> {
        let found = self.get_invocation_statuses(invocation_ids).await?;
        Ok(found
            .into_iter()
            .filter(|(_, status)| statuses.contains(status))
            .map(|(id, _)| id)
            .collect())
    }

    async fn get_blocking_invocations(&self, max_num: usize) -> RustvelloResult<Vec<InvocationId>> {
        let statuses = [InvocationStatus::Registered, InvocationStatus::Rerouted];
        self.waited_for(&statuses, max_num).await
    }

    async fn get_waited_for(&self, limit: usize) -> RustvelloResult<Vec<InvocationId>> {
        let statuses = [
            InvocationStatus::Registered,
            InvocationStatus::Rerouted,
            InvocationStatus::Retry,
        ];
        self.waited_for(&statuses, limit).await
    }

    async fn get_invocation_statuses(
        &self,
        invocation_ids: &[InvocationId],
    ) -> RustvelloResult<Vec<(InvocationId, InvocationStatus)>> {
        let mut statuses = Vec::with_capacity(invocation_ids.len());
        if invocation_ids.is_empty() {
            return Ok(statuses);
        }
        let mut conn = self.pool.conn().await?;
        for block in invocation_ids.chunks(STATUS_BLOCK) {
            let keys: Vec<String> = block.iter().map(|id| self.status_key(id)).collect();
            let records = texts(&mut conn, &keys).await?;
            for (id, record) in block.iter().zip(records) {
                if let Some(record) = record {
                    statuses.push((id.clone(), deserialize_status_record(&record)?.status));
                }
            }
        }
        Ok(statuses)
    }

    async fn find_existing(
        &self,
        task_id: &TaskId,
        cc_args: Option<&SerializedArguments>,
        statuses: &[InvocationStatus],
    ) -> RustvelloResult<Option<InvocationId>> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| list_script(FIRST_LUA));
        if let Some(args) = cc_args {
            let found = self.existing(task_id, args, statuses, 1).await?;
            return Ok(found.into_iter().next());
        }
        let filter = RunFilter::of_task(task_id.clone()).with_statuses(statuses);
        let mut invocation = SCRIPT.prepare_invoke();
        for list in self.lists(&filter) {
            invocation.key(list);
        }
        let mut conn = self.pool.conn().await?;
        let found: Vec<String> = invocation
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(found.into_iter().next().map(InvocationId::from_string))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::connection::RedisPool;

    fn orchestrator() -> RedisOrchestrator {
        RedisOrchestrator::new(Arc::new(
            RedisPool::new("redis://localhost/", "shop").unwrap(),
        ))
    }

    /// Each filter reads the fewest lists that have its runs, and never one that no
    /// script writes.
    #[test]
    fn a_filter_names_the_lists_that_have_its_runs() {
        let store = orchestrator();
        let lists = |filter: &RunFilter| {
            let prefix = store.pool.prefix();
            let cut = |list: String| list.strip_prefix(prefix).unwrap().to_owned();
            store.lists(filter).into_iter().map(cut).collect::<Vec<_>>()
        };
        let task = TaskId::new("orders", "pay");
        let failed = [InvocationStatus::Failed];
        assert_eq!(lists(&RunFilter::default()).len(), ALL_STATUSES.len());
        assert_eq!(
            lists(&RunFilter::default().with_statuses(&failed)),
            ["orch:by_status:Failed"]
        );
        assert_eq!(
            lists(&RunFilter::of_task(task.clone()).with_statuses(&failed)),
            [format!("orch:by_task:{task}\x1fFailed")]
        );
        let call: CallId = format!("{task}:a1").parse().unwrap();
        let mut of_call = RunFilter::of_call(call.clone()).with_statuses(&failed);
        assert_eq!(lists(&of_call), [format!("orch:by_call:{call}")]);
        of_call.task = Some(TaskId::new("orders", "send"));
        assert!(lists(&of_call).is_empty(), "a call of another task");
    }

    #[test]
    fn a_stored_row_is_a_run() {
        let record =
            r#"{"status":"Running","runner_id":"web-1","timestamp":"2026-01-02T03:04:05Z"}"#;
        let stored = |call: &str| {
            (
                "run-1".to_owned(),
                1_700_000_000_000_001,
                "rust::orders.pay".to_owned(),
                call.to_owned(),
                record.to_owned(),
            )
        };
        let run = row(stored("rust::orders.pay:a1")).unwrap();
        assert_eq!(run.submitted, time(1_700_000_000_000_001));
        assert_eq!(run.runner_id.unwrap().as_str(), "web-1");
        let error = row(stored("a1")).unwrap_err().to_string();
        assert!(error.contains("call of run run-1"), "{error}");
    }
}
