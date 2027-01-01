//! Conditions, triggers, events and trigger runs on Redis.
//!
//! Records are JSON texts, and what is listed is written in the same step as its record.
//! Under the app prefix:
//!
//! - `trg:cond:<id>` and `trg:def:<id>`: conditions and triggers. Sets of their ids:
//!   `trg:cond_ids` (all conditions), `trg:cron_ids`, `trg:cond_task:<task>`,
//!   `trg:event:<code>`, `trg:cond_trg:<condition>` and `trg:trg_task:<task>`;
//! - `trg:valid:<id>`: a pending valid condition; `trg:valid_of:<condition>`: those of one
//!   condition, by id; `trg:satisfied`: the conditions that have one, by id;
//!   `trg:consumed:<id>`: one key per consumed one, for a week;
//! - `trg:event_record:<id>`, and by time `trg:events`, `trg:events_of:<code>`,
//!   `trg:events_by:<run that emitted it>`, `trg:events_matched`, `trg:events_triggered`;
//! - `trg:run_record:<id>`, and by the time of the claim `trg:runs`,
//!   `trg:runs_of_event:<event>`, `trg:runs_of_source:<run>`, `trg:runs_started:<run>`,
//!   and either `trg:run_pending`, the ones without their run yet, or `trg:runs_done`,
//!   the ones that may be forgotten; `trg:run:<id>`: a claim;
//! - `trg:report_notes` and `trg:report_times`: notes of status changes to report.

use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use redis::AsyncCommands;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::page::{
    EventCursor, EventFilter, Order, Page, PageSize, TriggerRunCursor, TriggerRunFilter, MAX_PAGE,
};
use rustvello_core::trigger::{ReportNote, TriggerStore, CONSUMED_KEPT_SECONDS};
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::trigger::{
    ConditionId, EventRecord, TriggerCondition, TriggerDefinitionDTO, TriggerDefinitionId,
    TriggerRunId, TriggerRunRecord, ValidCondition,
};

use crate::connection::{delete_all, redis_err, RedisPool};
use crate::lists::{decode, encode, names, place, texts, time, Listing, Place};

/// How long the claim of a trigger run is kept. Its record stays, and says the same.
const CLAIM_KEPT_SECONDS: u64 = 3600;

/// ARGV: prefix of the trigger keys, id, condition and record. A consumed id changes
/// nothing, and neither does one that is pending.
const RECORD_VALID: &str = r"
local p, id, condition = ARGV[1], ARGV[2], ARGV[3]
if redis.call('EXISTS', p .. 'consumed:' .. id) == 1 then return 0 end
if not redis.call('SET', p .. 'valid:' .. id, ARGV[4], 'NX') then return 0 end
redis.call('ZADD', p .. 'valid_of:' .. condition, 0, id)
redis.call('ZADD', p .. 'satisfied', 0, condition)
return 1
";

/// ARGV: prefix of the trigger keys, how long an id is remembered (s), then the ids.
const CLEAR_VALID: &str = r"
local p = ARGV[1]
for n = 3, #ARGV do
    local id = ARGV[n]
    local record = redis.call('GET', p .. 'valid:' .. id)
    if record then
        local condition = cjson.decode(record).condition_id
        local pending = p .. 'valid_of:' .. condition
        redis.call('ZREM', pending, id)
        if redis.call('EXISTS', pending) == 0 then
            redis.call('ZREM', p .. 'satisfied', condition)
        end
        redis.call('DEL', p .. 'valid:' .. id)
    end
    -- Forgotten by Redis itself, so there is nothing to clean up.
    redis.call('SET', p .. 'consumed:' .. id, '1', 'EX', ARGV[2])
end
return 1
";

/// Redis-backed trigger store. The module says where it keeps what.
#[non_exhaustive]
pub struct RedisTriggerStore {
    pool: Arc<RedisPool>,
}

impl RedisTriggerStore {
    pub fn new(pool: Arc<RedisPool>) -> Self {
        Self { pool }
    }

    /// The whole key of what `name` is among the triggers of this app.
    fn key(&self, name: &str) -> String {
        format!("{}trg:{name}", self.pool.prefix())
    }

    async fn read(&self, name: &str) -> RustvelloResult<Option<String>> {
        let mut conn = self.pool.conn().await?;
        conn.get(self.key(name)).await.map_err(redis_err)
    }

    /// The ids in one of the sets of conditions and triggers.
    async fn defined(&self, set: &str) -> RustvelloResult<Vec<String>> {
        let mut conn = self.pool.conn().await?;
        // short: what the code of the app defines, not what it runs.
        conn.smembers(self.key(set)).await.map_err(redis_err)
    }

    async fn conditions_in(
        &self,
        set: &str,
    ) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        let ids = self.defined(set).await?;
        let keys: Vec<String> = ids
            .iter()
            .map(|id| self.key(&format!("cond:{id}")))
            .collect();
        let mut conn = self.pool.conn().await?;
        let records = texts(&mut conn, &keys).await?;
        let mut conditions = Vec::with_capacity(ids.len());
        for (id, record) in ids.into_iter().zip(records) {
            let Some(record) = record else { continue };
            // One that another version wrote must not stop all others.
            match decode::<TriggerCondition>(&record) {
                Ok(condition) => conditions.push((ConditionId::from(id), condition)),
                Err(error) => tracing::warn!("condition {id} is left out: {error}"),
            }
        }
        Ok(conditions)
    }

    /// One transaction that writes a record and its line in each of `lists`. An event or
    /// a trigger run leaves a list only when it is forgotten: what is written later only
    /// adds to it.
    fn listed(
        &self,
        record: &str,
        text: String,
        lists: &[String],
        id: &str,
        at: DateTime<Utc>,
    ) -> redis::Pipeline {
        let mut pipe = redis::pipe();
        pipe.atomic().set(self.key(record), text);
        for list in lists {
            pipe.zadd(self.key(list), id, at.timestamp_micros());
        }
        pipe
    }

    /// Remove the oldest records from before `before` that are in the list `from`, at most
    /// `limit`, and their lines in all lists that `lists` names. How many.
    async fn forget_before<T: serde::de::DeserializeOwned>(
        &self,
        before: DateTime<Utc>,
        limit: usize,
        from: &str,
        record: &str,
        lists: impl Fn(&T) -> Vec<String> + Send + Sync,
    ) -> RustvelloResult<usize> {
        let mut conn = self.pool.conn().await?;
        let mut forgotten = 0;
        while forgotten < limit {
            let most = (limit - forgotten).min(MAX_PAGE);
            let ids: Vec<String> = redis::cmd("ZRANGEBYSCORE")
                .arg(self.key(from))
                .arg("-inf")
                .arg(format!("({}", before.timestamp_micros()))
                .arg("LIMIT")
                .arg(0)
                .arg(most)
                .query_async(&mut conn)
                .await
                .map_err(redis_err)?;
            if ids.is_empty() {
                break;
            }
            let key = |id: &String| self.key(&format!("{record}{id}"));
            let keys: Vec<String> = ids.iter().map(key).collect();
            let records = texts(&mut conn, &keys).await?;
            let mut pipe = redis::pipe();
            pipe.atomic();
            for ((id, key), text) in ids.iter().zip(&keys).zip(records) {
                pipe.del(key).zrem(self.key(from), id);
                // One that nobody can read goes too.
                let value = text.and_then(|text| decode::<T>(&text).ok());
                for list in value.iter().flat_map(&lists) {
                    pipe.zrem(self.key(&list), id);
                }
            }
            pipe.query_async::<()>(&mut conn).await.map_err(redis_err)?;
            forgotten += ids.len();
        }
        Ok(forgotten)
    }

    /// The shortest of the lists that have all wanted lines, or `all` if there is none.
    async fn shortest(&self, mut lists: Vec<String>, all: &str) -> RustvelloResult<String> {
        if lists.len() < 2 {
            return Ok(lists.pop().unwrap_or_else(|| all.to_owned()));
        }
        let mut pipe = redis::pipe();
        for list in &lists {
            pipe.zcard(self.key(list));
        }
        let mut conn = self.pool.conn().await?;
        let lengths: Vec<u64> = pipe.query_async(&mut conn).await.map_err(redis_err)?;
        let shortest = lengths.into_iter().zip(lists).min();
        Ok(shortest.map_or_else(|| all.to_owned(), |(_, list)| list))
    }
}

/// The lists that an event is in.
fn lists_of_event(event: &EventRecord) -> Vec<String> {
    let mut lists = vec![
        "events".to_owned(),
        format!("events_of:{}", event.event_code),
    ];
    if let Some(run) = &event.emitted_by_invocation_id {
        lists.push(format!("events_by:{run}"));
    }
    if event.is_matched() {
        lists.push("events_matched".to_owned());
    }
    if event.is_triggered() {
        lists.push("events_triggered".to_owned());
    }
    lists
}

/// The lists that have every event of a filter. Whatever else they have, the filter
/// leaves out.
fn lists_with_events(filter: &EventFilter) -> Vec<String> {
    let mut lists = Vec::new();
    if let Some(code) = &filter.event_code {
        lists.push(format!("events_of:{code}"));
    }
    if let Some(run) = &filter.emitted_by {
        lists.push(format!("events_by:{run}"));
    }
    if filter.matched == Some(true) {
        lists.push("events_matched".to_owned());
    }
    if filter.triggered == Some(true) {
        lists.push("events_triggered".to_owned());
    }
    lists
}

fn event_fits(filter: &EventFilter, event: &EventRecord) -> bool {
    let is = |wanted: Option<bool>, found: bool| wanted.is_none_or(|wanted| wanted == found);
    let code = filter.event_code.as_ref();
    let run = filter.emitted_by.as_ref();
    code.is_none_or(|code| *code == event.event_code)
        && run.is_none_or(|run| event.emitted_by_invocation_id.as_ref() == Some(run))
        && is(filter.matched, event.is_matched())
        && is(filter.triggered, event.is_triggered())
}

/// The lists that a trigger run is in.
fn lists_of_run(run: &TriggerRunRecord) -> Vec<String> {
    let mut lists = vec!["runs".to_owned()];
    for event in run.event_ids() {
        lists.push(format!("runs_of_event:{event}"));
    }
    for source in run.source_invocation_ids() {
        lists.push(format!("runs_of_source:{source}"));
    }
    if let Some(started) = &run.triggered_invocation_id {
        lists.push(format!("runs_started:{started}"));
    }
    lists
}

/// As [`lists_with_events`], for trigger runs.
fn lists_with_runs(filter: &TriggerRunFilter) -> Vec<String> {
    let mut lists = Vec::new();
    if let Some(event) = &filter.event_id {
        lists.push(format!("runs_of_event:{event}"));
    }
    if let Some(source) = &filter.source {
        lists.push(format!("runs_of_source:{source}"));
    }
    if let Some(started) = &filter.started {
        lists.push(format!("runs_started:{started}"));
    }
    lists
}

fn run_cursor((at, id): Place) -> TriggerRunCursor {
    TriggerRunCursor::new(time(at), TriggerRunId::from(id))
}

fn run_fits(filter: &TriggerRunFilter, run: &TriggerRunRecord) -> bool {
    let event = filter.event_id.as_deref();
    let source = filter.source.as_ref();
    let started = filter.started.as_ref();
    event.is_none_or(|event| run.event_ids().contains(&event))
        && source.is_none_or(|source| run.source_invocation_ids().contains(&source))
        && started.is_none_or(|started| run.triggered_invocation_id.as_ref() == Some(started))
}

#[async_trait]
impl TriggerStore for RedisTriggerStore {
    async fn register_condition(
        &self,
        condition: &TriggerCondition,
    ) -> RustvelloResult<ConditionId> {
        let id = condition.condition_id();
        let mut sets = vec!["cond_ids".to_owned()];
        for task_id in condition.source_task_ids() {
            sets.push(format!("cond_task:{task_id}"));
        }
        if matches!(condition, TriggerCondition::Cron(_)) {
            sets.push("cron_ids".to_owned());
        }
        if let TriggerCondition::Event(event) = condition {
            sets.push(format!("event:{}", event.event_code));
        }
        let mut pipe = redis::pipe();
        pipe.atomic().set(
            self.key(&format!("cond:{id}")),
            encode(condition, "condition")?,
        );
        for set in &sets {
            pipe.sadd(self.key(set), id.as_str());
        }
        let mut conn = self.pool.conn().await?;
        pipe.query_async::<()>(&mut conn).await.map_err(redis_err)?;
        Ok(id)
    }

    async fn get_condition(&self, id: &ConditionId) -> RustvelloResult<Option<TriggerCondition>> {
        let record = self.read(&format!("cond:{id}")).await?;
        record.as_deref().map(decode).transpose()
    }

    async fn get_conditions_for_task(
        &self,
        task_id: &TaskId,
    ) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        self.conditions_in(&format!("cond_task:{task_id}")).await
    }

    async fn get_cron_conditions(&self) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        self.conditions_in("cron_ids").await
    }

    async fn get_event_conditions(
        &self,
        event_code: &str,
    ) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        self.conditions_in(&format!("event:{event_code}")).await
    }

    async fn register_trigger(&self, trigger: &TriggerDefinitionDTO) -> RustvelloResult<()> {
        let id = &trigger.trigger_id;
        let mut pipe = redis::pipe();
        pipe.atomic()
            .set(self.key(&format!("def:{id}")), encode(trigger, "trigger")?)
            .sadd(
                self.key(&format!("trg_task:{}", trigger.task_id)),
                id.as_str(),
            );
        for condition in &trigger.condition_ids {
            pipe.sadd(self.key(&format!("cond_trg:{condition}")), id.as_str());
        }
        let mut conn = self.pool.conn().await?;
        pipe.query_async::<()>(&mut conn).await.map_err(redis_err)
    }

    async fn get_trigger(
        &self,
        id: &TriggerDefinitionId,
    ) -> RustvelloResult<Option<TriggerDefinitionDTO>> {
        let record = self.read(&format!("def:{id}")).await?;
        record.as_deref().map(decode).transpose()
    }

    async fn get_triggers_for_condition(
        &self,
        cond_id: &ConditionId,
    ) -> RustvelloResult<Vec<TriggerDefinitionDTO>> {
        let ids = self.defined(&format!("cond_trg:{cond_id}")).await?;
        let keys: Vec<String> = ids
            .iter()
            .map(|id| self.key(&format!("def:{id}")))
            .collect();
        let mut conn = self.pool.conn().await?;
        let records = texts(&mut conn, &keys).await?;
        records
            .iter()
            .flatten()
            .map(|record| decode(record))
            .collect()
    }

    async fn remove_triggers_for_task(&self, task_id: &TaskId) -> RustvelloResult<u32> {
        let set = format!("trg_task:{task_id}");
        let ids = self.defined(&set).await?;
        let keys: Vec<String> = ids
            .iter()
            .map(|id| self.key(&format!("def:{id}")))
            .collect();
        let mut conn = self.pool.conn().await?;
        let records = texts(&mut conn, &keys).await?;
        let mut pipe = redis::pipe();
        pipe.atomic().del(self.key(&set));
        for ((id, key), record) in ids.iter().zip(&keys).zip(records) {
            pipe.del(key);
            // A trigger that nobody can read goes too.
            let trigger = record.and_then(|text| decode::<TriggerDefinitionDTO>(&text).ok());
            for condition in trigger.iter().flat_map(|trigger| &trigger.condition_ids) {
                pipe.srem(self.key(&format!("cond_trg:{condition}")), id);
            }
        }
        pipe.query_async::<()>(&mut conn).await.map_err(redis_err)?;
        Ok(u32::try_from(ids.len()).unwrap_or(u32::MAX))
    }

    async fn record_valid_condition(&self, vc: &ValidCondition) -> RustvelloResult<()> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| redis::Script::new(RECORD_VALID));
        let record = encode(vc, "valid condition")?;
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.key(""))
            .arg(&vc.valid_condition_id)
            .arg(vc.condition_id.as_str())
            .arg(record)
            .invoke_async::<()>(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn satisfied_conditions(
        &self,
        after: Option<&ConditionId>,
        size: PageSize,
    ) -> RustvelloResult<Page<ConditionId, ConditionId>> {
        let mut conn = self.pool.conn().await?;
        let after = after.map(ConditionId::as_str);
        let ids = names(&mut conn, &self.key("satisfied"), "", after, size.and_one()).await?;
        let ids = ids.into_iter().map(ConditionId::from).collect();
        Ok(Page::of(ids, size, ConditionId::clone))
    }

    async fn valid_conditions(
        &self,
        condition: &ConditionId,
        after: Option<&str>,
        size: PageSize,
    ) -> RustvelloResult<Page<ValidCondition, String>> {
        let mut conn = self.pool.conn().await?;
        let pending = self.key(&format!("valid_of:{condition}"));
        let ids = names(&mut conn, &pending, "", after, size.and_one()).await?;
        let page = Page::of(ids, size, String::clone);
        let keys: Vec<String> = page
            .items
            .iter()
            .map(|id| self.key(&format!("valid:{id}")))
            .collect();
        // One that is gone was consumed between the two reads.
        let records = texts(&mut conn, &keys).await?;
        Ok(Page {
            items: records
                .iter()
                .flatten()
                .map(|record| decode(record))
                .collect::<RustvelloResult<_>>()?,
            next: page.next,
        })
    }

    async fn clear_valid_conditions(&self, ids: &[String]) -> RustvelloResult<()> {
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| redis::Script::new(CLEAR_VALID));
        if ids.is_empty() {
            return Ok(());
        }
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .arg(self.key(""))
            .arg(CONSUMED_KEPT_SECONDS)
            .arg(ids)
            .invoke_async::<()>(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn forget_events(&self, before: DateTime<Utc>, limit: usize) -> RustvelloResult<usize> {
        let events = self
            .forget_before(before, limit, "events", "event_record:", lists_of_event)
            .await?;
        // A pending run has still to start something, so it is not in this list. Redis
        // itself forgets the claim of a run, much earlier.
        let runs = self
            .forget_before(
                before,
                limit - events,
                "runs_done",
                "run_record:",
                lists_of_run,
            )
            .await?;
        Ok(events + runs)
    }

    async fn note_report(&self, note: &ReportNote) -> RustvelloResult<()> {
        let mut pipe = redis::pipe();
        pipe.atomic()
            .hset(
                self.key("report_notes"),
                &note.note_id,
                encode(note, "report note")?,
            )
            .zadd(
                self.key("report_times"),
                &note.note_id,
                note.noted_at.timestamp_micros(),
            );
        let mut conn = self.pool.conn().await?;
        pipe.query_async::<()>(&mut conn).await.map_err(redis_err)
    }

    async fn clear_report(&self, note_id: &str) -> RustvelloResult<()> {
        let mut pipe = redis::pipe();
        pipe.atomic()
            .hdel(self.key("report_notes"), note_id)
            .zrem(self.key("report_times"), note_id);
        let mut conn = self.pool.conn().await?;
        pipe.query_async::<()>(&mut conn).await.map_err(redis_err)
    }

    async fn open_reports(
        &self,
        noted_before: DateTime<Utc>,
        skip: usize,
        limit: usize,
    ) -> RustvelloResult<Vec<ReportNote>> {
        let mut conn = self.pool.conn().await?;
        let ids: Vec<String> = redis::cmd("ZRANGEBYSCORE")
            .arg(self.key("report_times"))
            .arg("-inf")
            .arg(noted_before.timestamp_micros())
            .arg("LIMIT")
            .arg(i64::try_from(skip).unwrap_or(i64::MAX))
            .arg(i64::try_from(limit).unwrap_or(i64::MAX))
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let notes: Vec<Option<String>> = redis::cmd("HMGET")
            .arg(self.key("report_notes"))
            .arg(&ids)
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        notes.iter().flatten().map(|note| decode(note)).collect()
    }

    async fn get_last_cron_execution(
        &self,
        cond_id: &ConditionId,
    ) -> RustvelloResult<Option<DateTime<Utc>>> {
        let stored = self.read(&format!("cron_exec:{cond_id}")).await?;
        stored
            .map(|text| {
                DateTime::parse_from_rfc3339(&text)
                    .map(|at| at.with_timezone(&Utc))
                    .map_err(|e| RustvelloError::Serialization {
                        message: format!("cron timestamp: {e}"),
                    })
            })
            .transpose()
    }

    async fn store_cron_execution(
        &self,
        cond_id: &ConditionId,
        time: DateTime<Utc>,
        expected_last: Option<DateTime<Utc>>,
    ) -> RustvelloResult<bool> {
        // An empty text: there is no time yet.
        static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
            redis::Script::new(
                r"
                if (redis.call('GET', KEYS[1]) or '') ~= ARGV[1] then return 0 end
                redis.call('SET', KEYS[1], ARGV[2])
                return 1
                ",
            )
        });
        let expected = expected_last.map_or_else(String::new, |at| at.to_rfc3339());
        let mut conn = self.pool.conn().await?;
        SCRIPT
            .key(self.key(&format!("cron_exec:{cond_id}")))
            .arg(expected)
            .arg(time.to_rfc3339())
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn claim_trigger_run(&self, run_id: &TriggerRunId) -> RustvelloResult<bool> {
        let mut conn = self.pool.conn().await?;
        let claimed: Option<String> = redis::cmd("SET")
            .arg(self.key(&format!("run:{run_id}")))
            .arg("1")
            .arg("NX")
            .arg("EX")
            .arg(CLAIM_KEPT_SECONDS)
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(claimed.is_some())
    }

    async fn store_event(&self, event: &EventRecord) -> RustvelloResult<()> {
        let id = &event.event_id;
        let pipe = self.listed(
            &format!("event_record:{id}"),
            encode(event, "event")?,
            &lists_of_event(event),
            id,
            event.timestamp,
        );
        let mut conn = self.pool.conn().await?;
        pipe.query_async::<()>(&mut conn).await.map_err(redis_err)
    }

    async fn get_event(&self, event_id: &str) -> RustvelloResult<Option<EventRecord>> {
        let record = self.read(&format!("event_record:{event_id}")).await?;
        record.as_deref().map(decode).transpose()
    }

    async fn list_events(
        &self,
        filter: &EventFilter,
        after: Option<&EventCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<EventRecord, EventCursor>> {
        let list = self.shortest(lists_with_events(filter), "events").await?;
        let listing = Listing {
            list: format!("trg:{list}"),
            records: "trg:event_record:",
            order: Order::NewestFirst,
            start: filter.start,
            end: filter.end,
        };
        let after = after.map(|after| place(after.at, after.id.as_str()));
        let page = listing
            .page(&self.pool, after, size, |event| event_fits(filter, event))
            .await?;
        Ok(Page {
            items: page.items,
            next: page.next.map(|(at, id)| EventCursor::new(time(at), id)),
        })
    }

    async fn store_trigger_run(&self, run: &TriggerRunRecord) -> RustvelloResult<()> {
        let id = run.trigger_run_id.as_str();
        let mut pipe = self.listed(
            &format!("run_record:{id}"),
            encode(run, "trigger run")?,
            &lists_of_run(run),
            id,
            run.claimed_at,
        );
        let (pending, done) = (self.key("run_pending"), self.key("runs_done"));
        let (list, other) = if run.is_pending() {
            (pending, done)
        } else {
            (done, pending)
        };
        pipe.zadd(list, id, run.claimed_at.timestamp_micros())
            .zrem(other, id);
        let mut conn = self.pool.conn().await?;
        pipe.query_async::<()>(&mut conn).await.map_err(redis_err)
    }

    async fn pending_trigger_runs(
        &self,
        after: Option<&TriggerRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<TriggerRunRecord, TriggerRunCursor>> {
        let listing = Listing {
            list: "trg:run_pending".to_owned(),
            records: "trg:run_record:",
            order: Order::OldestFirst,
            start: None,
            end: None,
        };
        let after = after.map(|after| place(after.claimed, after.id.as_str()));
        let page = listing
            .page(&self.pool, after, size, TriggerRunRecord::is_pending)
            .await?;
        Ok(Page {
            items: page.items,
            next: page.next.map(run_cursor),
        })
    }

    async fn get_trigger_run(
        &self,
        run_id: &TriggerRunId,
    ) -> RustvelloResult<Option<TriggerRunRecord>> {
        let record = self.read(&format!("run_record:{run_id}")).await?;
        record.as_deref().map(decode).transpose()
    }

    async fn list_trigger_runs(
        &self,
        filter: &TriggerRunFilter,
        after: Option<&TriggerRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<TriggerRunRecord, TriggerRunCursor>> {
        let list = self.shortest(lists_with_runs(filter), "runs").await?;
        let listing = Listing {
            list: format!("trg:{list}"),
            records: "trg:run_record:",
            order: Order::NewestFirst,
            start: filter.start,
            end: filter.end,
        };
        let after = after.map(|after| place(after.claimed, after.id.as_str()));
        let page = listing
            .page(&self.pool, after, size, |run| run_fits(filter, run))
            .await?;
        Ok(Page {
            items: page.items,
            next: page.next.map(run_cursor),
        })
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let mut conn = self.pool.conn().await?;
        delete_all(&mut conn, &self.key("")).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustvello_proto::identifiers::InvocationId;

    fn event() -> EventRecord {
        EventRecord {
            event_id: "event-1".to_owned(),
            event_code: "paid".to_owned(),
            payload: serde_json::json!({}),
            timestamp: time(1),
            matched_condition_ids: vec![ConditionId::from("condition")],
            valid_condition_ids: Vec::new(),
            triggered_invocation_ids: vec![InvocationId::from_string("started")],
            emitted_by_invocation_id: Some(InvocationId::from_string("source")),
            emitted_by_task_id: None,
            emitted_by_runner_id: None,
        }
    }

    /// A page reads one list and trusts it to have every event that fits.
    #[test]
    fn an_event_is_in_each_list_that_a_filter_reads() {
        let event = event();
        let filter = EventFilter {
            event_code: Some("paid".to_owned()),
            emitted_by: Some(InvocationId::from_string("source")),
            matched: Some(true),
            triggered: Some(true),
            ..EventFilter::default()
        };
        assert!(event_fits(&filter, &event));
        let read = lists_with_events(&filter);
        assert_eq!(read.len(), 4, "one for each filter: {read:?}");
        let written = lists_of_event(&event);
        assert!(
            read.iter().all(|list| written.contains(list)),
            "{written:?}"
        );
    }

    #[test]
    fn each_filter_of_events_counts() {
        let event = event();
        for filter in [
            EventFilter {
                event_code: Some("sent".to_owned()),
                ..EventFilter::default()
            },
            EventFilter {
                emitted_by: Some(InvocationId::from_string("other")),
                ..EventFilter::default()
            },
            EventFilter {
                matched: Some(false),
                ..EventFilter::default()
            },
            EventFilter {
                triggered: Some(false),
                ..EventFilter::default()
            },
        ] {
            assert!(!event_fits(&filter, &event), "{filter:?}");
        }
        assert!(event_fits(&EventFilter::default(), &event));
    }
}
