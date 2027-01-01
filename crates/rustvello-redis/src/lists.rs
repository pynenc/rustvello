//! The lists behind every page: sorted sets by time (µs), then id.
//!
//! A list changes in the same script as what it lists, so it never lies, and nothing
//! but a purge has to look through all keys. Layout under the key prefix `p`:
//!
//! - `p orch:run:<id>`: hash of what never changes of a run: `task`, `call` and `at`,
//!   the time it was submitted;
//! - `p orch:by_status:<status>`, `p orch:by_task:<task>\x1f<status>` and
//!   `p orch:by_call:<call>`: runs by the time they were submitted. All runs, or all of
//!   a task, are the lists of every status together: one list less for each run;
//! - `p orch:since:<status>`: runs by the time they are in a status in which a worker
//!   can lose them;
//! - `p state:history:<id>`: list of the history entries (JSON) of a run. All other
//!   lists of entries hold only `<id>:<place in that list>`: `p state:history_ts` those
//!   of all runs, and `p state:attempts:<runner>` the `Running` ones of a worker;
//! - `p state:runner_refs` and `p orch:runner_runs`: hashes of how many history entries,
//!   and how many statuses, name a worker;
//! - `p state:join_member:<id>`: the joins that wait for a run, `p state:join_left:<join>`
//!   the runs that a join still misses, and `p state:joins_ready` the joins that may be
//!   completed ([`crate::join`]);
//! - `p state:runners` and `p state:runner_slots:<parent>`: stored contexts by id;
//! - `p orch:runners`: every known worker by the time of its last sign, or of the last
//!   look at whether it can be forgotten.
//!
//! [`crate::trigger`] names the lists of the events and the triggers.
//!
//! Times are microseconds, exact in a score until the year 2255.

use chrono::{DateTime, Utc};
use redis::aio::MultiplexedConnection;
use serde::de::DeserializeOwned;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::page::{Order, Page, PageSize, MAX_PAGE};

use crate::broker::list_script;
use crate::connection::{redis_err, RedisPool};

/// Lua helpers of the scripts that read or change a list, after the ones of the broker.
pub(crate) const LISTS_LUA: &str = r#"
-- Whether a worker can lose a run in this status, so that somebody looks for it.
local CAN_BE_LOST = {Pending = true, Running = true, PendingRecovery = true, RunningRecovery = true}

local HAS_ENDED = {Success = true, Failed = true, ConcurrencyControlledFinal = true, Cancelled = true}

-- Byte by byte, as Redis orders the ids: `<` of Lua follows the rules of a language.
local function is_before(a, b)
    for n = 1, math.min(#a, #b) do
        local left, right = string.byte(a, n), string.byte(b, n)
        if left ~= right then return left < right end
    end
    return #a < #b
end

-- Up to `most` members of a sorted set behind (`score`, `id`), with their scores. That
-- place may be empty by now. An empty score: from the start of the list.
local function page_after(key, score, id, most, newest_first)
    local range, rank = 'ZRANGE', 'ZRANK'
    if newest_first then range, rank = 'ZREVRANGE', 'ZREVRANK' end
    local first = 0
    if score ~= '' then
        local there = redis.call('ZSCORE', key, id)
        if there and tonumber(there) == tonumber(score) then
            first = redis.call(rank, key, id) + 1
        else
            if newest_first then
                first = redis.call('ZCOUNT', key, '(' .. score, '+inf')
            else
                first = redis.call('ZCOUNT', key, '-inf', '(' .. score)
            end
            -- Half by half through those of the same moment.
            local last = first + redis.call('ZCOUNT', key, score, score)
            while first < last do
                local middle = math.floor((first + last) / 2)
                local other = redis.call(range, key, middle, middle)[1]
                local passed = is_before(other, id)
                if newest_first then passed = is_before(id, other) end
                if passed then first = middle + 1 else last = middle end
            end
        end
    end
    return redis.call(range, key, first, first + most - 1, 'WITHSCORES')
end

-- The status in a record, and the worker it names, or an empty text.
local function status_in(record)
    local fields = cjson.decode(record)
    local runner = fields.runner_id
    if not runner or runner == cjson.null then runner = '' end
    return fields.status, runner
end

-- A worker that the status of a run names is not forgotten.
local function name_runner(p, before, now)
    if before == now then return end
    local key = p .. 'orch:runner_runs'
    if before ~= '' and redis.call('HINCRBY', key, before, -1) <= 0 then
        redis.call('HDEL', key, before)
    end
    if now ~= '' then redis.call('HINCRBY', key, now, 1) end
end

local function list_run(p, id, status, run)
    redis.call('ZADD', p .. 'orch:by_status:' .. status, run[2], id)
    redis.call('ZADD', p .. 'orch:by_task:' .. run[1] .. '\31' .. status, run[2], id)
end

local function unlist_run(p, id, status, run)
    if CAN_BE_LOST[status] then redis.call('ZREM', p .. 'orch:since:' .. status, id) end
    redis.call('ZREM', p .. 'orch:by_status:' .. status, id)
    if run[1] then redis.call('ZREM', p .. 'orch:by_task:' .. run[1] .. '\31' .. status, id) end
end

-- A member of a join has ended. A join that misses nobody can be completed.
local function end_member(p, join, member)
    local left = p .. 'state:join_left:' .. join
    redis.call('ZREM', left, member)
    if redis.call('EXISTS', left) == 1 then return end
    local created = redis.call('ZSCORE', p .. 'state:joins_open', join)
    if created then redis.call('ZADD', p .. 'state:joins_ready', created, join) end
end

-- Write the status of a run, and move it from the lists of the old one to those of the
-- new one. Nothing else writes a status, so nobody has to look for a run that ended
-- while its worker died before it told the joins.
local function set_status(p, id, record, since)
    local key = p .. 'orch:status:' .. id
    local stored = redis.call('GET', key)
    local status, runner = status_in(record)
    redis.call('SET', key, record)
    local run = redis.call('HMGET', p .. 'orch:run:' .. id, 'task', 'at')
    local before = ''
    if stored then
        local old_status, old_runner = status_in(stored)
        unlist_run(p, id, old_status, run)
        before = old_runner
    end
    name_runner(p, before, runner)
    if run[1] then list_run(p, id, status, run) end
    if CAN_BE_LOST[status] then redis.call('ZADD', p .. 'orch:since:' .. status, since, id) end
    if HAS_ENDED[status] then
        -- short: the joins that one run is a member of.
        for _, join in ipairs(redis.call('ZRANGE', p .. 'state:join_member:' .. id, 0, -1)) do
            end_member(p, join, id)
        end
    end
end

-- Before the first status of a run.
local function add_run(p, id, task, call, at)
    redis.call('HSET', p .. 'orch:run:' .. id, 'task', task, 'call', call, 'at', at)
    redis.call('ZADD', p .. 'orch:by_call:' .. call, at, id)
end

local function remove_run(p, id)
    local run = redis.call('HMGET', p .. 'orch:run:' .. id, 'task', 'at', 'call')
    local stored = redis.call('GET', p .. 'orch:status:' .. id)
    if stored then
        local status, runner = status_in(stored)
        unlist_run(p, id, status, run)
        name_runner(p, runner, '')
    end
    if run[3] then redis.call('ZREM', p .. 'orch:by_call:' .. run[3], id) end
    redis.call('DEL', p .. 'orch:status:' .. id, p .. 'orch:run:' .. id)
end

-- When a run was submitted; 0 if nobody knows.
local function submitted_at(p, id)
    return redis.call('HGET', p .. 'orch:run:' .. id, 'at') or '0'
end

-- The name of an entry in the lists: those of one run sort as they were written.
local function entry_name(id, place)
    return string.format('%s:%06d', id, place)
end

-- `runner` is the one the entry names, or empty.
local function add_history(p, id, entry, at, runner, status)
    local place = redis.call('RPUSH', p .. 'state:history:' .. id, entry) - 1
    local name = entry_name(id, place)
    redis.call('ZADD', p .. 'state:history_ts', at, name)
    if runner == '' then return end
    redis.call('HINCRBY', p .. 'state:runner_refs', runner, 1)
    if status == 'Running' then redis.call('ZADD', p .. 'state:attempts:' .. runner, at, name) end
end

-- The history entry with this name.
local function read_history(p, name)
    local id, place = string.match(name, '^(.*):(%d+)$')
    return redis.call('LINDEX', p .. 'state:history:' .. id, tonumber(place))
end

local function remove_history(p, id)
    local history = p .. 'state:history:' .. id
    -- short: the history of one run.
    for n, text in ipairs(redis.call('LRANGE', history, 0, -1)) do
        local entry, name = cjson.decode(text), entry_name(id, n - 1)
        local runner = entry.runner_id
        if not runner or runner == cjson.null then runner = entry.status_record.runner_id end
        redis.call('ZREM', p .. 'state:history_ts', name)
        if runner and runner ~= cjson.null then
            redis.call('ZREM', p .. 'state:attempts:' .. runner, name)
            if redis.call('HINCRBY', p .. 'state:runner_refs', runner, -1) <= 0 then
                redis.call('HDEL', p .. 'state:runner_refs', runner)
            end
        end
    end
    redis.call('DEL', history)
end

-- `run` is a `WorkflowRun`, started `at`. The first time counts.
local function add_workflow_run(p, task, id, run, at)
    redis.call('ZADD', p .. 'state:wf_types', 0, task)
    redis.call('ZADD', p .. 'state:wf_runs:' .. task, 'NX', at, id)
    redis.call('SET', p .. 'state:wf_run:' .. id, run, 'NX')
end

local function remove_workflow_run(p, task, id)
    local runs = p .. 'state:wf_runs:' .. task
    redis.call('ZREM', runs, id)
    if redis.call('EXISTS', runs) == 0 then redis.call('ZREM', p .. 'state:wf_types', task) end
    redis.call('DEL', p .. 'state:wf_run:' .. id)
end

local function save_runner(p, id, context, parent)
    redis.call('SET', p .. 'state:runner:' .. id, context)
    redis.call('ZADD', p .. 'state:runners', 0, id)
    if parent ~= '' then redis.call('ZADD', p .. 'state:runner_slots:' .. parent, 0, id) end
    redis.call('ZADD', p .. 'orch:runners', 'NX', server_now_us(), id)
end

local function drop_runner(p, id)
    local context = redis.call('GET', p .. 'state:runner:' .. id)
    local parent = context and cjson.decode(context).parent_runner_id
    if parent and parent ~= cjson.null then
        redis.call('ZREM', p .. 'state:runner_slots:' .. parent, id)
    end
    redis.call('ZREM', p .. 'state:runners', id)
    redis.call('HDEL', p .. 'state:runner_refs', id)
    redis.call('DEL', p .. 'state:runner:' .. id, p .. 'state:attempts:' .. id)
end

-- The last sign of life of a worker, on the clock of the server.
local function last_sign(p, id)
    return tonumber(redis.call('ZSCORE', p .. 'orch:heartbeats:1', id)
        or redis.call('ZSCORE', p .. 'orch:heartbeats:0', id))
end
"#;

/// KEYS: a list. ARGV: prefix, score and id of the place, how many, whether the newest
/// come first, and where the records are. An id with its score and its record each.
const RECORDS: &str = r#"
local p, rows = ARGV[1], {}
local found = page_after(KEYS[1], ARGV[2], ARGV[3], tonumber(ARGV[4]), ARGV[5] == '1')
for n = 1, #found, 2 do
    local record
    if ARGV[6] == '' then
        record = read_history(p, found[n])
    else
        record = redis.call('GET', p .. ARGV[6] .. found[n])
    end
    table.insert(rows, {found[n], tonumber(found[n + 1]), record})
end
return rows
"#;

/// Most lines that one page looks at. A filter that takes few of many lines gives a
/// short page with a cursor then, and the caller goes on where it wants.
pub(crate) const MOST_LOOKS: usize = 10_000;

/// A place in a list: time (µs) and id.
pub(crate) type Place = (i64, String);

pub(crate) fn time(us: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(us).unwrap_or(DateTime::<Utc>::MAX_UTC)
}

pub(crate) fn micros(duration: std::time::Duration) -> i64 {
    i64::try_from(duration.as_micros()).unwrap_or(i64::MAX)
}

pub(crate) fn place(at: DateTime<Utc>, id: impl Into<String>) -> Place {
    (at.timestamp_micros(), id.into())
}

/// The arguments that `page_after` reads.
pub(crate) fn place_args(place: Option<&Place>) -> (String, &str) {
    match place {
        Some((at, id)) => (at.to_string(), id),
        None => (String::new(), ""),
    }
}

/// A list with a record per line, and which of its lines are wanted.
pub(crate) struct Listing<'a> {
    /// Key of the list, without the prefix.
    pub(crate) list: String,
    /// Keys of the records, without the prefix and the id. Empty: history entries.
    pub(crate) records: &'a str,
    pub(crate) order: Order,
    /// Both included.
    pub(crate) start: Option<DateTime<Utc>>,
    pub(crate) end: Option<DateTime<Utc>>,
}

impl Listing<'_> {
    /// Where the page after `after` begins: not before the wanted stretch of time.
    fn begin(&self, after: Option<Place>) -> Option<Place> {
        // No id is before the empty one.
        let bound = match self.order {
            Order::OldestFirst => self.start.map(|at| place(at, "")),
            Order::NewestFirst => self
                .end
                .map(|at| (at.timestamp_micros() + 1, String::new())),
        };
        match (after, bound) {
            (Some(after), Some(bound)) => Some(match self.order {
                Order::OldestFirst => after.max(bound),
                Order::NewestFirst => after.min(bound),
            }),
            (after, bound) => after.or(bound),
        }
    }

    /// Whether the list has left the wanted stretch of time.
    fn is_over(&self, at: i64) -> bool {
        match self.order {
            Order::OldestFirst => self.end.is_some_and(|end| at > end.timestamp_micros()),
            Order::NewestFirst => self
                .start
                .is_some_and(|start| at < start.timestamp_micros()),
        }
    }

    /// One page of the records that `fits` takes.
    pub(crate) async fn page<T: DeserializeOwned>(
        &self,
        pool: &RedisPool,
        after: Option<Place>,
        size: PageSize,
        fits: impl Fn(&T) -> bool,
    ) -> RustvelloResult<Page<T, Place>> {
        let mut conn = pool.conn().await?;
        let mut reached = self.begin(after);
        let mut items = Vec::new();
        let (mut looked, mut step) = (0, size.and_one());
        loop {
            let rows = self.read(&mut conn, pool, reached.as_ref(), step).await?;
            let is_last = rows.len() < step;
            looked += rows.len();
            for (id, at, record) in rows {
                if self.is_over(at) {
                    return Ok(Page { items, next: None });
                }
                // A record that is gone leaves its line only while a purge goes on.
                let item = record.as_deref().map(decode::<T>).transpose()?;
                if let Some(item) = item.filter(&fits) {
                    if items.len() == size.get() {
                        return Ok(Page {
                            items,
                            next: reached,
                        });
                    }
                    items.push(item);
                }
                reached = Some((at, id));
            }
            if is_last {
                return Ok(Page { items, next: None });
            }
            if looked >= MOST_LOOKS {
                return Ok(Page {
                    items,
                    next: reached,
                });
            }
            step = MAX_PAGE;
        }
    }

    async fn read(
        &self,
        conn: &mut MultiplexedConnection,
        pool: &RedisPool,
        after: Option<&Place>,
        lines: usize,
    ) -> RustvelloResult<Vec<(String, i64, Option<String>)>> {
        static SCRIPT: std::sync::LazyLock<redis::Script> =
            std::sync::LazyLock::new(|| list_script(RECORDS));
        let (score, id) = place_args(after);
        SCRIPT
            .key(format!("{}{}", pool.prefix(), self.list))
            .arg(pool.prefix())
            .arg(score)
            .arg(id)
            .arg(lines)
            .arg(i32::from(self.order == Order::NewestFirst))
            .arg(self.records)
            .invoke_async(conn)
            .await
            .map_err(redis_err)
    }
}

/// Up to `lines` members of a sorted set without times, by id: those behind `after` that
/// begin with `prefix`.
pub(crate) async fn names(
    conn: &mut MultiplexedConnection,
    key: &str,
    prefix: &str,
    after: Option<&str>,
    lines: usize,
) -> RustvelloResult<Vec<String>> {
    let (first, last) = name_range(prefix, after);
    redis::cmd("ZRANGEBYLEX")
        .arg(key)
        .arg(first)
        .arg(last)
        .arg("LIMIT")
        .arg(0)
        .arg(lines)
        .query_async(conn)
        .await
        .map_err(redis_err)
}

/// The bounds of [`names`]. No text has the byte `0xff`, so it ends a prefix.
fn name_range(prefix: &str, after: Option<&str>) -> (Vec<u8>, Vec<u8>) {
    let first = match after {
        Some(after) if after >= prefix => format!("({after}"),
        _ => format!("[{prefix}"),
    };
    let mut last = b"[".to_vec();
    last.extend_from_slice(prefix.as_bytes());
    last.push(0xff);
    (first.into_bytes(), last)
}

/// The records under these keys, in their order, in one statement.
pub(crate) async fn texts(
    conn: &mut MultiplexedConnection,
    keys: &[String],
) -> RustvelloResult<Vec<Option<String>>> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    redis::cmd("MGET")
        .arg(keys)
        .query_async(conn)
        .await
        .map_err(redis_err)
}

/// How many members a sorted set has.
pub(crate) async fn length(conn: &mut MultiplexedConnection, key: &str) -> RustvelloResult<u64> {
    redis::cmd("ZCARD")
        .arg(key)
        .query_async(conn)
        .await
        .map_err(redis_err)
}

pub(crate) fn encode<T: serde::Serialize>(value: &T, purpose: &str) -> RustvelloResult<String> {
    serde_json::to_string(value).map_err(|error| RustvelloError::Serialization {
        message: format!("{purpose}: {error}"),
    })
}

pub(crate) fn decode<T: DeserializeOwned>(json: &str) -> RustvelloResult<T> {
    serde_json::from_str(json).map_err(|error| RustvelloError::Serialization {
        message: format!("stored {}: {error}", std::any::type_name::<T>()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(us: i64) -> DateTime<Utc> {
        time(us)
    }

    fn listing(order: Order) -> Listing<'static> {
        Listing {
            list: "list".to_owned(),
            records: "",
            order,
            start: Some(at(10)),
            end: Some(at(20)),
        }
    }

    /// Both ends of the stretch of time belong to it, whatever the ids are.
    #[test]
    fn a_page_begins_inside_the_wanted_time() {
        let oldest = listing(Order::OldestFirst);
        assert_eq!(oldest.begin(None), Some((10, String::new())));
        assert_eq!(
            oldest.begin(Some((3, "z".into()))),
            Some((10, String::new()))
        );
        assert_eq!(oldest.begin(Some((10, "a".into()))), Some((10, "a".into())));
        assert!(!oldest.is_over(20) && oldest.is_over(21));

        let newest = listing(Order::NewestFirst);
        assert_eq!(newest.begin(None), Some((21, String::new())));
        assert_eq!(
            newest.begin(Some((99, "a".into()))),
            Some((21, String::new()))
        );
        assert_eq!(newest.begin(Some((20, "z".into()))), Some((20, "z".into())));
        assert!(!newest.is_over(10) && newest.is_over(9));
    }

    #[test]
    fn names_are_found_by_their_first_letters() {
        let range = |prefix, after| {
            let (first, last) = name_range(prefix, after);
            (String::from_utf8(first).unwrap(), last)
        };
        assert_eq!(range("", None), ("[".to_owned(), b"[\xff".to_vec()));
        let last = b"[web-\xff".to_vec();
        assert_eq!(range("web-", None), ("[web-".to_owned(), last.clone()));
        // A place before the first name with the prefix.
        assert_eq!(range("web-", Some("a")), ("[web-".to_owned(), last.clone()));
        assert_eq!(range("web-", Some("web-3")), ("(web-3".to_owned(), last));
    }

    #[test]
    fn a_time_in_a_score_keeps_its_microseconds() {
        let now = at(1_800_000_000_123_456);
        let (score, id) = place(now, "run-1");
        assert_eq!((time(score), id.as_str()), (now, "run-1"));
        let as_redis_keeps_it = score as f64 as i64;
        assert_eq!(as_redis_keeps_it, score);
    }

    /// Every status that recovery asks for has a list by time, by its stored name.
    #[test]
    fn the_script_knows_the_statuses_that_can_be_lost() {
        use rustvello_proto::status::InvocationStatus as Status;
        for status in [
            Status::Pending,
            Status::Running,
            Status::PendingRecovery,
            Status::RunningRecovery,
        ] {
            assert!(LISTS_LUA.contains(&format!("{status:?} = true")));
        }
    }

    #[test]
    fn the_script_knows_the_statuses_that_end_a_run() {
        use rustvello_proto::status::ALL_STATUSES;
        let line = LISTS_LUA
            .lines()
            .find_map(|line| line.strip_prefix("local HAS_ENDED = {"))
            .unwrap();
        let mut known: Vec<&str> = line
            .trim_end_matches('}')
            .split(", ")
            .map(|entry| entry.strip_suffix(" = true").unwrap())
            .collect();
        let mut ended: Vec<String> = ALL_STATUSES
            .iter()
            .filter(|status| status.is_terminal())
            .map(|status| format!("{status:?}"))
            .collect();
        known.sort_unstable();
        ended.sort_unstable();
        assert_eq!(known, ended);
    }
}
