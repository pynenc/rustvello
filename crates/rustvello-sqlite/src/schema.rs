//! What came after the first tables: columns and indexes that the lists read in their
//! order ([`crate::page`]), the marks of runs that somebody waits for, and the turns of
//! the services. An older file gets all of it when it is opened, with values for the
//! rows it has.

/// Columns that an older file lacks. Adding one that is there fails, and is ignored.
pub(crate) const COLUMNS: &[&str] = &[
    "ALTER TABLE trg_events ADD COLUMN matched INTEGER",
    "ALTER TABLE trg_events ADD COLUMN triggered INTEGER",
    "ALTER TABLE workflow_runs ADD COLUMN started_at TEXT",
    "ALTER TABLE joins ADD COLUMN unfinished INTEGER",
    "ALTER TABLE join_members ADD COLUMN finished INTEGER",
    "ALTER TABLE broker_queue ADD COLUMN waited TEXT",
    "ALTER TABLE broker_queue ADD COLUMN hidden_until INTEGER",
    // `orchestrator::places` says what these two are.
    "ALTER TABLE cc_arg_pairs ADD COLUMN place TEXT NOT NULL DEFAULT '~'",
    "ALTER TABLE cc_arg_pairs ADD COLUMN submitted TEXT",
];

/// After [`COLUMNS`]. Every statement can run again on a file that has it all.
///
/// Each index of `invocations` ends with the time and the id of a run: a list reads its
/// page from it in order, and needs no sort. All runs of one task are read through the
/// index by task and status, one status after the other, because every index makes each
/// status change dearer.
pub(crate) const LATER: &str = "
    CREATE INDEX IF NOT EXISTS idx_invocations_by_time
        ON invocations(created_at, invocation_id);
    CREATE INDEX IF NOT EXISTS idx_invocations_by_status
        ON invocations(status, created_at, invocation_id);
    CREATE INDEX IF NOT EXISTS idx_invocations_by_task
        ON invocations(task_id, status, created_at, invocation_id);
    CREATE INDEX IF NOT EXISTS idx_invocations_by_call
        ON invocations(call_id, created_at, invocation_id);
    CREATE INDEX IF NOT EXISTS idx_invocations_by_parent
        ON invocations(parent_invocation_id, created_at, invocation_id)
        WHERE parent_invocation_id IS NOT NULL;
    CREATE INDEX IF NOT EXISTS idx_invocations_by_workflow
        ON invocations(workflow_id, created_at, invocation_id)
        WHERE workflow_id IS NOT NULL;
    DROP INDEX IF EXISTS idx_invocations_task;
    DROP INDEX IF EXISTS idx_invocations_call;
    DROP INDEX IF EXISTS idx_invocations_status;
    DROP INDEX IF EXISTS idx_invocations_workflow;
    DROP INDEX IF EXISTS idx_invocations_workflow_page;
    DROP INDEX IF EXISTS idx_invocations_parent;

    -- One row per attempt, by the runner that made it. The row id is the last column of
    -- every index, so equal times have an order too.
    CREATE INDEX IF NOT EXISTS idx_history_attempts
        ON history(runner_id, COALESCE(history_timestamp, timestamp))
        WHERE status = 'RUNNING';

    -- The submission of the run is the best that is known of older ones.
    UPDATE workflow_runs SET started_at = COALESCE(
        (SELECT created_at FROM invocations WHERE invocation_id = workflow_runs.workflow_id),
        '1970-01-01T00:00:00+00:00') WHERE started_at IS NULL;
    CREATE INDEX IF NOT EXISTS idx_workflow_runs_started
        ON workflow_runs(workflow_type, started_at, workflow_id);
    DROP INDEX IF EXISTS idx_workflow_runs_type;
    DROP INDEX IF EXISTS idx_workflow_runs_page;

    UPDATE trg_events SET
        matched = CASE WHEN json_valid(event_json) THEN COALESCE(
            json_array_length(event_json, '$.matched_condition_ids'), 0) > 0 ELSE 0 END,
        triggered = CASE WHEN json_valid(event_json) THEN COALESCE(
            json_array_length(event_json, '$.triggered_invocation_ids'), 0) > 0 ELSE 0 END
        WHERE matched IS NULL;
    CREATE INDEX IF NOT EXISTS idx_trg_events_by_time
        ON trg_events(event_timestamp, event_id);
    CREATE INDEX IF NOT EXISTS idx_trg_events_triggered
        ON trg_events(event_timestamp, event_id) WHERE triggered = 1;
    CREATE INDEX IF NOT EXISTS idx_trg_events_by_code
        ON trg_events(event_code, event_timestamp, event_id);
    CREATE INDEX IF NOT EXISTS idx_trg_events_by_emitter
        ON trg_events(emitted_by_invocation_id, event_timestamp, event_id)
        WHERE emitted_by_invocation_id IS NOT NULL;
    DROP INDEX IF EXISTS idx_trg_events_code_time;
    DROP INDEX IF EXISTS idx_trg_events_emitter;
    CREATE INDEX IF NOT EXISTS idx_trg_runs_by_time
        ON trg_trigger_runs(claimed_at, trigger_run_id);
    DROP INDEX IF EXISTS idx_trg_runs_claimed;
    CREATE INDEX IF NOT EXISTS idx_trg_runs_open
        ON trg_trigger_runs(claimed_at, trigger_run_id)
        WHERE triggered_invocation_id IS NULL AND planned_invocation_id IS NOT NULL;
    DROP INDEX IF EXISTS idx_trg_runs_pending;
    -- All others, in the words of `forget_events`: many runs can be pending for ever, for
    -- a task that no worker knows, and it must not read them each time.
    CREATE INDEX IF NOT EXISTS idx_trg_runs_closed
        ON trg_trigger_runs(claimed_at, trigger_run_id)
        WHERE triggered_invocation_id IS NOT NULL OR planned_invocation_id IS NULL;
    DROP INDEX IF EXISTS idx_trg_vc_open;
    DROP INDEX IF EXISTS idx_trg_vc_condition;

    CREATE INDEX IF NOT EXISTS idx_runner_contexts_slots
        ON runner_contexts(parent_runner_id, runner_id);
    CREATE INDEX IF NOT EXISTS idx_runner_contexts_started
        ON runner_contexts(started_at);
    DROP INDEX IF EXISTS idx_runner_contexts_parent;
    CREATE INDEX IF NOT EXISTS idx_runner_heartbeats_last
        ON runner_heartbeats(last_heartbeat);
    DROP INDEX IF EXISTS idx_parked_order;
    CREATE INDEX IF NOT EXISTS idx_cc_arg_place
        ON cc_arg_pairs(task_id, arg_key, arg_value, place, submitted, invocation_id);
    DROP INDEX IF EXISTS idx_cc_arg_lookup;
    DROP INDEX IF EXISTS idx_waiting_for_waited_on;

    -- Which members of a join have ended: 0 or 1, and NULL for a step, which is none.
    -- Older joins keep them in their record only.
    UPDATE join_members SET finished = 0 WHERE (member_id, join_id) IN (
        SELECT m.value, j.join_id FROM joins j, json_each(j.record_json, '$.members') m
        WHERE j.unfinished IS NULL);
    UPDATE join_members SET finished = 1 WHERE (member_id, join_id) IN (
        SELECT f.value, j.join_id FROM joins j, json_each(j.record_json, '$.finished') f
        WHERE j.unfinished IS NULL);
    CREATE INDEX IF NOT EXISTS idx_join_members_of
        ON join_members(join_id, finished);
    UPDATE joins SET unfinished = (
        SELECT COUNT(*) FROM join_members m
        WHERE m.join_id = joins.join_id AND m.finished = 0) WHERE unfinished IS NULL;
    CREATE INDEX IF NOT EXISTS idx_joins_open
        ON joins(created_at, join_id) WHERE state IN ('waiting', 'claimed');
    DROP INDEX IF EXISTS idx_joins_state;

    -- Who does a service now, and until when (microseconds since the epoch).
    CREATE TABLE IF NOT EXISTS service_turns (
        service TEXT PRIMARY KEY,
        runner_id TEXT NOT NULL,
        until_us INTEGER NOT NULL
    ) WITHOUT ROWID;
    -- The last turns. Older files know the last one of each runner.
    CREATE TABLE IF NOT EXISTS atomic_service_timeline (
        start_time TEXT NOT NULL,
        runner_id TEXT NOT NULL,
        end_time TEXT NOT NULL,
        PRIMARY KEY (start_time, runner_id)
    ) WITHOUT ROWID;
    INSERT OR IGNORE INTO atomic_service_timeline (start_time, runner_id, end_time)
        SELECT last_service_start, runner_id, last_service_end FROM runner_heartbeats
        WHERE last_service_start IS NOT NULL AND last_service_end IS NOT NULL;

    -- `hidden_until`: when a queued run is due (milliseconds since the epoch), NULL when
    -- it is due already. A claim first shows what came due, in the order of the times,
    -- and then searches among the due runs only, however many sleep. The time is that of
    -- the row in `broker_reservations`. Triggers copy it, so that a worker of an older
    -- version, which knows only that table, hides and shows runs too.
    CREATE TRIGGER IF NOT EXISTS broker_reservations_insert_hidden
        AFTER INSERT ON broker_reservations
        BEGIN
            UPDATE broker_queue SET hidden_until = NEW.expires_at_ms WHERE id = NEW.queue_id;
        END;
    CREATE TRIGGER IF NOT EXISTS broker_reservations_update_hidden
        AFTER UPDATE ON broker_reservations
        BEGIN
            UPDATE broker_queue SET hidden_until = NEW.expires_at_ms WHERE id = NEW.queue_id;
        END;
    CREATE TRIGGER IF NOT EXISTS broker_reservations_delete_hidden
        AFTER DELETE ON broker_reservations
        BEGIN
            UPDATE broker_queue SET hidden_until = NULL WHERE id = OLD.queue_id;
        END;
    UPDATE broker_queue SET hidden_until = (
        SELECT expires_at_ms FROM broker_reservations WHERE queue_id = broker_queue.id)
        WHERE id IN (SELECT queue_id FROM broker_reservations);
    CREATE INDEX IF NOT EXISTS idx_broker_queue_hidden
        ON broker_queue(hidden_until) WHERE hidden_until IS NOT NULL;
    -- The queues of each language, as `broker::LANGUAGE` has it.
    CREATE INDEX IF NOT EXISTS idx_broker_queue_next
        ON broker_queue(queue_name,
            COALESCE(substr(task_id, 1, instr(task_id, '::') - 1), 'rust'), priority DESC, id)
        WHERE hidden_until IS NULL;
    CREATE INDEX IF NOT EXISTS idx_broker_queue_of_task
        ON broker_queue(queue_name, task_id, priority DESC, id) WHERE hidden_until IS NULL;
    DROP INDEX IF EXISTS idx_broker_queue_route;
    DROP INDEX IF EXISTS idx_broker_queue_task;
    DROP INDEX IF EXISTS idx_broker_queue_created;

    -- `waited`: the language of a queued run that somebody waits for, else NULL. So the
    -- next one that a worker can take is one search, however many there are.
    CREATE INDEX IF NOT EXISTS idx_broker_queue_waited
        ON broker_queue(queue_name, waited, priority DESC, id)
        WHERE waited IS NOT NULL AND rate_key IS NULL AND hidden_until IS NULL;
    CREATE TRIGGER IF NOT EXISTS broker_queue_insert_waited
        AFTER INSERT ON broker_queue
        WHEN EXISTS (SELECT 1 FROM waiting_for WHERE waited_on_id = NEW.invocation_id)
        BEGIN
            UPDATE broker_queue SET waited = CASE WHEN task_id IS NULL THEN 'rust'
                ELSE substr(task_id, 1, instr(task_id, '::') - 1) END
            WHERE id = NEW.id;
        END;
    CREATE TRIGGER IF NOT EXISTS waiting_for_insert_waited
        AFTER INSERT ON waiting_for
        BEGIN
            UPDATE broker_queue SET waited = CASE WHEN task_id IS NULL THEN 'rust'
                ELSE substr(task_id, 1, instr(task_id, '::') - 1) END
            WHERE invocation_id = NEW.waited_on_id;
        END;
    CREATE TRIGGER IF NOT EXISTS waiting_for_delete_waited
        AFTER DELETE ON waiting_for
        WHEN NOT EXISTS (SELECT 1 FROM waiting_for WHERE waited_on_id = OLD.waited_on_id)
        BEGIN
            UPDATE broker_queue SET waited = NULL WHERE invocation_id = OLD.waited_on_id;
        END;
    UPDATE broker_queue SET waited = CASE WHEN task_id IS NULL THEN 'rust'
        ELSE substr(task_id, 1, instr(task_id, '::') - 1) END
        WHERE invocation_id IN (SELECT waited_on_id FROM waiting_for);
";
