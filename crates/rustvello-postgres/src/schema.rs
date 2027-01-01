//! What came after the first tables: columns and indexes that the lists read in their
//! order ([`crate::page`]), the marks of runs that somebody waits for, and the turns of
//! the services. An older schema gets all of it when it is opened, with values for the
//! rows it has.

/// The last part of the schema batch (see `Database::apply_schema_ddl`). Every statement
/// can run again on a schema that has it all.
///
/// Each index of `invocations` ends with the time and the id of a run: a list reads its
/// page from it in order, and needs no sort. All runs of one task are read through the
/// index by task and status, one status after the other, because every index makes each
/// status change dearer.
pub(crate) const LATER: &str = r#"
    CREATE INDEX IF NOT EXISTS idx_invocations_by_time
        ON invocations(created_at, invocation_id COLLATE "C");
    CREATE INDEX IF NOT EXISTS idx_invocations_by_status
        ON invocations(status, created_at, invocation_id COLLATE "C");
    CREATE INDEX IF NOT EXISTS idx_invocations_by_task
        ON invocations(task_id, status, created_at, invocation_id COLLATE "C");
    CREATE INDEX IF NOT EXISTS idx_invocations_by_call
        ON invocations(call_id, created_at, invocation_id COLLATE "C");
    CREATE INDEX IF NOT EXISTS idx_invocations_by_parent
        ON invocations(parent_invocation_id, created_at, invocation_id COLLATE "C")
        WHERE parent_invocation_id IS NOT NULL;
    CREATE INDEX IF NOT EXISTS idx_invocations_by_workflow
        ON invocations(workflow_id, created_at, invocation_id COLLATE "C")
        WHERE workflow_id IS NOT NULL;
    DROP INDEX IF EXISTS idx_invocations_task;
    DROP INDEX IF EXISTS idx_invocations_call;
    DROP INDEX IF EXISTS idx_invocations_status;
    DROP INDEX IF EXISTS idx_invocations_workflow;
    DROP INDEX IF EXISTS idx_invocations_workflow_page;
    DROP INDEX IF EXISTS idx_invocations_parent;

    CREATE INDEX IF NOT EXISTS idx_history_run ON history(invocation_id, id);
    DROP INDEX IF EXISTS idx_history_invocation;
    CREATE INDEX IF NOT EXISTS idx_history_by_time
        ON history(COALESCE(history_timestamp, timestamp), id);
    -- One row per attempt, by the runner that made it.
    CREATE INDEX IF NOT EXISTS idx_history_attempts
        ON history(runner_id, COALESCE(history_timestamp, timestamp), id)
        WHERE status = 'RUNNING';

    -- The submission of the run is the best that is known of older ones.
    ALTER TABLE workflow_runs ADD COLUMN IF NOT EXISTS started_at TIMESTAMPTZ;
    UPDATE workflow_runs w SET started_at = COALESCE(
        (SELECT i.created_at FROM invocations i WHERE i.invocation_id = w.workflow_id),
        to_timestamp(0)) WHERE started_at IS NULL;
    ALTER TABLE workflow_runs ALTER COLUMN started_at SET DEFAULT clock_timestamp();
    ALTER TABLE workflow_runs ALTER COLUMN started_at SET NOT NULL;
    CREATE INDEX IF NOT EXISTS idx_workflow_runs_started
        ON workflow_runs(workflow_type COLLATE "C", started_at, workflow_id COLLATE "C");
    DROP INDEX IF EXISTS idx_workflow_runs_type;
    DROP INDEX IF EXISTS idx_workflow_runs_page;

    -- Read as text: a value that the server does not take as JSON must not keep an app
    -- from starting. Quotes inside of a text have a backslash, so they do not match.
    ALTER TABLE trg_events ADD COLUMN IF NOT EXISTS matched BOOLEAN;
    ALTER TABLE trg_events ADD COLUMN IF NOT EXISTS triggered BOOLEAN;
    UPDATE trg_events SET
        matched = strpos(event_json, '"matched_condition_ids":["') > 0,
        triggered = strpos(event_json, '"triggered_invocation_ids":["') > 0
        WHERE matched IS NULL;
    CREATE INDEX IF NOT EXISTS idx_trg_events_by_time
        ON trg_events(event_timestamp, event_id COLLATE "C");
    CREATE INDEX IF NOT EXISTS idx_trg_events_triggered
        ON trg_events(event_timestamp, event_id COLLATE "C") WHERE triggered;
    CREATE INDEX IF NOT EXISTS idx_trg_events_by_code
        ON trg_events(event_code, event_timestamp, event_id COLLATE "C");
    CREATE INDEX IF NOT EXISTS idx_trg_events_by_emitter
        ON trg_events(emitted_by_invocation_id, event_timestamp, event_id COLLATE "C")
        WHERE emitted_by_invocation_id IS NOT NULL;
    DROP INDEX IF EXISTS idx_trg_events_code_time;
    DROP INDEX IF EXISTS idx_trg_events_emitter;
    CREATE INDEX IF NOT EXISTS idx_trg_runs_by_time
        ON trg_trigger_runs(claimed_at, trigger_run_id COLLATE "C");
    DROP INDEX IF EXISTS idx_trg_runs_claimed;
    CREATE INDEX IF NOT EXISTS idx_trg_runs_open
        ON trg_trigger_runs(claimed_at, trigger_run_id COLLATE "C")
        WHERE triggered_invocation_id IS NULL AND planned_invocation_id IS NOT NULL;
    DROP INDEX IF EXISTS idx_trg_runs_pending;
    -- All others, in the words of `forget_events`: many runs can be pending for ever, for
    -- a task that no worker knows, and it must not read them each time.
    CREATE INDEX IF NOT EXISTS idx_trg_runs_closed
        ON trg_trigger_runs(claimed_at, trigger_run_id COLLATE "C")
        WHERE triggered_invocation_id IS NOT NULL OR planned_invocation_id IS NULL;
    CREATE INDEX IF NOT EXISTS idx_trg_vc_pending
        ON trg_valid_conditions(condition_id COLLATE "C", valid_condition_id COLLATE "C")
        WHERE consumed_at IS NULL;
    DROP INDEX IF EXISTS idx_trg_vc_open;
    DROP INDEX IF EXISTS idx_trg_vc_condition;

    CREATE INDEX IF NOT EXISTS idx_runner_contexts_by_id
        ON runner_contexts(runner_id COLLATE "C");
    CREATE INDEX IF NOT EXISTS idx_runner_contexts_slots
        ON runner_contexts(parent_runner_id, runner_id COLLATE "C");
    CREATE INDEX IF NOT EXISTS idx_runner_contexts_started
        ON runner_contexts(started_at);
    DROP INDEX IF EXISTS idx_runner_contexts_parent;
    -- No index on the last sign of life: each one would have to change it, and the
    -- workers that are gone are forgotten.
    CREATE INDEX IF NOT EXISTS idx_runner_heartbeats_by_id
        ON runner_heartbeats(runner_id COLLATE "C");
    ALTER TABLE runner_heartbeats ADD COLUMN IF NOT EXISTS creation_time TIMESTAMPTZ;
    ALTER TABLE runner_heartbeats ADD COLUMN IF NOT EXISTS last_service_start TIMESTAMPTZ;
    ALTER TABLE runner_heartbeats ADD COLUMN IF NOT EXISTS last_service_end TIMESTAMPTZ;
    UPDATE runner_heartbeats SET creation_time = last_heartbeat WHERE creation_time IS NULL;
    ALTER TABLE runner_heartbeats ALTER COLUMN creation_time SET DEFAULT clock_timestamp();
    ALTER TABLE runner_heartbeats ALTER COLUMN creation_time SET NOT NULL;

    CREATE INDEX IF NOT EXISTS idx_parked_line ON parked_invocations(
        task_id COLLATE "C", cc_key COLLATE "C", parked_at, invocation_id COLLATE "C");
    DROP INDEX IF EXISTS idx_parked_order;
    -- See `orchestrator::places`, which fills both for the rows of older versions.
    ALTER TABLE cc_arg_pairs ADD COLUMN IF NOT EXISTS place TEXT NOT NULL DEFAULT '~';
    ALTER TABLE cc_arg_pairs ADD COLUMN IF NOT EXISTS submitted TIMESTAMPTZ;
    CREATE INDEX IF NOT EXISTS idx_cc_arg_place ON cc_arg_pairs(
        task_id, arg_key, arg_value, place COLLATE "C", submitted, invocation_id COLLATE "C");
    DROP INDEX IF EXISTS idx_cc_arg_lookup;
    CREATE INDEX IF NOT EXISTS idx_waiting_for_waiters
        ON waiting_for(waited_on_id, waiter_id COLLATE "C");
    DROP INDEX IF EXISTS idx_waiting_for_waited_on;

    -- Which members of a join have ended; NULL for a step, which is no member. Older
    -- joins keep them in their record only.
    ALTER TABLE joins ADD COLUMN IF NOT EXISTS unfinished INTEGER;
    ALTER TABLE join_members ADD COLUMN IF NOT EXISTS finished BOOLEAN;
    UPDATE join_members m SET finished = FALSE FROM (
        SELECT j.join_id, member.id FROM joins j
        CROSS JOIN LATERAL json_array_elements_text(j.record_json::json->'members')
            AS member(id)
        WHERE j.unfinished IS NULL) o
        WHERE m.member_id = o.id AND m.join_id = o.join_id;
    UPDATE join_members m SET finished = TRUE FROM (
        SELECT j.join_id, member.id FROM joins j
        CROSS JOIN LATERAL json_array_elements_text(j.record_json::json->'finished')
            AS member(id)
        WHERE j.unfinished IS NULL) o
        WHERE m.member_id = o.id AND m.join_id = o.join_id;
    CREATE INDEX IF NOT EXISTS idx_join_members_of ON join_members(join_id, finished);
    UPDATE joins j SET unfinished = (
        SELECT COUNT(*) FROM join_members m
        WHERE m.join_id = j.join_id AND NOT m.finished) WHERE unfinished IS NULL;
    ALTER TABLE joins ALTER COLUMN unfinished SET NOT NULL;
    CREATE INDEX IF NOT EXISTS idx_joins_open
        ON joins(created_at, join_id COLLATE "C") WHERE state IN ('waiting', 'claimed');
    DROP INDEX IF EXISTS idx_joins_state;

    -- Who does a service now, and until when.
    CREATE TABLE IF NOT EXISTS service_turns (
        service TEXT PRIMARY KEY,
        runner_id TEXT NOT NULL,
        held_until TIMESTAMPTZ NOT NULL
    );
    DELETE FROM atomic_service_timeline t USING atomic_service_timeline later
        WHERE later.start_time = t.start_time AND later.runner_id = t.runner_id
          AND later.id > t.id;
    CREATE UNIQUE INDEX IF NOT EXISTS idx_atomic_service_timeline_turn
        ON atomic_service_timeline(start_time, runner_id);
    DROP INDEX IF EXISTS idx_atomic_service_timeline_start;

    -- `reserved_until`: when a queued run is due, NULL when it is due already. A claim
    -- first shows what came due (`broker::SHOW_DUE`), in the order of the times, and then
    -- searches among the due runs only, however many sleep.
    CREATE INDEX IF NOT EXISTS idx_broker_queue_hidden
        ON broker_queue(reserved_until) WHERE reserved_until IS NOT NULL;
    -- The queues of each language, as `broker::LANGUAGE` has it.
    CREATE INDEX IF NOT EXISTS idx_broker_queue_next
        ON broker_queue(queue_name, COALESCE(split_part(task_id, '::', 1), 'rust'),
            priority DESC, id)
        WHERE reserved_until IS NULL;
    CREATE INDEX IF NOT EXISTS idx_broker_queue_of_task
        ON broker_queue(queue_name, task_id, priority DESC, id) WHERE reserved_until IS NULL;
    DROP INDEX IF EXISTS idx_broker_queue_route;
    DROP INDEX IF EXISTS idx_broker_queue_task;

    -- `waited`: the language of a queued run that somebody waits for, else NULL. So the
    -- next one that a worker can take is one search, however many there are. It only says
    -- what goes first: nobody waits for the lock of an entry to set it.
    ALTER TABLE broker_queue ADD COLUMN IF NOT EXISTS waited TEXT;
    UPDATE broker_queue SET waited = COALESCE(split_part(task_id, '::', 1), 'rust')
        WHERE waited IS NULL AND rate_key IS NULL
          AND invocation_id IN (SELECT waited_on_id FROM waiting_for);
    CREATE INDEX IF NOT EXISTS idx_broker_queue_waited
        ON broker_queue(queue_name, waited, priority DESC, id)
        WHERE waited IS NOT NULL AND rate_key IS NULL AND reserved_until IS NULL;
"#;
