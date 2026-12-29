use rusqlite::Connection;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::identifiers::InvocationId;

/// Shared SQLite database connection wrapper with schema initialization.
///
/// Data is isolated by `app_id`: for file-based databases the effective
/// path is `{stem}_{app_id}{ext}` (e.g. `data.db` with app_id `"a1"`
/// opens `data_a1.db`). In-memory databases are inherently isolated
/// because each instance gets its own private database.
pub struct Database {
    pub(crate) conn: Mutex<Connection>,
    pub(crate) domain: Arc<str>,
}

/// WAL commit synchronization. FULL syncs each acknowledged commit; NORMAL can
/// lose recent commits on machine power loss. Neither qualifies the filesystem.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SqliteSynchronous {
    Normal,
    #[default]
    Full,
}

#[derive(Clone, Debug)]
pub struct SqliteOptions {
    pub synchronous: SqliteSynchronous,
    pub busy_timeout: Duration,
}

impl Default for SqliteOptions {
    fn default() -> Self {
        Self {
            synchronous: SqliteSynchronous::Full,
            busy_timeout: Duration::from_secs(5),
        }
    }
}

/// Compute the effective file path by injecting `app_id` before the extension.
///
/// `"path/data.db"` + `"my_app"` → `"path/data_my_app.db"`
fn effective_path(base: impl AsRef<Path>, app_id: &str) -> PathBuf {
    let base = base.as_ref();
    let stem = base.file_stem().unwrap_or_default().to_string_lossy();
    let ext = base
        .extension()
        .map(|e| format!(".{}", e.to_string_lossy()))
        .unwrap_or_default();
    let parent = base.parent().unwrap_or_else(|| Path::new(""));
    parent.join(format!("{stem}_{app_id}{ext}"))
}

/// Switch the file to WAL. Two processes that open the same new file switch it
/// at the same time; SQLite then reports "locked" to one of them at once,
/// without waiting for `busy_timeout`, so the wait is here.
fn enter_wal(conn: &Connection, busy_timeout: Duration) -> RustvelloResult<()> {
    let deadline = Instant::now() + busy_timeout;
    loop {
        match conn.pragma_update(None, "journal_mode", "WAL") {
            Err(e)
                if e.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy)
                    && Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(5));
            }
            result => {
                return result.map_err(|e| {
                    RustvelloError::state_backend(format!("PRAGMA journal_mode failed: {e}"))
                })
            }
        }
    }
}

/// Rate limits ([`crate::orchestrator::rate`]). Times are microseconds since the
/// epoch. After the columns of `broker_queue`, which an older file gets later.
///
/// `idx_broker_queue_rate` has the queue name before the priority: waiting runs
/// (`~rate`) are found without reading the called ones, up to a whole burst.
const RATE_SCHEMA: &str = "
    CREATE INDEX IF NOT EXISTS idx_broker_queue_rate
        ON broker_queue(task_id, rate_key, queue_name, priority DESC, id)
        WHERE rate_key IS NOT NULL;

    CREATE TABLE IF NOT EXISTS rate_limits (
        task_id TEXT NOT NULL,
        rate_key TEXT NOT NULL,
        label TEXT NOT NULL,
        rate_limit TEXT NOT NULL,
        burst INTEGER NOT NULL,
        next_at INTEGER NOT NULL,
        called INTEGER NOT NULL,
        waiting INTEGER NOT NULL,
        PRIMARY KEY (task_id, rate_key)
    ) WITHOUT ROWID;
    -- The monitor's lists, the maintenance pass, and the clean-up.
    CREATE INDEX IF NOT EXISTS idx_rate_limits_backlog
        ON rate_limits(called + waiting DESC, task_id, rate_key);
    CREATE INDEX IF NOT EXISTS idx_rate_limits_task_backlog
        ON rate_limits(task_id, called + waiting DESC, rate_key);
    CREATE INDEX IF NOT EXISTS idx_rate_limits_line
        ON rate_limits(task_id, rate_key) WHERE called + waiting > 0;
    CREATE INDEX IF NOT EXISTS idx_rate_limits_idle
        ON rate_limits(next_at) WHERE called + waiting = 0;

    -- Starts per period, for the monitor.
    CREATE TABLE IF NOT EXISTS rate_starts (
        task_id TEXT NOT NULL,
        rate_key TEXT NOT NULL,
        window_at INTEGER NOT NULL,
        starts INTEGER NOT NULL,
        expires_at INTEGER NOT NULL,
        PRIMARY KEY (task_id, rate_key, window_at)
    ) WITHOUT ROWID;
    CREATE INDEX IF NOT EXISTS idx_rate_starts_expires
        ON rate_starts(expires_at);
";

impl Database {
    /// Open or create a SQLite database at the given path.
    ///
    /// The `app_id` is embedded in the filename so that different
    /// applications using the same base path get separate database files.
    /// IDs must be 1..=64 bytes from `[a-z0-9_-]`; uppercase and separators
    /// are rejected before opening a file to prevent filesystem aliases.
    pub fn open(path: impl AsRef<Path>, app_id: &str) -> RustvelloResult<Self> {
        Self::open_with_options(path, app_id, SqliteOptions::default())
    }

    pub fn open_with_options(
        path: impl AsRef<Path>,
        app_id: &str,
        options: SqliteOptions,
    ) -> RustvelloResult<Self> {
        if options.busy_timeout.is_zero() || options.busy_timeout > Duration::from_secs(60) {
            return Err(RustvelloError::Configuration {
                message: "SQLite busy timeout must be in (0, 60s]".into(),
            });
        }
        // SQLite's own name for a database without a file. The app ID goes into the
        // file name, so it would become a real file called `:memory:_<app_id>`.
        if path.as_ref() == Path::new(":memory:") {
            return Err(RustvelloError::Configuration {
                message: "SQLite needs a file that every process can open, not \":memory:\"; use \
                          the memory backend for a single process"
                    .into(),
            });
        }
        // Lowercase avoids app aliases on case-insensitive local filesystems.
        if app_id.is_empty()
            || app_id.len() > 64
            || !app_id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
        {
            return Err(RustvelloError::Configuration {
                message:
                    "SQLite app_id must contain 1..=64 lowercase ASCII letters, digits, '_' or '-'"
                        .into(),
            });
        }
        let actual = effective_path(path, app_id);
        let conn = Connection::open(&actual).map_err(|e| {
            RustvelloError::state_backend(format!("failed to open SQLite database: {}", e))
        })?;
        let db = Self {
            conn: Mutex::new(conn),
            domain: format!(
                "file:{:?}:{:?}",
                actual
                    .canonicalize()
                    .map_err(|e| RustvelloError::state_backend(e.to_string()))?,
                options.synchronous
            )
            .into(),
        };
        db.initialize_schema(&options)?;
        Ok(db)
    }

    /// Create an in-memory SQLite database (for testing).
    ///
    /// In-memory databases are inherently isolated (each `Connection` owns
    /// a private database), so `app_id` is accepted for API consistency
    /// but does not affect behavior.
    pub fn in_memory() -> RustvelloResult<Self> {
        let conn = Connection::open_in_memory().map_err(|e| {
            RustvelloError::state_backend(format!("failed to open in-memory SQLite: {}", e))
        })?;
        let db = Self {
            conn: Mutex::new(conn),
            domain: {
                static NEXT_MEMORY: std::sync::atomic::AtomicU64 =
                    std::sync::atomic::AtomicU64::new(0);
                format!(
                    "memory:{}",
                    NEXT_MEMORY.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                )
                .into()
            },
        };
        db.initialize_schema(&SqliteOptions::default())?;
        Ok(db)
    }

    /// Read back actual connection settings, not merely the requested preset.
    pub fn synchronization(&self) -> RustvelloResult<(String, u32, u32)> {
        let conn = self.conn.lock().map_err(lock_err)?;
        Ok((
            conn.pragma_query_value(None, "journal_mode", |r| r.get(0))
                .map_err(sql_err)?,
            conn.pragma_query_value(None, "synchronous", |r| r.get(0))
                .map_err(sql_err)?,
            conn.pragma_query_value(None, "busy_timeout", |r| r.get(0))
                .map_err(sql_err)?,
        ))
    }

    fn initialize_schema(&self, options: &SqliteOptions) -> RustvelloResult<()> {
        let conn = self
            .conn
            .lock()
            .map_err(|e| RustvelloError::state_backend(format!("lock poisoned: {}", e)))?;

        // These are connection-local and must precede every schema/data write.
        conn.busy_timeout(options.busy_timeout).map_err(sql_err)?;
        // The default of 16 is less than one claim and its delivery use.
        conn.set_prepared_statement_cache_capacity(64);
        enter_wal(&conn, options.busy_timeout)?;
        conn.pragma_update(
            None,
            "synchronous",
            match options.synchronous {
                SqliteSynchronous::Normal => "NORMAL",
                SqliteSynchronous::Full => "FULL",
            },
        )
        .map_err(|e| RustvelloError::state_backend(format!("PRAGMA synchronous failed: {}", e)))?;

        conn.execute_batch(
            "
            -- Broker queue
            CREATE TABLE IF NOT EXISTS broker_queue (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                invocation_id TEXT NOT NULL,
                task_id TEXT,
                queue_name TEXT NOT NULL,
                priority REAL NOT NULL,
                created_at TEXT NOT NULL DEFAULT (datetime('now'))
            );
            CREATE INDEX IF NOT EXISTS idx_broker_queue_created
                ON broker_queue(created_at);
            CREATE INDEX IF NOT EXISTS idx_broker_queue_route
                ON broker_queue(queue_name, priority DESC, id ASC);
            CREATE INDEX IF NOT EXISTS idx_broker_queue_task
                ON broker_queue(queue_name, task_id, priority DESC, id ASC);
            CREATE INDEX IF NOT EXISTS idx_broker_queue_invocation
                ON broker_queue(invocation_id);

            -- Dequeue leases retain the queue row until ownership commits.
            CREATE TABLE IF NOT EXISTS broker_reservations (
                queue_id INTEGER PRIMARY KEY,
                expires_at_ms INTEGER NOT NULL
            );
            CREATE TRIGGER IF NOT EXISTS broker_queue_delete_reservation
                AFTER DELETE ON broker_queue
                BEGIN
                    DELETE FROM broker_reservations WHERE queue_id = OLD.id;
                END;

            -- Invocations
            CREATE TABLE IF NOT EXISTS invocations (
                invocation_id TEXT PRIMARY KEY,
                task_id TEXT NOT NULL,
                call_id TEXT NOT NULL,
                status TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                parent_invocation_id TEXT,
                workflow_id TEXT,
                workflow_type TEXT,
                workflow_depth INTEGER,
                workflow_parent_id TEXT,
                traceparent TEXT,
                tracestate TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_invocations_task
                ON invocations(task_id);
            CREATE INDEX IF NOT EXISTS idx_invocations_call
                ON invocations(call_id);
            CREATE INDEX IF NOT EXISTS idx_invocations_status
                ON invocations(status);
            CREATE INDEX IF NOT EXISTS idx_invocations_workflow
                ON invocations(workflow_id);
            CREATE INDEX IF NOT EXISTS idx_invocations_workflow_page
                ON invocations(workflow_id, invocation_id);
            CREATE INDEX IF NOT EXISTS idx_invocations_parent
                ON invocations(parent_invocation_id);

            -- Calls (arguments)
            CREATE TABLE IF NOT EXISTS submission_publications (
                invocation_id TEXT PRIMARY KEY,
                identity_json TEXT NOT NULL
            );

            -- Calls (arguments)
            CREATE TABLE IF NOT EXISTS calls (
                call_id TEXT PRIMARY KEY,
                task_id TEXT NOT NULL,
                serialized_arguments TEXT NOT NULL
            );

            -- Results
            CREATE TABLE IF NOT EXISTS results (
                invocation_id TEXT PRIMARY KEY,
                result TEXT NOT NULL
            );

            -- Errors
            CREATE TABLE IF NOT EXISTS errors (
                invocation_id TEXT PRIMARY KEY,
                error_type TEXT NOT NULL,
                message TEXT NOT NULL,
                traceback TEXT
            );

            -- Status history
            CREATE TABLE IF NOT EXISTS history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                invocation_id TEXT NOT NULL,
                status TEXT NOT NULL,
                runner_id TEXT,
                timestamp TEXT NOT NULL,
                message TEXT,
                history_timestamp TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_history_invocation
                ON history(invocation_id);

            -- Status records (current status with runner ownership)
            CREATE TABLE IF NOT EXISTS status_records (
                invocation_id TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                runner_id TEXT,
                timestamp TEXT NOT NULL
            );

            -- Waiting-for relationships (blocking control)
            CREATE TABLE IF NOT EXISTS waiting_for (
                waiter_id TEXT NOT NULL,
                waited_on_id TEXT NOT NULL,
                PRIMARY KEY (waiter_id, waited_on_id)
            );
            CREATE INDEX IF NOT EXISTS idx_waiting_for_waited_on
                ON waiting_for(waited_on_id);

            -- Concurrency control: per-argument-pair index
            CREATE TABLE IF NOT EXISTS cc_arg_pairs (
                invocation_id TEXT NOT NULL,
                task_id TEXT NOT NULL,
                arg_key TEXT NOT NULL,
                arg_value TEXT NOT NULL,
                PRIMARY KEY (invocation_id, arg_key, arg_value)
            );
            CREATE INDEX IF NOT EXISTS idx_cc_arg_lookup
                ON cc_arg_pairs(task_id, arg_key, arg_value);

            -- Runs parked by their concurrency limit (on_concurrency_limit = wait)
            CREATE TABLE IF NOT EXISTS parked_invocations (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                invocation_id TEXT NOT NULL UNIQUE,
                task_id TEXT NOT NULL,
                cc_key TEXT NOT NULL,
                parked_at_us INTEGER NOT NULL,
                record_json TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_parked_order
                ON parked_invocations(task_id, cc_key, parked_at_us, seq);

            -- Payload store: manifests, chunks and holders of large values.
            -- used_at is microseconds since the epoch.
            CREATE TABLE IF NOT EXISTS payloads (
                digest TEXT PRIMARY KEY,
                size INTEGER NOT NULL,
                stored_size INTEGER NOT NULL,
                codec TEXT NOT NULL,
                chunks INTEGER NOT NULL,
                used_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_payloads_used_at
                ON payloads(used_at);
            CREATE TABLE IF NOT EXISTS payload_chunks (
                digest TEXT NOT NULL,
                n INTEGER NOT NULL,
                data BLOB NOT NULL,
                PRIMARY KEY (digest, n)
            );
            CREATE TABLE IF NOT EXISTS payload_holders (
                digest TEXT NOT NULL,
                holder TEXT NOT NULL,
                PRIMARY KEY (digest, holder)
            );
            CREATE INDEX IF NOT EXISTS idx_payload_holders_holder
                ON payload_holders(holder);

            -- Runner heartbeats
            CREATE TABLE IF NOT EXISTS runner_heartbeats (
                runner_id TEXT PRIMARY KEY,
                creation_time TEXT NOT NULL,
                last_heartbeat TEXT NOT NULL,
                can_run_atomic_service INTEGER NOT NULL DEFAULT 0,
                last_service_start TEXT,
                last_service_end TEXT
            );

            -- Invocation retry counters
            CREATE TABLE IF NOT EXISTS retries (
                invocation_id TEXT PRIMARY KEY,
                retry_count INTEGER NOT NULL DEFAULT 0
            );

            -- Retry carries (value handed to the next attempt)
            CREATE TABLE IF NOT EXISTS retry_carries (
                invocation_id TEXT PRIMARY KEY,
                carry TEXT NOT NULL
            );

            -- Trigger conditions
            CREATE TABLE IF NOT EXISTS trg_conditions (
                condition_id TEXT PRIMARY KEY,
                condition_type TEXT NOT NULL DEFAULT '',
                event_code TEXT,
                condition_json TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_trg_cond_type
                ON trg_conditions(condition_type);
            CREATE INDEX IF NOT EXISTS idx_trg_cond_event
                ON trg_conditions(condition_type, event_code);

            -- Trigger definitions
            CREATE TABLE IF NOT EXISTS trg_triggers (
                trigger_id TEXT PRIMARY KEY,
                task_id TEXT NOT NULL,
                logic TEXT NOT NULL,
                argument_template TEXT
            );

            -- Condition-to-trigger mapping (many-to-many)
            CREATE TABLE IF NOT EXISTS trg_condition_triggers (
                condition_id TEXT NOT NULL,
                trigger_id TEXT NOT NULL,
                PRIMARY KEY (condition_id, trigger_id)
            );
            CREATE INDEX IF NOT EXISTS idx_trg_ct_trigger
                ON trg_condition_triggers(trigger_id);

            -- Valid conditions (pending evaluation)
            CREATE TABLE IF NOT EXISTS trg_valid_conditions (
                valid_condition_id TEXT PRIMARY KEY,
                condition_id TEXT NOT NULL,
                context_json TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_trg_vc_condition
                ON trg_valid_conditions(condition_id);

            -- Source task → condition mapping (for fast lookup)
            CREATE TABLE IF NOT EXISTS trg_source_task_conditions (
                task_id TEXT NOT NULL,
                condition_id TEXT NOT NULL,
                PRIMARY KEY (task_id, condition_id)
            );

            -- Cron execution tracking
            CREATE TABLE IF NOT EXISTS trg_cron_executions (
                condition_id TEXT PRIMARY KEY,
                last_execution TEXT NOT NULL
            );

            -- Trigger run claims (dedup)
            CREATE TABLE IF NOT EXISTS trg_trigger_run_claims (
                trigger_run_id TEXT PRIMARY KEY,
                claimed_at TEXT NOT NULL
            );

            -- Durable trigger monitoring records
            CREATE TABLE IF NOT EXISTS trg_events (
                event_id TEXT PRIMARY KEY,
                event_code TEXT NOT NULL,
                event_timestamp TEXT NOT NULL,
                emitted_by_invocation_id TEXT,
                event_json TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_trg_events_code_time
                ON trg_events(event_code, event_timestamp DESC);
            CREATE INDEX IF NOT EXISTS idx_trg_events_emitter
                ON trg_events(emitted_by_invocation_id, event_timestamp DESC);
            CREATE TABLE IF NOT EXISTS trg_trigger_runs (
                trigger_run_id TEXT PRIMARY KEY,
                claimed_at TEXT NOT NULL,
                triggered_invocation_id TEXT,
                run_json TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_trg_runs_claimed
                ON trg_trigger_runs(claimed_at DESC);
            CREATE INDEX IF NOT EXISTS idx_trg_runs_triggered_invocation
                ON trg_trigger_runs(triggered_invocation_id);
            CREATE TABLE IF NOT EXISTS trg_trigger_run_events (
                trigger_run_id TEXT NOT NULL,
                event_id TEXT NOT NULL,
                PRIMARY KEY (trigger_run_id, event_id)
            );
            CREATE INDEX IF NOT EXISTS idx_trg_run_events_event
                ON trg_trigger_run_events(event_id);
            CREATE TABLE IF NOT EXISTS trg_trigger_run_sources (
                trigger_run_id TEXT NOT NULL,
                invocation_id TEXT NOT NULL,
                PRIMARY KEY (trigger_run_id, invocation_id)
            );
            CREATE INDEX IF NOT EXISTS idx_trg_run_sources_invocation
                ON trg_trigger_run_sources(invocation_id);

            -- Workflow runs (discovery + tracking)
            CREATE TABLE IF NOT EXISTS workflow_runs (
                workflow_id TEXT PRIMARY KEY,
                workflow_type TEXT NOT NULL,
                parent_workflow_id TEXT,
                depth INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_workflow_runs_type
                ON workflow_runs(workflow_type);
            CREATE INDEX IF NOT EXISTS idx_workflow_runs_page
                ON workflow_runs(workflow_type, workflow_id);

            -- Workflow key-value data store
            CREATE TABLE IF NOT EXISTS workflow_data (
                workflow_id TEXT NOT NULL,
                data_key TEXT NOT NULL,
                data_value TEXT NOT NULL,
                PRIMARY KEY (workflow_id, data_key)
            );

            -- App info storage (opaque JSON per app_id)
            CREATE TABLE IF NOT EXISTS app_infos (
                app_id TEXT PRIMARY KEY,
                info_json TEXT NOT NULL
            );

            -- Workflow sub-invocation tracking
            CREATE TABLE IF NOT EXISTS workflow_sub_invocations (
                workflow_id TEXT NOT NULL,
                sub_invocation_id TEXT NOT NULL,
                PRIMARY KEY (workflow_id, sub_invocation_id)
            );
            CREATE INDEX IF NOT EXISTS idx_wf_sub_inv_workflow
                ON workflow_sub_invocations(workflow_id);

            -- Runner execution contexts
            CREATE TABLE IF NOT EXISTS runner_contexts (
                runner_id TEXT PRIMARY KEY,
                runner_cls TEXT NOT NULL,
                runner_language TEXT NOT NULL DEFAULT 'rust',
                executor_kind TEXT NOT NULL DEFAULT 'tokio',
                pid INTEGER NOT NULL,
                hostname TEXT NOT NULL,
                thread_id INTEGER NOT NULL,
                started_at TEXT NOT NULL,
                parent_runner_id TEXT,
                parent_runner_cls TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_runner_contexts_parent
                ON runner_contexts(parent_runner_id);

            -- Auto-purge schedule (finished invocations by time)
            CREATE TABLE IF NOT EXISTS auto_purge_schedule (
                invocation_id TEXT PRIMARY KEY,
                scheduled_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_auto_purge_schedule_at
                ON auto_purge_schedule(scheduled_at);
            -- Purge lookups: runner references and sub-invocation links
            CREATE INDEX IF NOT EXISTS idx_history_runner
                ON history(runner_id);
            CREATE INDEX IF NOT EXISTS idx_wf_sub_inv_sub
                ON workflow_sub_invocations(sub_invocation_id);

            -- Index for time-range queries on history (COALESCE for history_timestamp fallback)
            CREATE INDEX IF NOT EXISTS idx_history_timestamp
                ON history(COALESCE(history_timestamp, timestamp));
            ",
        )
        .map_err(|e| RustvelloError::state_backend(format!("schema init failed: {}", e)))?;

        // Migration: add event_code column for existing databases that lack it.
        // ALTER TABLE … ADD COLUMN is a no-op if the column already exists in
        // SQLite (returns error which we ignore).
        let _ = conn.execute_batch("ALTER TABLE trg_conditions ADD COLUMN event_code TEXT");
        let _ = conn.execute_batch(
            "ALTER TABLE runner_contexts ADD COLUMN runner_language TEXT NOT NULL DEFAULT 'rust'",
        );
        let _ = conn.execute_batch(
            "ALTER TABLE runner_contexts ADD COLUMN executor_kind TEXT NOT NULL DEFAULT 'tokio'",
        );
        // Migration: retain task-aware routing for databases created before the
        // queue stored the task ID. Legacy rows remain global and can still be
        // matched through the invocations table.
        let _ = conn.execute_batch("ALTER TABLE broker_queue ADD COLUMN task_id TEXT");
        let _ = conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_broker_queue_task ON broker_queue(task_id, id)",
        );
        let _ = conn.execute_batch("ALTER TABLE invocations ADD COLUMN traceparent TEXT");
        let _ = conn.execute_batch("ALTER TABLE invocations ADD COLUMN tracestate TEXT");
        // Additive: existing invocation/workflow data is never reset.
        let _ = conn.execute_batch("ALTER TABLE invocations ADD COLUMN workflow_parent_id TEXT");
        // Trigger outbox: runs claimed since 0.6.0 record the invocation they
        // will publish; pre-0.6 rows keep NULL and are never re-published.
        let _ = conn
            .execute_batch("ALTER TABLE trg_trigger_runs ADD COLUMN planned_invocation_id TEXT");
        let _ = conn.execute_batch(
            "ALTER TABLE trg_triggers ADD COLUMN skip_if_running INTEGER NOT NULL DEFAULT 0",
        );
        // Consumed conditions stay for a while, so that a report repeated after a
        // crash changes nothing (NULL: not consumed yet).
        let _ =
            conn.execute_batch("ALTER TABLE trg_valid_conditions ADD COLUMN consumed_at INTEGER");
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_trg_vc_open
                 ON trg_valid_conditions(valid_condition_id) WHERE consumed_at IS NULL;
             CREATE INDEX IF NOT EXISTS idx_trg_vc_consumed
                 ON trg_valid_conditions(consumed_at) WHERE consumed_at IS NOT NULL;
             -- What a status change has to report to the triggers, noted before it.
             -- Times are microseconds since the epoch, here and in consumed_at.
             CREATE TABLE IF NOT EXISTS trg_report_notes (
                 note_id TEXT PRIMARY KEY,
                 noted_at INTEGER NOT NULL,
                 note_json TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_trg_report_notes_at
                 ON trg_report_notes(noted_at, note_id);",
        )
        .map_err(|e| RustvelloError::state_backend(format!("schema init failed: {}", e)))?;
        // Rate limits: a queue entry in the line of a key (NULL: none).
        let _ = conn.execute_batch("ALTER TABLE broker_queue ADD COLUMN rate_key TEXT");
        let _ = conn.execute_batch("ALTER TABLE broker_queue ADD COLUMN rate_queue TEXT");
        let _ = conn.execute_batch("ALTER TABLE broker_queue ADD COLUMN rate_since INTEGER");
        conn.execute_batch(RATE_SCHEMA)
            .map_err(|e| RustvelloError::state_backend(format!("schema init failed: {}", e)))?;
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_trg_runs_pending ON trg_trigger_runs(claimed_at)
             WHERE triggered_invocation_id IS NULL AND planned_invocation_id IS NOT NULL",
        )
        .map_err(|e| RustvelloError::state_backend(format!("schema init failed: {}", e)))?;
        conn.execute_batch(crate::state_backend::JOIN_SCHEMA)
            .map_err(|e| RustvelloError::state_backend(format!("schema init failed: {}", e)))?;

        Ok(())
    }
}

pub(crate) fn lock_err(e: impl std::fmt::Display) -> RustvelloError {
    RustvelloError::state_backend(format!("lock poisoned: {}", e))
}

pub(crate) fn sql_err(e: rusqlite::Error) -> RustvelloError {
    RustvelloError::state_backend(format!("SQLite error: {}", e))
}

/// Ids as one parameter for `json_each`.
pub(crate) fn id_list(ids: &[InvocationId]) -> RustvelloResult<String> {
    let ids: Vec<&str> = ids.iter().map(InvocationId::as_str).collect();
    serde_json::to_string(&ids).map_err(|error| RustvelloError::Serialization {
        message: error.to_string(),
    })
}

/// Run a blocking closure on the tokio blocking thread pool.
///
/// All SQLite operations must go through this helper to avoid blocking the
/// tokio worker threads (see NB_10 Finding 3).
pub(crate) async fn blocking<F, T>(f: F) -> RustvelloResult<T>
where
    F: FnOnce() -> RustvelloResult<T> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| RustvelloError::Internal {
            message: format!("spawn_blocking join error: {e}"),
        })?
}

pub(crate) fn parse_status(s: &str) -> RustvelloResult<rustvello_proto::status::InvocationStatus> {
    s.parse::<rustvello_proto::status::InvocationStatus>()
        .map_err(RustvelloError::state_backend)
}

pub(crate) fn parse_timestamp(s: &str) -> RustvelloResult<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::parse_from_rfc3339(s)
        .map(|dt| dt.with_timezone(&chrono::Utc))
        .map_err(|e| RustvelloError::state_backend(format!("invalid timestamp in database: {e}")))
}

/// The statements a connection runs, for tests of their number and query plans.
#[cfg(test)]
pub(crate) mod trace {
    use std::ffi::{c_int, c_uint, c_void, CStr};
    use std::sync::{Arc, Mutex};

    use rusqlite::ffi;

    use super::Database;

    type Statements = Mutex<Vec<String>>;

    pub(crate) struct Trace {
        db: Arc<Database>,
        statements: Box<Statements>,
    }

    impl Trace {
        pub(crate) fn start(db: &Arc<Database>) -> Self {
            let trace = Self {
                db: Arc::clone(db),
                statements: Box::default(),
            };
            let context: *const Statements = &*trace.statements;
            trace.set(Some(record), context.cast_mut().cast());
            trace
        }

        /// The statements run since the start or the last call, in order.
        pub(crate) fn take(&self) -> Vec<String> {
            std::mem::take(&mut self.statements.lock().unwrap())
        }

        #[allow(unsafe_code)]
        fn set(&self, callback: Callback, context: *mut c_void) {
            let conn = self.db.conn.lock().unwrap();
            // SAFETY: the connection is open, and `drop` clears the callback
            // before `context`, the boxed list, is freed.
            let code = unsafe {
                ffi::sqlite3_trace_v2(conn.handle(), ffi::SQLITE_TRACE_STMT, callback, context)
            };
            assert_eq!(code, ffi::SQLITE_OK);
        }
    }

    impl Drop for Trace {
        fn drop(&mut self) {
            self.set(None, std::ptr::null_mut());
        }
    }

    type Callback =
        Option<unsafe extern "C" fn(c_uint, *mut c_void, *mut c_void, *mut c_void) -> c_int>;

    #[allow(unsafe_code)]
    unsafe extern "C" fn record(
        _event: c_uint,
        context: *mut c_void,
        _statement: *mut c_void,
        text: *mut c_void,
    ) -> c_int {
        // SAFETY: `context` is the list of a live `Trace`, and for this event
        // `text` is a C string.
        let (statements, text) = unsafe {
            (
                &*context.cast_const().cast::<Statements>(),
                CStr::from_ptr(text.cast_const().cast()),
            )
        };
        let text = text.to_string_lossy();
        // The start of a trigger is reported as a comment.
        if !text.starts_with("--") {
            if let Ok(mut statements) = statements.lock() {
                statements.push(text.into_owned());
            }
        }
        0
    }

    /// The query plan of a statement, one step per line.
    pub(crate) fn plan(db: &Database, statement: &str) -> Vec<String> {
        let conn = db.conn.lock().unwrap();
        let mut explain = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {statement}"))
            .unwrap();
        let mut rows = explain.raw_query();
        let mut steps = Vec::new();
        while let Some(row) = rows.next().unwrap() {
            steps.push(row.get::<_, String>(3).unwrap());
        }
        steps
    }

    /// Steps of `statements` that read a table or an index from end to end,
    /// but for JSON parameters and subqueries.
    pub(crate) fn full_reads(db: &Database, statements: &[String]) -> Vec<String> {
        statements
            .iter()
            .filter(|statement| !statement.starts_with("BEGIN") && *statement != "COMMIT")
            .flat_map(|statement| plan(db, statement))
            .filter(|step| {
                step.starts_with("SCAN")
                    && !step.contains("VIRTUAL TABLE")
                    && !step.starts_with("SCAN (")
                    && step != "SCAN CONSTANT ROW"
            })
            .collect()
    }
}
