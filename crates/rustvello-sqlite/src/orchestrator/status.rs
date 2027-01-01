use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rusqlite::OptionalExtension;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{require_not_started, OrchestratorStatus};
use rustvello_proto::call::CallDTO;
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use crate::db::{blocking, id_list, lock_err, parse_status, parse_timestamp, sql_err};
use crate::runs;

use super::{rate, SqliteOrchestrator};

/// PURGE RECORDS (control, SQLite): every table holding one invocation's
/// control records, as `(table, invocation column)`. Deleted in this order in
/// one transaction; the purge-schedule entry is last.
const CONTROL_RECORDS: &[(&str, &str)] = &[
    ("submission_publications", "invocation_id"),
    ("broker_queue", "invocation_id"),
    ("status_records", "invocation_id"),
    ("cc_arg_pairs", "invocation_id"),
    ("parked_invocations", "invocation_id"),
    ("waiting_for", "waiter_id"),
    ("waiting_for", "waited_on_id"),
    ("retries", "invocation_id"),
    ("invocations", "invocation_id"),
    ("auto_purge_schedule", "invocation_id"),
];

/// The pauses of [`OrchestratorStatus::wait_for_end`] between two looks.
const FIRST_PAUSE: Duration = Duration::from_millis(50);
const LONGEST_PAUSE: Duration = Duration::from_secs(1);

impl SqliteOrchestrator {
    /// The checked status change; `not_started` as in `claim_not_started`.
    async fn change_status(
        &self,
        invocation_id: &InvocationId,
        status: InvocationStatus,
        runner_id: Option<&RunnerId>,
        not_started: bool,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let db = Arc::clone(&self.db);
        let invocation_id = invocation_id.clone();
        let runner_id = runner_id.cloned();
        blocking(move || {

            use rustvello_proto::status::status_record_transition;

            let conn = db.conn.lock().map_err(lock_err)?;

            // Reserve the writer before reading ownership; deferred upgrades can
            // fail with SQLITE_BUSY_SNAPSHOT under independent process claims.
            let tx = rusqlite::Transaction::new_unchecked(
                &conn, rusqlite::TransactionBehavior::Immediate,
            ).map_err(sql_err)?;

            let (current_status_str, current_runner_id_str, current_ts_str): (
                String,
                Option<String>,
                String,
            ) = tx
                .query_row(
                    "SELECT status, runner_id, timestamp FROM status_records WHERE invocation_id = ?1",
                    [invocation_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()
                .map_err(sql_err)?
                .ok_or_else(|| RustvelloError::InvocationNotFound {
                    invocation_id: invocation_id.clone(),
                })?;
            let current_status = parse_status(&current_status_str)?;
            if not_started {
                require_not_started(&invocation_id, current_status)?;
            }
            let current_record = InvocationStatusRecord {
                status: current_status,
                runner_id: current_runner_id_str.map(RunnerId::from_string),
                timestamp: chrono::DateTime::parse_from_rfc3339(&current_ts_str)
                    .map_or_else(|_| Utc::now(), |dt| dt.with_timezone(&Utc)),
            };

            let new_record = status_record_transition(Some(&current_record), status, runner_id.as_ref())
                .map_err(|e| {
                    rustvello_core::error::status_machine_error_to_rustvello(
                        e,
                        &invocation_id,
                        current_status,
                    )
                })?;

            let now_str = new_record.timestamp.to_rfc3339();
            let status_str = status.to_string();
            let runner_id_str = new_record.runner_id.as_ref().map(|r| r.as_str().to_owned());

            tx.execute(
                "UPDATE status_records SET status = ?1, runner_id = ?2, timestamp = ?3 WHERE invocation_id = ?4",
                rusqlite::params![&status_str, &runner_id_str, &now_str, invocation_id.as_str()],
            )
            .map_err(sql_err)?;

            tx.execute(
                "UPDATE invocations SET status = ?1, updated_at = ?2 WHERE invocation_id = ?3",
                rusqlite::params![&status_str, &now_str, invocation_id.as_str()],
            )
            .map_err(sql_err)?;

            if status == InvocationStatus::Pending {
                // Ownership and delivery acknowledgment are one durable commit.
                // The queue deletion trigger also removes each reservation.
                rate::remove_entries(&tx, "invocation_id = ?1", [invocation_id.as_str()])?;
            }

            tx.commit().map_err(sql_err)?;

            Ok(new_record)

        })
        .await
    }
}

#[async_trait]
impl OrchestratorStatus for SqliteOrchestrator {
    fn backend_name(&self) -> &'static str {
        "SQLite"
    }

    fn guarantee_profile(&self) -> Option<&'static str> {
        Some("sqlite")
    }

    fn runtime_publication(
        &self,
    ) -> Option<Arc<dyn rustvello_core::publication::RuntimePublication>> {
        Some(Arc::new(crate::publication::SqlitePublication::new(
            Arc::clone(&self.db),
        )))
    }

    fn rate_limits(&self) -> Option<Arc<dyn rustvello_core::rate::RateLimitStore>> {
        Some(Arc::new(rate::SqliteRateLimits::new(Arc::clone(&self.db))))
    }

    async fn register_invocation(&self, call: &CallDTO) -> RustvelloResult<InvocationId> {
        let invocation_id = InvocationId::new();
        self.register_invocation_with_id(&invocation_id, call, None)
            .await?;
        Ok(invocation_id)
    }

    async fn register_invocation_with_id(
        &self,
        invocation_id: &InvocationId,
        call: &CallDTO,
        runner_id: Option<&RunnerId>,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let db = Arc::clone(&self.db);
        let invocation_id = invocation_id.clone();
        let call = call.clone();
        let runner_id = runner_id.cloned();
        blocking(move || {

            let now = Utc::now();
            let now_str = now.to_rfc3339();
            let status = InvocationStatus::Registered;
            let status_str = status.to_string();
            let task_id_str = call.task_id.to_string();
            let call_id_str = call.call_id.to_string();
            let runner_id_str = runner_id.as_ref().map(|r| r.as_str().to_owned());

            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = conn.unchecked_transaction().map_err(sql_err)?;

            tx.execute(
                "INSERT OR IGNORE INTO invocations (invocation_id, task_id, call_id, status, created_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                rusqlite::params![
                    invocation_id.as_str(),
                    &task_id_str,
                    &call_id_str,
                    &status_str,
                    &now_str,
                    &now_str,
                ],
            )
            .map_err(sql_err)?;

            tx.execute(
                "INSERT OR REPLACE INTO status_records (invocation_id, status, runner_id, timestamp)
                 VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params![invocation_id.as_str(), &status_str, &runner_id_str, &now_str],
            )
            .map_err(sql_err)?;

            tx.commit().map_err(sql_err)?;

            Ok(InvocationStatusRecord {
                status,
                runner_id,
                timestamp: now,
            })

        })
        .await
    }

    async fn increment_invocation_retries(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<u32> {
        let db = Arc::clone(&self.db);
        let invocation_id = invocation_id.clone();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = conn.unchecked_transaction().map_err(sql_err)?;
            tx.execute(
                "INSERT INTO retries (invocation_id, retry_count) VALUES (?1, 1)
                 ON CONFLICT(invocation_id) DO UPDATE SET retry_count = retry_count + 1",
                [invocation_id.as_str()],
            )
            .map_err(sql_err)?;
            let count: u32 = tx
                .query_row(
                    "SELECT retry_count FROM retries WHERE invocation_id = ?1",
                    [invocation_id.as_str()],
                    |row| row.get(0),
                )
                .map_err(sql_err)?;
            tx.commit().map_err(sql_err)?;
            Ok(count)
        })
        .await
    }

    async fn get_invocation_retries(&self, invocation_id: &InvocationId) -> RustvelloResult<u32> {
        let db = Arc::clone(&self.db);
        let invocation_id = invocation_id.clone();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            runs::retries(&conn, invocation_id.as_str())
        })
        .await
    }

    async fn remove_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let invocation_id = invocation_id.clone();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = conn.unchecked_transaction().map_err(sql_err)?;
            for (table, column) in CONTROL_RECORDS {
                let filter = format!("{column} = ?1");
                if *table == "broker_queue" {
                    rate::remove_entries(&tx, &filter, [invocation_id.as_str()])?;
                    continue;
                }
                tx.execute(
                    &format!("DELETE FROM {table} WHERE {filter}"),
                    [invocation_id.as_str()],
                )
                .map_err(sql_err)?;
            }
            tx.commit().map_err(sql_err)?;
            Ok(())
        })
        .await
    }

    async fn get_invocation_status(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let db = Arc::clone(&self.db);
        let invocation_id = invocation_id.clone();
        blocking(move || {

            let conn = db.conn.lock().map_err(lock_err)?;

            let (status_str, runner_id_opt, timestamp_str): (String, Option<String>, String) = conn
                .query_row(
                    "SELECT status, runner_id, timestamp FROM status_records WHERE invocation_id = ?1",
                    [invocation_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()
                .map_err(sql_err)?
                .ok_or_else(|| RustvelloError::InvocationNotFound {
                    invocation_id: invocation_id.clone(),
                })?;

            Ok(InvocationStatusRecord {
                status: parse_status(&status_str)?,
                runner_id: runner_id_opt.map(RunnerId::from_string),
                timestamp: parse_timestamp(&timestamp_str)?,
            })

        })
        .await
    }

    async fn set_invocation_status(
        &self,
        invocation_id: &InvocationId,
        status: InvocationStatus,
        runner_id: Option<&RunnerId>,
    ) -> RustvelloResult<InvocationStatusRecord> {
        self.change_status(invocation_id, status, runner_id, false)
            .await
    }

    async fn claim_not_started(
        &self,
        invocation_id: &InvocationId,
        runner_id: &RunnerId,
    ) -> RustvelloResult<InvocationStatusRecord> {
        self.change_status(
            invocation_id,
            InvocationStatus::Pending,
            Some(runner_id),
            true,
        )
        .await
    }

    /// SQLite tells nobody of a change, so this looks again and again. The pause grows
    /// with the time that has gone by, so an end is seen late by a tenth of the wait.
    async fn wait_for_end(&self, ids: &[InvocationId], at_most: Duration) -> RustvelloResult<()> {
        let ids: Arc<str> = id_list(ids)?.into();
        let started = Instant::now();
        let mut pause = FIRST_PAUSE;
        loop {
            let asked = Arc::clone(&ids);
            let ended = self.db.read(move |conn| runs::any_ended(conn, &asked));
            if ended.await? {
                return Ok(());
            }
            let left = at_most.saturating_sub(started.elapsed());
            if left.is_zero() {
                return Ok(());
            }
            tokio::time::sleep(pause.min(left)).await;
            pause = (started.elapsed() / 10).clamp(FIRST_PAUSE, LONGEST_PAUSE);
        }
    }

    async fn ping(&self) -> RustvelloResult<()> {
        self.db.ping().await
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = conn.unchecked_transaction().map_err(sql_err)?;
            tx.execute_batch(
                "INSERT OR IGNORE INTO submission_publications (invocation_id, identity_json)
                 SELECT invocation_id, '' FROM invocations;
                 UPDATE submission_publications SET identity_json = '';
                 DELETE FROM cc_arg_pairs;
                 DELETE FROM parked_invocations;
                 DELETE FROM waiting_for;
                 DELETE FROM status_records;
                 DELETE FROM retries;
                 DELETE FROM runner_heartbeats;
                 DELETE FROM atomic_service_timeline;
                 DELETE FROM auto_purge_schedule;
                 DELETE FROM broker_queue WHERE rate_key IS NOT NULL;
                 DELETE FROM rate_limits;
                 DELETE FROM rate_starts;
                 DELETE FROM invocations;",
            )
            .map_err(sql_err)?;
            tx.commit().map_err(sql_err)?;
            Ok(())
        })
        .await
    }

    async fn schedule_auto_purge(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let invocation_id = invocation_id.clone();
        blocking(move || {

            let now_str = Utc::now().to_rfc3339();
            let conn = db.conn.lock().map_err(lock_err)?;
            conn.execute(
                "INSERT OR REPLACE INTO auto_purge_schedule (invocation_id, scheduled_at) VALUES (?1, ?2)",
                rusqlite::params![invocation_id.as_str(), &now_str],
            )
            .map_err(sql_err)?;
            Ok(())

        })
        .await
    }

    async fn due_for_purge(
        &self,
        older_than: DateTime<Utc>,
        limit: usize,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let db = Arc::clone(&self.db);
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let mut stmt = conn
                .prepare(
                    "SELECT invocation_id FROM auto_purge_schedule
                     WHERE scheduled_at <= ?1 ORDER BY scheduled_at LIMIT ?2",
                )
                .map_err(sql_err)?;
            let rows = stmt
                .query_map(
                    rusqlite::params![
                        older_than.to_rfc3339(),
                        i64::try_from(limit).unwrap_or(i64::MAX)
                    ],
                    |row| row.get::<_, String>(0),
                )
                .map_err(sql_err)?
                .collect::<Result<Vec<String>, _>>()
                .map_err(sql_err)?;
            Ok(rows.into_iter().map(InvocationId::from_string).collect())
        })
        .await
    }
}
