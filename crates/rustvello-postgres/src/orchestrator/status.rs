//! PostgreSQL-backed [`OrchestratorStatus`] implementation.

use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::{require_not_started, OrchestratorStatus};
use rustvello_proto::call::CallDTO;
use rustvello_proto::identifiers::{InvocationId, RunnerId};
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

use super::{rate, PostgresOrchestrator};
use crate::db::{parse_status, pg_err};
use crate::runs;

/// PURGE RECORDS (control, PostgreSQL): every table holding one invocation's
/// control records, as `(table, invocation column)`. Deleted in this order in
/// one transaction; the purge-schedule entry is last. The queue entry goes first,
/// and takes the run out of the line of its rate limit.
const CONTROL_RECORDS: &[(&str, &str)] = &[
    ("submission_publications", "invocation_id"),
    ("cc_arg_pairs", "invocation_id"),
    ("parked_invocations", "invocation_id"),
    ("waiting_for", "waiter_id"),
    ("waiting_for", "waited_on_id"),
    ("retries", "invocation_id"),
    ("status_records", "invocation_id"),
    ("invocations", "invocation_id"),
    ("auto_purge_schedule", "invocation_id"),
];

/// The pauses of [`OrchestratorStatus::wait_for_end`] between two looks.
const FIRST_PAUSE: Duration = Duration::from_millis(50);
const LONGEST_PAUSE: Duration = Duration::from_secs(1);

impl PostgresOrchestrator {
    /// The checked status change; `not_started` as in `claim_not_started`.
    async fn change_status(
        &self,
        invocation_id: &InvocationId,
        status: InvocationStatus,
        runner_id: Option<&RunnerId>,
        not_started: bool,
    ) -> RustvelloResult<InvocationStatusRecord> {
        use rustvello_proto::status::status_record_transition;

        let mut client = self.db.conn().await?;

        // Use a transaction to atomically check-and-set status.
        let tx = client.transaction().await.map_err(pg_err)?;

        let row = tx
            .query_opt(
                "SELECT status, runner_id, timestamp FROM status_records WHERE invocation_id = $1 FOR UPDATE",
                &[&invocation_id.as_str()],
            )
            .await
            .map_err(pg_err)?
            .ok_or_else(|| RustvelloError::InvocationNotFound { invocation_id: invocation_id.clone() })?;

        let current_status_str: String = row.get(0);
        let current_runner_id_str: Option<String> = row.get(1);
        let current_ts: chrono::DateTime<Utc> = row.get(2);
        let current_status = parse_status(&current_status_str)?;
        if not_started {
            require_not_started(invocation_id, current_status)?;
        }
        let current_record = InvocationStatusRecord {
            status: current_status,
            runner_id: current_runner_id_str.map(RunnerId::from_string),
            timestamp: current_ts,
        };

        let new_record = status_record_transition(Some(&current_record), status, runner_id)
            .map_err(|e| {
                rustvello_core::error::status_machine_error_to_rustvello(
                    e,
                    invocation_id,
                    current_status,
                )
            })?;

        let status_str = status.to_string();
        let runner_id_str = new_record
            .runner_id
            .as_ref()
            .map(|r| r.as_str().to_string());

        tx.execute(
            "UPDATE status_records SET status = $1, runner_id = $2, timestamp = $3 WHERE invocation_id = $4",
            &[&status_str, &runner_id_str as &(dyn tokio_postgres::types::ToSql + Sync), &new_record.timestamp, &invocation_id.as_str()],
        )
        .await
        .map_err(pg_err)?;

        tx.execute(
            "UPDATE invocations SET status = $1, updated_at = $2 WHERE invocation_id = $3",
            &[&status_str, &new_record.timestamp, &invocation_id.as_str()],
        )
        .await
        .map_err(pg_err)?;

        tx.commit().await.map_err(pg_err)?;

        Ok(new_record)
    }
}

#[async_trait]
impl OrchestratorStatus for PostgresOrchestrator {
    fn backend_name(&self) -> &'static str {
        "PostgreSQL"
    }

    fn guarantee_profile(&self) -> Option<&'static str> {
        Some("postgres")
    }

    /// Half of the pool: when the server is slow, a heartbeat that waits for a connection
    /// until its time is over makes the others believe that this worker is dead.
    fn room_for_upkeep(&self) -> Option<usize> {
        Some(self.db.options.max_pool_size / 2)
    }

    fn runtime_publication(
        &self,
    ) -> Option<std::sync::Arc<dyn rustvello_core::publication::RuntimePublication>> {
        Some(std::sync::Arc::new(
            crate::publication::PostgresPublication {
                db: std::sync::Arc::clone(&self.db),
            },
        ))
    }

    fn rate_limits(&self) -> Option<std::sync::Arc<dyn rustvello_core::rate::RateLimitStore>> {
        Some(std::sync::Arc::new(rate::PostgresRateLimits {
            db: std::sync::Arc::clone(&self.db),
        }))
    }

    async fn register_invocation(&self, call: &CallDTO) -> RustvelloResult<InvocationId> {
        let invocation_id = InvocationId::new();
        let now = Utc::now();
        let status_str = InvocationStatus::Registered.to_string();
        let task_id_str = call.task_id.to_string();
        let call_id_str = call.call_id.to_string();

        let mut client = self.db.conn().await?;
        let tx = client.transaction().await.map_err(pg_err)?;

        tx.execute(
                "INSERT INTO invocations (invocation_id, task_id, call_id, status, created_at, updated_at)
                 VALUES ($1, $2, $3, $4, $5, $6)",
                &[
                    &invocation_id.as_str(),
                    &task_id_str,
                    &call_id_str,
                    &status_str,
                    &now,
                    &now,
                ],
            )
            .await
            .map_err(pg_err)?;

        tx.execute(
            "INSERT INTO status_records (invocation_id, status, runner_id, timestamp)
                 VALUES ($1, $2, NULL, $3)
                 ON CONFLICT (invocation_id) DO UPDATE SET status = $2, timestamp = $3",
            &[&invocation_id.as_str(), &status_str, &now],
        )
        .await
        .map_err(pg_err)?;

        tx.commit().await.map_err(pg_err)?;

        Ok(invocation_id)
    }

    async fn get_invocation_status(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let client = self.db.conn().await?;

        let row = client
            .query_opt(
                "SELECT status, runner_id, timestamp FROM status_records WHERE invocation_id = $1",
                &[&invocation_id.as_str()],
            )
            .await
            .map_err(pg_err)?
            .ok_or_else(|| RustvelloError::InvocationNotFound {
                invocation_id: invocation_id.clone(),
            })?;

        let status_str: String = row.get(0);
        let runner_id_opt: Option<String> = row.get(1);
        let timestamp: chrono::DateTime<Utc> = row.get(2);

        Ok(InvocationStatusRecord {
            status: parse_status(&status_str)?,
            runner_id: runner_id_opt.map(RunnerId::from_string),
            timestamp,
        })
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

    async fn register_invocation_with_id(
        &self,
        invocation_id: &InvocationId,
        call: &CallDTO,
        runner_id: Option<&RunnerId>,
    ) -> RustvelloResult<InvocationStatusRecord> {
        let now = Utc::now();
        let status = InvocationStatus::Registered;
        let status_str = status.to_string();
        let task_id_str = call.task_id.to_string();
        let call_id_str = call.call_id.to_string();
        let runner_id_str = runner_id.map(|r| r.as_str().to_string());

        let mut client = self.db.conn().await?;
        let tx = client.transaction().await.map_err(pg_err)?;

        tx.execute(
            "INSERT INTO invocations (invocation_id, task_id, call_id, status, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (invocation_id) DO NOTHING",
            &[&invocation_id.as_str(), &task_id_str, &call_id_str, &status_str, &now, &now],
        )
        .await
        .map_err(pg_err)?;

        tx.execute(
            "INSERT INTO status_records (invocation_id, status, runner_id, timestamp)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (invocation_id) DO UPDATE SET status = $2, runner_id = $3, timestamp = $4",
            &[
                &invocation_id.as_str(),
                &status_str,
                &runner_id_str as &(dyn tokio_postgres::types::ToSql + Sync),
                &now,
            ],
        )
        .await
        .map_err(pg_err)?;

        tx.commit().await.map_err(pg_err)?;

        Ok(InvocationStatusRecord {
            status,
            runner_id: runner_id.cloned(),
            timestamp: now,
        })
    }

    async fn increment_invocation_retries(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<u32> {
        let client = self.db.conn().await?;
        let row = client
            .query_one(
                "INSERT INTO retries (invocation_id, count) VALUES ($1, 1)
                 ON CONFLICT (invocation_id) DO UPDATE SET count = retries.count + 1
                 RETURNING count",
                &[&invocation_id.as_str()],
            )
            .await
            .map_err(pg_err)?;
        let count: i32 = row.get(0);
        Ok(u32::try_from(count).unwrap_or(0))
    }

    async fn get_invocation_retries(&self, invocation_id: &InvocationId) -> RustvelloResult<u32> {
        let client = self.db.conn().await?;
        let row = client
            .query_opt(
                "SELECT count FROM retries WHERE invocation_id = $1",
                &[&invocation_id.as_str()],
            )
            .await
            .map_err(pg_err)?;
        Ok(row.map_or(0, |r| u32::try_from(r.get::<_, i32>(0)).unwrap_or(0)))
    }

    async fn remove_invocation(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await.map_err(pg_err)?;
        tx.query_one("SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':submission:' || $1, 0))", &[&invocation_id.as_str()]).await?;
        tx.query_opt(
            "SELECT invocation_id FROM status_records WHERE invocation_id=$1 FOR UPDATE",
            &[&invocation_id.as_str()],
        )
        .await?;
        let mut leaving = rate::Leaving::default();
        leaving.unqueue(&tx, invocation_id.as_str()).await?;
        for (table, column) in CONTROL_RECORDS {
            tx.execute(
                format!("DELETE FROM {table} WHERE {column} = $1").as_str(),
                &[&invocation_id.as_str()],
            )
            .await
            .map_err(pg_err)?;
        }
        leaving.settle(&tx, invocation_id.as_str()).await?;
        tx.commit().await.map_err(pg_err)?;
        Ok(())
    }

    /// Looks again and again. The pause grows with the time that has gone by, so an end is
    /// seen late by a tenth of the wait. A `LISTEN` would need a connection of its own for
    /// every one that waits.
    async fn wait_for_end(&self, ids: &[InvocationId], at_most: Duration) -> RustvelloResult<()> {
        let ids: Vec<String> = ids.iter().map(ToString::to_string).collect();
        let started = Instant::now();
        let mut pause = FIRST_PAUSE;
        while !runs::any_ended(&self.db, &ids).await? {
            let left = at_most.saturating_sub(started.elapsed());
            if left.is_zero() {
                break;
            }
            tokio::time::sleep(pause.min(left)).await;
            pause = (started.elapsed() / 10).clamp(FIRST_PAUSE, LONGEST_PAUSE);
        }
        Ok(())
    }

    async fn ping(&self) -> RustvelloResult<()> {
        self.db.ping().await
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await.map_err(pg_err)?;
        tx.execute("UPDATE submission_publications SET identity_json=''", &[])
            .await?;
        tx.execute("DELETE FROM cc_arg_pairs", &[])
            .await
            .map_err(pg_err)?;
        tx.execute("DELETE FROM parked_invocations", &[]).await?;
        tx.execute("DELETE FROM waiting_for", &[])
            .await
            .map_err(pg_err)?;
        tx.execute("DELETE FROM retries", &[])
            .await
            .map_err(pg_err)?;
        tx.execute("DELETE FROM runner_heartbeats", &[])
            .await
            .map_err(pg_err)?;
        tx.execute("DELETE FROM atomic_service_timeline", &[])
            .await?;
        tx.execute("DELETE FROM auto_purge_schedule", &[])
            .await
            .map_err(pg_err)?;
        tx.execute("DELETE FROM status_records", &[])
            .await
            .map_err(pg_err)?;
        tx.execute("DELETE FROM invocations", &[])
            .await
            .map_err(pg_err)?;
        // After the status rows, see the lock order in `rate`.
        tx.execute("DELETE FROM broker_queue", &[]).await?;
        rate::purge(&tx).await?;
        tx.commit().await.map_err(pg_err)?;
        Ok(())
    }

    async fn schedule_auto_purge(&self, invocation_id: &InvocationId) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        client
            .execute(
                "INSERT INTO auto_purge_schedule (invocation_id, scheduled_at)
                 VALUES ($1, $2)
                 ON CONFLICT (invocation_id) DO UPDATE SET scheduled_at = $2",
                &[&invocation_id.as_str(), &Utc::now()],
            )
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn due_for_purge(
        &self,
        older_than: DateTime<Utc>,
        limit: usize,
    ) -> RustvelloResult<Vec<InvocationId>> {
        let client = self.db.conn().await?;
        let rows = client
            .query(
                "SELECT invocation_id FROM auto_purge_schedule
                 WHERE scheduled_at <= $1 ORDER BY scheduled_at LIMIT $2",
                &[&older_than, &i64::try_from(limit).unwrap_or(i64::MAX)],
            )
            .await
            .map_err(pg_err)?;
        Ok(rows
            .iter()
            .map(|row| InvocationId::from_string(row.get::<_, String>(0)))
            .collect())
    }
}
