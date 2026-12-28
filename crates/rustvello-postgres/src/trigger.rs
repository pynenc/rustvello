//! PostgreSQL trigger store implementation.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::trigger::{ReportNote, TriggerStore};
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::trigger::{
    ConditionContext, ConditionId, EventQuery, EventRecord, TriggerCondition, TriggerDefinitionDTO,
    TriggerDefinitionId, TriggerLogic, TriggerRunId, TriggerRunQuery, TriggerRunRecord,
    ValidCondition,
};

use crate::db::{pg_err, Database};
use crate::failpoints::boundary;

/// Mark conditions as consumed. The row stays, so recording the id again does nothing.
const CONSUME: &str = "UPDATE trg_valid_conditions SET consumed_at = $2, context_json = ''
     WHERE valid_condition_id = ANY($1) AND consumed_at IS NULL";

/// PostgreSQL-backed trigger store implementation.
pub struct PostgresTriggerStore {
    db: Arc<Database>,
}

impl PostgresTriggerStore {
    pub fn new(db: Arc<Database>) -> Self {
        Self { db }
    }
}

fn parse_logic(s: &str) -> RustvelloResult<TriggerLogic> {
    match s {
        "AND" => Ok(TriggerLogic::And),
        "OR" => Ok(TriggerLogic::Or),
        other => Err(RustvelloError::state_backend(format!(
            "unknown trigger logic value: {other:?}"
        ))),
    }
}

// parse_task_id removed — use TaskId::from_str (via `.parse()`) instead.

/// Return the discriminant tag for a condition variant.
fn condition_type_tag(condition: &TriggerCondition) -> &'static str {
    match condition {
        TriggerCondition::Cron(_) => "Cron",
        TriggerCondition::Status(_) => "Status",
        TriggerCondition::Event(_) => "Event",
        TriggerCondition::Result(_) => "Result",
        TriggerCondition::Exception(_) => "Exception",
        TriggerCondition::Composite(_) => "Composite",
        _ => "Unknown",
    }
}

#[async_trait]
impl TriggerStore for PostgresTriggerStore {
    async fn register_condition(
        &self,
        condition: &TriggerCondition,
    ) -> RustvelloResult<ConditionId> {
        let cond_id = condition.condition_id();
        let json = serde_json::to_string(condition).map_err(|e| RustvelloError::Serialization {
            message: e.to_string(),
        })?;
        let cond_type = condition_type_tag(condition);
        let event_code: Option<&str> = match condition {
            TriggerCondition::Event(evt) => Some(&evt.event_code),
            _ => None,
        };

        let mut client = self.db.conn().await?;
        let tx = client.transaction().await.map_err(pg_err)?;

        tx
            .execute(
                "INSERT INTO trg_conditions (condition_id, condition_type, condition_json, event_code) VALUES ($1, $2, $3, $4)
                 ON CONFLICT (condition_id) DO UPDATE SET condition_type = $2, condition_json = $3, event_code = $4",
                &[&cond_id.as_str(), &cond_type, &json, &event_code],
            )
            .await
            .map_err(pg_err)?;

        // Index by source task IDs
        for task_id in condition.source_task_ids() {
            tx.execute(
                "INSERT INTO trg_source_task_conditions (task_id, condition_id) VALUES ($1, $2)
                     ON CONFLICT DO NOTHING",
                &[&task_id.to_string(), &cond_id.as_str()],
            )
            .await
            .map_err(pg_err)?;
        }

        tx.commit().await.map_err(pg_err)?;

        Ok(cond_id)
    }

    async fn get_condition(&self, id: &ConditionId) -> RustvelloResult<Option<TriggerCondition>> {
        let client = self.db.conn().await?;

        let row = client
            .query_opt(
                "SELECT condition_json FROM trg_conditions WHERE condition_id = $1",
                &[&id.as_str()],
            )
            .await
            .map_err(pg_err)?;

        match row {
            Some(r) => {
                let json: String = r.get(0);
                let cond: TriggerCondition =
                    serde_json::from_str(&json).map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })?;
                Ok(Some(cond))
            }
            None => Ok(None),
        }
    }

    async fn get_conditions_for_task(
        &self,
        task_id: &TaskId,
    ) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        let client = self.db.conn().await?;

        let rows = client
            .query(
                "SELECT c.condition_id, c.condition_json
                 FROM trg_conditions c
                 INNER JOIN trg_source_task_conditions stc ON c.condition_id = stc.condition_id
                 WHERE stc.task_id = $1",
                &[&task_id.to_string()],
            )
            .await
            .map_err(pg_err)?;

        let mut result = Vec::new();
        for row in &rows {
            let id: String = row.get(0);
            let json: String = row.get(1);
            let cond: TriggerCondition =
                serde_json::from_str(&json).map_err(|e| RustvelloError::Serialization {
                    message: e.to_string(),
                })?;
            result.push((ConditionId::from(id), cond));
        }
        Ok(result)
    }

    async fn get_cron_conditions(&self) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        let client = self.db.conn().await?;

        let rows = client
            .query(
                "SELECT condition_id, condition_json FROM trg_conditions WHERE condition_type = 'Cron'",
                &[],
            )
            .await
            .map_err(pg_err)?;

        let mut result = Vec::new();
        for row in &rows {
            let id: String = row.get(0);
            let json: String = row.get(1);
            let cond: TriggerCondition =
                serde_json::from_str(&json).map_err(|e| RustvelloError::Serialization {
                    message: e.to_string(),
                })?;
            result.push((ConditionId::from(id), cond));
        }
        Ok(result)
    }

    async fn get_event_conditions(
        &self,
        event_code: &str,
    ) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        let client = self.db.conn().await?;

        let rows = client
            .query(
                "SELECT condition_id, condition_json FROM trg_conditions \
                 WHERE condition_type = 'Event' AND event_code = $1",
                &[&event_code],
            )
            .await
            .map_err(pg_err)?;

        let mut result = Vec::new();
        for row in &rows {
            let id: String = row.get(0);
            let json: String = row.get(1);
            let cond: TriggerCondition =
                serde_json::from_str(&json).map_err(|e| RustvelloError::Serialization {
                    message: e.to_string(),
                })?;
            result.push((ConditionId::from(id), cond));
        }
        Ok(result)
    }

    async fn register_trigger(&self, trigger: &TriggerDefinitionDTO) -> RustvelloResult<()> {
        let mut client = self.db.conn().await?;
        let tx = client.transaction().await.map_err(pg_err)?;
        let arg_tmpl = trigger.argument_template.as_ref().map(ToString::to_string);

        tx
            .execute(
                "INSERT INTO trg_triggers (trigger_id, task_id, logic, argument_template, skip_if_running) VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (trigger_id) DO UPDATE SET task_id = $2, logic = $3, argument_template = $4, skip_if_running = $5",
                &[
                    &trigger.trigger_id.as_str(),
                    &trigger.task_id.to_string(),
                    &trigger.logic.to_string(),
                    &arg_tmpl as &(dyn tokio_postgres::types::ToSql + Sync),
                    &trigger.skip_if_running,
                ],
            )
            .await
            .map_err(pg_err)?;

        // Insert condition mappings
        for cid in &trigger.condition_ids {
            tx.execute(
                "INSERT INTO trg_condition_triggers (condition_id, trigger_id) VALUES ($1, $2)
                     ON CONFLICT DO NOTHING",
                &[&cid.as_str(), &trigger.trigger_id.as_str()],
            )
            .await
            .map_err(pg_err)?;
        }

        tx.commit().await.map_err(pg_err)?;
        Ok(())
    }

    async fn get_trigger(
        &self,
        id: &TriggerDefinitionId,
    ) -> RustvelloResult<Option<TriggerDefinitionDTO>> {
        let client = self.db.conn().await?;

        let row = client
            .query_opt(
                "SELECT task_id, logic, argument_template, skip_if_running FROM trg_triggers WHERE trigger_id = $1",
                &[&id.as_str()],
            )
            .await
            .map_err(pg_err)?;

        match row {
            Some(r) => {
                let task_id_str: String = r.get(0);
                let logic_str: String = r.get(1);
                let arg_tmpl: Option<String> = r.get(2);
                let skip_if_running: bool = r.get(3);

                let task_id: TaskId = task_id_str.parse().map_err(|e| {
                    RustvelloError::state_backend(format!("invalid task_id in database: {e}"))
                })?;
                let logic = parse_logic(&logic_str)?;
                let argument_template = arg_tmpl
                    .map(|s| serde_json::from_str(&s))
                    .transpose()
                    .map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })?;

                let condition_ids = self
                    .get_condition_ids_for_trigger(&client, id.as_str())
                    .await?;

                Ok(Some(TriggerDefinitionDTO {
                    trigger_id: id.clone(),
                    task_id,
                    condition_ids,
                    logic,
                    argument_template,
                    skip_if_running,
                }))
            }
            None => Ok(None),
        }
    }

    async fn get_triggers_for_condition(
        &self,
        cond_id: &ConditionId,
    ) -> RustvelloResult<Vec<TriggerDefinitionDTO>> {
        let client = self.db.conn().await?;

        let rows = client
            .query(
                "SELECT t.trigger_id, t.task_id, t.logic, t.argument_template, t.skip_if_running
                 FROM trg_triggers t
                 INNER JOIN trg_condition_triggers ct ON t.trigger_id = ct.trigger_id
                 WHERE ct.condition_id = $1",
                &[&cond_id.as_str()],
            )
            .await
            .map_err(pg_err)?;

        // Collect trigger IDs for batch condition lookup
        let trigger_ids: Vec<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
        let mut cond_map = self
            .get_condition_ids_for_triggers(&client, &trigger_ids)
            .await?;

        let mut result = Vec::new();
        for row in &rows {
            let trigger_id: String = row.get(0);
            let task_id_str: String = row.get(1);
            let logic_str: String = row.get(2);
            let arg_tmpl: Option<String> = row.get(3);
            let skip_if_running: bool = row.get(4);

            let task_id: TaskId = task_id_str.parse().map_err(|e| {
                RustvelloError::state_backend(format!("invalid task_id in database: {e}"))
            })?;
            let logic = parse_logic(&logic_str)?;
            let argument_template = arg_tmpl
                .map(|s| serde_json::from_str(&s))
                .transpose()
                .map_err(|e| RustvelloError::Serialization {
                    message: e.to_string(),
                })?;
            let condition_ids = cond_map.remove(&trigger_id).unwrap_or_default();

            result.push(TriggerDefinitionDTO {
                trigger_id: TriggerDefinitionId::from(trigger_id),
                task_id,
                condition_ids,
                logic,
                argument_template,
                skip_if_running,
            });
        }
        Ok(result)
    }

    async fn remove_triggers_for_task(&self, task_id: &TaskId) -> RustvelloResult<u32> {
        let client = self.db.conn().await?;
        let task_str = task_id.to_string();

        // Batch delete condition mappings via subquery
        client
            .execute(
                "DELETE FROM trg_condition_triggers WHERE trigger_id IN \
                 (SELECT trigger_id FROM trg_triggers WHERE task_id = $1)",
                &[&task_str],
            )
            .await
            .map_err(pg_err)?;

        // Batch delete triggers
        let deleted = client
            .execute("DELETE FROM trg_triggers WHERE task_id = $1", &[&task_str])
            .await
            .map_err(pg_err)?;

        Ok(u32::try_from(deleted).unwrap_or(u32::MAX))
    }

    async fn record_valid_condition(&self, vc: &ValidCondition) -> RustvelloResult<()> {
        let context_json =
            serde_json::to_string(&vc.context).map_err(|e| RustvelloError::Serialization {
                message: e.to_string(),
            })?;

        let client = self.db.conn().await?;
        client
            .execute(
                "INSERT INTO trg_valid_conditions (valid_condition_id, condition_id, context_json) VALUES ($1, $2, $3)
                 ON CONFLICT (valid_condition_id) DO NOTHING",
                &[&vc.valid_condition_id, &vc.condition_id.as_str(), &context_json],
            )
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn get_valid_conditions(&self) -> RustvelloResult<Vec<ValidCondition>> {
        let client = self.db.conn().await?;

        let rows = client
            .query(
                "SELECT valid_condition_id, condition_id, context_json FROM trg_valid_conditions
                 WHERE consumed_at IS NULL",
                &[],
            )
            .await
            .map_err(pg_err)?;

        let mut result = Vec::new();
        for row in &rows {
            let vc_id: String = row.get(0);
            let cond_id: String = row.get(1);
            let ctx_json: String = row.get(2);
            let context: ConditionContext =
                serde_json::from_str(&ctx_json).map_err(|e| RustvelloError::Serialization {
                    message: e.to_string(),
                })?;
            result.push(ValidCondition {
                valid_condition_id: vc_id,
                condition_id: ConditionId::from(cond_id),
                context,
            });
        }
        Ok(result)
    }

    async fn clear_valid_conditions(&self, ids: &[String]) -> RustvelloResult<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let client = self.db.conn().await?;
        client
            .execute(CONSUME, &[&ids, &Utc::now()])
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn forget_consumed_conditions(
        &self,
        consumed_before: DateTime<Utc>,
    ) -> RustvelloResult<u64> {
        let client = self.db.conn().await?;
        let forgotten = client
            .execute(
                "DELETE FROM trg_valid_conditions
                 WHERE consumed_at IS NOT NULL AND consumed_at < $1",
                &[&consumed_before],
            )
            .await
            .map_err(pg_err)?;
        Ok(forgotten)
    }

    async fn note_report(&self, note: &ReportNote) -> RustvelloResult<()> {
        let json = serde_json::to_string(note).map_err(|e| RustvelloError::Serialization {
            message: e.to_string(),
        })?;
        let client = self.db.conn().await?;
        client
            .execute(
                "INSERT INTO trg_report_notes (note_id, noted_at, note_json) VALUES ($1, $2, $3)
                 ON CONFLICT (note_id) DO NOTHING",
                &[&note.note_id, &note.noted_at, &json],
            )
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn clear_report(&self, note_id: &str) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        client
            .execute(
                "DELETE FROM trg_report_notes WHERE note_id = $1",
                &[&note_id],
            )
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn open_reports(
        &self,
        noted_before: DateTime<Utc>,
        skip: usize,
        limit: usize,
    ) -> RustvelloResult<Vec<ReportNote>> {
        let skip = i64::try_from(skip).unwrap_or(i64::MAX);
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let client = self.db.conn().await?;
        let rows = client
            .query(
                "SELECT note_json FROM trg_report_notes WHERE noted_at <= $1
                 ORDER BY noted_at, note_id LIMIT $2 OFFSET $3",
                &[&noted_before, &limit, &skip],
            )
            .await
            .map_err(pg_err)?;
        rows.iter()
            .map(|row| {
                serde_json::from_str(row.get::<_, String>(0).as_str()).map_err(|e| {
                    RustvelloError::Serialization {
                        message: e.to_string(),
                    }
                })
            })
            .collect()
    }

    async fn get_last_cron_execution(
        &self,
        cond_id: &ConditionId,
    ) -> RustvelloResult<Option<DateTime<Utc>>> {
        let client = self.db.conn().await?;

        let row = client
            .query_opt(
                "SELECT last_execution FROM trg_cron_executions WHERE condition_id = $1",
                &[&cond_id.as_str()],
            )
            .await
            .map_err(pg_err)?;

        Ok(row.map(|r| r.get::<_, DateTime<Utc>>(0)))
    }

    async fn store_cron_execution(
        &self,
        cond_id: &ConditionId,
        time: DateTime<Utc>,
        expected_last: Option<DateTime<Utc>>,
    ) -> RustvelloResult<bool> {
        let client = self.db.conn().await?;

        let changed = match expected_last {
            None => {
                // Only insert if no existing row
                client
                    .execute(
                        "INSERT INTO trg_cron_executions (condition_id, last_execution) VALUES ($1, $2)
                         ON CONFLICT DO NOTHING",
                        &[&cond_id.as_str(), &time],
                    )
                    .await
                    .map_err(pg_err)?
            }
            Some(expected) => client
                .execute(
                    "UPDATE trg_cron_executions SET last_execution = $1
                         WHERE condition_id = $2 AND last_execution = $3",
                    &[&time, &cond_id.as_str(), &expected],
                )
                .await
                .map_err(pg_err)?,
        };

        Ok(changed > 0)
    }

    async fn claim_trigger_run(&self, run_id: &TriggerRunId) -> RustvelloResult<bool> {
        let client = self.db.conn().await?;
        let now = Utc::now();

        let changed = client
            .execute(
                "INSERT INTO trg_trigger_run_claims (trigger_run_id, claimed_at) VALUES ($1, $2)
                 ON CONFLICT DO NOTHING",
                &[&run_id.as_str(), &now],
            )
            .await
            .map_err(pg_err)?;

        Ok(changed > 0)
    }

    async fn store_event(&self, event: &EventRecord) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        let json = serde_json::to_string(event).map_err(|e| RustvelloError::Serialization {
            message: e.to_string(),
        })?;
        client
            .execute(
                "INSERT INTO trg_events
                 (event_id, event_code, event_timestamp, emitted_by_invocation_id, event_json)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (event_id) DO UPDATE SET event_code = $2,
                   event_timestamp = $3, emitted_by_invocation_id = $4, event_json = $5",
                &[
                    &event.event_id,
                    &event.event_code,
                    &event.timestamp,
                    &event
                        .emitted_by_invocation_id
                        .as_ref()
                        .map(ToString::to_string),
                    &json,
                ],
            )
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn get_event(&self, event_id: &str) -> RustvelloResult<Option<EventRecord>> {
        let client = self.db.conn().await?;
        let row = client
            .query_opt(
                "SELECT event_json FROM trg_events WHERE event_id = $1",
                &[&event_id],
            )
            .await
            .map_err(pg_err)?;
        row.map(|value| {
            serde_json::from_str(value.get::<_, String>(0).as_str()).map_err(|e| {
                RustvelloError::Serialization {
                    message: e.to_string(),
                }
            })
        })
        .transpose()
    }

    async fn get_events(&self, query: &EventQuery) -> RustvelloResult<Vec<EventRecord>> {
        let client = self.db.conn().await?;
        let rows = client
            .query("SELECT event_json FROM trg_events", &[])
            .await
            .map_err(pg_err)?;
        let mut events = Vec::new();
        for row in rows {
            let event: EventRecord = serde_json::from_str(row.get::<_, String>(0).as_str())
                .map_err(|e| RustvelloError::Serialization {
                    message: e.to_string(),
                })?;
            if query
                .event_code
                .as_ref()
                .is_some_and(|code| code != &event.event_code)
                || query
                    .emitted_by_invocation_id
                    .as_ref()
                    .is_some_and(|id| event.emitted_by_invocation_id.as_ref() != Some(id))
                || query.start.is_some_and(|start| event.timestamp < start)
                || query.end.is_some_and(|end| event.timestamp > end)
                || query
                    .matched
                    .is_some_and(|matched| event.is_matched() != matched)
                || query
                    .triggered
                    .is_some_and(|triggered| event.is_triggered() != triggered)
            {
                continue;
            }
            events.push(event);
        }
        events.sort_by_key(|left| std::cmp::Reverse(left.timestamp));
        if let Some(offset) = query.offset {
            events = events.into_iter().skip(offset).collect();
        }
        if let Some(limit) = query.limit {
            events.truncate(limit);
        }
        Ok(events)
    }

    async fn store_trigger_run(&self, run: &TriggerRunRecord) -> RustvelloResult<()> {
        let mut client = self.db.conn().await?;
        let transaction = client.transaction().await.map_err(pg_err)?;
        write_trigger_run(&transaction, run).await?;
        transaction.commit().await.map_err(pg_err)?;
        Ok(())
    }

    async fn claim_trigger_runs_with_records(
        &self,
        records: &[TriggerRunRecord],
        consumed: &[String],
    ) -> RustvelloResult<Vec<bool>> {
        let mut client = self.db.conn().await?;
        let transaction = client.transaction().await.map_err(pg_err)?;
        let now = Utc::now();
        let mut claimed = Vec::with_capacity(records.len());
        for record in records {
            let run_id = record.trigger_run_id.as_str();
            let first = transaction
                .execute(
                    "INSERT INTO trg_trigger_run_claims (trigger_run_id, claimed_at) VALUES ($1, $2)
                     ON CONFLICT DO NOTHING",
                    &[&run_id, &now],
                )
                .await
                .map_err(pg_err)?
                > 0;
            let recorded = transaction
                .query_opt(
                    "SELECT 1 FROM trg_trigger_runs WHERE trigger_run_id = $1",
                    &[&run_id],
                )
                .await
                .map_err(pg_err)?
                .is_some();
            if first || !recorded {
                write_trigger_run(&transaction, record).await?;
            }
            claimed.push(first);
        }
        if !consumed.is_empty() {
            transaction
                .execute(CONSUME, &[&consumed, &now])
                .await
                .map_err(pg_err)?;
        }
        let subject = records
            .first()
            .map_or("", |record| record.trigger_run_id.as_str());
        boundary("trigger.claim.before_commit", subject).await?;
        transaction.commit().await.map_err(pg_err)?;
        boundary("trigger.claim.after_commit", subject).await?;
        Ok(claimed)
    }

    fn atomic_trigger_claims(&self) -> bool {
        true
    }

    async fn get_pending_trigger_runs(
        &self,
        limit: usize,
    ) -> RustvelloResult<Vec<TriggerRunRecord>> {
        let client = self.db.conn().await?;
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows = client
            .query(
                "SELECT run_json FROM trg_trigger_runs
                 WHERE triggered_invocation_id IS NULL AND planned_invocation_id IS NOT NULL
                 ORDER BY claimed_at ASC LIMIT $1",
                &[&limit],
            )
            .await
            .map_err(pg_err)?;
        rows.iter()
            .map(|row| {
                serde_json::from_str(row.get::<_, String>(0).as_str()).map_err(|e| {
                    RustvelloError::Serialization {
                        message: e.to_string(),
                    }
                })
            })
            .collect()
    }

    async fn get_trigger_run(
        &self,
        run_id: &TriggerRunId,
    ) -> RustvelloResult<Option<TriggerRunRecord>> {
        let client = self.db.conn().await?;
        let row = client
            .query_opt(
                "SELECT run_json FROM trg_trigger_runs WHERE trigger_run_id = $1",
                &[&run_id.as_str()],
            )
            .await
            .map_err(pg_err)?;
        row.map(|value| {
            serde_json::from_str(value.get::<_, String>(0).as_str()).map_err(|e| {
                RustvelloError::Serialization {
                    message: e.to_string(),
                }
            })
        })
        .transpose()
    }

    async fn get_trigger_runs(
        &self,
        query: &TriggerRunQuery,
    ) -> RustvelloResult<Vec<TriggerRunRecord>> {
        let client = self.db.conn().await?;
        let rows = client
            .query("SELECT run_json FROM trg_trigger_runs", &[])
            .await
            .map_err(pg_err)?;
        let mut runs = Vec::new();
        for row in rows {
            let run: TriggerRunRecord = serde_json::from_str(row.get::<_, String>(0).as_str())
                .map_err(|e| RustvelloError::Serialization {
                    message: e.to_string(),
                })?;
            if query
                .event_id
                .as_ref()
                .is_some_and(|event_id| !run.event_ids().contains(&event_id.as_str()))
                || query
                    .source_invocation_id
                    .as_ref()
                    .is_some_and(|invocation_id| {
                        !run.source_invocation_ids().contains(&invocation_id)
                    })
                || query
                    .triggered_invocation_id
                    .as_ref()
                    .is_some_and(|invocation_id| {
                        run.triggered_invocation_id.as_ref() != Some(invocation_id)
                    })
                || query.start.is_some_and(|start| run.claimed_at < start)
                || query.end.is_some_and(|end| run.claimed_at > end)
            {
                continue;
            }
            runs.push(run);
        }
        runs.sort_by_key(|left| std::cmp::Reverse(left.claimed_at));
        if let Some(limit) = query.limit {
            runs.truncate(limit);
        }
        Ok(runs)
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let client = self.db.conn().await?;
        client
            .batch_execute(
                "DELETE FROM trg_trigger_run_sources;
                 DELETE FROM trg_trigger_run_events;
                 DELETE FROM trg_trigger_runs;
                 DELETE FROM trg_events;
                 DELETE FROM trg_trigger_run_claims;
                 DELETE FROM trg_cron_executions;
                 DELETE FROM trg_valid_conditions;
                 DELETE FROM trg_report_notes;
                 DELETE FROM trg_source_task_conditions;
                 DELETE FROM trg_condition_triggers;
                 DELETE FROM trg_triggers;
                 DELETE FROM trg_conditions;",
            )
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn get_all_conditions(&self) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        let client = self.db.conn().await?;

        let rows = client
            .query(
                "SELECT condition_id, condition_json FROM trg_conditions",
                &[],
            )
            .await
            .map_err(pg_err)?;

        let mut result = Vec::new();
        for row in &rows {
            let id: String = row.get(0);
            let json: String = row.get(1);
            let cond: TriggerCondition =
                serde_json::from_str(&json).map_err(|e| RustvelloError::Serialization {
                    message: e.to_string(),
                })?;
            result.push((ConditionId::from(id), cond));
        }
        Ok(result)
    }
}

// Helper methods
impl PostgresTriggerStore {
    async fn get_condition_ids_for_trigger(
        &self,
        client: &crate::bounded::Client,
        trigger_id: &str,
    ) -> RustvelloResult<Vec<ConditionId>> {
        let rows = client
            .query(
                "SELECT condition_id FROM trg_condition_triggers WHERE trigger_id = $1",
                &[&trigger_id],
            )
            .await
            .map_err(pg_err)?;

        Ok(rows
            .iter()
            .map(|r| ConditionId::from(r.get::<_, String>(0)))
            .collect())
    }

    /// Batch-fetch condition IDs for multiple triggers in a single query.
    async fn get_condition_ids_for_triggers(
        &self,
        client: &crate::bounded::Client,
        trigger_ids: &[String],
    ) -> RustvelloResult<HashMap<String, Vec<ConditionId>>> {
        if trigger_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let rows = client
            .query(
                "SELECT trigger_id, condition_id FROM trg_condition_triggers \
                 WHERE trigger_id = ANY($1)",
                &[&trigger_ids],
            )
            .await
            .map_err(pg_err)?;

        let mut map: HashMap<String, Vec<ConditionId>> = HashMap::new();
        for row in &rows {
            let tid: String = row.get(0);
            let cid: String = row.get(1);
            map.entry(tid).or_default().push(ConditionId::from(cid));
        }
        Ok(map)
    }
}

/// Upsert one run record and its lookup rows inside the caller's transaction.
async fn write_trigger_run(
    transaction: &crate::bounded::Transaction<'_>,
    run: &TriggerRunRecord,
) -> RustvelloResult<()> {
    let json = serde_json::to_string(run).map_err(|e| RustvelloError::Serialization {
        message: e.to_string(),
    })?;
    transaction
        .execute(
            "INSERT INTO trg_trigger_runs
             (trigger_run_id, claimed_at, triggered_invocation_id, planned_invocation_id, run_json)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (trigger_run_id) DO UPDATE SET claimed_at = $2,
               triggered_invocation_id = $3, planned_invocation_id = $4, run_json = $5",
            &[
                &run.trigger_run_id.as_str(),
                &run.claimed_at,
                &run.triggered_invocation_id
                    .as_ref()
                    .map(ToString::to_string),
                &run.planned_invocation_id.as_ref().map(ToString::to_string),
                &json,
            ],
        )
        .await
        .map_err(pg_err)?;
    transaction
        .execute(
            "DELETE FROM trg_trigger_run_events WHERE trigger_run_id = $1",
            &[&run.trigger_run_id.as_str()],
        )
        .await
        .map_err(pg_err)?;
    transaction
        .execute(
            "DELETE FROM trg_trigger_run_sources WHERE trigger_run_id = $1",
            &[&run.trigger_run_id.as_str()],
        )
        .await
        .map_err(pg_err)?;
    for event_id in run.event_ids() {
        transaction
            .execute(
                "INSERT INTO trg_trigger_run_events (trigger_run_id, event_id)
                 VALUES ($1, $2) ON CONFLICT DO NOTHING",
                &[&run.trigger_run_id.as_str(), &event_id],
            )
            .await
            .map_err(pg_err)?;
    }
    for invocation_id in run.source_invocation_ids() {
        transaction
            .execute(
                "INSERT INTO trg_trigger_run_sources (trigger_run_id, invocation_id)
                 VALUES ($1, $2) ON CONFLICT DO NOTHING",
                &[&run.trigger_run_id.as_str(), &invocation_id.to_string()],
            )
            .await
            .map_err(pg_err)?;
    }
    Ok(())
}
