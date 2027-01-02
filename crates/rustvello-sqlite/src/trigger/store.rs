use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rusqlite::OptionalExtension;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::page::{
    EventCursor, EventFilter, Page, PageSize, TriggerRunCursor, TriggerRunFilter,
};
use rustvello_core::trigger::{ReportNote, TriggerStore};
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::trigger::{
    ConditionId, EventRecord, TriggerCondition, TriggerDefinitionDTO, TriggerDefinitionId,
    TriggerRunId, TriggerRunRecord, ValidCondition,
};

use crate::db::{blocking, id_list, lock_err, sql_err};
use crate::failpoints::boundary;

use super::{
    condition_type_tag, get_condition_ids_for_trigger, lists, parse_logic, SqliteTriggerStore,
};

#[async_trait]
impl TriggerStore for SqliteTriggerStore {
    async fn register_condition(
        &self,
        condition: &TriggerCondition,
    ) -> RustvelloResult<ConditionId> {
        let db = Arc::clone(&self.db);
        let condition = condition.clone();
        blocking(move || {

            let cond_id = condition.condition_id();
            let json = serde_json::to_string(&condition).map_err(|e| RustvelloError::Serialization {
                message: e.to_string(),
            })?;
            let cond_type = condition_type_tag(&condition);
            let event_code = match &condition {
                TriggerCondition::Event(evt) => Some(evt.event_code.clone()),
                _ => None,
            };

            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = conn.unchecked_transaction().map_err(sql_err)?;

            tx.execute(
                "INSERT OR REPLACE INTO trg_conditions (condition_id, condition_type, event_code, condition_json) VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params![cond_id.as_str(), cond_type, &event_code, &json],
            )
            .map_err(sql_err)?;

            for task_id in condition.source_task_ids() {
                tx.execute(
                    "INSERT OR IGNORE INTO trg_source_task_conditions (task_id, condition_id) VALUES (?1, ?2)",
                    rusqlite::params![&task_id.to_string(), cond_id.as_str()],
                )
                .map_err(sql_err)?;
            }

            tx.commit().map_err(sql_err)?;
            Ok(cond_id)

        })
        .await
    }

    async fn get_condition(&self, id: &ConditionId) -> RustvelloResult<Option<TriggerCondition>> {
        let db = Arc::clone(&self.db);
        let id = id.clone();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let mut stmt = conn
                .prepare("SELECT condition_json FROM trg_conditions WHERE condition_id = ?1")
                .map_err(sql_err)?;

            let result = stmt
                .query_row(rusqlite::params![&id.as_str()], |row| {
                    let json: String = row.get(0)?;
                    Ok(json)
                })
                .optional()
                .map_err(sql_err)?;

            match result {
                Some(json) => {
                    let cond: TriggerCondition =
                        serde_json::from_str(&json).map_err(|e| RustvelloError::Serialization {
                            message: e.to_string(),
                        })?;
                    Ok(Some(cond))
                }
                None => Ok(None),
            }
        })
        .await
    }

    async fn get_conditions_for_task(
        &self,
        task_id: &TaskId,
    ) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        let db = Arc::clone(&self.db);
        let task_id = task_id.clone();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let mut stmt = conn
                .prepare(
                    "SELECT c.condition_id, c.condition_json
                     FROM trg_conditions c
                     INNER JOIN trg_source_task_conditions stc ON c.condition_id = stc.condition_id
                     WHERE stc.task_id = ?1",
                )
                .map_err(sql_err)?;

            let rows = stmt
                .query_map(rusqlite::params![&task_id.to_string()], |row| {
                    let id: String = row.get(0)?;
                    let json: String = row.get(1)?;
                    Ok((id, json))
                })
                .map_err(sql_err)?;

            let mut result = Vec::new();
            for row in rows {
                let (id, json) = row.map_err(sql_err)?;
                let cond: TriggerCondition =
                    serde_json::from_str(&json).map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })?;
                result.push((ConditionId::from(id), cond));
            }
            Ok(result)
        })
        .await
    }

    async fn get_cron_conditions(&self) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        let db = Arc::clone(&self.db);
        blocking(move || {

            let conn = db.conn.lock().map_err(lock_err)?;
            let mut stmt = conn
                .prepare("SELECT condition_id, condition_json FROM trg_conditions WHERE condition_type = 'Cron'")
                .map_err(sql_err)?;

            let rows = stmt
                .query_map([], |row| {
                    let id: String = row.get(0)?;
                    let json: String = row.get(1)?;
                    Ok((id, json))
                })
                .map_err(sql_err)?;

            let mut result = Vec::new();
            for row in rows {
                let (id, json) = row.map_err(sql_err)?;
                let cond: TriggerCondition =
                    serde_json::from_str(&json).map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })?;
                result.push((ConditionId::from(id), cond));
            }
            Ok(result)

        })
        .await
    }

    async fn get_event_conditions(
        &self,
        event_code: &str,
    ) -> RustvelloResult<Vec<(ConditionId, TriggerCondition)>> {
        let db = Arc::clone(&self.db);
        let event_code = event_code.to_owned();
        blocking(move || {

            let conn = db.conn.lock().map_err(lock_err)?;
            let mut stmt = conn
                .prepare("SELECT condition_id, condition_json FROM trg_conditions WHERE condition_type = 'Event' AND event_code = ?1")
                .map_err(sql_err)?;

            let rows = stmt
                .query_map(rusqlite::params![event_code], |row| {
                    let id: String = row.get(0)?;
                    let json: String = row.get(1)?;
                    Ok((id, json))
                })
                .map_err(sql_err)?;

            let mut result = Vec::new();
            for row in rows {
                let (id, json) = row.map_err(sql_err)?;
                let cond: TriggerCondition =
                    serde_json::from_str(&json).map_err(|e| RustvelloError::Serialization {
                        message: e.to_string(),
                    })?;
                result.push((ConditionId::from(id), cond));
            }
            Ok(result)

        })
        .await
    }

    async fn register_trigger(&self, trigger: &TriggerDefinitionDTO) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let trigger = trigger.clone();
        blocking(move || {

            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = conn.unchecked_transaction().map_err(sql_err)?;
            let arg_tmpl = trigger.argument_template.as_ref().map(ToString::to_string);

            tx.execute(
                "INSERT OR REPLACE INTO trg_triggers (trigger_id, task_id, logic, argument_template, skip_if_running) VALUES (?1, ?2, ?3, ?4, ?5)",
                rusqlite::params![
                    &trigger.trigger_id.as_str(),
                    &trigger.task_id.to_string(),
                    &trigger.logic.to_string(),
                    &arg_tmpl,
                    trigger.skip_if_running,
                ],
            )
            .map_err(sql_err)?;

            for cid in &trigger.condition_ids {
                tx.execute(
                    "INSERT OR IGNORE INTO trg_condition_triggers (condition_id, trigger_id) VALUES (?1, ?2)",
                    rusqlite::params![cid.as_str(), &trigger.trigger_id.as_str()],
                )
                .map_err(sql_err)?;
            }

            tx.commit().map_err(sql_err)?;
            Ok(())

        })
        .await
    }

    async fn get_trigger(
        &self,
        id: &TriggerDefinitionId,
    ) -> RustvelloResult<Option<TriggerDefinitionDTO>> {
        let db = Arc::clone(&self.db);
        let id = id.clone();
        blocking(move || {

            let conn = db.conn.lock().map_err(lock_err)?;
            let mut stmt = conn
                .prepare(
                    "SELECT task_id, logic, argument_template, skip_if_running FROM trg_triggers WHERE trigger_id = ?1",
                )
                .map_err(sql_err)?;

            let result = stmt
                .query_row(rusqlite::params![&id.as_str()], |row| {
                    let task_id_str: String = row.get(0)?;
                    let logic_str: String = row.get(1)?;
                    let arg_tmpl: Option<String> = row.get(2)?;
                    let skip_if_running: bool = row.get(3)?;
                    Ok((task_id_str, logic_str, arg_tmpl, skip_if_running))
                })
                .optional()
                .map_err(sql_err)?;

            match result {
                Some((task_id_str, logic_str, arg_tmpl, skip_if_running)) => {
                    let task_id: TaskId =
                        task_id_str
                            .parse()
                            .map_err(|e| RustvelloError::state_backend(format!("invalid task_id in database: {e}")))?;
                    let logic = parse_logic(&logic_str)?;
                    let argument_template = arg_tmpl
                        .map(|s| serde_json::from_str(&s))
                        .transpose()
                        .map_err(|e| RustvelloError::Serialization {
                            message: e.to_string(),
                        })?;

                    let condition_ids = get_condition_ids_for_trigger(&conn, id.as_str())?;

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

        })
        .await
    }

    async fn get_triggers_for_condition(
        &self,
        cond_id: &ConditionId,
    ) -> RustvelloResult<Vec<TriggerDefinitionDTO>> {
        let db = Arc::clone(&self.db);
        let cond_id = cond_id.clone();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let mut stmt = conn
                .prepare(
                    "SELECT t.trigger_id, t.task_id, t.logic, t.argument_template, t.skip_if_running
                     FROM trg_triggers t
                     INNER JOIN trg_condition_triggers ct ON t.trigger_id = ct.trigger_id
                     WHERE ct.condition_id = ?1",
                )
                .map_err(sql_err)?;

            let rows = stmt
                .query_map(rusqlite::params![cond_id.as_str()], |row| {
                    let trigger_id: String = row.get(0)?;
                    let task_id_str: String = row.get(1)?;
                    let logic_str: String = row.get(2)?;
                    let arg_tmpl: Option<String> = row.get(3)?;
                    let skip_if_running: bool = row.get(4)?;
                    Ok((
                        trigger_id,
                        task_id_str,
                        logic_str,
                        arg_tmpl,
                        skip_if_running,
                    ))
                })
                .map_err(sql_err)?;

            let mut result = Vec::new();
            for row in rows {
                let (trigger_id, task_id_str, logic_str, arg_tmpl, skip_if_running) =
                    row.map_err(sql_err)?;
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
                let condition_ids = get_condition_ids_for_trigger(&conn, &trigger_id)?;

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
        })
        .await
    }

    async fn remove_triggers_for_task(&self, task_id: &TaskId) -> RustvelloResult<u32> {
        let db = Arc::clone(&self.db);
        let task_id = task_id.clone();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = conn.unchecked_transaction().map_err(sql_err)?;
            let task_str = task_id.to_string();

            // Both write from their start: a read first would fail as "locked" when
            // another process wrote in between.
            tx.execute(
                "DELETE FROM trg_condition_triggers WHERE trigger_id IN
                 (SELECT trigger_id FROM trg_triggers WHERE task_id = ?1)",
                rusqlite::params![&task_str],
            )
            .map_err(sql_err)?;
            let removed = tx
                .execute(
                    "DELETE FROM trg_triggers WHERE task_id = ?1",
                    rusqlite::params![&task_str],
                )
                .map_err(sql_err)?;
            let count = u32::try_from(removed).unwrap_or(u32::MAX);

            tx.commit().map_err(sql_err)?;
            Ok(count)
        })
        .await
    }

    async fn record_valid_condition(&self, vc: &ValidCondition) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let vc = vc.clone();
        blocking(move || {

            let context_json =
                serde_json::to_string(&vc.context).map_err(|e| RustvelloError::Serialization {
                    message: e.to_string(),
                })?;

            let conn = db.conn.lock().map_err(lock_err)?;
            conn.execute(
                "INSERT OR IGNORE INTO trg_valid_conditions (valid_condition_id, condition_id, context_json) VALUES (?1, ?2, ?3)",
                rusqlite::params![&vc.valid_condition_id, &vc.condition_id.as_str(), &context_json],
            )
            .map_err(sql_err)?;
            Ok(())

        })
        .await
    }

    async fn satisfied_conditions(
        &self,
        after: Option<&ConditionId>,
        size: PageSize,
    ) -> RustvelloResult<Page<ConditionId, ConditionId>> {
        let after = after.cloned();
        self.db
            .read(move |conn| lists::satisfied(conn, after.as_ref(), size))
            .await
    }

    async fn valid_conditions(
        &self,
        condition: &ConditionId,
        after: Option<&str>,
        size: PageSize,
    ) -> RustvelloResult<Page<ValidCondition, String>> {
        let (condition, after) = (condition.clone(), after.map(str::to_owned));
        self.db
            .read(move |conn| lists::valid(conn, &condition, after.as_deref(), size))
            .await
    }

    async fn clear_valid_conditions(&self, ids: &[String]) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let ids = ids.to_vec();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            consume(&conn, &ids)
        })
        .await
    }

    async fn forget_consumed_conditions(
        &self,
        consumed_before: DateTime<Utc>,
    ) -> RustvelloResult<u64> {
        let db = Arc::clone(&self.db);
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let forgotten = conn
                .execute(
                    "DELETE FROM trg_valid_conditions
                     WHERE consumed_at IS NOT NULL AND consumed_at < ?1",
                    [consumed_before.timestamp_micros()],
                )
                .map_err(sql_err)?;
            Ok(forgotten as u64)
        })
        .await
    }

    async fn forget_events(&self, before: DateTime<Utc>, limit: usize) -> RustvelloResult<usize> {
        let db = Arc::clone(&self.db);
        blocking(move || {
            let mut conn = db.conn.lock().map_err(lock_err)?;
            let tx = conn.transaction().map_err(sql_err)?;
            let forgotten = forget_events(&tx, before, limit)?;
            tx.commit().map_err(sql_err)?;
            Ok(forgotten)
        })
        .await
    }

    async fn note_report(&self, note: &ReportNote) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let json = serde_json::to_string(note).map_err(|error| RustvelloError::Serialization {
            message: error.to_string(),
        })?;
        let note_id = note.note_id.clone();
        let noted_at = note.noted_at.timestamp_micros();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            conn.execute(
                "INSERT OR REPLACE INTO trg_report_notes (note_id, noted_at, note_json)
                 VALUES (?1, ?2, ?3)",
                rusqlite::params![note_id, noted_at, json],
            )
            .map_err(sql_err)?;
            Ok(())
        })
        .await
    }

    async fn clear_report(&self, note_id: &str) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let note_id = note_id.to_owned();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            conn.execute("DELETE FROM trg_report_notes WHERE note_id = ?1", [note_id])
                .map_err(sql_err)?;
            Ok(())
        })
        .await
    }

    async fn open_reports(
        &self,
        noted_before: DateTime<Utc>,
        skip: usize,
        limit: usize,
    ) -> RustvelloResult<Vec<ReportNote>> {
        let db = Arc::clone(&self.db);
        let skip = i64::try_from(skip).unwrap_or(i64::MAX);
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let mut stmt = conn
                .prepare(
                    "SELECT note_json FROM trg_report_notes WHERE noted_at <= ?1
                     ORDER BY noted_at, note_id LIMIT ?2 OFFSET ?3",
                )
                .map_err(sql_err)?;
            let rows = stmt
                .query_map([noted_before.timestamp_micros(), limit, skip], |row| {
                    row.get::<_, String>(0)
                })
                .map_err(sql_err)?;
            rows.map(|row| {
                let json = row.map_err(sql_err)?;
                serde_json::from_str(&json).map_err(|error| RustvelloError::Serialization {
                    message: error.to_string(),
                })
            })
            .collect()
        })
        .await
    }

    async fn get_last_cron_execution(
        &self,
        cond_id: &ConditionId,
    ) -> RustvelloResult<Option<DateTime<Utc>>> {
        let db = Arc::clone(&self.db);
        let cond_id = cond_id.clone();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let mut stmt = conn
                .prepare("SELECT last_execution FROM trg_cron_executions WHERE condition_id = ?1")
                .map_err(sql_err)?;

            let result = stmt
                .query_row(rusqlite::params![cond_id.as_str()], |row| {
                    let ts: String = row.get(0)?;
                    Ok(ts)
                })
                .optional()
                .map_err(sql_err)?;

            match result {
                Some(ts) => {
                    let dt = DateTime::parse_from_rfc3339(&ts)
                        .map(|dt| dt.with_timezone(&Utc))
                        .map_err(|e| {
                            RustvelloError::state_backend(format!("invalid timestamp: {}", e))
                        })?;
                    Ok(Some(dt))
                }
                None => Ok(None),
            }
        })
        .await
    }

    async fn store_cron_execution(
        &self,
        cond_id: &ConditionId,
        time: DateTime<Utc>,
        expected_last: Option<DateTime<Utc>>,
    ) -> RustvelloResult<bool> {
        let db = Arc::clone(&self.db);
        let cond_id = cond_id.clone();
        blocking(move || {

            let conn = db.conn.lock().map_err(lock_err)?;
            let time_str = time.to_rfc3339();

            let changed = match expected_last {
                None => {
                    conn.execute(
                        "INSERT OR IGNORE INTO trg_cron_executions (condition_id, last_execution) VALUES (?1, ?2)",
                        rusqlite::params![cond_id.as_str(), &time_str],
                    )
                    .map_err(sql_err)?
                }
                Some(expected) => {
                    let expected_str = expected.to_rfc3339();
                    conn.execute(
                        "UPDATE trg_cron_executions SET last_execution = ?1 WHERE condition_id = ?2 AND last_execution = ?3",
                        rusqlite::params![&time_str, cond_id.as_str(), &expected_str],
                    )
                    .map_err(sql_err)?
                }
            };

            Ok(changed > 0)

        })
        .await
    }

    async fn claim_trigger_run(&self, run_id: &TriggerRunId) -> RustvelloResult<bool> {
        let db = Arc::clone(&self.db);
        let run_id = run_id.clone();
        blocking(move || {

            let conn = db.conn.lock().map_err(lock_err)?;
            let now = Utc::now().to_rfc3339();

            let changed = conn
                .execute(
                    "INSERT OR IGNORE INTO trg_trigger_run_claims (trigger_run_id, claimed_at) VALUES (?1, ?2)",
                    rusqlite::params![run_id.as_str(), &now],
                )
                .map_err(sql_err)?;

            Ok(changed > 0)

        })
        .await
    }

    async fn store_event(&self, event: &EventRecord) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let event = event.clone();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let json =
                serde_json::to_string(&event).map_err(|error| RustvelloError::Serialization {
                    message: error.to_string(),
                })?;
            conn.execute(
                "INSERT OR REPLACE INTO trg_events
                 (event_id, event_code, event_timestamp, emitted_by_invocation_id, event_json,
                  matched, triggered)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                rusqlite::params![
                    event.event_id,
                    event.event_code,
                    event.timestamp.to_rfc3339(),
                    event
                        .emitted_by_invocation_id
                        .as_ref()
                        .map(ToString::to_string),
                    json,
                    event.is_matched(),
                    event.is_triggered(),
                ],
            )
            .map_err(sql_err)?;
            Ok(())
        })
        .await
    }

    async fn list_events(
        &self,
        filter: &EventFilter,
        after: Option<&EventCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<EventRecord, EventCursor>> {
        let (filter, after) = (filter.clone(), after.cloned());
        self.db
            .read(move |conn| lists::events(conn, &filter, after.as_ref(), size))
            .await
    }

    async fn list_trigger_runs(
        &self,
        filter: &TriggerRunFilter,
        after: Option<&TriggerRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<TriggerRunRecord, TriggerRunCursor>> {
        let (filter, after) = (filter.clone(), after.cloned());
        self.db
            .read(move |conn| lists::trigger_runs(conn, &filter, after.as_ref(), size))
            .await
    }

    async fn ping(&self) -> RustvelloResult<()> {
        self.db.ping().await
    }

    async fn get_event(&self, event_id: &str) -> RustvelloResult<Option<EventRecord>> {
        let db = Arc::clone(&self.db);
        let event_id = event_id.to_owned();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let json: Option<String> = conn
                .query_row(
                    "SELECT event_json FROM trg_events WHERE event_id = ?1",
                    rusqlite::params![event_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_err)?;
            json.map(|value| {
                serde_json::from_str(&value).map_err(|error| RustvelloError::Serialization {
                    message: error.to_string(),
                })
            })
            .transpose()
        })
        .await
    }

    async fn store_trigger_run(&self, run: &TriggerRunRecord) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let run = run.clone();
        blocking(move || {
            let mut conn = db.conn.lock().map_err(lock_err)?;
            let transaction = conn.transaction().map_err(sql_err)?;
            write_trigger_run(&transaction, &run)?;
            transaction.commit().map_err(sql_err)?;
            Ok(())
        })
        .await
    }

    async fn claim_trigger_runs_with_records(
        &self,
        records: &[TriggerRunRecord],
        consumed: &[String],
    ) -> RustvelloResult<Vec<bool>> {
        let db = Arc::clone(&self.db);
        let records = records.to_vec();
        let consumed = consumed.to_vec();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let tx = rusqlite::Transaction::new_unchecked(
                &conn,
                rusqlite::TransactionBehavior::Immediate,
            )
            .map_err(sql_err)?;
            let now = Utc::now().to_rfc3339();
            let mut claimed = Vec::with_capacity(records.len());
            for record in &records {
                let run_id = record.trigger_run_id.as_str();
                let first = tx
                    .execute(
                        "INSERT OR IGNORE INTO trg_trigger_run_claims (trigger_run_id, claimed_at) VALUES (?1, ?2)",
                        rusqlite::params![run_id, now],
                    )
                    .map_err(sql_err)?
                    > 0;
                let recorded: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM trg_trigger_runs WHERE trigger_run_id = ?1)",
                        [run_id],
                        |row| row.get(0),
                    )
                    .map_err(sql_err)?;
                if first || !recorded {
                    write_trigger_run(&tx, record)?;
                }
                claimed.push(first);
            }
            consume(&tx, &consumed)?;
            let subject = records
                .first()
                .map_or("", |record| record.trigger_run_id.as_str());
            boundary("trigger.claim.before_commit", subject)?;
            tx.commit().map_err(sql_err)?;
            boundary("trigger.claim.after_commit", subject)?;
            Ok(claimed)
        })
        .await
    }

    fn atomic_trigger_claims(&self) -> bool {
        true
    }

    async fn pending_trigger_runs(
        &self,
        after: Option<&TriggerRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<TriggerRunRecord, TriggerRunCursor>> {
        let after = after.cloned();
        self.db
            .read(move |conn| lists::pending_runs(conn, after.as_ref(), size))
            .await
    }

    async fn get_trigger_run(
        &self,
        run_id: &TriggerRunId,
    ) -> RustvelloResult<Option<TriggerRunRecord>> {
        let db = Arc::clone(&self.db);
        let run_id = run_id.clone();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let json: Option<String> = conn
                .query_row(
                    "SELECT run_json FROM trg_trigger_runs WHERE trigger_run_id = ?1",
                    rusqlite::params![run_id.as_str()],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_err)?;
            json.map(|value| {
                serde_json::from_str(&value).map_err(|error| RustvelloError::Serialization {
                    message: error.to_string(),
                })
            })
            .transpose()
        })
        .await
    }

    async fn purge(&self) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            conn.execute_batch(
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
            .map_err(sql_err)?;
            Ok(())
        })
        .await
    }
}

/// Mark conditions as consumed. The row stays, so recording the id again does nothing.
fn consume(conn: &rusqlite::Connection, ids: &[String]) -> RustvelloResult<()> {
    if ids.is_empty() {
        return Ok(());
    }
    conn.execute(
        "UPDATE trg_valid_conditions SET consumed_at = ?2, context_json = ''
         WHERE valid_condition_id IN (SELECT value FROM json_each(?1)) AND consumed_at IS NULL",
        rusqlite::params![id_list(ids)?, Utc::now().timestamp_micros()],
    )
    .map_err(sql_err)?;
    Ok(())
}

/// The events first, then as many trigger runs as `limit` still allows. Its index has no
/// pending run, as there may be many old ones that nobody takes.
fn forget_events(
    tx: &rusqlite::Transaction<'_>,
    before: DateTime<Utc>,
    limit: usize,
) -> RustvelloResult<usize> {
    let before = before.to_rfc3339();
    let events = tx
        .execute(
            "DELETE FROM trg_events WHERE event_id IN
             (SELECT event_id FROM trg_events WHERE event_timestamp < ?1
              ORDER BY event_timestamp LIMIT ?2)",
            rusqlite::params![before, i64::try_from(limit).unwrap_or(i64::MAX)],
        )
        .map_err(sql_err)?;
    let left = i64::try_from(limit - events).unwrap_or(i64::MAX);
    let runs: Vec<String> = tx
        .prepare_cached(
            "SELECT trigger_run_id FROM trg_trigger_runs INDEXED BY idx_trg_runs_closed
             WHERE claimed_at < ?1
               AND (triggered_invocation_id IS NOT NULL OR planned_invocation_id IS NULL)
             ORDER BY claimed_at LIMIT ?2",
        )
        .and_then(|mut query| {
            let runs = query.query_map(rusqlite::params![before, left], |row| row.get(0))?;
            runs.collect()
        })
        .map_err(sql_err)?;
    let ids = id_list(&runs)?;
    for table in [
        "trg_trigger_run_events",
        "trg_trigger_run_sources",
        "trg_trigger_run_claims",
        "trg_trigger_runs",
    ] {
        tx.execute(
            &format!(
                "DELETE FROM {table}
                 WHERE trigger_run_id IN (SELECT value FROM json_each(?1))"
            ),
            [&ids],
        )
        .map_err(sql_err)?;
    }
    Ok(events + runs.len())
}

/// Upsert one run record and its lookup rows inside the caller's transaction.
fn write_trigger_run(
    tx: &rusqlite::Transaction<'_>,
    run: &TriggerRunRecord,
) -> RustvelloResult<()> {
    let json = serde_json::to_string(run).map_err(|error| RustvelloError::Serialization {
        message: error.to_string(),
    })?;
    tx.execute(
        "INSERT OR REPLACE INTO trg_trigger_runs
         (trigger_run_id, claimed_at, triggered_invocation_id, planned_invocation_id, run_json)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        rusqlite::params![
            run.trigger_run_id.as_str(),
            run.claimed_at.to_rfc3339(),
            run.triggered_invocation_id
                .as_ref()
                .map(ToString::to_string),
            run.planned_invocation_id.as_ref().map(ToString::to_string),
            json,
        ],
    )
    .map_err(sql_err)?;
    tx.execute(
        "DELETE FROM trg_trigger_run_events WHERE trigger_run_id = ?1",
        rusqlite::params![run.trigger_run_id.as_str()],
    )
    .map_err(sql_err)?;
    tx.execute(
        "DELETE FROM trg_trigger_run_sources WHERE trigger_run_id = ?1",
        rusqlite::params![run.trigger_run_id.as_str()],
    )
    .map_err(sql_err)?;
    for event_id in run.event_ids() {
        tx.execute(
            "INSERT OR IGNORE INTO trg_trigger_run_events (trigger_run_id, event_id) VALUES (?1, ?2)",
            rusqlite::params![run.trigger_run_id.as_str(), event_id],
        )
        .map_err(sql_err)?;
    }
    for invocation_id in run.source_invocation_ids() {
        tx.execute(
            "INSERT OR IGNORE INTO trg_trigger_run_sources (trigger_run_id, invocation_id) VALUES (?1, ?2)",
            rusqlite::params![run.trigger_run_id.as_str(), invocation_id.to_string()],
        )
        .map_err(sql_err)?;
    }
    Ok(())
}
