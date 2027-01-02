use std::sync::Arc;

use async_trait::async_trait;

use rustvello_core::error::RustvelloResult;
use rustvello_core::page::{
    Count, Order, Page, PageSize, RunCursor, RunsOf, WorkflowRun, WorkflowRunCursor,
};
use rustvello_core::state_backend::StateBackendQuery;

use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::invocation::{InvocationDTO, WorkflowIdentity};
use rustvello_proto::payload::Payload;

use crate::db::{blocking, lock_err, parse_task, sql_err};
use crate::page::{distinct, get, get_time, limit, next_values, Place, Query};
use crate::runs;

use super::SqliteStateBackend;

const STARTED: Place = Place {
    time: "started_at",
    id: "workflow_id",
};

#[async_trait]
impl StateBackendQuery for SqliteStateBackend {
    async fn list_related(
        &self,
        of: &RunsOf,
        after: Option<&RunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<InvocationDTO, RunCursor>> {
        let (of, after) = (of.clone(), after.cloned());
        self.db
            .read(move |conn| runs::related(conn, &of, after.as_ref(), size))
            .await
    }

    async fn count_related(&self, of: &RunsOf, most: u64) -> RustvelloResult<Count> {
        let of = of.clone();
        self.db
            .read(move |conn| runs::count_related(conn, &of, most))
            .await
    }

    async fn workflow_types(
        &self,
        after: Option<&TaskId>,
        size: PageSize,
    ) -> RustvelloResult<Page<TaskId, TaskId>> {
        let after = after.map(ToString::to_string).unwrap_or_default();
        self.db
            .read(move |conn| {
                let sql = distinct("workflow_runs", "workflow_type", "");
                let types = next_values(conn, &sql, &after, size)?
                    .iter()
                    .map(|name| parse_task(name))
                    .collect::<RustvelloResult<Vec<_>>>()?;
                Ok(Page::of(types, size, TaskId::clone))
            })
            .await
    }

    async fn list_workflow_runs(
        &self,
        workflow_type: &TaskId,
        after: Option<&WorkflowRunCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<WorkflowRun, WorkflowRunCursor>> {
        let order = Order::NewestFirst;
        let after = after.map(|after| (after.started, after.id.to_string().into()));
        let mut query = Query::new(
            "SELECT workflow_id, workflow_type, parent_workflow_id, depth, started_at
             FROM workflow_runs",
        );
        query.filter("workflow_type = ?", [workflow_type.to_string().into()]);
        query.between(STARTED, order, [None, None], after);
        query.page(STARTED, order, size);
        self.db
            .read(move |conn| {
                let found = query.rows(conn, |row| {
                    let parent: Option<String> = get(row, 2)?;
                    Ok(WorkflowRun {
                        workflow: WorkflowIdentity {
                            workflow_id: InvocationId::from_string(get::<String>(row, 0)?),
                            workflow_type: parse_task(&get::<String>(row, 1)?)?,
                            parent_id: parent.map(InvocationId::from_string),
                            depth: runs::read_depth(get(row, 3)?),
                        },
                        started: get_time(row, 4)?,
                    })
                })?;
                Ok(Page::of(found, size, WorkflowRun::cursor))
            })
            .await
    }

    async fn count_runs_of_type(
        &self,
        workflow_type: &TaskId,
        most: u64,
    ) -> RustvelloResult<Count> {
        let mut query = Query::new("SELECT 1 FROM workflow_runs");
        query.filter("workflow_type = ?", [workflow_type.to_string().into()]);
        self.db.read(move |conn| query.count(conn, most)).await
    }

    async fn store_workflow_run(&self, workflow: &WorkflowIdentity) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let workflow = workflow.clone();
        blocking(move || {

            let conn = db.conn.lock().map_err(lock_err)?;
            conn.execute(
                "INSERT INTO workflow_runs (workflow_id, workflow_type, parent_workflow_id, depth, started_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT (workflow_id) DO UPDATE SET workflow_type = excluded.workflow_type,
                     parent_workflow_id = excluded.parent_workflow_id, depth = excluded.depth",
                rusqlite::params![
                    &workflow.workflow_id.as_str(),
                    &workflow.workflow_type.to_string(),
                    &workflow.parent_id.as_ref().map(|id| id.as_str().to_owned()),
                    workflow.depth as i64,
                    chrono::Utc::now().to_rfc3339(),
                ],
            )
            .map_err(sql_err)?;
            Ok(())

        })
        .await
    }

    async fn set_workflow_data_if(
        &self,
        workflow_id: &InvocationId,
        guard: (&str, &Payload),
        key: &str,
        value: &Payload,
    ) -> RustvelloResult<bool> {
        let db = Arc::clone(&self.db);
        let workflow_id = workflow_id.clone();
        let (guard_key, guard_value) = (guard.0.to_owned(), guard.1.encode_text());
        let key = key.to_owned();
        let value = value.encode_text();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            // One statement is one transaction.
            let written = conn
                .execute(
                    "INSERT OR REPLACE INTO workflow_data (workflow_id, data_key, data_value)
                     SELECT ?1, ?4, ?5 FROM workflow_data
                     WHERE workflow_id = ?1 AND data_key = ?2 AND data_value = ?3",
                    rusqlite::params![workflow_id.as_str(), guard_key, guard_value, key, value],
                )
                .map_err(sql_err)?;
            Ok(written == 1)
        })
        .await
    }

    async fn set_workflow_data(
        &self,
        workflow_id: &InvocationId,
        key: &str,
        value: &Payload,
    ) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let workflow_id = workflow_id.clone();
        let key = key.to_owned();
        let value = value.encode_text();
        blocking(move || {

            let conn = db.conn.lock().map_err(lock_err)?;
            conn.execute(
                "INSERT OR REPLACE INTO workflow_data (workflow_id, data_key, data_value) VALUES (?1, ?2, ?3)",
                rusqlite::params![workflow_id.as_str(), key, value],
            )
            .map_err(sql_err)?;
            Ok(())

        })
        .await
    }

    async fn get_workflow_data(
        &self,
        workflow_id: &InvocationId,
        key: &str,
    ) -> RustvelloResult<Option<Payload>> {
        let db = Arc::clone(&self.db);
        let workflow_id = workflow_id.clone();
        let key = key.to_owned();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let result: Option<String> = conn
                .query_row(
                    "SELECT data_value FROM workflow_data WHERE workflow_id = ?1 AND data_key = ?2",
                    rusqlite::params![workflow_id.as_str(), key],
                    |row| row.get(0),
                )
                .ok();
            result.as_deref().map(super::decode_payload).transpose()
        })
        .await
    }

    async fn list_workflow_data(
        &self,
        workflow_id: &InvocationId,
        after: Option<&str>,
        size: PageSize,
    ) -> RustvelloResult<Page<String, String>> {
        let db = Arc::clone(&self.db);
        let (workflow_id, after) = (workflow_id.clone(), after.map(str::to_owned));
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let mut keys = conn
                .prepare_cached(
                    "SELECT data_key FROM workflow_data
                     WHERE workflow_id = ?1 AND (?2 IS NULL OR data_key > ?2)
                     ORDER BY data_key LIMIT ?3",
                )
                .map_err(sql_err)?;
            let keys = keys
                .query_map(
                    rusqlite::params![workflow_id.as_str(), after, limit(size.and_one())],
                    |row| row.get(0),
                )
                .and_then(Iterator::collect)
                .map_err(sql_err)?;
            Ok(Page::of(keys, size, String::clone))
        })
        .await
    }

    async fn store_app_info(&self, app_id: &str, info_json: &str) -> RustvelloResult<()> {
        let db = Arc::clone(&self.db);
        let app_id = app_id.to_owned();
        let info_json = info_json.to_owned();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            conn.execute(
                "INSERT OR REPLACE INTO app_infos (app_id, info_json) VALUES (?1, ?2)",
                rusqlite::params![app_id, info_json],
            )
            .map_err(sql_err)?;
            Ok(())
        })
        .await
    }

    async fn get_app_info(&self, app_id: &str) -> RustvelloResult<Option<String>> {
        let db = Arc::clone(&self.db);
        let app_id = app_id.to_owned();
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let result: Option<String> = conn
                .query_row(
                    "SELECT info_json FROM app_infos WHERE app_id = ?1",
                    rusqlite::params![app_id],
                    |row| row.get(0),
                )
                .ok();
            Ok(result)
        })
        .await
    }

    async fn get_all_app_infos(&self) -> RustvelloResult<Vec<(String, String)>> {
        let db = Arc::clone(&self.db);
        blocking(move || {
            let conn = db.conn.lock().map_err(lock_err)?;
            let mut stmt = conn
                .prepare("SELECT app_id, info_json FROM app_infos")
                .map_err(sql_err)?;
            let infos = stmt
                .query_map([], |row| {
                    let app_id: String = row.get(0)?;
                    let info_json: String = row.get(1)?;
                    Ok((app_id, info_json))
                })
                .map_err(sql_err)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(sql_err)?;
            Ok(infos)
        })
        .await
    }
}
