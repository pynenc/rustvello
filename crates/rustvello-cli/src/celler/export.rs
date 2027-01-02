//! Runs of a Celler store in a SQLite database.

use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rusqlite::{params, Connection};
use rustvello::celler::keeper::load::Loaded;
use rustvello::celler::tools::{self, export::Status, Stopped};
use rustvello_sqlite::db::{Database, SqliteOptions, SqliteSynchronous};
use rustvello_sqlite::payload_store::SqlitePayloadStore;
use rustvello_sqlite::state_backend::SqliteStateBackend;

use crate::backends::sqlite_file;

/// Answers the file that was made and the number of runs in it.
pub(super) async fn to_sqlite(
    stopped: &Stopped,
    loaded: &Loaded,
    app_id: &str,
    base: &Path,
) -> Result<(PathBuf, usize), Box<dyn Error>> {
    let file = sqlite_file(base, app_id);
    if file.exists() {
        return Err(format!("{} exists already", file.display()).into());
    }
    let copied = copy(stopped, loaded, app_id, base, &file).await;
    if copied.is_err() {
        // Half a copy looks like a whole one.
        for end in ["", "-wal", "-shm"] {
            let mut name = file.clone().into_os_string();
            name.push(end);
            let _ = std::fs::remove_file(name);
        }
    }
    Ok((file, copied?))
}

async fn copy(
    stopped: &Stopped,
    loaded: &Loaded,
    app_id: &str,
    base: &Path,
    file: &Path,
) -> Result<usize, Box<dyn Error>> {
    // A copy that is cut off is made again, so it needs no sync per change.
    let options = SqliteOptions {
        synchronous: SqliteSynchronous::Normal,
        ..SqliteOptions::default()
    };
    let db = Arc::new(Database::open_with_options(base, app_id, options)?);
    let states = SqliteStateBackend::new(Arc::clone(&db));
    let payloads = SqlitePayloadStore::new(db);
    let statuses = tools::export(stopped, loaded, app_id, &states, &payloads).await?;
    drop((states, payloads));
    store_statuses(file, &statuses)?;
    Ok(statuses.len())
}

/// The orchestrator of the backend accepts only the usual steps from status to
/// status, so the last ones are written into its tables.
fn store_statuses(file: &Path, statuses: &[Status]) -> rusqlite::Result<()> {
    let mut conn = Connection::open(file)?;
    let tx = conn.transaction()?;
    for status in statuses {
        let id = status.run.as_str();
        let record = &status.record;
        tx.execute(
            "INSERT OR REPLACE INTO status_records (invocation_id, status, runner_id, timestamp)
             VALUES (?1, ?2, ?3, ?4)",
            params![
                id,
                record.status.to_string(),
                record.runner_id.as_ref().map(ToString::to_string),
                record.timestamp.to_rfc3339(),
            ],
        )?;
        if status.retries > 0 {
            tx.execute(
                "INSERT OR REPLACE INTO retries (invocation_id, retry_count) VALUES (?1, ?2)",
                params![id, status.retries],
            )?;
        }
    }
    tx.commit()
}
