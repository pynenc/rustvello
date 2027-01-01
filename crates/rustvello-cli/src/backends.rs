//! The store that `--db-path` names: a SQLite database or a Celler store.

use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustvello::builder::Rustvello;
use rustvello::celler::{self, tools::Stopped, Link, OpenOptions};
use rustvello::prelude::RustvelloApp;
use rustvello_core::broker::Broker;
use rustvello_core::orchestrator::InvocationControlBackend;
use rustvello_core::payload::{PayloadManager, PayloadStore};
use rustvello_core::state_backend::StateBackend;
use rustvello_core::trigger::TriggerStore;
use rustvello_proto::config::PayloadConfig;

/// An environment variable with the secret of the keepers.
const SECRET: &str = "RUSTVELLO_CELLER_SECRET";

pub(crate) struct Backends {
    pub(crate) broker: Arc<dyn Broker>,
    pub(crate) orchestrator: Arc<dyn InvocationControlBackend>,
    pub(crate) state_backend: Arc<dyn StateBackend>,
    pub(crate) payloads: PayloadManager,
    pub(crate) triggers: Arc<dyn TriggerStore>,
}

/// What a command does with the store.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Use {
    /// A Celler folder is read beside the process that has it open.
    Read,
    Change,
}

pub(crate) fn is_address(store: &str) -> bool {
    store.starts_with("celler://")
}

/// What `auto:<folder>` stands for now: its keeper, or the folder when none runs. A
/// command starts no keeper.
pub(crate) async fn whereabouts(store: &str) -> Result<String, Box<dyn Error>> {
    if store.starts_with("auto:") {
        return Ok(celler::auto::whereabouts(store).await?);
    }
    Ok(store.to_owned())
}

/// The secret of keepers: from the file, else from the environment unless the
/// address has it.
pub(crate) fn secret_of(
    store: &str,
    file: Option<&Path>,
) -> Result<Option<String>, Box<dyn Error>> {
    if let Some(file) = file {
        let read = std::fs::read_to_string(file);
        return Ok(Some(read.map_err(|error| {
            format!("the secret {}: {error}", file.display())
        })?));
    }
    if store.contains('@') {
        return Ok(None);
    }
    Ok(std::env::var(SECRET).ok())
}

fn options(store: &str, secret_file: Option<&Path>) -> Result<OpenOptions, Box<dyn Error>> {
    Ok(OpenOptions {
        secret: secret_of(store, secret_file)?,
        ..OpenOptions::default()
    })
}

/// A SQLite database is a file, a Celler store a folder or an address.
fn is_celler(db_path: &str) -> bool {
    is_address(db_path) || Path::new(db_path).is_dir()
}

/// The file that the SQLite backend opens for this app.
pub(crate) fn sqlite_file(base: &Path, app_id: &str) -> PathBuf {
    let stem = base.file_stem().unwrap_or_default().to_string_lossy();
    let end = base
        .extension()
        .map_or_else(String::new, |end| format!(".{}", end.to_string_lossy()));
    base.with_file_name(format!("{stem}_{app_id}{end}"))
}

/// A command never makes a store where there is none: the backend would make the file
/// of a mistyped path, and the command would report an empty store.
fn is_sqlite_there(db_path: &str, app_id: &str) -> Result<(), Box<dyn Error>> {
    let file = sqlite_file(Path::new(db_path), app_id);
    if file.is_file() {
        return Ok(());
    }
    Err(format!(
        "{db_path} is no folder of a Celler store, and the app {app_id} has no SQLite database \
         there: there is no file {}. Check --db-path and --app-id",
        file.display()
    )
    .into())
}

/// The same for a Celler store.
fn is_celler_there(store: &str) -> Result<(), Box<dyn Error>> {
    if !is_address(store) {
        let stopped = Stopped::open(Path::new(store))?;
        if stopped.reader().facts().store.is_none() {
            return Err(format!("the folder {store} has no Celler store").into());
        }
    }
    Ok(())
}

pub(crate) async fn celler_link(
    store: &str,
    app_id: &str,
    r#use: Use,
    secret_file: Option<&Path>,
) -> Result<Link, Box<dyn Error>> {
    let store = &whereabouts(store).await?;
    is_celler_there(store)?;
    if r#use == Use::Read && !is_address(store) {
        let stopped = Stopped::open(Path::new(store))?;
        let loaded = stopped.load(None)?;
        return Ok(stopped.link(loaded, app_id));
    }
    Ok(celler::open(store, app_id, options(store, secret_file)?).await?)
}

pub(crate) async fn open(
    db_path: &str,
    app_id: &str,
    r#use: Use,
) -> Result<Backends, Box<dyn Error>> {
    let db_path = &whereabouts(db_path).await?;
    if is_celler(db_path) {
        let link = celler_link(db_path, app_id, r#use, None).await?;
        return Ok(Backends {
            broker: Arc::new(celler::CellerBroker::new(link.clone())),
            orchestrator: Arc::new(celler::CellerOrchestrator::new(link.clone())),
            state_backend: Arc::new(celler::CellerStateBackend::new(link.clone())),
            payloads: manager(Arc::new(celler::CellerPayloadStore::new(link.clone()))),
            triggers: Arc::new(celler::CellerTriggerStore::new(link)),
        });
    }
    is_sqlite_there(db_path, app_id)?;
    let db = Arc::new(rustvello_sqlite::db::Database::open(db_path, app_id)?);
    let state_backend = rustvello_sqlite::state_backend::SqliteStateBackend::new(Arc::clone(&db));
    let orchestrator = rustvello_sqlite::orchestrator::SqliteOrchestrator::new(Arc::clone(&db));
    Ok(Backends {
        broker: Arc::new(rustvello_sqlite::broker::SqliteBroker::new(Arc::clone(&db))),
        orchestrator: Arc::new(orchestrator),
        state_backend: Arc::new(state_backend),
        payloads: manager(Arc::new(
            rustvello_sqlite::payload_store::SqlitePayloadStore::new(Arc::clone(&db)),
        )),
        triggers: Arc::new(rustvello_sqlite::trigger::SqliteTriggerStore::new(db)),
    })
}

fn manager(store: Arc<dyn PayloadStore>) -> PayloadManager {
    PayloadManager::new(store, PayloadConfig::default())
}

/// An application on the same store, for commands that change a run.
pub(crate) async fn app(db_path: &str, app_id: &str) -> Result<RustvelloApp, Box<dyn Error>> {
    let db_path = &whereabouts(db_path).await?;
    let builder = Rustvello::builder().app_id(app_id);
    let builder = if is_celler(db_path) {
        is_celler_there(db_path)?;
        builder.celler_with_options(db_path, app_id, options(db_path, None)?)
    } else {
        is_sqlite_there(db_path, app_id)?;
        builder.sqlite(db_path, app_id)
    };
    Ok(builder.build().await?)
}
