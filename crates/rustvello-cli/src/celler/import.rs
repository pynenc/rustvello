//! The runs of an app from another database in a new Celler store.

use std::cell::Cell;
use std::error::Error;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Args;
use rustvello::builder::Rustvello;
use rustvello::celler::tools;
use rustvello::celler::tools::import::{ImportOptions, Imported, Source};
use rustvello::prelude::RustvelloApp;
use rustvello_core::broker::Broker;
use rustvello_core::orchestrator::InvocationControlBackend;
use rustvello_core::payload::PayloadStore;
use rustvello_core::state_backend::StateBackend;
use rustvello_core::trigger::TriggerStore;
use rustvello_proto::config::{AppConfig, BrokerPriorityRule, TaskConfig};
use rustvello_proto::identifiers::TaskId;

use super::{Out, Outcome};
use crate::backends::{self, sqlite_file, Use};

/// An environment variable with the address of the old store.
const FROM: &str = "RUSTVELLO_IMPORT_FROM";
/// Between two lines that say how far it is.
const TELL_EVERY: Duration = Duration::from_secs(5);

const UNKNOWN: &str = "this address is not known: name a SQLite database, `postgres://..`, \
                       `redis://..` or `mongodb://..`";
const CELLER: &str = "this is a Celler store already: copy it with `rustvello celler backup` and \
                      `restore`";

#[derive(Args)]
pub(crate) struct Import {
    /// The folder of the new store: empty, or not there yet
    new_folder: PathBuf,

    /// Application ID used to namespace the backend data
    #[arg(short, long, default_value = "rustvello")]
    app_id: String,

    /// The old store: a SQLite database as `--db-path` names it, `postgres://..`,
    /// `redis://..` or `mongodb://..`. An address with a password is better in the
    /// environment variable `RUSTVELLO_IMPORT_FROM`, where no list of processes shows it
    #[arg(long)]
    from: Option<String>,

    /// MongoDB: the `mongo_db` of the app, without the app in the name
    #[arg(long, default_value = "rustvello")]
    mongo_db: String,

    /// MongoDB: the app has `backend="mongo3"`
    #[arg(long)]
    mongo3: bool,

    /// Take only the runs that are finished, and leave the others where they are
    #[arg(long, conflicts_with = "restart_running")]
    finished_only: bool,

    /// Queue the runs that a worker had again, as after the loss of that worker
    #[arg(long)]
    restart_running: bool,

    /// The priority of the queued runs of some tasks, where the old store does not show
    /// it: `*=0`, or a pattern for the id of the task. The highest one that fits counts
    #[arg(long, value_name = "PATTERN=NUMBER", allow_hyphen_values = true)]
    priority: Vec<String>,
}

pub(super) async fn run(asked: Import) -> Outcome {
    let from = match &asked.from {
        Some(from) => from.clone(),
        None => std::env::var(FROM).map_err(|_| {
            format!("say where the runs are: `--from`, or the environment variable {FROM}")
        })?,
    };
    // What is half done goes away with the future.
    let done = tokio::select! {
        done = copy(&from, &asked) => done,
        _ = tokio::signal::ctrl_c() => {
            Err("stopped: there is no new store, and the old one is as it was".into())
        }
    };
    let done = done.map_err(|error| without_address(&error.to_string(), &from))?;
    say(&done, &asked)
}

async fn copy(from: &str, asked: &Import) -> Result<Imported, Box<dyn Error>> {
    let mut config = AppConfig::new(asked.app_id.as_str());
    for rule in &asked.priority {
        config
            .priority_rules
            .push(rule.parse::<BrokerPriorityRule>()?);
    }
    let rules = RustvelloApp::new(config);
    let by_rules = |task: &TaskId| -> f64 {
        rules
            .resolve_task_config(task, &TaskConfig::default())
            .priority
    };
    let options = ImportOptions {
        finished_only: asked.finished_only,
        restart_running: asked.restart_running,
        priority: (!asked.priority.is_empty()).then_some(&by_rules as &dyn Fn(&TaskId) -> f64),
    };
    let told = Cell::new(Instant::now());
    let tell = |there: u64, all: u64| {
        if told.get().elapsed() >= TELL_EVERY {
            told.set(Instant::now());
            eprintln!("{there} of {all} runs are copied");
        }
    };
    let old = open(from, asked).await?;
    let done = tools::import(
        old.source(),
        &asked.app_id,
        &asked.new_folder,
        options,
        &tell,
    );
    Ok(done.await?)
}

/// The parts of the old store.
struct Old {
    states: Arc<dyn StateBackend>,
    control: Arc<dyn InvocationControlBackend>,
    payloads: Arc<dyn PayloadStore>,
    triggers: Arc<dyn TriggerStore>,
    broker: Arc<dyn Broker>,
}

impl Old {
    fn source(&self) -> Source<'_> {
        Source {
            states: &*self.states,
            control: &*self.control,
            payloads: &*self.payloads,
            triggers: &*self.triggers,
            broker: &*self.broker,
        }
    }
}

async fn open(from: &str, asked: &Import) -> Result<Old, Box<dyn Error>> {
    let app_id = asked.app_id.as_str();
    let builder = Rustvello::builder().app_id(app_id);
    let builder = match from.split_once("://").map(|(scheme, _)| scheme) {
        // Anything else may be an address with a password, so it is not repeated.
        None if from.contains("password=") => return Err(UNKNOWN.into()),
        None => return of_sqlite(from, app_id).await,
        Some("postgres" | "postgresql") if from.contains("sslmode=require") => {
            builder.postgres_tls(from, app_id)
        }
        Some("postgres" | "postgresql") => builder.postgres(from, app_id),
        Some("redis") => builder.redis(from, app_id),
        Some("mongodb" | "mongodb+srv") if asked.mongo3 => {
            builder.mongo3(from, &asked.mongo_db, app_id)
        }
        Some("mongodb" | "mongodb+srv") => builder.mongodb(from, &asked.mongo_db, app_id),
        Some("rediss") => {
            return Err("this command reads Redis only without TLS: `redis://..`".into());
        }
        Some("amqp" | "amqps") => {
            return Err(
                "RabbitMQ has only the queue of an app. Its runs are in MongoDB: `mongodb://..`"
                    .into(),
            );
        }
        Some("celler") => return Err(CELLER.into()),
        Some(_) => return Err(UNKNOWN.into()),
    };
    let app = builder.build().await?;
    let triggers = app.trigger_manager().ok_or("no triggers in this store")?;
    Ok(Old {
        states: app.state_backend(),
        control: app.orchestrator(),
        payloads: Arc::clone(app.payloads().store()),
        triggers: Arc::clone(triggers.store()),
        broker: app.broker(),
    })
}

async fn of_sqlite(from: &str, app_id: &str) -> Result<Old, Box<dyn Error>> {
    if from.starts_with("auto:") || Path::new(from).is_dir() {
        return Err(CELLER.into());
    }
    let file = sqlite_file(Path::new(from), app_id);
    if !file.is_file() {
        return Err(format!(
            "the app {app_id} has no SQLite database there: there is no file {}. Check `--from` \
             and `--app-id`",
            file.display()
        )
        .into());
    }
    let old = backends::open(from, app_id, Use::Read).await?;
    Ok(Old {
        states: old.state_backend,
        control: old.orchestrator,
        payloads: Arc::clone(old.payloads.store()),
        triggers: old.triggers,
        broker: old.broker,
    })
}

fn say(done: &Imported, asked: &Import) -> Outcome {
    let mut out = Out::new();
    let (folder, app) = (asked.new_folder.display(), &asked.app_id);
    writeln!(
        out,
        "{folder} has {} runs of the app {app}. Every check passed.",
        done.runs
    )?;
    for (status, runs) in &done.statuses {
        writeln!(out, "  {runs:>10} {status}")?;
    }
    let more = [
        (done.payloads, "large values came along"),
        (done.queued, "runs wait in their queues"),
        (
            done.again,
            "of them go back there: a worker had them, or they waited for a place of their limit",
        ),
        (
            done.no_priority,
            "of them have the priority 0 now, because nothing says which one they had",
        ),
        (
            done.left,
            "runs are not finished and are only in the old store",
        ),
        (
            done.lost_runs,
            "runs did not come along: the old store has only a status of them",
        ),
        (
            done.lost_calls,
            "finished runs have no arguments: the old store does not have them any more",
        ),
        (
            done.lost_payloads,
            "times a run names a large value that the old store does not have any more",
        ),
    ];
    for (number, what) in more {
        if number > 0 {
            writeln!(out, "{number} {what}.")?;
        }
    }
    writeln!(
        out,
        "Now give the app its new store, and start it. It registers its triggers again by itself.\n  \
         Python: backend=\"celler\", celler_url=\"auto:{folder}\"\n  \
         Rust:   .celler(\"auto:{folder}\", \"{app}\")\n\
         The old store is as it was."
    )?;
    Ok(0)
}

/// The text without the address and its password: some drivers repeat them.
fn without_address(text: &str, from: &str) -> String {
    let Some((_, rest)) = from.split_once("://") else {
        return text.to_owned();
    };
    let login = rest.rsplit_once('@').map(|(login, _)| login);
    let password = login.and_then(|login| Some(login.split_once(':')?.1));
    let option = rest.split_once("password=").map(|(_, option)| option);
    let option = option.and_then(|option| option.split('&').next());
    let mut text = text.replace(from, "the address");
    for secret in [login, password, option].into_iter().flatten() {
        for secret in [secret.to_owned(), decoded(secret)] {
            if !secret.is_empty() {
                text = text.replace(&secret, "***");
            }
        }
    }
    text
}

/// With the characters that an address writes as `%2F`.
fn decoded(text: &str) -> String {
    let mut bytes = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let [first, after @ ..] = rest {
        let code = (*first == b'%').then(|| after.get(..2)).flatten();
        let code = code.and_then(|code| std::str::from_utf8(code).ok());
        if let Some(byte) = code.and_then(|code| u8::from_str_radix(code, 16).ok()) {
            bytes.push(byte);
            rest = &after[2..];
        } else {
            bytes.push(*first);
            rest = after;
        }
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_text_repeats_a_password() {
        let from = "postgres://shop:p%40ss@db.example.org/shop";
        for text in [
            format!("cannot reach {from}"),
            "the login shop:p%40ss was refused".to_owned(),
            "wrong password p@ss".to_owned(),
        ] {
            let text = without_address(&text, from);
            assert!(!text.contains("p%40ss") && !text.contains("p@ss"), "{text}");
        }
        let from = "postgres://db.example.org/shop?user=shop&password=hidden&sslmode=require";
        assert_eq!(without_address("not hidden", from), "not ***");
        assert_eq!(without_address("no file", "./tasks.db"), "no file");
    }
}
