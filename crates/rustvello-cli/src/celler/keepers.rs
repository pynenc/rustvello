//! Run a keeper, and decide for keepers that cannot.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use clap::{Args, Subcommand};
use rustvello::celler::auto::told_to_stop;
use rustvello::celler::net::{ask_keeper, AdminAsk};
use rustvello::celler::{Keeper, KeeperHandle, KeeperSettings};
use rustvello_core::observability::{AsyncExportConfig, BoundedAsyncEmitter, EventEmitter};
use rustvello_otel::{OtlpLifecycleConfig, OtlpLifecycleExporter};

use super::settings::Settings;
use super::{Out, Outcome};
use crate::backends::secret_of;

#[derive(Subcommand)]
pub(crate) enum Command {
    /// Run a keeper until SIGTERM or Ctrl-C; it then hands over and ends
    Serve(Box<Settings>),

    /// Run a keeper from its folder although the referee does not list it
    ///
    /// For a store whose keepers on the list are all gone for good. What they had
    /// and this folder does not have is lost. The note is recorded.
    Start {
        /// The folder to start from
        #[arg(long, conflicts_with = "folder")]
        from: PathBuf,

        /// Why, for example who decided it
        #[arg(long)]
        note: String,

        #[command(flatten)]
        settings: Box<Settings>,
    },

    /// Make a keeper the writer although others of the list are missing
    Takeover {
        #[command(flatten)]
        ask: Ask,

        /// Do it: what only the missing keepers have is lost
        #[arg(long)]
        force: bool,
    },

    /// Let a keeper go on without the places that are lost for good
    AcceptLoss {
        #[command(flatten)]
        ask: Ask,

        /// Do it: what only the lost places have is lost
        #[arg(short = 'y', long)]
        yes: bool,
    },

    /// Write the store in the newest format from now on, after an update
    ///
    /// A new version goes on with the format that the store has, so that you can go
    /// back to the old version. Ask the writer for this when all keepers have the new
    /// version and nobody wants to go back. It is refused while a keeper cannot read
    /// the new format. The note is recorded.
    Finalize {
        #[command(flatten)]
        ask: Ask,

        /// Do it: older versions cannot read the store any more
        #[arg(short = 'y', long)]
        yes: bool,
    },
}

#[derive(Args)]
pub(crate) struct Ask {
    /// The keeper that is asked, `host:port`
    keeper: String,

    /// Why, for example who decided it. It is recorded
    #[arg(long)]
    note: String,

    /// File with the secret of the keepers
    #[arg(long)]
    secret_file: Option<PathBuf>,
}

pub(super) async fn run(command: Command) -> Outcome {
    match command {
        Command::Serve(settings) => serve(settings.all()?).await,
        Command::Start {
            from,
            note,
            settings,
        } => {
            // A new folder has nothing to start from.
            if !from.is_dir() {
                return Err(format!("there is no folder {}", from.display()).into());
            }
            let mut settings = settings.all()?;
            settings.folder = from;
            settings.start_from = Some(note);
            serve(settings).await
        }
        Command::Takeover { ask, force } => {
            decide(ask, force, "--force", LOST, |note| AdminAsk::TakeOver {
                note,
            })
            .await
        }
        Command::AcceptLoss { ask, yes } => {
            decide(ask, yes, "--yes", LOST, |note| AdminAsk::AcceptLoss {
                note,
            })
            .await
        }
        Command::Finalize { ask, yes } => {
            let risk = "would write the store in the newest format that it knows. Older \
                        versions cannot read it any more, and there is no way back.";
            decide(ask, yes, "--yes", risk, |note| AdminAsk::Finalize { note }).await
        }
    }
}

const LOST: &str = "would go on with the log it has. Changes that only the missing keepers \
                    have are lost for good.";

/// Ask a keeper for what only a person decides. `risk`: what is said to somebody who is
/// not `sure` yet.
async fn decide(
    ask: Ask,
    sure: bool,
    flag: &str,
    risk: &str,
    what: fn(String) -> AdminAsk,
) -> Outcome {
    let mut out = Out::new();
    let keeper = ask.keeper.strip_prefix("celler://").unwrap_or(&ask.keeper);
    if !sure {
        writeln!(out, "{keeper} {risk} Use {flag} to confirm.")?;
        return Ok(0);
    }
    let secret = secret_of(keeper, ask.secret_file.as_deref())?;
    let answer = ask_keeper(keeper, secret.as_deref(), what(ask.note)).await?;
    writeln!(out, "{answer}")?;
    Ok(0)
}

/// How long the end of a keeper waits until the last events are sent.
const LAST_EVENTS: Duration = Duration::from_secs(2);

pub(super) async fn serve(settings: KeeperSettings) -> Outcome {
    let exporter = exporter();
    let out = exporter.clone().map(|out| out as Arc<dyn EventEmitter>);
    let done = serve_watched(settings, out).await;
    if let Some(exporter) = exporter {
        let last = tokio::task::spawn_blocking(move || exporter.shutdown(LAST_EVENTS));
        if let Ok(Err(error)) = last.await {
            eprintln!("The last events did not go to OpenTelemetry: {error}");
        }
    }
    done
}

/// Sends what happens to the store over OpenTelemetry, when the usual variables say
/// where to. Wrong ones do not keep a store from its work.
fn exporter() -> Option<Arc<BoundedAsyncEmitter>> {
    let exporter = OtlpLifecycleConfig::from_env()
        .and_then(|config| config.map(OtlpLifecycleExporter::new).transpose());
    match exporter {
        Ok(exporter) => {
            let limits = AsyncExportConfig::default();
            exporter.map(|exporter| Arc::new(BoundedAsyncEmitter::new(limits, exporter)))
        }
        Err(error) => {
            eprintln!("Nothing goes to OpenTelemetry: {error}");
            None
        }
    }
}

async fn serve_watched(settings: KeeperSettings, out: Option<Arc<dyn EventEmitter>>) -> Outcome {
    let folder = settings.folder.clone();
    let stop = told_to_stop();
    tokio::pin!(stop);
    let mut keeper = tokio::select! {
        keeper = Keeper::start_watched(settings, out) => keeper?,
        // Nobody got an answer yet, so there is nothing to finish.
        () = &mut stop => return Ok(0),
    };
    say(&folder, &keeper);
    let idle = keeper.idle();
    tokio::pin!(idle);
    tokio::select! {
        why = keeper.wait() => return Err(format!("the keeper stopped: {why}").into()),
        // Only with `linger_seconds`: nobody uses it any more.
        () = &mut idle => {}
        () = &mut stop => {}
    }
    tokio::select! {
        stopped = keeper.stop() => stopped?,
        () = told_to_stop() => return Err("stopped before it had handed over".into()),
    }
    Ok(0)
}

/// Nobody has to read this: a closed output does not stop a keeper.
fn say(folder: &Path, keeper: &KeeperHandle) {
    let mut out = std::io::stdout();
    let address = keeper.address();
    let _ = writeln!(out, "Keeper of {} listens on {address}", folder.display());
    if let Some(address) = keeper.metrics_address() {
        let _ = writeln!(out, "Metrics on http://{address}/metrics");
    }
    let _ = out.flush();
}
