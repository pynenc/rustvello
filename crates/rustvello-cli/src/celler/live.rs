//! Look at a store, and the calls and apps that a person decides about.

use std::error::Error;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::Subcommand;
use rustvello::celler::keeper::{KeeperStatus, Line};
use rustvello::celler::net::keeper_status;
use rustvello::celler::tools::{live, when, Stopped};
use serde_json::json;

use super::{Out, Outcome, FOUND};
use crate::backends::{celler_link, is_address, secret_of, whereabouts, Use};

/// These commands are about the store, not about one app.
const NO_APP: &str = "rustvello";
/// How long `status` waits for the answer to a real call.
const PATIENCE: Duration = Duration::from_secs(5);

#[derive(Subcommand)]
pub(crate) enum Command {
    /// Show the state of a store: positions, apps, rows and what needs a person
    /// (exit code 3: a keeper is not OK, a call does not get through, or the log of
    /// the folder is damaged)
    Status {
        /// The folder of a store, or `celler://host:port`
        store: String,

        /// File with the secret of the keepers
        #[arg(long)]
        secret_file: Option<PathBuf>,

        /// Print JSON
        #[arg(long)]
        json: bool,
    },

    /// List the calls that were set aside because they stopped the store
    SetAside {
        /// The folder of a store, or `celler://host:port`
        store: String,

        /// File with the secret of the keepers
        #[arg(long)]
        secret_file: Option<PathBuf>,

        /// Print JSON
        #[arg(long)]
        json: bool,
    },

    /// Let a call that was set aside run again
    Release {
        /// The folder of a store that no process has open, or `celler://host:port`
        store: String,

        /// The hash that `set-aside` shows
        hash: String,

        /// File with the secret of the keepers
        #[arg(long)]
        secret_file: Option<PathBuf>,
    },

    /// Delete everything that a store has of one app
    DropApp {
        /// The folder of a store that no process has open, or `celler://host:port`
        store: String,

        /// The app to delete
        #[arg(short, long)]
        app_id: String,

        /// File with the secret of the keepers
        #[arg(long)]
        secret_file: Option<PathBuf>,

        /// Skip confirmation prompt
        #[arg(short = 'y', long)]
        yes: bool,
    },
}

pub(super) async fn run(command: Command) -> Outcome {
    let mut out = Out::new();
    match command {
        Command::Status {
            store,
            secret_file,
            json,
        } => status(&store, secret_file.as_deref(), json, &mut out).await,
        Command::SetAside {
            store,
            secret_file,
            json,
        } => {
            let link = celler_link(&store, NO_APP, Use::Read, secret_file.as_deref()).await?;
            let calls = live::set_aside(&link).await?;
            if json {
                out.json(&serde_json::to_value(&calls)?)?;
                return Ok(0);
            }
            if calls.is_empty() {
                writeln!(out, "No call is set aside.")?;
            }
            for call in calls {
                let app = call.app.as_deref().unwrap_or("the store itself");
                writeln!(
                    out,
                    "{}  {}  {} of {app}",
                    call.hash,
                    when(call.at),
                    call.call
                )?;
                writeln!(out, "    {}", call.reason)?;
            }
            Ok(0)
        }
        Command::Release {
            store,
            hash,
            secret_file,
        } => {
            let link = celler_link(&store, NO_APP, Use::Change, secret_file.as_deref()).await?;
            if live::release(&link, &hash).await? {
                writeln!(out, "Released: the call runs when it is sent again.")?;
                Ok(0)
            } else {
                writeln!(out, "No call with the hash {hash} is set aside.")?;
                Ok(FOUND)
            }
        }
        Command::DropApp {
            store,
            app_id,
            secret_file,
            yes,
        } => {
            if !yes {
                writeln!(
                    out,
                    "This will delete ALL data of app {app_id}. Use --yes to confirm."
                )?;
                return Ok(0);
            }
            let link = celler_link(&store, NO_APP, Use::Change, secret_file.as_deref()).await?;
            let rows = live::drop_app(&link, &app_id).await?;
            writeln!(out, "Deleted {rows} rows of app {app_id}.")?;
            Ok(0)
        }
    }
}

async fn status(store: &str, secret: Option<&Path>, json: bool, out: &mut Out) -> Outcome {
    let store = &whereabouts(store).await?;
    let ask = async {
        let link = celler_link(store, NO_APP, Use::Read, secret).await?;
        Ok::<_, Box<dyn Error>>(live::stats(&link).await?)
    };
    if is_address(store) {
        let secret = secret_of(store, secret)?;
        let keepers = keeper_status(store, secret.as_deref()).await?;
        // What they say of themselves can be fine while no call gets through.
        let asked: Asked = match tokio::time::timeout(PATIENCE, ask).await {
            Ok(asked) => asked.map_err(|error| error.to_string()),
            Err(_) => Err(format!("no answer within {} s", PATIENCE.as_secs())),
        };
        if json {
            out.json(&keepers_json(&keepers, &asked)?)?;
        } else {
            print_keepers(&keepers, &asked, out)?;
        }
        return Ok(verdict(&keepers, &asked));
    }
    let stopped = Stopped::open(Path::new(store))?;
    let damaged = !stopped.opened().damage.is_empty();
    let asked: Asked = match ask.await {
        Err(error) if !damaged => return Err(error),
        // The lost frames may be needed for the rows. What is known is shown all the same.
        asked => asked.map_err(|error| error.to_string()),
    };
    if json {
        let mut all = asked_json(&asked)?;
        all["folder"] = folder_facts(&stopped);
        out.json(&all)?;
    } else {
        print_folder(&stopped, out)?;
        match &asked {
            Ok(stats) => print_stats(stats, out)?,
            Err(why) => writeln!(out, "NO ROWS:    they cannot be read: {why}")?,
        }
    }
    Ok(if damaged { FOUND } else { 0 })
}

/// The answer to a real call, or why there is none.
type Asked = Result<live::StoreStatsAnswer, String>;

fn verdict(keepers: &[KeeperStatus], asked: &Asked) -> i32 {
    if asked.is_ok() && keepers.iter().all(KeeperStatus::is_ok) {
        0
    } else {
        FOUND
    }
}

fn asked_json(asked: &Asked) -> serde_json::Result<serde_json::Value> {
    match asked {
        Ok(stats) => serde_json::to_value(stats),
        Err(why) => Ok(json!({ "error": why })),
    }
}

fn keepers_json(keepers: &[KeeperStatus], asked: &Asked) -> serde_json::Result<serde_json::Value> {
    let mut all = asked_json(asked)?;
    all["keepers"] = serde_json::to_value(keepers)?;
    Ok(all)
}

fn print_keepers(
    keepers: &[KeeperStatus],
    asked: &Asked,
    out: &mut impl Write,
) -> std::io::Result<()> {
    for keeper in keepers {
        print_keeper(keeper, out)?;
    }
    match asked {
        Ok(stats) => print_stats(stats, out),
        Err(why) => writeln!(
            out,
            "NO ANSWER:  the keepers say how they are, but a call does not get through: {why}"
        ),
    }
}

fn print_keeper(keeper: &KeeperStatus, out: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        out,
        "Keeper {}: {}, epoch {}, accepted {}, version {}",
        keeper.address, keeper.role, keeper.epoch, keeper.store.accepted, keeper.version
    )?;
    for line in &keeper.lines {
        if *line == Line::Ok {
            writeln!(out, "    {line}")?;
        } else {
            let text = line.to_string();
            let text = text.trim_end_matches('.');
            writeln!(out, "    {text}. {}", line.what_to_do())?;
        }
    }
    if let Some(why) = &keeper.store.trouble {
        writeln!(out, "    {why}")?;
    }
    if let Some(from) = keeper.store.restore_from {
        writeln!(out, "    `restore` can go back to {}", when(from))?;
    }
    for place in &keeper.places {
        write!(out, "    {} {}", place.kind, place.address)?;
        match place.behind {
            Some(frames) => writeln!(out, ", {frames} frames behind")?,
            None => writeln!(out)?,
        }
    }
    Ok(())
}

fn print_stats(stats: &live::StoreStatsAnswer, out: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        out,
        "Live:       {} rows, {} large payloads of {} bytes",
        stats.rows, stats.payloads, stats.payload_bytes
    )?;
    if stats.set_aside > 0 {
        writeln!(
            out,
            "SET ASIDE:  {} calls, see `rustvello celler set-aside`",
            stats.set_aside
        )?;
    }
    for app in stats.apps.iter().filter(|app| !app.name.is_empty()) {
        writeln!(out, "App {}: {} rows", app.name, app.rows)?;
        for (table, rows) in &app.tables {
            writeln!(out, "    {rows:>10} {table}")?;
        }
    }
    Ok(())
}

fn folder_facts(stopped: &Stopped) -> serde_json::Value {
    let (reader, facts) = (stopped.reader(), stopped.reader().facts());
    json!({
        "path": stopped.path(),
        "format": facts.format,
        "epoch": facts.epoch,
        "first": reader.first(),
        "end": reader.end().position,
        "accepted": facts.accepted,
        "damaged_log_files": stopped.opened().damage,
    })
}

fn print_folder(stopped: &Stopped, out: &mut Out) -> std::io::Result<()> {
    let (reader, facts) = (stopped.reader(), stopped.reader().facts());
    writeln!(
        out,
        "Folder:     {} (format {})",
        stopped.path().display(),
        facts.format
    )?;
    writeln!(
        out,
        "Positions:  {} to {}, epoch {}, accepted {}",
        reader.first(),
        reader.end().position,
        facts.epoch,
        facts.accepted
    )?;
    for (file, position) in &stopped.opened().damage {
        writeln!(
            out,
            "DAMAGE:     log file {file} is lost from position {position} on; \
             see `rustvello celler verify`"
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rustvello::celler::keeper::KeeperRole;

    use super::*;

    fn keeper(line: Line) -> KeeperStatus {
        KeeperStatus {
            address: "one.example.org:7717".into(),
            role: KeeperRole::Writer,
            lines: vec![line],
            ..KeeperStatus::default()
        }
    }

    #[test]
    fn a_call_that_does_not_get_through_is_shown_and_no_success() {
        let stats = live::StoreStatsAnswer {
            format: 1,
            apps: Vec::new(),
            rows: 12,
            payloads: 0,
            payload_bytes: 0,
            set_aside: 0,
        };
        let well = [keeper(Line::Ok)];
        assert_eq!(verdict(&well, &Ok(stats.clone())), 0);
        assert_eq!(verdict(&[keeper(Line::OneCopy)], &Ok(stats.clone())), FOUND);

        // Every keeper says OK, and nobody answers.
        let silent = Err("no answer within 5 s".to_owned());
        assert_eq!(verdict(&well, &silent), FOUND);
        let mut text = Vec::new();
        print_keepers(&well, &silent, &mut text).unwrap();
        let text = String::from_utf8(text).unwrap();
        assert!(
            text.contains("Keeper one.example.org:7717: writer"),
            "{text}"
        );
        assert!(text.contains("does not get through: no answer"), "{text}");
        let json = keepers_json(&well, &silent).unwrap();
        assert_eq!(json["error"], "no answer within 5 s");
        assert_eq!(json["keepers"][0]["role"], "writer");
        let json = keepers_json(&well, &Ok(stats)).unwrap();
        assert_eq!((&json["rows"], json.get("error")), (&json!(12), None));
    }
}
