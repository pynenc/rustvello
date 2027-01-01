//! Commands for the files of a store. They read a folder without its lock; only
//! `backup`, `restore` and `repair` write, the first two into a new folder.

use std::fmt::Write as _;
use std::io::Write;
use std::path::PathBuf;

use clap::Subcommand;
use rustvello::celler::tools::{self, verify::Fault, Stopped};

use super::{export, Out, Outcome, FOUND};
use crate::backends::{secret_of, whereabouts};

#[derive(Subcommand)]
pub(crate) enum Command {
    /// Read every file of a store again and check it (exit code 3: damage)
    ///
    /// Checks all checksums, the chain of the log, the list of files, the state
    /// hashes by working through the log again, and the indexes.
    Verify {
        /// The folder of a stopped store, or a copy of a folder
        folder: PathBuf,

        /// Print JSON
        #[arg(long)]
        json: bool,
    },

    /// Show what a store has about one thing
    Show {
        #[command(subcommand)]
        what: Show,
    },

    /// Show the log
    Log {
        #[command(subcommand)]
        what: Log,
    },

    /// Print all rows as lines of JSON
    Dump {
        /// The folder of a store
        folder: PathBuf,

        /// Only this app
        #[arg(short, long)]
        app_id: Option<String>,

        /// The rows as they were after this position
        #[arg(long)]
        at: Option<u64>,
    },

    /// Copy the runs of one app into a new SQLite database
    ///
    /// Runs, statuses, histories, arguments, results, errors, workflows and
    /// large payloads are copied into the tables of the SQLite backend. Queues,
    /// limits, joins and triggers are not.
    Export {
        /// The folder of a store
        folder: PathBuf,

        /// The database; the app is added to its name as the backend does it
        #[arg(long)]
        sqlite: PathBuf,

        /// Application ID used to namespace the backend data
        #[arg(short, long, default_value = "rustvello")]
        app_id: String,

        /// The runs as they were after this position
        #[arg(long)]
        at: Option<u64>,
    },

    /// Copy a store into a new folder while it goes on (exit code 3: damage)
    ///
    /// The copy has the store as it was at one position, and is checked as
    /// `verify` does. Keep it on another machine. `restore` makes a store from it.
    Backup {
        /// A keeper (host:port or celler://..), or the folder of a store
        store: String,

        /// The new folder: empty, or not there yet
        new_folder: PathBuf,

        /// File with the secret of the keepers
        #[arg(long)]
        secret_file: Option<PathBuf>,
    },

    /// Make a new folder with the store as it was at a position or a time
    ///
    /// The old folder stays as it is. The new one is a store of its own: programs
    /// that know the old store refuse it until they are started again.
    Restore {
        /// The folder of a stopped store, a backup, or a copy of a folder
        folder: PathBuf,

        /// The new folder: empty, or not there yet
        new_folder: PathBuf,

        /// The last position that the new folder has
        #[arg(long, required_unless_present = "at", conflicts_with = "at")]
        to: Option<u64>,

        /// The store as it was at this time, like 2026-12-31T18:30:00Z
        #[arg(long)]
        at: Option<String>,
    },

    /// Replace damaged and missing files with those of another keeper
    ///
    /// Only bytes with the hashes that the damaged store expects are taken.
    Repair {
        /// The folder of the stopped store that has damage
        folder: PathBuf,

        /// The folder of another keeper of the same store
        #[arg(long)]
        from: PathBuf,
    },

    /// Find the first position where two stores, or a store and its own state
    /// hashes, differ (exit code 3: found)
    Bisect {
        /// The folder of a store
        one: PathBuf,

        /// The folder of another keeper of the same store
        other: Option<PathBuf>,

        /// Print JSON
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
pub(crate) enum Show {
    /// Every row that names a run, with its arguments and its result
    Run {
        /// The folder of a store
        folder: PathBuf,

        /// Invocation ID
        invocation_id: String,

        /// Application ID used to namespace the backend data
        #[arg(short, long, default_value = "rustvello")]
        app_id: String,

        /// The rows as they were after this position
        #[arg(long)]
        at: Option<u64>,
    },
}

#[derive(Subcommand)]
pub(crate) enum Log {
    /// The frames, each with the rows that it changes
    Show {
        /// The folder of a store
        folder: PathBuf,

        /// First position
        #[arg(long)]
        from: Option<u64>,

        /// Last position
        #[arg(long)]
        to: Option<u64>,
    },
}

pub(super) async fn run(command: Command) -> Outcome {
    let mut out = Out::new();
    match command {
        Command::Verify { folder, json } => verify(&Stopped::open(&folder)?, json, &mut out),
        Command::Show { what } => {
            let Show::Run {
                folder,
                invocation_id,
                app_id,
                at,
            } = what;
            let stopped = Stopped::open(&folder)?;
            let loaded = stopped.load(at)?;
            for row in tools::show_run(&stopped, &loaded, &app_id, &invocation_id)? {
                writeln!(out, "{row}")?;
            }
            Ok(0)
        }
        Command::Log { what } => {
            let Log::Show { folder, from, to } = what;
            tools::show_log(&Stopped::open(&folder)?, from, to, &mut out)?;
            Ok(0)
        }
        Command::Dump { folder, app_id, at } => {
            let stopped = Stopped::open(&folder)?;
            let loaded = stopped.load(at)?;
            tools::dump(&stopped, &loaded, app_id.as_deref(), &mut out)?;
            Ok(0)
        }
        Command::Export {
            folder,
            sqlite,
            app_id,
            at,
        } => {
            let stopped = Stopped::open(&folder)?;
            let loaded = stopped.load(at)?;
            let (file, runs) = export::to_sqlite(&stopped, &loaded, &app_id, &sqlite).await?;
            writeln!(
                out,
                "Copied {runs} runs, as they were after position {}, into {}.",
                loaded.end.position,
                file.display()
            )?;
            Ok(0)
        }
        Command::Backup {
            store,
            new_folder,
            secret_file,
        } => {
            let store = whereabouts(&store).await?;
            let secret = secret_of(&store, secret_file.as_deref())?;
            let done = tools::backup(&store, secret.as_deref(), &new_folder).await?;
            let folder = new_folder.display();
            writeln!(
                out,
                "{folder} has the store {} as it was after position {position}. To go on with it: \
                 `rustvello celler restore {folder} <new folder> --to {position}`.",
                done.store,
                position = done.position
            )?;
            faults(&done.faults, 0, &mut out)
        }
        Command::Restore {
            folder,
            new_folder,
            to,
            at,
        } => {
            let old = Stopped::open(&folder)?;
            let position = match (to, at) {
                (Some(position), _) => position,
                (None, Some(time)) => tools::position_at(&old, &time)?,
                (None, None) => return Err("say `--to` or `--at`".into()),
            };
            let done = tools::restore(&old, position, &new_folder)?;
            writeln!(
                out,
                "{} has the store after position {}: {} frames and {} files. Its id is {}, the \
                 one of the old store is {}.",
                new_folder.display(),
                done.position,
                done.frames,
                done.files,
                done.store,
                done.was
            )?;
            if let Some((first, last)) = done.left_out {
                writeln!(
                    out,
                    "Positions {first} to {last} are only in {folder}: see them with \
                     `rustvello celler log show {folder} --from {first}`.",
                    folder = folder.display()
                )?;
            }
            faults(&done.faults, 0, &mut out)
        }
        Command::Repair { folder, from } => {
            let done = tools::repair(&folder, &Stopped::open(&from)?)?;
            for (first, last) in &done.frames {
                writeln!(
                    out,
                    "Replaced the log file with positions {first} to {last}."
                )?;
            }
            for file in &done.files {
                writeln!(out, "Replaced {file}.")?;
            }
            if let Some((first, last)) = done.end {
                writeln!(out, "Brought back positions {first} to {last}.")?;
            }
            faults(&done.faults, 0, &mut out)
        }
        Command::Bisect { one, other, json } => {
            let one = Stopped::open(&one)?;
            let other = other.map(|other| Stopped::open(&other)).transpose()?;
            let found = tools::bisect(&one, other.as_ref())?;
            if json {
                out.json(&serde_json::to_value(&found)?)?;
            }
            let Some(found) = found else {
                if !json {
                    writeln!(out, "No difference.")?;
                }
                return Ok(0);
            };
            if !json {
                write!(out, "{}", in_words(&found)?)?;
            }
            Ok(FOUND)
        }
    }
}

fn verify(stopped: &Stopped, json: bool, out: &mut Out) -> Outcome {
    let checked = tools::verify(stopped);
    if json {
        out.json(&serde_json::to_value(&checked)?)?;
        return Ok(if checked.is_whole() { 0 } else { FOUND });
    }
    writeln!(
        out,
        "Positions:  {} to {}, epoch {}, accepted {}",
        checked.first, checked.end, checked.epoch, checked.accepted
    )?;
    writeln!(out, "State hash: {}", checked.state)?;
    writeln!(
        out,
        "Read:       {} files of {} bytes: {} frames, {} snapshots, {} rows of {} apps, \
         {} finished runs, {} texts, {} large payloads",
        checked.files,
        checked.bytes,
        checked.frames,
        checked.snapshots,
        checked.rows,
        checked.apps,
        checked.finished_runs,
        checked.texts,
        checked.payloads
    )?;
    if checked.cut_end {
        writeln!(
            out,
            "The last frame was cut while it was written. Nobody got an answer for it."
        )?;
    }
    faults(&checked.faults, checked.more_faults, out)
}

fn faults(faults: &[Fault], more: u64, out: &mut Out) -> Outcome {
    if faults.is_empty() {
        writeln!(out, "OK: every check passed.")?;
        return Ok(0);
    }
    for fault in faults {
        writeln!(out, "DAMAGE in {}: {}", fault.place, fault.what)?;
    }
    if more > 0 {
        writeln!(out, "and {more} more")?;
    }
    Ok(FOUND)
}

fn in_words(found: &tools::bisect::Difference) -> Result<String, std::fmt::Error> {
    let mut text = String::new();
    writeln!(text, "Position {}: {}", found.position, found.what)?;
    for frame in &found.frames {
        writeln!(text, "  {frame}")?;
    }
    for row in &found.rows {
        let app = row.app.as_deref().unwrap_or("the store itself");
        writeln!(text, "  {} of {app}", row.table)?;
        for value in [&row.one, &row.other] {
            match value {
                Some(value) => writeln!(text, "    {value}")?,
                None => writeln!(text, "    not in this frame")?,
            }
        }
    }
    Ok(text)
}
