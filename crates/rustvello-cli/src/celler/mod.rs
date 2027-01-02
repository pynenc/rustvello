//! `rustvello celler`: run a Celler store and look after it. The work is done in
//! `rustvello_celler`; here are the arguments and the printing.

mod export;
mod files;
mod import;
mod keepers;
mod live;
mod manifests;
mod settings;
mod up;

use std::error::Error;
use std::io::{self, BufWriter, ErrorKind, Stdout, Write};

use clap::Subcommand;

/// The exit code, or what went wrong.
type Outcome = Result<i32, Box<dyn Error>>;

/// Exit code: a damage or a difference was found, or nothing was changed.
const FOUND: i32 = 3;

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(flatten)]
    Keepers(keepers::Command),

    /// Run the keeper of this machine in the foreground, with nothing to set up
    ///
    /// The same keeper that a program with the address `auto:<folder>` starts by
    /// itself: such programs find it. It ends with SIGTERM or Ctrl-C.
    Up(up::Up),

    /// Print the YAML that runs the keepers of one store in Kubernetes
    /// (experimental)
    Manifests(manifests::Manifests),

    #[command(flatten)]
    Live(live::Command),

    #[command(flatten)]
    Files(files::Command),

    /// Move the runs of an app from another database into a new store
    ///
    /// Stop the app first. The old store is only read. When something cannot come along,
    /// such as a run that a worker has right now, nothing is copied and the answer says
    /// what it is and how many.
    Import(import::Import),
}

pub(crate) async fn run(command: Command) -> i32 {
    let done = match command {
        Command::Keepers(command) => keepers::run(command).await,
        Command::Up(up) => up::run(up).await,
        Command::Manifests(asked) => manifests::run(&asked),
        Command::Live(command) => live::run(command).await,
        Command::Files(command) => files::run(command).await,
        Command::Import(asked) => import::run(asked).await,
    };
    done.unwrap_or_else(|error| {
        eprintln!("Error: {error}");
        1
    })
}

/// The standard output. It ends the program when nobody reads any more, as
/// `head` does after some lines.
struct Out(BufWriter<Stdout>);

impl Out {
    fn new() -> Self {
        Self(BufWriter::new(io::stdout()))
    }

    fn json(&mut self, value: &serde_json::Value) -> io::Result<()> {
        writeln!(self, "{value:#}")
    }
}

fn or_end<T>(written: io::Result<T>) -> io::Result<T> {
    match written {
        Err(error) if error.kind() == ErrorKind::BrokenPipe => std::process::exit(0),
        written => written,
    }
}

impl Write for Out {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        or_end(self.0.write(bytes))
    }

    fn flush(&mut self) -> io::Result<()> {
        or_end(self.0.flush())
    }
}
