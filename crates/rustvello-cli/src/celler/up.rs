//! The keeper that `auto:<folder>` would start here, in the foreground.

use std::path::PathBuf;

use clap::Args;
use rustvello::celler::auto::{self, AutoSettings};
use rustvello::celler::OpenOptions;

use super::Outcome;

#[derive(Args)]
pub(crate) struct Up {
    /// The folder of the store; it is made when it is not there
    #[arg(long, default_value = "./rustvello.celler")]
    folder: PathBuf,

    /// The machines with a keeper, `host:port,host:port,host:port`, the same on each
    /// of them. They need a secret, from `--secret-file` or the environment variable
    /// `RUSTVELLO_CELLER_SECRET`
    #[arg(long)]
    join: Option<String>,

    /// Which of these names this machine is, when it is not found out
    #[arg(long, requires = "join")]
    name: Option<String>,

    /// File with the secret
    #[arg(long, requires = "join")]
    secret_file: Option<PathBuf>,
}

pub(super) async fn run(up: Up) -> Outcome {
    let folder = up.folder.to_str().ok_or("the folder has no plain name")?;
    let url = match &up.join {
        Some(join) => format!("auto:{folder}?join={join}"),
        None => format!("auto:{folder}"),
    };
    let secret = match &up.secret_file {
        Some(file) => Some(
            std::fs::read_to_string(file)
                .map_err(|error| format!("the secret {}: {error}", file.display()))?,
        ),
        None => None,
    };
    let options = OpenOptions {
        secret,
        auto: AutoSettings {
            name: up.name,
            ..AutoSettings::default()
        },
        ..OpenOptions::default()
    };
    let mut settings = auto::keeper_settings(&url, options).await?;
    if up.secret_file.is_some() {
        settings.secret_file = up.secret_file;
        settings.secret_env = None;
    }
    super::keepers::serve(settings).await
}
