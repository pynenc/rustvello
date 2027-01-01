//! The settings of a keeper from a file and from options.

use std::error::Error;
use std::path::{Path, PathBuf};

use clap::Args;
use rustvello::celler::KeeperSettings;

/// Options win over the file, the file over the usual values.
#[derive(Args)]
pub(crate) struct Settings {
    /// TOML file with the settings: the same names with `_`, those of the store
    /// (from `--memory-bytes` on) in a table `[store]`
    #[arg(short, long)]
    config: Option<PathBuf>,

    /// The folder of the store; it is made when it is not there
    #[arg(long)]
    pub(super) folder: Option<PathBuf>,

    /// `host:port` to listen on [default: 127.0.0.1:7717]
    #[arg(long)]
    listen: Option<String>,

    /// `host:port` that others reach this keeper at, when it differs
    #[arg(long)]
    address: Option<String>,

    /// `host:port` that answers /metrics (Prometheus), /livez and /readyz over plain
    /// HTTP, without a secret: only inside a private network. Off when not given
    #[arg(long)]
    metrics_listen: Option<String>,

    /// File with the secret that apps and keepers have to know
    #[arg(long)]
    secret_file: Option<PathBuf>,

    /// Name of the environment variable that has the secret
    #[arg(long)]
    secret_env: Option<String>,

    /// Where the keepers agree: `none` (one keeper), or `file:<path>` for keepers on
    /// one machine. Experimental: `peers:<host:port>,..`, `kubernetes:<namespace>/<name>`,
    /// `s3://bucket/path`, `gs://..`, `az://..`
    #[arg(long)]
    referee: Option<String>,

    /// A bucket that keeps every change too, `s3://bucket/path`, `gs://..` or `az://..`.
    /// Hidden: never tried against a real bucket, and a bucket that is lost for good
    /// stops every answer
    #[arg(long, hide = true)]
    bucket: Option<String>,

    /// `keeper`: its disk goes with its machine. `disk`: the disk outlives it
    #[arg(long, value_parser = ["keeper", "disk"])]
    kind: Option<String>,

    /// How many places need every change before submits are answered [default: 2]
    #[arg(long)]
    floor: Option<usize>,

    /// A writer without an answer from every place stops answering after this
    #[arg(long)]
    limit_ms: Option<u64>,

    /// A place that is silent for so long leaves the list
    #[arg(long)]
    silent_ms: Option<u64>,

    /// A new writer that does not serve after this may be replaced
    #[arg(long)]
    start_ms: Option<u64>,

    /// New submits are refused above this, or above 40% of the memory of the
    /// container [default: 4GiB]
    #[arg(long, value_parser = bytes)]
    memory_bytes: Option<u64>,

    /// New submits are refused from 85% of this; 0: only free space counts
    #[arg(long, value_parser = bytes)]
    disk_bytes: Option<u64>,

    /// Recently used texts in memory [default: 64MiB]
    #[arg(long, value_parser = bytes)]
    cache_bytes: Option<u64>,

    /// `restore` can go back so far; less while the disk is nearly full [default: 168]
    #[arg(long)]
    keep_hours: Option<u64>,

    /// Size of one log file [default: 256MiB]
    #[arg(long, value_parser = bytes)]
    log_file_bytes: Option<u64>,

    /// A new snapshot after so much log [default: 512MiB]
    #[arg(long, value_parser = bytes)]
    snapshot_log_bytes: Option<u64>,

    /// A new snapshot at least this often [default: 6]
    #[arg(long)]
    snapshot_hours: Option<u64>,

    /// Every file is read again this often [default: 168]
    #[arg(long)]
    scrub_hours: Option<u64>,

    /// Hour of the day (UTC) of the nightly check, or `off` [default: 2]
    #[arg(long, value_parser = hour)]
    nightly_hour: Option<Hour>,

    /// Finished runs leave memory for a file after so long [default: 600]
    #[arg(long)]
    cold_seconds: Option<u64>,

    /// Only when so many of one app are ready; 0: never [default: 20000]
    #[arg(long)]
    cold_runs: Option<usize>,

    /// Go on in shared memory while the disk is slow or away [default: true]
    #[arg(long)]
    refuge: Option<bool>,

    /// The folder in memory for that [default: /dev/shm on Linux]. Without one, as on
    /// other systems, answers wait for the disk
    #[arg(long)]
    refuge_folder: Option<PathBuf>,

    /// The most that may be only in memory [default: 256MiB]
    #[arg(long, value_parser = bytes)]
    refuge_bytes: Option<u64>,

    /// A flush that takes longer is not waited for [default: 1000]
    #[arg(long)]
    stall_ms: Option<u64>,
}

#[derive(Clone, Copy)]
struct Hour(Option<u8>);

fn hour(text: &str) -> Result<Hour, String> {
    if text == "off" {
        return Ok(Hour(None));
    }
    match text.parse() {
        Ok(hour) if hour < 24 => Ok(Hour(Some(hour))),
        _ => Err("an hour from 0 to 23, or `off`".to_owned()),
    }
}

/// `4GiB`, `512m` or a number of bytes.
fn bytes(text: &str) -> Result<u64, String> {
    let digits = text.trim_end_matches(|letter: char| !letter.is_ascii_digit());
    let unit = text[digits.len()..].trim().to_ascii_lowercase();
    let factor: u64 = match unit.as_str() {
        "" | "b" => 1,
        "k" | "kib" => 1 << 10,
        "m" | "mib" => 1 << 20,
        "g" | "gib" => 1 << 30,
        "t" | "tib" => 1 << 40,
        _ => return Err("a number of bytes, or one with KiB, MiB, GiB or TiB".to_owned()),
    };
    digits
        .parse::<u64>()
        .ok()
        .and_then(|number| number.checked_mul(factor))
        .ok_or_else(|| "a whole number of bytes, KiB, MiB, GiB or TiB".to_owned())
}

fn set<T>(place: &mut T, value: Option<T>) {
    if let Some(value) = value {
        *place = value;
    }
}

fn set_some<T>(place: &mut Option<T>, value: Option<T>) {
    if value.is_some() {
        *place = value;
    }
}

fn read(path: &Path) -> Result<KeeperSettings, Box<dyn Error>> {
    let wrong = |error: &dyn std::fmt::Display| format!("{}: {error}", path.display());
    let text = std::fs::read_to_string(path).map_err(|error| wrong(&error))?;
    Ok(toml::from_str(&text).map_err(|error| wrong(&error))?)
}

impl Settings {
    pub(super) fn all(self) -> Result<KeeperSettings, Box<dyn Error>> {
        let mut all = match &self.config {
            Some(path) => read(path)?,
            None => KeeperSettings::default(),
        };
        set(&mut all.folder, self.folder);
        set(&mut all.listen, self.listen);
        set_some(&mut all.address, self.address);
        set_some(&mut all.metrics_listen, self.metrics_listen);
        set_some(&mut all.secret_file, self.secret_file);
        set_some(&mut all.secret_env, self.secret_env);
        set(&mut all.referee, self.referee);
        set_some(&mut all.bucket, self.bucket);
        set(&mut all.kind, self.kind);
        set(&mut all.floor, self.floor);
        set(&mut all.limit_ms, self.limit_ms);
        set(&mut all.silent_ms, self.silent_ms);
        set(&mut all.start_ms, self.start_ms);
        let store = &mut all.store;
        set(&mut store.memory_bytes, self.memory_bytes);
        set(&mut store.disk_bytes, self.disk_bytes);
        set(&mut store.cache_bytes, self.cache_bytes);
        set(&mut store.keep_hours, self.keep_hours);
        set(&mut store.log_file_bytes, self.log_file_bytes);
        set(&mut store.snapshot_log_bytes, self.snapshot_log_bytes);
        set(&mut store.snapshot_hours, self.snapshot_hours);
        set(&mut store.scrub_hours, self.scrub_hours);
        set(
            &mut store.nightly_hour,
            self.nightly_hour.map(|hour| hour.0),
        );
        set(&mut store.cold_seconds, self.cold_seconds);
        set(&mut store.cold_runs, self.cold_runs);
        set(&mut store.refuge, self.refuge);
        set_some(&mut store.refuge_folder, self.refuge_folder);
        set(&mut store.refuge_bytes, self.refuge_bytes);
        set(&mut store.stall_ms, self.stall_ms);
        Ok(all)
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[derive(Parser)]
    struct Line {
        #[command(flatten)]
        settings: Settings,
    }

    fn all(args: &[&str]) -> Result<KeeperSettings, Box<dyn Error>> {
        let args = ["serve"].iter().chain(args);
        Line::try_parse_from(args)?.settings.all()
    }

    #[test]
    fn celler_settings_without_a_word_are_the_usual_ones() {
        assert_eq!(all(&[]).unwrap(), KeeperSettings::default());
    }

    #[test]
    fn celler_options_win_over_the_file_and_the_file_over_the_usual_values() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("keeper.toml");
        let text = "listen = \"0.0.0.0:1\"\nfloor = 1\n[store]\nmemory_bytes = 7\nkeep_hours = 5\n";
        std::fs::write(&file, text).unwrap();
        let file = file.to_str().unwrap();
        let args = [
            "--config",
            file,
            "--listen",
            "0.0.0.0:2",
            "--memory-bytes",
            "2GiB",
        ];
        let settings = all(&args).unwrap();
        assert_eq!(settings.listen, "0.0.0.0:2");
        assert_eq!(settings.floor, 1);
        assert_eq!(settings.store.memory_bytes, 2 << 30);
        assert_eq!(settings.store.keep_hours, 5);
        assert_eq!(settings.referee, KeeperSettings::default().referee);
    }

    #[test]
    fn celler_metrics_are_off_until_the_file_or_an_option_names_an_address() {
        assert_eq!(all(&[]).unwrap().metrics_listen, None);
        let option = ["--metrics-listen", "127.0.0.1:2"];
        let settings = all(&option).unwrap();
        assert_eq!(settings.metrics_listen.as_deref(), Some("127.0.0.1:2"));

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("keeper.toml");
        std::fs::write(&file, "metrics_listen = \"127.0.0.1:1\"\n").unwrap();
        let file = ["--config", file.to_str().unwrap()];
        let settings = all(&file).unwrap();
        assert_eq!(settings.metrics_listen.as_deref(), Some("127.0.0.1:1"));
        let settings = all(&[file, option].concat()).unwrap();
        assert_eq!(settings.metrics_listen.as_deref(), Some("127.0.0.1:2"));
    }

    #[test]
    fn celler_settings_with_a_wrong_name_are_refused_with_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("keeper.toml");
        std::fs::write(&file, "listn = \"0.0.0.0:1\"\n").unwrap();
        let refused = all(&["--config", file.to_str().unwrap()]).unwrap_err();
        let refused = refused.to_string();
        assert!(refused.contains("listn") && refused.contains("keeper.toml"));
    }

    #[test]
    fn celler_goes_on_in_memory_as_the_options_say() {
        let args = [
            "--refuge",
            "false",
            "--refuge-bytes",
            "1MiB",
            "--stall-ms",
            "50",
        ];
        let store = all(&args).unwrap().store;
        assert_eq!(
            (store.refuge, store.refuge_bytes, store.stall_ms),
            (false, 1 << 20, 50)
        );
    }

    #[test]
    fn celler_sizes_and_hours_are_read_or_refused() {
        assert_eq!(bytes("4096"), Ok(4096));
        assert_eq!(bytes("3 MiB"), Ok(3 << 20));
        assert_eq!(bytes("1g"), Ok(1 << 30));
        for wrong in ["", "GiB", "1.5GiB", "4 parsecs", "99999999TiB"] {
            assert!(bytes(wrong).is_err(), "{wrong}");
        }
        let off = all(&["--nightly-hour", "off"]).unwrap();
        assert_eq!(off.store.nightly_hour, None);
        assert!(all(&["--nightly-hour", "24"]).is_err());
    }
}
