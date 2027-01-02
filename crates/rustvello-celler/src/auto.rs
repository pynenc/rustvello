//! `auto:<folder>`: a store without a setup.
//!
//! The first process that opens it starts a keeper beside itself, and the others
//! find that keeper. It is a process of its own: it goes on when the one that
//! started it ends, and when it dies, whoever needs it next starts it again.
//!
//! In the folder of the store lies a folder `auto` with
//!
//! - `keeper.json`: where the keeper is, written when it serves;
//! - `keeper.lock`: held by who starts a keeper, and by a keeper that ends;
//! - `keeper.toml`: the settings that the last keeper was started with, without
//!   those that are as usual;
//! - `keeper.log`: what keepers print, 1 MiB at most;
//! - `secret`: made once for this folder. Only the user who made it may read it.
//!
//! `auto:<folder>?join=a:7717,b:7717,c:7717` is one store for several machines: a
//! keeper on each machine that is named, and clients everywhere. Those keepers do
//! not end by themselves, because each of them holds a copy.
//!
//! When an application is updated, its first new process asks the keeper of the old
//! program to end and starts the next one itself. Old processes go on with the new
//! keeper; they never put an older one in its place.

mod home;

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fs::File;
use std::io::{self, Write};
use std::net::{IpAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

pub(crate) use home::Announced;
pub use home::{announced, Announce, Build};
use home::{cut, end_of, lock_of, log_of, private, take, write_new, Home};

use crate::keeper::folder_store::blocking;
use crate::keeper::{Keeper, KeeperSettings, OpenOptions};
use crate::net::conn::Conn;
use crate::net::server::SILENCE;
use crate::net::wire::{Ask, Who};
use crate::net::{ask_one, Client, ClientSettings, Finds, Secret};

/// The folder of `auto:` without a name: the same as in the Python `App`.
const USUAL_FOLDER: &str = "./rustvello.celler";
const PORT: u16 = 7717;
/// An environment variable with the secret of keepers on several machines.
pub const SECRET: &str = "RUSTVELLO_CELLER_SECRET";
/// An environment variable that names the program `rustvello` for the keeper.
pub const PROGRAM: &str = "RUSTVELLO_KEEPER_PROGRAM";
/// Set for a process that is started as a keeper: the file with its settings.
const CONFIG: &str = "RUSTVELLO_KEEPER_CONFIG";
/// Set for it too: the [`Build`] of the program that starts it.
const STARTED_BY: &str = "RUSTVELLO_KEEPER_STARTED_BY";

/// How long a keeper may take from its start until it serves.
const START: Duration = Duration::from_secs(20);
/// Somebody else may start one at this moment.
const LOCKED: Duration = Duration::from_secs(25);
/// A keeper that is there answers in this time.
const ANSWERS: Duration = Duration::from_secs(3);
/// A start that failed is not tried again for so long.
const FAILED: Duration = Duration::from_secs(2);
/// Lines of it in an error.
const LINES: usize = 12;

/// Settings of `auto:`. All fields have a usual value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AutoSettings {
    /// Which of the names after `?join=` this machine is. Without it the name and
    /// the addresses of the machine are compared. A name that is not among them:
    /// this machine has no keeper.
    #[serde(rename = "auto_name")]
    pub name: Option<String>,
    /// The keeper of one machine ends so long after its last client has gone.
    pub linger_seconds: u64,
    /// The program that runs a keeper, with its first arguments; `--config
    /// <file>` is added. Empty: it is looked for, see [`keeper_main`].
    #[serde(skip)]
    pub program: Vec<String>,
    /// Environment variables for that program.
    #[serde(skip)]
    pub environment: Vec<(OsString, OsString)>,
}

impl Default for AutoSettings {
    fn default() -> Self {
        Self {
            name: None,
            linger_seconds: 60,
            program: Vec::new(),
            environment: Vec::new(),
        }
    }
}

/// The settings of `auto:` from one JSON object: those of the store, of the
/// connection and of [`AutoSettings`] side by side. The settings of the store count
/// for the process that starts the keeper.
pub fn options(json: &str) -> Result<OpenOptions, serde_json::Error> {
    type Fields = serde_json::Map<String, serde_json::Value>;
    let names = |usual: serde_json::Value| -> BTreeSet<String> {
        let fields = usual.as_object().cloned().unwrap_or_default();
        fields.into_iter().map(|(name, _)| name).collect()
    };
    let of_client = names(serde_json::to_value(ClientSettings::default())?);
    let of_auto = names(serde_json::to_value(AutoSettings::default())?);
    let (mut client, mut auto, mut store) = (Fields::new(), Fields::new(), Fields::new());
    for (name, value) in serde_json::from_str::<Fields>(json)? {
        let fields = if of_client.contains(&name) {
            &mut client
        } else if of_auto.contains(&name) {
            &mut auto
        } else {
            &mut store
        };
        fields.insert(name, value);
    }
    Ok(OpenOptions {
        store: serde_json::from_value(store.into())?,
        client: serde_json::from_value(client.into())?,
        auto: serde_json::from_value(auto.into())?,
        ..OpenOptions::default()
    })
}

fn wrong(message: String) -> RustvelloError {
    RustvelloError::Configuration { message }
}

fn on_file(path: &Path) -> impl FnOnce(io::Error) -> RustvelloError + '_ {
    move |error| wrong(format!("{}: {error}", path.display()))
}

// --- The address ---

/// `auto:<folder>[?join=<names>]`.
#[derive(Debug, PartialEq, Eq)]
struct Address {
    folder: PathBuf,
    /// `host:port` of every keeper of the store. Empty: one machine.
    join: Vec<String>,
}

fn parse(url: &str) -> RustvelloResult<Address> {
    let bad = |why: &str| {
        wrong(format!(
            "the address of a store that starts itself is auto:<folder> or \
             auto:<folder>?join=host:port,host:port: {why}"
        ))
    };
    let rest = url
        .strip_prefix("auto:")
        .ok_or_else(|| bad("it does not begin with auto:"))?;
    let rest = rest.strip_prefix("//").unwrap_or(rest);
    let (folder, join) = match rest.split_once('?') {
        None => (rest, Vec::new()),
        Some((folder, more)) => {
            let names = more
                .strip_prefix("join=")
                .ok_or_else(|| bad("after the `?` only `join=` is known"))?;
            (folder, names.split(',').map(str::trim).collect())
        }
    };
    let mut all: Vec<String> = Vec::new();
    for name in join {
        let (host, port) = split(name);
        let port = port.parse::<u16>().ok().filter(|port| *port > 0);
        let Some(port) = port.filter(|_| !host.is_empty() && !name.contains(['/', '@'])) else {
            return Err(bad(&format!("{name:?} is no host:port")));
        };
        let name = format!("{host}:{port}");
        if all.contains(&name) {
            return Err(bad(&format!("{name} is there twice")));
        }
        all.push(name);
    }
    let folder = if folder.is_empty() {
        USUAL_FOLDER
    } else {
        folder
    };
    Ok(Address {
        folder: folder.into(),
        join: all,
    })
}

/// The host and the port of a name; the usual port when it has none.
fn split(name: &str) -> (&str, String) {
    match name.rsplit_once(':') {
        // Colons in brackets belong to the address itself.
        Some((host, port)) if !port.contains(']') => (host, port.to_owned()),
        _ => (name, PORT.to_string()),
    }
}

// --- Which machine is this? ---

/// The name of `join` that is this machine; `None`: it has no keeper.
async fn own_name(join: &[String], told: Option<&str>) -> RustvelloResult<Option<String>> {
    let one = |mut found: Vec<&String>, how: &str| match found.len() {
        0 => Ok(None),
        1 => Ok(found.pop().cloned()),
        _ => Err(wrong(format!(
            "this machine is {} by its {how}: say which one with the setting `auto_name`",
            found
                .iter()
                .map(|name| name.as_str())
                .collect::<Vec<_>>()
                .join(" and ")
        ))),
    };
    if let Some(told) = told {
        let is_told = |name: &&String| {
            name.eq_ignore_ascii_case(told) || split(name).0.eq_ignore_ascii_case(told)
        };
        return one(join.iter().filter(is_told).collect(), "setting `auto_name`");
    }
    let host = hostname::get().unwrap_or_default();
    let host = host.to_string_lossy();
    let named = join.iter().filter(|name| same_host(split(name).0, &host));
    if let Some(name) = one(named.collect(), "host name")? {
        return Ok(Some(name));
    }
    let mut here = Vec::new();
    for name in join {
        let found = tokio::time::timeout(ANSWERS, tokio::net::lookup_host(name)).await;
        match found {
            Ok(Ok(mut at)) => {
                if at.any(|at| is_here(at.ip())) {
                    here.push(name);
                }
            }
            _ => tracing::warn!(%name, "this name has no address at the moment"),
        }
    }
    one(here, "addresses")
}

/// `keeper-1` and `keeper-1.example.org` are the same; two long names have to be
/// equal.
fn same_host(name: &str, host: &str) -> bool {
    let first = |name: &str| name.split('.').next().unwrap_or_default().to_owned();
    let is_short = |name: &str| !name.contains('.');
    !host.is_empty()
        && (name.eq_ignore_ascii_case(host)
            || (name.parse::<IpAddr>().is_err()
                && (is_short(name) || is_short(host))
                && first(name).eq_ignore_ascii_case(&first(host))))
}

/// A machine can only bind addresses of its own.
fn is_here(ip: IpAddr) -> bool {
    !ip.is_unspecified() && UdpSocket::bind((ip, 0)).is_ok()
}

// --- The keeper of this machine ---

/// Finds the keeper of this machine, and starts one when there is none.
struct Local {
    home: Home,
    settings: KeeperSettings,
    secret: Secret,
    /// The text of a secret that the user gave, for the environment of the keeper.
    given: Option<String>,
    auto: AutoSettings,
    /// The last start that failed.
    failed: Mutex<Option<(Instant, String)>>,
}

impl Local {
    /// The keeper that is there. The connection shows that it lives and knows the
    /// secret of this folder. An error: the one that was there last, if any, and why it
    /// is of no use.
    async fn find(&self) -> Result<(Announce, Arc<Conn>), Option<String>> {
        let Some(there) = self.home.announced() else {
            return Err(None);
        };
        match self.connect(&there).await {
            Ok(conn) => Ok((there, conn)),
            Err(error) => Err(Some(format!(
                "process {}, version {}: {error}",
                there.pid, there.build.version
            ))),
        }
    }

    async fn connect(&self, there: &Announce) -> RustvelloResult<Arc<Conn>> {
        Conn::open(&there.address, &self.secret, Who::Client, ANSWERS, SILENCE)
            .await
            .map_err(crate::net::conn::NoConn::error)
    }

    /// The keeper of this machine, started when there is none. When nobody waits
    /// for this any more, a start that has begun goes on.
    async fn ready(self: &Arc<Self>) -> RustvelloResult<(Announce, Arc<Conn>)> {
        if let Ok((there, conn)) = self.find().await {
            if !there.gives_way() || !self.ends(&there, &conn).await {
                return Ok((there, conn));
            }
        }
        if let Some((at, why)) = &*self.failed.lock().unwrap_or_else(PoisonError::into_inner) {
            if at.elapsed() < FAILED {
                return Err(RustvelloError::connection_err(why.as_str()));
            }
        }
        let path = lock_of(&self.home.announce());
        let lock = blocking(move || take(&path, LOCKED)).await??;
        let last = match self.find().await {
            // Another process was faster.
            Ok(found) => return Ok(found),
            Err(last) => last,
        };
        let this = Arc::clone(self);
        let started = blocking(move || this.start(lock, last)).await?;
        let failed = started.as_ref().err().map(ToString::to_string);
        *self.failed.lock().unwrap_or_else(PoisonError::into_inner) =
            failed.map(|why| (Instant::now(), why));
        let there = started?;
        let conn = self.connect(&there).await?;
        Ok((there, conn))
    }

    /// Ask the keeper of an older program to end. `false`: it goes on.
    async fn ends(&self, there: &Announce, conn: &Conn) -> bool {
        let own = Build::own();
        let note = format!("a program of version {} runs the next keeper", own.version);
        let asked = ask_one::<String>(conn, |no| Ask::End { no, note }, &());
        let refused = match tokio::time::timeout(ANSWERS, asked).await {
            Ok(Ok(_)) => None,
            Ok(Err(error)) => Some(error.to_string()),
            Err(_) => Some("it does not answer".to_owned()),
        };
        if let Some(why) = refused {
            tracing::warn!(pid = there.pid, version = %there.build.version, %why,
                "the keeper is older than this program and does not end: end it by hand");
            return false;
        }
        tracing::info!(old = %there.build.version, new = %own.version,
            "the keeper gives way to one of this program");
        // It takes the lock before it takes its address away: whoever waits for the
        // lock after that gets a folder that is free.
        let begin = Instant::now();
        while !conn.is_gone() && self.home.announced().as_ref() == Some(there) {
            if begin.elapsed() > LOCKED {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        true
    }

    /// Start a keeper and wait until it says where it is. `last`: the one before it.
    /// Blocking.
    fn start(&self, lock: File, last: Option<String>) -> RustvelloResult<Announce> {
        let old = self.home.announced();
        let config = self.home.config();
        let mut settings = self.settings.clone();
        // TOML has no word for "none", and no day has this hour.
        settings.store.nightly_hour.get_or_insert(24);
        let text = unusual(&settings)
            .map_err(|error| wrong(format!("the settings of the keeper: {error}")))?;
        write_new(&config, text.as_bytes()).map_err(on_file(&config))?;
        let log = log_of(&self.home.announce());
        let _ = cut(&log);
        let mut lock = Some(lock);
        // One that was killed a moment ago may not have let go of the folder yet.
        let mut again = true;
        loop {
            let from = std::fs::metadata(&log).map_or(0, |found| found.len());
            let mut child = self.spawn(&config, &log)?;
            let pid = child.id();
            let begin = Instant::now();
            let ended = loop {
                let now = self.home.announced();
                if let Some(there) = now.filter(|now| Some(now) != old.as_ref()) {
                    tracing::info!(pid, folder = %self.home.folder.display(),
                        address = %there.address, "started a Celler keeper");
                    let own = Build::own();
                    if there.build.is_older_than(&own) {
                        tracing::warn!(keeper = %there.build.version, this = %own.version,
                            "the program that runs the keeper is older than this one: update it");
                    }
                    // Somebody has to hear of its end, or its number stays taken.
                    in_background(move || {
                        let _ = child.wait();
                    });
                    return Ok(there);
                }
                if let Ok(Some(ended)) = child.try_wait() {
                    break Some(ended);
                }
                if begin.elapsed() > START {
                    break None;
                }
                std::thread::sleep(Duration::from_millis(5));
            };
            if ended.is_some() && again {
                again = false;
                std::thread::sleep(Duration::from_millis(200));
                continue;
            }
            let said = end_of(&log, from, 8 << 10).unwrap_or_default();
            let said = String::from_utf8_lossy(&said);
            let lines: Vec<&str> = said.lines().filter(|line| !line.is_empty()).collect();
            let said = lines[lines.len().saturating_sub(LINES)..].join("\n");
            let mut why = match ended {
                Some(ended) => format!("a keeper did not start: {ended}"),
                None => format!(
                    "a keeper (process {pid}) was started and does not serve after {} s; it goes on",
                    START.as_secs()
                ),
            };
            if let Some(last) = &last {
                why += &format!(". The keeper that was there before is of no use: {last}");
            }
            why += &format!(". The end of {}:\n{said}", log.display());
            if ended.is_none() {
                // A large store takes longer. Nobody else may start one meanwhile.
                let (home, lock) = (self.home.clone(), lock.take());
                in_background(move || {
                    while home.announced() == old && matches!(child.try_wait(), Ok(None)) {
                        std::thread::sleep(Duration::from_millis(100));
                    }
                    drop(lock);
                    let _ = child.wait();
                });
            }
            return Err(RustvelloError::connection_err(why));
        }
    }

    fn spawn(&self, config: &Path, log: &Path) -> RustvelloResult<Child> {
        let out = private().append(true).open(log).map_err(on_file(log))?;
        let more = out.try_clone().map_err(on_file(log))?;
        let mut command = program(&self.auto)?;
        command
            .arg("--config")
            .arg(config)
            .env(CONFIG, config)
            .env(STARTED_BY, Build::own().to_string())
            .envs(
                self.auto
                    .environment
                    .iter()
                    .map(|(name, value)| (name, value)),
            )
            .stdin(Stdio::null())
            .stdout(out)
            .stderr(more);
        if let Some(secret) = &self.given {
            command.env(SECRET, secret);
        }
        // Ctrl-C in the terminal of this process is not for the keeper.
        #[cfg(unix)]
        std::os::unix::process::CommandExt::process_group(&mut command, 0);
        #[cfg(windows)]
        {
            const DETACHED_PROCESS: u32 = 0x0000_0008;
            const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
            std::os::windows::process::CommandExt::creation_flags(
                &mut command,
                DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP,
            );
        }
        command.spawn().map_err(|error| {
            wrong(format!(
                "the program for the keeper, {}, does not start: {error}",
                command.get_program().to_string_lossy()
            ))
        })
    }
}

/// The settings that are not the usual ones, as TOML. The keeper can be an older
/// program: it then only refuses what somebody has really set, and not each setting
/// that is new.
fn unusual(settings: &KeeperSettings) -> Result<String, toml::ser::Error> {
    fn leave_out(all: &mut toml::Table, usual: &toml::Table) {
        all.retain(|name, value| match (value, usual.get(name)) {
            (toml::Value::Table(all), Some(toml::Value::Table(usual))) => {
                leave_out(all, usual);
                !all.is_empty()
            }
            (value, Some(usual)) => *value != *usual,
            (_, None) => true,
        });
    }
    let mut all = toml::Table::try_from(settings)?;
    leave_out(&mut all, &toml::Table::try_from(KeeperSettings::default())?);
    toml::to_string(&all)
}

fn in_background(work: impl FnOnce() + Send + 'static) {
    let started = std::thread::Builder::new()
        .name("celler-auto".into())
        .spawn(work);
    if let Err(error) = started {
        tracing::warn!(%error, "nobody waits for the end of the keeper");
    }
}

/// [`keeper_main`] was called: this program can be its own keeper.
static ITSELF: AtomicBool = AtomicBool::new(false);

/// The program that runs a keeper, without the settings.
fn program(auto: &AutoSettings) -> RustvelloResult<Command> {
    let of_rustvello = |path: PathBuf| {
        let mut command = Command::new(path);
        command.args(["celler", "serve"]);
        command
    };
    if let Some(path) = std::env::var_os(PROGRAM).filter(|path| !path.is_empty()) {
        return Ok(of_rustvello(path.into()));
    }
    if let Some((path, first)) = auto.program.split_first() {
        let mut command = Command::new(path);
        command.args(first);
        return Ok(command);
    }
    let own = std::env::current_exe().ok();
    if let Some(own) = own.as_ref().filter(|_| ITSELF.load(Ordering::Acquire)) {
        return Ok(Command::new(own));
    }
    let name = format!("rustvello{}", std::env::consts::EXE_SUFFIX);
    let beside = own.and_then(|own| Some(own.parent()?.to_owned()));
    let path = std::env::var_os("PATH").unwrap_or_default();
    let folders = beside.into_iter().chain(std::env::split_paths(&path));
    let mut found = folders.map(|folder| folder.join(&name));
    match found.find(|path| path.is_file()) {
        Some(path) => Ok(of_rustvello(path)),
        None => Err(wrong(format!(
            "`auto:` needs a program that runs the keeper, and there is no `{name}` beside this \
             program or on the PATH. Install it (`cargo install rustvello-cli`), or name it in \
             {PROGRAM}, or call `rustvello::celler::auto::keeper_main()` in the first line of \
             `main`. For one process alone use `file:<folder>`: it needs no keeper"
        ))),
    }
}

// --- Open ---

/// What an address means on this machine.
struct Plan {
    folder: PathBuf,
    join: Vec<String>,
    /// The name of this machine among them.
    own: Option<String>,
    /// The secret that the user gave; there is one when there are names.
    given: Option<String>,
}

impl Plan {
    async fn of(url: &str, options: &OpenOptions) -> RustvelloResult<Self> {
        let Address { folder, join } = parse(url)?;
        let is_given = |text: &String| !Secret::new(text).is_none();
        let given = options.secret.clone().filter(is_given);
        if join.is_empty() {
            if given.is_some() {
                return Err(wrong(
                    "`auto:` on one machine makes its own secret: give one only together with \
                     `?join=`"
                        .into(),
                ));
            }
            return Ok(Self {
                folder,
                join,
                own: None,
                given: None,
            });
        }
        let given = given.or_else(|| std::env::var(SECRET).ok().filter(is_given));
        if given.is_none() {
            return Err(wrong(format!(
                "`auto:` with `?join=` listens for other machines and needs a secret: give the \
                 same one to every machine, as a setting or in {SECRET}"
            )));
        }
        let own = own_name(&join, options.auto.name.as_deref()).await?;
        match &own {
            Some(own) => tracing::info!(%own, "this machine has a keeper of the store"),
            None => tracing::info!(
                names = %join.join(","),
                "this machine is none of the names: it only uses the store. If that is wrong, \
                 set `auto_name`"
            ),
        }
        Ok(Self {
            folder,
            join,
            own,
            given,
        })
    }

    /// The settings of the keeper of this machine. Blocking.
    fn keeper(&self, home: &Home, options: &OpenOptions) -> KeeperSettings {
        let settings = KeeperSettings {
            folder: home.folder.clone(),
            announce: Some(home.announce()),
            store: options.store.clone(),
            ..KeeperSettings::default()
        };
        let Some(own) = &self.own else {
            return KeeperSettings {
                listen: "127.0.0.1:0".into(),
                secret_file: Some(home.secret()),
                linger_seconds: Some(options.auto.linger_seconds),
                ..settings
            };
        };
        let (host, port) = split(own);
        let all = if host.starts_with('[') {
            "[::]"
        } else {
            "0.0.0.0"
        };
        KeeperSettings {
            listen: format!("{all}:{port}"),
            address: Some(own.clone()),
            secret_env: Some(SECRET.into()),
            referee: format!("peers:{}", self.join.join(",")),
            floor: self.join.len().min(settings.floor),
            ..settings
        }
    }

    /// Blocking.
    fn local(&self, options: &OpenOptions) -> RustvelloResult<Arc<Local>> {
        let home = Home::make(&self.folder)?;
        let secret = match &self.given {
            Some(given) => Secret::new(given),
            None => home.make_secret()?,
        };
        Ok(Arc::new(Local {
            settings: self.keeper(&home, options),
            home,
            secret,
            given: self.given.clone(),
            auto: options.auto.clone(),
            failed: Mutex::new(None),
        }))
    }
}

/// The keeper of one machine has a new address after each start.
#[async_trait]
impl Finds for Arc<Local> {
    async fn keepers(&self) -> RustvelloResult<Vec<String>> {
        let (there, _conn) = self.ready().await?;
        Ok(vec![there.address])
    }
}

/// Open `auto:..`: with a keeper on this machine when it needs one.
pub(crate) async fn open(url: &str, options: OpenOptions) -> RustvelloResult<Arc<Client>> {
    let plan = Plan::of(url, &options).await?;
    let is_alone = plan.join.is_empty();
    if !is_alone && plan.own.is_none() {
        let secret = Secret::new(plan.given.as_deref().unwrap_or_default());
        return Client::connect(plan.join, secret, options.client).await;
    }
    let client = options.client.clone();
    let (plan, local) = blocking(move || plan.local(&options).map(|local| (plan, local))).await??;
    if is_alone {
        // The connection stays until the client has its own.
        let (there, _conn) = local.ready().await?;
        let secret = local.secret.clone();
        return Client::connect_with(Arc::new(local), vec![there.address], secret, client).await;
    }
    // The others can serve although this machine cannot.
    let started = local.ready().await;
    if let Err(error) = &started {
        tracing::warn!(%error, "this machine has no keeper; trying those of the others");
    }
    let secret = local.secret.clone();
    match (Client::connect(plan.join, secret, client).await, started) {
        (Ok(client), started) => {
            let conn = started.ok().map(|(_, conn)| conn);
            tokio::spawn(watch(local, Arc::downgrade(&client), conn));
            Ok(client)
        }
        (Err(error), Ok(_)) => Err(error),
        (Err(error), Err(own)) => Err(RustvelloError::connection_err(format!(
            "{error}. The keeper of this machine: {own}"
        ))),
    }
}

/// Clients talk to the writer, on any machine, so they do not notice that the
/// keeper of their own is gone: this does.
async fn watch(local: Arc<Local>, client: Weak<Client>, mut conn: Option<Arc<Conn>>) {
    while client.strong_count() > 0 {
        if conn.as_ref().is_some_and(|conn| !conn.is_gone()) {
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        }
        conn = match local.ready().await {
            Ok((_, conn)) => Some(conn),
            Err(error) => {
                tracing::warn!(%error, "this machine has no keeper of the store");
                tokio::time::sleep(Duration::from_secs(5)).await;
                None
            }
        };
    }
}

/// The address that `auto:..` stands for at this moment, for tools: the keepers,
/// or the folder when no keeper of this machine runs. Starts nothing.
pub async fn whereabouts(url: &str) -> RustvelloResult<String> {
    let Address { folder, join } = parse(url)?;
    if !join.is_empty() {
        return Ok(format!("celler://{}", join.join(",")));
    }
    let as_folder = folder.display().to_string();
    let Ok(home) = Home::of(&folder) else {
        return Ok(as_folder);
    };
    let (Some(there), Some(secret)) = (home.announced(), home.read_secret()?) else {
        return Ok(as_folder);
    };
    let found = Conn::open(&there.address, &secret, Who::Client, ANSWERS, SILENCE).await;
    if found.is_err() {
        return Ok(as_folder);
    }
    // The secret of a folder has digits and letters only.
    let path = home.secret();
    let secret = std::fs::read_to_string(&path).map_err(on_file(&path))?;
    Ok(format!("celler://{}@{}", secret.trim(), there.address))
}

// --- Be the keeper ---

/// The settings of the keeper that `auto:..` has on this machine, for somebody who
/// runs it in the foreground. It does not end by itself, and with names its
/// secret comes from the environment variable [`SECRET`].
pub async fn keeper_settings(url: &str, options: OpenOptions) -> RustvelloResult<KeeperSettings> {
    let plan = Plan::of(url, &options).await?;
    if !plan.join.is_empty() && plan.own.is_none() {
        return Err(wrong(format!(
            "this machine is none of {}: say which one with its name",
            plan.join.join(", ")
        )));
    }
    let local = blocking(move || plan.local(&options)).await??;
    if let Ok((there, _)) = local.find().await {
        return Err(wrong(format!(
            "a keeper of {} runs already: process {}, at {}",
            there.folder.display(),
            there.pid,
            there.address
        )));
    }
    Ok(KeeperSettings {
        linger_seconds: None,
        ..local.settings.clone()
    })
}

/// The settings of a keeper in a TOML file.
pub fn read_config(path: &Path) -> RustvelloResult<KeeperSettings> {
    let text = std::fs::read_to_string(path).map_err(on_file(path))?;
    toml::from_str(&text).map_err(|error| wrong(format!("{}: {error}", path.display())))
}

/// Run a keeper until SIGTERM, Ctrl-C, or the end of its
/// [`KeeperSettings::linger_seconds`]. It then hands over and gives the folder back.
pub async fn run(settings: KeeperSettings) -> RustvelloResult<()> {
    let folder = settings.folder.clone();
    let stop = told_to_stop();
    tokio::pin!(stop);
    let mut keeper = tokio::select! {
        keeper = Keeper::start(settings) => keeper?,
        // Nobody got an answer yet, so there is nothing to finish.
        () = &mut stop => return Ok(()),
    };
    // Nobody has to read this: a closed output does not stop a keeper.
    let mut out = io::stdout();
    let (at, folder) = (keeper.address(), folder.display());
    let _ = writeln!(out, "Keeper of {folder} listens on {at}");
    let _ = out.flush();
    let idle = keeper.idle();
    tokio::pin!(idle);
    tokio::select! {
        why = keeper.wait() => {
            return Err(RustvelloError::connection_err(format!("the keeper stopped: {why}")));
        }
        () = &mut idle => {
            let _ = writeln!(out, "Keeper of {folder} ends: nobody uses it");
        }
        () = &mut stop => {}
    }
    tokio::select! {
        stopped = keeper.stop() => stopped,
        () = told_to_stop() => Err(RustvelloError::connection_err("stopped before it had handed over")),
    }
}

/// `true` from the moment on when somebody with the secret told this process to end.
static END: LazyLock<watch::Sender<bool>> = LazyLock::new(|| watch::Sender::new(false));

/// The answer to [`Ask::End`]: as SIGTERM, but over the network.
pub(crate) fn end_this_process(note: &str) -> RustvelloResult<String> {
    if END.receiver_count() == 0 {
        return Err(wrong(
            "this keeper is a part of another program and ends with that one".into(),
        ));
    }
    tracing::info!(%note, "this keeper was told to end");
    // Told twice is told once: a second signal ends the process at once.
    END.send_if_modified(|told| !std::mem::replace(told, true));
    Ok("it ends".into())
}

/// For a process that is a keeper: returns at SIGTERM, at Ctrl-C, and when a newer
/// program wants to run the keeper.
pub async fn told_to_stop() {
    let mut end = END.subscribe();
    tokio::select! {
        () = signalled() => {}
        _ = end.changed() => {}
    }
}

async fn signalled() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};

        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = terminate.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

/// For a program that is to be its own keeper: call this in the first line of
/// `main`. In a process that `auto:` started as a keeper it runs the keeper and
/// ends the process; in any other it returns at once, and from then on `auto:`
/// starts this program as the keeper.
///
/// Without it, `auto:` looks for the program `rustvello`: the one that the
/// environment variable [`PROGRAM`] names, one beside this program, one on the
/// PATH.
///
/// ```no_run
/// rustvello_celler::auto::keeper_main();
/// // .. the program itself
/// ```
pub fn keeper_main() {
    let Some(config) = std::env::var_os(CONFIG) else {
        ITSELF.store(true, Ordering::Release);
        return;
    };
    // On a thread of its own: `main` may be async already.
    let keeper = std::thread::spawn(move || {
        let settings = read_config(Path::new(&config))?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| {
                RustvelloError::connection_err(format!("no runtime for the keeper: {error}"))
            })?;
        runtime.block_on(run(settings))
    });
    let code = match keeper.join() {
        Ok(Ok(())) => 0,
        Ok(Err(error)) => {
            eprintln!("Error: {error}");
            1
        }
        // The panic has said why.
        Err(_) => 1,
    };
    std::process::exit(code);
}

#[cfg(test)]
mod tests;
