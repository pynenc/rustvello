//! A referee record in a Kubernetes object, changed with its `resourceVersion`.
//!
//! The record is JSON in a ConfigMap, under the data key `record`. A change is
//! a PUT that names the `resourceVersion` it was read with, so the API server
//! refuses it when somebody else was faster. Labels, annotations and other data
//! keys of the ConfigMap stay as they are.
//!
//! Only the files that Kubernetes puts into a pod are used, or explicit
//! settings: a kubeconfig is never read.
//!
//! Rights the service account needs, in its own namespace and nowhere else:
//!
//! ```yaml
//! rules:
//!   - apiGroups: [""]
//!     resources: [configmaps]
//!     resourceNames: [<name of the ConfigMap>]
//!     verbs: [get, update]
//!   # Kubernetes cannot limit "create" to one name. Leave this rule out when
//!   # the ConfigMap is made beforehand, without any data.
//!   - apiGroups: [""]
//!     resources: [configmaps]
//!     verbs: [create]
//! ```

use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use reqwest::blocking::Client;
use reqwest::{Certificate, Method};
use serde_json::{json, Value};

use crate::referee::{Record, Referee, RefereeError, Version};

/// Where Kubernetes puts the files of the service account in a pod.
const POD_FOLDER: &str = "/var/run/secrets/kubernetes.io/serviceaccount";
/// The data key that holds the record.
const KEY: &str = "record";

/// Where the API server is and which ConfigMap holds the record.
#[derive(Debug, Clone)]
pub struct KubernetesSettings {
    /// `https://host:port` of the API server.
    pub server: String,
    /// The certificates the server's own one has to come from. `None` for plain
    /// `http`, or when the machine trusts the certificate anyway.
    pub ca_file: Option<PathBuf>,
    /// File with the token. Read again for each request, because it changes.
    pub token_file: Option<PathBuf>,
    pub namespace: String,
    /// Name of the ConfigMap.
    pub name: String,
    /// Time for one request; the connection has to stand after half of it.
    pub limit: Duration,
}

impl KubernetesSettings {
    /// The settings of the pod this process runs in.
    pub fn in_pod(name: &str) -> Result<Self, RefereeError> {
        Self::from_pod(
            name,
            Path::new(POD_FOLDER),
            std::env::var("KUBERNETES_SERVICE_HOST").ok(),
            std::env::var("KUBERNETES_SERVICE_PORT").ok(),
        )
    }

    fn from_pod(
        name: &str,
        folder: &Path,
        host: Option<String>,
        port: Option<String>,
    ) -> Result<Self, RefereeError> {
        let host = host.filter(|host| !host.is_empty()).ok_or_else(|| {
            RefereeError::Away("KUBERNETES_SERVICE_HOST is not set: this is no pod".into())
        })?;
        let port = port
            .filter(|port| !port.is_empty())
            .unwrap_or_else(|| "443".into());
        // An IPv6 address needs brackets in front of a port.
        let server = if host.contains(':') {
            format!("https://[{host}]:{port}")
        } else {
            format!("https://{host}:{port}")
        };
        Ok(Self {
            server,
            ca_file: Some(folder.join("ca.crt")),
            token_file: Some(folder.join("token")),
            namespace: read_text(&folder.join("namespace"))?,
            name: name.to_owned(),
            limit: Duration::from_secs(5),
        })
    }
}

/// The referee record in one ConfigMap.
pub struct KubernetesReferee {
    settings: KubernetesSettings,
    /// The open connections, with the certificates they were made with.
    connection: Mutex<Option<(Option<Vec<u8>>, Client)>>,
    /// The ConfigMap as last seen, so that a change keeps what is not ours.
    seen: Mutex<Option<Value>>,
}

/// An answer of the API server.
struct Answer {
    status: u16,
    /// Its `Date` header, in microseconds.
    date: Option<i64>,
    body: Vec<u8>,
}

/// A request without an answer.
enum Failed {
    /// It never left this machine.
    BeforeSending(String),
    /// It may have been carried out.
    AfterSending(String),
}

impl KubernetesReferee {
    pub fn new(settings: KubernetesSettings) -> Result<Self, RefereeError> {
        for (what, value) in [
            ("namespace", &settings.namespace),
            ("ConfigMap name", &settings.name),
        ] {
            let fits = !value.is_empty()
                && value.bytes().all(|byte| {
                    byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"-.".contains(&byte)
                });
            if !fits {
                return Err(RefereeError::Away(format!(
                    "{value:?} is no Kubernetes {what}"
                )));
            }
        }
        Ok(Self {
            settings,
            connection: Mutex::new(None),
            seen: Mutex::new(None),
        })
    }

    fn all_url(&self) -> String {
        format!(
            "{}/api/v1/namespaces/{}/configmaps",
            self.settings.server.trim_end_matches('/'),
            self.settings.namespace
        )
    }

    fn url(&self) -> String {
        format!("{}/{}", self.all_url(), self.settings.name)
    }

    /// The connections; new ones when the certificate file has changed.
    fn client(&self) -> Result<Client, RefereeError> {
        let ca = match &self.settings.ca_file {
            Some(path) => Some(read_file(path)?),
            None => None,
        };
        let mut connection = lock(&self.connection);
        if let Some((with, client)) = connection.as_ref() {
            if *with == ca {
                return Ok(client.clone());
            }
        }
        let mut builder = Client::builder()
            .timeout(self.settings.limit)
            .connect_timeout(self.settings.limit / 2)
            // A connection that was idle for long may be dead, and a write on it
            // would end without a clear answer.
            .pool_idle_timeout(Duration::from_secs(20))
            // The token goes to this server only, and a write is sent once.
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never());
        if let Some(pem) = &ca {
            let certificates = Certificate::from_pem_bundle(pem)
                .map_err(|error| away("the certificate file cannot be read", &error))?;
            if certificates.is_empty() {
                return Err(RefereeError::Away(
                    "the certificate file holds no certificate".into(),
                ));
            }
            builder = builder.tls_certs_only(certificates);
        }
        let client = builder
            .build()
            .map_err(|error| away("no connection can be made", &error))?;
        *connection = Some((ca, client.clone()));
        Ok(client)
    }

    fn ask(&self, method: Method, url: &str, body: Option<&Value>) -> Result<Answer, Failed> {
        let before = |error: RefereeError| Failed::BeforeSending(error.to_string());
        let mut request = self.client().map_err(before)?.request(method, url);
        if let Some(path) = &self.settings.token_file {
            request = request.bearer_auth(read_text(path).map_err(before)?);
        }
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = request.send().map_err(|error| {
            let text = with_causes(&error);
            if error.is_connect() || error.is_builder() {
                Failed::BeforeSending(text)
            } else {
                Failed::AfterSending(text)
            }
        })?;
        let status = response.status().as_u16();
        let date = response
            .headers()
            .get(reqwest::header::DATE)
            .and_then(|value| value.to_str().ok())
            .and_then(http_date);
        let body = response
            .bytes()
            .map_err(|error| Failed::AfterSending(with_causes(&error)))?
            .to_vec();
        Ok(Answer { status, date, body })
    }

    /// The ConfigMap as it is now.
    fn get(&self) -> Result<Option<Value>, RefereeError> {
        let answer = self
            .ask(Method::GET, &self.url(), None)
            .map_err(|failed| match failed {
                Failed::BeforeSending(text) | Failed::AfterSending(text) => {
                    RefereeError::Away(text)
                }
            })?;
        match answer.status {
            200 => {
                let object: Value = serde_json::from_slice(&answer.body)
                    .map_err(|error| away("the answer is no JSON", &error))?;
                if version_of(&object).is_none() {
                    return Err(RefereeError::Away(
                        "the ConfigMap came without a resourceVersion".into(),
                    ));
                }
                *lock(&self.seen) = Some(object.clone());
                Ok(Some(object))
            }
            404 => Ok(None),
            _ => Err(RefereeError::Away(answer.refusal())),
        }
    }

    /// Change `object`, which still has the version it was read with.
    fn put(&self, mut object: Value, record: &Record) -> Result<Version, RefereeError> {
        let text = record_text(record)?;
        match object.get_mut("data").and_then(Value::as_object_mut) {
            Some(data) => {
                data.insert(KEY.into(), Value::String(text));
            }
            None => object["data"] = json!({ KEY: text }),
        }
        match self.ask(Method::PUT, &self.url(), Some(&object)) {
            // Deleted since it was read: that is a change too.
            Ok(answer) if answer.status == 404 => Err(RefereeError::Changed),
            other => self.written(other),
        }
    }

    /// What the answer to a POST or PUT means.
    fn written(&self, answer: Result<Answer, Failed>) -> Result<Version, RefereeError> {
        let answer = match answer {
            Ok(answer) => answer,
            Err(Failed::BeforeSending(text)) => return Err(RefereeError::Away(text)),
            Err(Failed::AfterSending(text)) => return Err(RefereeError::Unclear(text)),
        };
        match answer.status {
            200..=299 => {
                let object: Option<Value> = serde_json::from_slice(&answer.body).ok();
                let version = object.as_ref().and_then(version_of);
                match version {
                    Some(version) => {
                        *lock(&self.seen) = object;
                        Ok(version)
                    }
                    None => Err(RefereeError::Unclear(
                        "written, but the answer names no resourceVersion".into(),
                    )),
                }
            }
            409 => Err(RefereeError::Changed),
            // The API server may fail after its own store took the write.
            408 | 500..=599 => Err(RefereeError::Unclear(answer.refusal())),
            _ => Err(RefereeError::Away(answer.refusal())),
        }
    }
}

impl Referee for KubernetesReferee {
    fn read(&self) -> Result<Option<(Version, Record)>, RefereeError> {
        let Some(object) = self.get()? else {
            return Ok(None);
        };
        let Some(record) = record_of(&object)? else {
            return Ok(None);
        };
        Ok(version_of(&object).map(|version| (version, record)))
    }

    fn write(&self, expect: Option<&Version>, record: &Record) -> Result<Version, RefereeError> {
        let Some(expect) = expect else {
            let object = json!({
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {
                    "name": self.settings.name,
                    "namespace": self.settings.namespace,
                },
                "data": { KEY: record_text(record)? },
            });
            let answer = self.ask(Method::POST, &self.all_url(), Some(&object));
            // An account that may only change this one ConfigMap hears "no" here,
            // whether the ConfigMap is there or not.
            let refused = matches!(&answer, Ok(answer) if answer.status == 403);
            let made = self.written(answer);
            if !refused && made != Err(RefereeError::Changed) {
                return made;
            }
            // Made beforehand without a record the ConfigMap is as good as absent,
            // and its version still guards the change.
            return match self.get()? {
                Some(object) if record_of(&object)?.is_none() => self.put(object, record),
                None if refused => made,
                _ => Err(RefereeError::Changed),
            };
        };
        // Without a version the API server would overwrite whatever is there.
        if expect.0.is_empty() {
            return Err(RefereeError::Changed);
        }
        let seen = lock(&self.seen).clone();
        let object = match seen.filter(|object| version_of(object).as_ref() == Some(expect)) {
            Some(object) => object,
            None => match self.get()? {
                Some(object) if version_of(&object).as_ref() == Some(expect) => object,
                _ => return Err(RefereeError::Changed),
            },
        };
        self.put(object, record)
    }

    fn has_clock(&self) -> bool {
        true
    }

    /// The `Date` header of a fresh answer: right to about a second.
    fn clock(&self) -> Option<i64> {
        self.ask(Method::GET, &self.url(), None).ok()?.date
    }

    fn describe(&self) -> String {
        format!(
            "ConfigMap {}/{} at {}",
            self.settings.namespace, self.settings.name, self.settings.server
        )
    }
}

impl Answer {
    /// The status, and the server's own words when there are any.
    fn refusal(&self) -> String {
        let message = serde_json::from_slice::<Value>(&self.body)
            .ok()
            .and_then(|body| body["message"].as_str().map(str::to_owned))
            .unwrap_or_default();
        let message: String = message.chars().take(300).collect();
        match self.status {
            401 | 403 => format!(
                "the API server does not allow it ({}): {message}",
                self.status
            ),
            status => format!("the API server answered {status}: {message}"),
        }
    }
}

fn version_of(object: &Value) -> Option<Version> {
    object["metadata"]["resourceVersion"]
        .as_str()
        .filter(|version| !version.is_empty())
        .map(|version| Version(version.to_owned()))
}

/// `None`: the ConfigMap has no record yet. A record that cannot be read is an
/// error, never an absent one: somebody would write a first record over it.
fn record_of(object: &Value) -> Result<Option<Record>, RefereeError> {
    match &object["data"][KEY] {
        Value::Null => Ok(None),
        Value::String(text) => serde_json::from_str(text)
            .map(Some)
            .map_err(|error| away("the ConfigMap holds a record that cannot be read", &error)),
        _ => Err(RefereeError::Away(
            "the ConfigMap holds a record that is no text".into(),
        )),
    }
}

fn record_text(record: &Record) -> Result<String, RefereeError> {
    serde_json::to_string(record).map_err(|error| away("the record cannot be written", &error))
}

fn away(what: &str, error: &dyn std::error::Error) -> RefereeError {
    RefereeError::Away(format!("{what}: {}", with_causes(error)))
}

/// The error and what is behind it: the first text alone rarely says enough.
fn with_causes(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut cause = error.source();
    while let Some(error) = cause {
        text = format!("{text}: {error}");
        cause = error.source();
    }
    text
}

fn read_file(path: &Path) -> Result<Vec<u8>, RefereeError> {
    std::fs::read(path).map_err(|error| away(&path.display().to_string(), &error))
}

fn read_text(path: &Path) -> Result<String, RefereeError> {
    let text =
        std::fs::read_to_string(path).map_err(|error| away(&path.display().to_string(), &error))?;
    Ok(text.trim().to_owned())
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// `Tue, 29 Dec 2026 22:48:04 GMT` in microseconds since 1970.
fn http_date(text: &str) -> Option<i64> {
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let words: Vec<&str> = text.split_ascii_whitespace().collect();
    let [_, day, month, year, time, "GMT"] = words[..] else {
        return None;
    };
    let day: i64 = day.parse().ok()?;
    let month = i64::try_from(MONTHS.iter().position(|name| *name == month)?).ok()? + 1;
    let year: i64 = year.parse().ok()?;
    let mut clock = time.split(':').map(str::parse::<i64>);
    let hour = clock.next()?.ok()?;
    let minute = clock.next()?.ok()?;
    let second = clock.next()?.ok()?;
    let fits = (1..=31).contains(&day)
        && (1970..=9999).contains(&year)
        && (0..24).contains(&hour)
        && (0..60).contains(&minute)
        && (0..=60).contains(&second)
        && clock.next().is_none();
    if !fits {
        return None;
    }
    // Days since 1970, with the year beginning in March so that a leap day is
    // the last day of a year.
    let (y, m) = if month > 2 {
        (year, month - 3)
    } else {
        (year - 1, month + 9)
    };
    let days = 365 * y + y / 4 - y / 100 + y / 400 + (153 * m + 2) / 5 + day - 1 - 719_468;
    Some((days * 86_400 + hour * 3_600 + minute * 60 + second) * 1_000_000)
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::thread::JoinHandle;

    use tempfile::TempDir;

    use super::*;
    use crate::referee::{Place, PlaceKind};

    /// What the fake server does wrong with one request.
    #[derive(Clone, Copy)]
    enum Fault {
        Fine,
        /// Close the connection without doing anything.
        CloseBefore,
        /// Do it, then close the connection without an answer.
        CloseAfter,
        /// Do it, and answer too late.
        Slow(Duration),
        /// Answer this and do nothing.
        Refuse(u16),
        /// Do it, and answer this.
        Fail(u16),
    }

    #[derive(Default)]
    struct State {
        object: Option<Value>,
        version: u64,
        faults: VecDeque<Fault>,
        /// Method and `Authorization` header of each request.
        asked: Vec<(String, String)>,
    }

    /// An API server that knows one ConfigMap and the rules of its version.
    struct FakeApi {
        address: SocketAddr,
        state: Arc<Mutex<State>>,
        stop: Arc<AtomicBool>,
        thread: Option<JoinHandle<()>>,
    }

    impl FakeApi {
        fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let state = Arc::new(Mutex::new(State::default()));
            let stop = Arc::new(AtomicBool::new(false));
            let thread = {
                let state = Arc::clone(&state);
                let stop = Arc::clone(&stop);
                std::thread::spawn(move || {
                    for stream in listener.incoming() {
                        if stop.load(Ordering::SeqCst) {
                            return;
                        }
                        let state = Arc::clone(&state);
                        // A slow answer must not hold up the next request.
                        std::thread::spawn(move || {
                            let _ = serve(&stream.unwrap(), &state);
                        });
                    }
                })
            };
            Self {
                address,
                state,
                stop,
                thread: Some(thread),
            }
        }

        fn referee(&self) -> KubernetesReferee {
            KubernetesReferee::new(self.settings()).unwrap()
        }

        fn settings(&self) -> KubernetesSettings {
            KubernetesSettings {
                server: format!("http://{}", self.address),
                ca_file: None,
                token_file: None,
                namespace: "shop".into(),
                name: "celler".into(),
                limit: Duration::from_secs(5),
            }
        }

        fn next(&self, faults: &[Fault]) {
            lock(&self.state).faults = faults.iter().copied().collect();
        }

        fn object(&self) -> Option<Value> {
            lock(&self.state).object.clone()
        }
    }

    impl Drop for FakeApi {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::SeqCst);
            let _ = TcpStream::connect(self.address);
            if let Some(thread) = self.thread.take() {
                let _ = thread.join();
            }
        }
    }

    fn serve(stream: &TcpStream, state: &Mutex<State>) -> std::io::Result<()> {
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        reader.read_line(&mut line)?;
        let mut words = line.split_ascii_whitespace();
        let method = words.next().unwrap_or_default().to_owned();
        let path = words.next().unwrap_or_default().to_owned();
        let (mut length, mut token) = (0, String::new());
        loop {
            let mut header = String::new();
            if reader.read_line(&mut header)? == 0 || header.trim().is_empty() {
                break;
            }
            let (name, value) = header.split_once(':').unwrap_or_default();
            match name.to_ascii_lowercase().as_str() {
                "content-length" => length = value.trim().parse().unwrap_or(0),
                "authorization" => value.trim().clone_into(&mut token),
                _ => {}
            }
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body)?;

        let (fault, answer) = {
            let mut state = lock(state);
            state.asked.push((method.clone(), token));
            let fault = state.faults.pop_front().unwrap_or(Fault::Fine);
            let answer = match fault {
                Fault::CloseBefore => return Ok(()),
                Fault::Refuse(status) => (status, json!({ "message": "refused" })),
                _ => carry_out(&mut state, &method, &path, &body),
            };
            (fault, answer)
        };
        let (status, body) = match fault {
            Fault::CloseAfter => return Ok(()),
            Fault::Slow(time) => {
                std::thread::sleep(time);
                answer
            }
            Fault::Fail(status) => (status, json!({ "message": "timed out" })),
            _ => answer,
        };
        let body = body.to_string();
        let mut stream = stream;
        write!(
            stream,
            "HTTP/1.1 {status} X\r\nDate: Tue, 29 Dec 2026 22:48:04 GMT\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    fn store(state: &mut State, mut object: Value) -> Value {
        state.version += 1;
        object["metadata"]["resourceVersion"] = json!(state.version.to_string());
        state.object = Some(object.clone());
        object
    }

    /// The rules of the real one, also the one that a PUT without a version
    /// overwrites.
    fn carry_out(state: &mut State, method: &str, path: &str, body: &[u8]) -> (u16, Value) {
        const ALL: &str = "/api/v1/namespaces/shop/configmaps";
        let says = |status: u16, message: &str| (status, json!({ "message": message }));
        let sent: Option<Value> = serde_json::from_slice(body).ok();
        let there = path == format!("{ALL}/celler");
        match (method, sent) {
            ("GET", _) if there => match &state.object {
                Some(object) => (200, object.clone()),
                None => says(404, "not found"),
            },
            ("POST", Some(sent)) if path == ALL => {
                if state.object.is_some() {
                    return says(409, "already exists");
                }
                (201, store(state, sent))
            }
            ("PUT", Some(sent)) if there => {
                let Some(object) = &state.object else {
                    return says(404, "not found");
                };
                let named = version_of(&sent);
                if named.is_some() && named != version_of(object) {
                    return says(409, "the object has been modified");
                }
                (200, store(state, sent))
            }
            _ => says(404, "no such path"),
        }
    }

    fn record(epoch: u64) -> Record {
        Record {
            store: [7; 16],
            format: 1,
            epoch,
            writer: [1; 16],
            limit_ms: 5_000,
            list: vec![Place {
                id: [1; 16],
                kind: PlaceKind::Keeper,
                address: "keeper-1:7000".into(),
                ground: crate::referee::Ground::default(),
            }],
            epochs: vec![(epoch, 1)],
            notes: Vec::new(),
            forced: false,
        }
    }

    fn is_away<T>(answer: &Result<T, RefereeError>) -> bool {
        matches!(answer, Err(RefereeError::Away(_)))
    }

    fn is_unclear<T>(answer: &Result<T, RefereeError>) -> bool {
        matches!(answer, Err(RefereeError::Unclear(_)))
    }

    #[test]
    fn the_record_changes_only_if_nobody_changed_it_since_it_was_read() {
        let api = FakeApi::start();
        let (one, two) = (api.referee(), api.referee());
        assert_eq!(one.read(), Ok(None));
        let first = one.write(None, &record(1)).unwrap();
        assert_eq!(two.read(), Ok(Some((first.clone(), record(1)))));
        assert_eq!(two.write(None, &record(9)), Err(RefereeError::Changed));

        let second = two.write(Some(&first), &record(2)).unwrap();
        assert_ne!(first, second);
        // `one` still holds the object of the first version.
        assert_eq!(
            one.write(Some(&first), &record(3)),
            Err(RefereeError::Changed)
        );
        assert_eq!(one.read(), Ok(Some((second, record(2)))));
    }

    /// Fails if the first record needs the right to create a ConfigMap although one
    /// was made beforehand.
    #[test]
    fn an_account_that_may_not_create_fills_the_configmap_that_is_there() {
        let api = FakeApi::start();
        let referee = api.referee();
        api.next(&[Fault::Refuse(403)]);
        assert!(is_away(&referee.write(None, &record(1))));
        assert_eq!(api.object(), None);

        store(
            &mut lock(&api.state),
            json!({ "metadata": { "name": "celler" } }),
        );
        api.next(&[Fault::Refuse(403)]);
        let version = referee.write(None, &record(1)).unwrap();
        assert_eq!(referee.read(), Ok(Some((version.clone(), record(1)))));

        // Somebody else was faster.
        api.next(&[Fault::Refuse(403)]);
        assert_eq!(referee.write(None, &record(2)), Err(RefereeError::Changed));
        assert_eq!(referee.read(), Ok(Some((version, record(1)))));
    }

    #[test]
    fn one_of_many_writers_wins_each_round() {
        let api = FakeApi::start();
        api.referee().write(None, &record(0)).unwrap();
        let wins: u64 = std::thread::scope(|scope| {
            let threads: Vec<_> = (0..4)
                .map(|_| {
                    scope.spawn(|| {
                        let referee = api.referee();
                        let mut wins = 0;
                        for _ in 0..10 {
                            let (version, now) = referee.read().unwrap().unwrap();
                            match referee.write(Some(&version), &record(now.epoch + 1)) {
                                Ok(_) => wins += 1,
                                Err(error) => assert_eq!(error, RefereeError::Changed),
                            }
                        }
                        wins
                    })
                })
                .collect();
            threads
                .into_iter()
                .map(|thread| thread.join().unwrap())
                .sum()
        });
        let (_, last) = api.referee().read().unwrap().unwrap();
        assert_eq!(last.epoch, wins);
    }

    #[test]
    fn a_write_without_an_answer_is_unclear_and_can_be_read_back() {
        let api = FakeApi::start();
        let referee = api.referee();
        api.next(&[Fault::CloseAfter]);
        assert!(is_unclear(&referee.write(None, &record(1))));
        let (version, found) = referee.read().unwrap().unwrap();
        assert_eq!(found, record(1));

        api.next(&[Fault::CloseBefore]);
        assert!(is_unclear(&referee.write(Some(&version), &record(2))));
        assert_eq!(referee.read(), Ok(Some((version, record(1)))));
    }

    #[test]
    fn a_write_that_is_answered_too_late_is_unclear() {
        let api = FakeApi::start();
        let version = api.referee().write(None, &record(1)).unwrap();
        let hasty = KubernetesReferee::new(KubernetesSettings {
            limit: Duration::from_millis(200),
            ..api.settings()
        })
        .unwrap();
        hasty.read().unwrap();
        api.next(&[Fault::Slow(Duration::from_millis(500))]);
        assert!(is_unclear(&hasty.write(Some(&version), &record(2))));
        let (_, found) = api.referee().read().unwrap().unwrap();
        assert_eq!(found, record(2));
    }

    #[test]
    fn a_failed_server_leaves_a_write_unclear_and_a_read_away() {
        let api = FakeApi::start();
        let referee = api.referee();
        let version = referee.write(None, &record(1)).unwrap();
        api.next(&[Fault::Fail(500)]);
        assert!(is_unclear(&referee.write(Some(&version), &record(2))));
        api.next(&[Fault::Refuse(500), Fault::CloseBefore]);
        assert!(is_away(&referee.read()));
        assert!(is_away(&referee.read()));
        let (_, found) = referee.read().unwrap().unwrap();
        assert_eq!(found, record(2));
    }

    #[test]
    fn a_refused_write_wrote_nothing() {
        let api = FakeApi::start();
        let referee = api.referee();
        let version = referee.write(None, &record(1)).unwrap();
        for status in [401, 403, 422, 429] {
            api.next(&[Fault::Refuse(status)]);
            assert!(is_away(&referee.write(Some(&version), &record(2))));
        }
        assert_eq!(referee.read(), Ok(Some((version, record(1)))));
    }

    #[test]
    fn a_write_that_never_left_is_away() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let referee = KubernetesReferee::new(KubernetesSettings {
            server: format!("http://{address}"),
            ca_file: None,
            token_file: None,
            namespace: "shop".into(),
            name: "celler".into(),
            limit: Duration::from_secs(2),
        })
        .unwrap();
        assert!(is_away(&referee.write(None, &record(1))));
        assert!(is_away(&referee.read()));
        assert_eq!(referee.clock(), None);
    }

    #[test]
    fn a_write_without_a_version_never_overwrites() {
        let api = FakeApi::start();
        let referee = api.referee();
        let version = referee.write(None, &record(1)).unwrap();
        assert_eq!(
            referee.write(Some(&Version(String::new())), &record(2)),
            Err(RefereeError::Changed)
        );
        assert_eq!(referee.read(), Ok(Some((version, record(1)))));
    }

    #[test]
    fn a_deleted_config_map_is_a_change() {
        let api = FakeApi::start();
        let referee = api.referee();
        let version = referee.write(None, &record(1)).unwrap();
        lock(&api.state).object = None;
        assert_eq!(
            referee.write(Some(&version), &record(2)),
            Err(RefereeError::Changed)
        );
        assert_eq!(referee.read(), Ok(None));
    }

    #[test]
    fn a_config_map_made_beforehand_takes_the_first_record_and_keeps_its_labels() {
        let api = FakeApi::start();
        lock(&api.state).version = 5;
        lock(&api.state).object = Some(json!({
            "metadata": { "name": "celler", "resourceVersion": "5", "labels": { "app": "shop" } },
        }));
        let (one, two) = (api.referee(), api.referee());
        assert_eq!(one.read(), Ok(None));
        let version = one.write(None, &record(1)).unwrap();
        assert_eq!(two.write(None, &record(1)), Err(RefereeError::Changed));
        // `two` has not seen this version's object yet, and asks for it.
        two.write(Some(&version), &record(2)).unwrap();
        let object = api.object().unwrap();
        assert_eq!(object["metadata"]["labels"]["app"], "shop");
    }

    #[test]
    fn a_record_that_cannot_be_read_is_not_an_absent_one() {
        let api = FakeApi::start();
        lock(&api.state).object = Some(json!({
            "metadata": { "resourceVersion": "5" },
            "data": { "record": "{ half" },
        }));
        let referee = api.referee();
        assert!(is_away(&referee.read()));
        assert!(is_away(&referee.write(None, &record(1))));
        assert_eq!(api.object().unwrap()["data"]["record"], "{ half");
    }

    #[test]
    fn the_token_is_read_again_for_each_request() {
        let api = FakeApi::start();
        let folder = TempDir::new().unwrap();
        let token_file = folder.path().join("token");
        std::fs::write(&token_file, "first\n").unwrap();
        let referee = KubernetesReferee::new(KubernetesSettings {
            token_file: Some(token_file.clone()),
            ..api.settings()
        })
        .unwrap();
        referee.read().unwrap();
        std::fs::write(&token_file, "second\n").unwrap();
        referee.read().unwrap();
        std::fs::remove_file(&token_file).unwrap();
        assert!(is_away(&referee.write(None, &record(1))));
        let asked = lock(&api.state).asked.clone();
        let expected = ["Bearer first", "Bearer second"].map(|token| ("GET".into(), token.into()));
        assert_eq!(asked, expected);
    }

    #[test]
    fn the_settings_come_from_the_files_of_the_pod() {
        let folder = TempDir::new().unwrap();
        let pod = |host: Option<&str>, port: Option<&str>| {
            KubernetesSettings::from_pod(
                "celler",
                folder.path(),
                host.map(str::to_owned),
                port.map(str::to_owned),
            )
        };
        assert!(is_away(&pod(Some("10.0.0.1"), Some("443"))));
        std::fs::write(folder.path().join("namespace"), "shop\n").unwrap();
        assert!(is_away(&pod(None, None)));
        let settings = pod(Some("10.0.0.1"), Some("6443")).unwrap();
        assert_eq!(settings.server, "https://10.0.0.1:6443");
        assert_eq!(settings.namespace, "shop");
        assert_eq!(settings.token_file, Some(folder.path().join("token")));
        let settings = pod(Some("fd00::1"), None).unwrap();
        assert_eq!(settings.server, "https://[fd00::1]:443");
        // No certificate file: nothing is sent, and certainly not unchecked.
        let referee = KubernetesReferee::new(settings).unwrap();
        assert!(is_away(&referee.write(None, &record(1))));
    }

    #[test]
    fn a_name_that_would_change_the_address_is_refused() {
        for name in ["", "../secrets/x", "a b", "a?b", "Upper"] {
            let settings = KubernetesSettings {
                server: "http://127.0.0.1:1".into(),
                ca_file: None,
                token_file: None,
                namespace: "shop".into(),
                name: name.into(),
                limit: Duration::from_secs(1),
            };
            assert!(is_away(&KubernetesReferee::new(settings)), "{name}");
        }
    }

    #[test]
    fn the_clock_is_the_date_of_the_answer() {
        let api = FakeApi::start();
        assert_eq!(api.referee().clock(), Some(1_798_584_484_000_000));
        api.next(&[Fault::CloseBefore]);
        assert_eq!(api.referee().clock(), None);
        assert!(api.referee().has_clock(), "it only did not answer");
        assert_eq!(http_date("Thu, 01 Jan 1970 00:00:00 GMT"), Some(0));
        assert_eq!(
            http_date("Thu, 29 Feb 2024 12:00:01 GMT"),
            Some(1_709_208_001_000_000)
        );
        for bad in [
            "",
            "yesterday",
            "Thu, 01 Foo 1970 00:00:00 GMT",
            "Thu, 01 Jan 1970 25:00:00 GMT",
            "Thu, 01 Jan 1970 00:00 GMT",
        ] {
            assert_eq!(http_date(bad), None, "{bad}");
        }
    }
}
