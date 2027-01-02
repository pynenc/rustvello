//! The ways of a client to the keepers of one store: where they are, which of them
//! writes, and the connections.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use rustvello_core::error::RustvelloResult;
use tokio::sync::watch;
use tokio::time::{timeout, timeout_at, Instant};

use super::conn::{Conn, NoConn};
use super::looks::Place;
use super::secret::Secret;
use super::wire::Who;
use crate::keeper::hex;

/// How long one keeper may take to take a connection.
const CONNECT: Duration = Duration::from_secs(3);
/// When there are other keepers, a call waits only so long for a connection and then
/// asks one of those. The connection is opened all the same, for who comes later.
const ELSEWHERE: Duration = Duration::from_millis(500);
/// A keeper that did not answer is asked after the others for so long, unless one of
/// them says that it is the writer.
const LAST: Duration = Duration::from_secs(5);
/// Names have to turn into addresses in this time, else the old ones stay.
const RESOLVE: Duration = Duration::from_secs(2);
/// So many calls without an answer on every connection are a reason for one more.
const MANY: usize = 32;
/// One more is not tried again sooner than this: the keeper may have no room.
const ONE_MORE: Duration = Duration::from_secs(5);

/// Where the keepers are at this moment. It is asked at the start, and again when
/// none of those that it named answers.
#[async_trait]
pub(crate) trait Finds: Send + Sync {
    /// `host:port` of each, at least one.
    async fn keepers(&self) -> RustvelloResult<Vec<String>>;

    /// The name that stands for this address and for others.
    fn name_of(&self, _address: &str) -> Option<String> {
        None
    }
}

/// Names that the user gave. One name can stand for several keepers.
pub(super) struct Named {
    names: Vec<String>,
    /// What each of them stood for when it was last found.
    found: Mutex<HashMap<String, Vec<String>>>,
}

impl Named {
    pub fn new(names: Vec<String>) -> Self {
        Self {
            names,
            found: Mutex::default(),
        }
    }

    /// What a name stands for. `None`: it was not found this time, which says nothing
    /// about the keepers that it stood for before.
    fn behind(&self, name: &str, found: Option<Vec<String>>) -> Vec<String> {
        let mut known = self.found.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(mut all) = found {
            // A name says more than its only address.
            if all.len() < 2 {
                all = vec![name.to_owned()];
            }
            known.insert(name.to_owned(), all);
        }
        // Whoever connects to a name that was never found says why.
        let usual = || vec![name.to_owned()];
        known.get(name).cloned().unwrap_or_else(usual)
    }
}

/// What these names of a url stand for.
pub(super) async fn places_of(names: Vec<String>) -> RustvelloResult<Vec<Place>> {
    let named = Named::new(names);
    let addresses = named.keepers().await?;
    Ok(with_names(&named, addresses))
}

fn with_names(finds: &dyn Finds, addresses: Vec<String>) -> Vec<Place> {
    let place = |address: String| Place {
        name: finds.name_of(&address),
        address,
    };
    addresses.into_iter().map(place).collect()
}

async fn look_up(name: String) -> Option<Vec<String>> {
    if name.parse::<SocketAddr>().is_ok() {
        return Some(vec![name]);
    }
    let found = timeout(RESOLVE, tokio::net::lookup_host(name)).await;
    Some(found.ok()?.ok()?.map(|at| at.to_string()).collect())
}

#[async_trait]
impl Finds for Named {
    async fn keepers(&self) -> RustvelloResult<Vec<String>> {
        // All at once: without a name server each one takes its whole time.
        let looks: Vec<_> = self
            .names
            .iter()
            .map(|name| tokio::spawn(look_up(name.clone())))
            .collect();
        let mut all = Vec::new();
        for (name, look) in self.names.iter().zip(looks) {
            for address in self.behind(name, look.await.ok().flatten()) {
                if !all.contains(&address) {
                    all.push(address);
                }
            }
        }
        Ok(all)
    }

    fn name_of(&self, address: &str) -> Option<String> {
        let known = self.found.lock().unwrap_or_else(PoisonError::into_inner);
        let names = known
            .iter()
            .filter(|(name, all)| all.iter().any(|at| at == address) && name.as_str() != address);
        names.map(|(name, _)| name.clone()).min()
    }
}

/// What came of opening a connection; `None` as long as nothing did.
type Opened = Option<Result<Arc<Conn>, NoConn>>;

/// One connection. It is opened by a task of its own, and everybody who needs it
/// gets the result of the same try.
struct Lane(watch::Receiver<Opened>);

impl Lane {
    fn conn(&self) -> Option<Arc<Conn>> {
        match &*self.0.borrow() {
            Some(Ok(conn)) if !conn.is_gone() => Some(Arc::clone(conn)),
            _ => None,
        }
    }

    /// Whether it is there, or may still come.
    fn is_of_use(&self) -> bool {
        match &*self.0.borrow() {
            Some(Ok(conn)) => !conn.is_gone(),
            Some(Err(_)) => false,
            // An error: its task went away with its runtime.
            None => self.0.has_changed().is_ok(),
        }
    }
}

/// The connections to one keeper.
#[derive(Default)]
struct Lanes {
    calls: Vec<Lane>,
    /// When one more was asked for.
    more: Option<Instant>,
    /// For what is large, so that it does not hold up the calls.
    files: Option<Lane>,
}

impl Lanes {
    /// The connection for a call, or the one to wait for.
    fn for_call(&mut self, most: usize, open: impl Fn() -> Lane) -> Result<Arc<Conn>, Lane> {
        self.calls.retain(Lane::is_of_use);
        let open_now = self.calls.iter().filter_map(Lane::conn);
        let Some(conn) = open_now.min_by_key(|conn| conn.calls()) else {
            if self.calls.is_empty() {
                self.calls.push(open());
            }
            return Err(Lane(self.calls[0].0.clone()));
        };
        let may_ask = self.more.is_none_or(|at| at.elapsed() > ONE_MORE);
        if conn.calls() >= MANY && self.calls.len() < most && may_ask {
            // For those who come later: this call does not wait for it.
            self.more = Some(Instant::now());
            self.calls.push(open());
        }
        Ok(conn)
    }

    fn for_files(&mut self, open: impl Fn() -> Lane) -> Result<Arc<Conn>, Lane> {
        let lane = self.files.take().filter(Lane::is_of_use);
        let lane = lane.unwrap_or_else(open);
        let waits = Lane(lane.0.clone());
        self.files.insert(lane).conn().ok_or(waits)
    }
}

struct Known {
    /// The addresses to ask when no writer is known, and how often they were
    /// looked for.
    addresses: Vec<String>,
    looks: u64,
    /// The writer as last heard.
    writer: Option<String>,
    /// Those that did not answer, and until when they are asked last.
    last: HashMap<String, Instant>,
    lanes: HashMap<String, Lanes>,
    /// All apps and all calls talk to the same store, whoever serves it.
    store: Option<[u8; 16]>,
}

pub(super) struct Ways {
    finds: Arc<dyn Finds>,
    /// One of those who miss a keeper looks for it.
    looking: tokio::sync::Mutex<()>,
    secret: Secret,
    silence: Duration,
    /// Connections for calls to one keeper.
    most: usize,
    known: Mutex<Known>,
}

impl Ways {
    /// `addresses`: what `finds` has just said.
    pub fn new(
        finds: Arc<dyn Finds>,
        addresses: Vec<String>,
        secret: Secret,
        silence: Duration,
        most: usize,
    ) -> Self {
        Self {
            finds,
            looking: tokio::sync::Mutex::default(),
            secret,
            silence,
            most: most.max(1),
            known: Mutex::new(Known {
                addresses,
                looks: 0,
                writer: None,
                last: HashMap::new(),
                lanes: HashMap::new(),
                store: None,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Known> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn store(&self) -> Option<[u8; 16]> {
        self.lock().store
    }

    pub fn places(&self) -> usize {
        self.lock().addresses.len().max(1)
    }

    /// All addresses that are known, each once, and the secret.
    pub fn all(&self) -> (Vec<Place>, Secret) {
        let addresses = {
            let known = self.lock();
            let writer = known.writer.iter();
            let more = writer.filter(|at| !known.addresses.contains(at));
            known.addresses.iter().chain(more).cloned().collect()
        };
        (with_names(&*self.finds, addresses), self.secret.clone())
    }

    /// Whom to ask: the writer as last heard, else one address after the other. A read
    /// that a copy may answer gives a number, `any`, so that all get their share.
    pub fn whom(&self, any: Option<usize>, tries: usize) -> String {
        let known = self.lock();
        if let (None, Some(writer)) = (any, &known.writer) {
            return writer.clone();
        }
        let now = Instant::now();
        let is_well = |at: &&String| known.last.get(*at).is_none_or(|until| *until <= now);
        let mut asked: Vec<&String> = known.addresses.iter().filter(is_well).collect();
        if asked.is_empty() {
            asked = known.addresses.iter().collect();
        }
        asked[any.unwrap_or(tries) % asked.len()].clone()
    }

    /// It answered as the writer.
    pub fn writes(&self, address: String) {
        let mut known = self.lock();
        known.last.remove(&address);
        known.writer = Some(address);
    }

    /// Another keeper says that this one is the writer.
    pub fn is_named(&self, writer: String) {
        self.lock().writer = Some(writer);
    }

    /// It is not the writer, or not any more. Meanwhile another call may have found
    /// the right one: that stays.
    pub fn is_none(&self, address: &str) {
        let mut known = self.lock();
        if known.writer.as_deref() == Some(address) {
            known.writer = None;
        }
    }

    /// It gave no answer, in all the time that there was: ask the others first.
    pub fn is_silent(&self, address: &str) {
        self.is_none(address);
        let mut known = self.lock();
        let now = Instant::now();
        known.last.retain(|_, until| *until > now);
        known.last.insert(address.to_owned(), now + LAST);
    }

    /// A living connection to this keeper. `files`: for something large.
    pub async fn conn(&self, address: &str, files: bool) -> Result<Arc<Conn>, NoConn> {
        let (way, has_others) = {
            let mut known = self.lock();
            let has_others = known.addresses.iter().any(|other| other != address);
            let lanes = known.lanes.entry(address.to_owned()).or_default();
            let open = || self.open(address);
            let way = if files {
                lanes.for_files(open)
            } else {
                lanes.for_call(self.most, open)
            };
            (way, has_others)
        };
        let conn = match way {
            Ok(conn) => conn,
            Err(Lane(mut lane)) => {
                let patience = if has_others { ELSEWHERE } else { CONNECT * 2 };
                let opened = match timeout(patience, lane.wait_for(Option::is_some)).await {
                    Ok(Ok(opened)) => (*opened).clone(),
                    Ok(Err(_)) | Err(_) => None,
                };
                let silent = || Err(NoConn::Silent(format!("{address} does not answer")));
                let opened = opened.unwrap_or_else(silent);
                // Of a name with an IPv4 and an IPv6 address one may refuse for ever.
                if matches!(opened, Err(NoConn::Silent(_) | NoConn::Nobody(_))) {
                    self.is_silent(address);
                }
                opened?
            }
        };
        self.same_store(address, &conn)?;
        Ok(conn)
    }

    fn open(&self, address: &str) -> Lane {
        let (to, opened) = watch::channel(None);
        let (address, secret) = (address.to_owned(), self.secret.clone());
        let silence = self.silence;
        tokio::spawn(async move {
            let conn = Conn::open(&address, &secret, Who::Client, CONNECT, silence).await;
            let _ = to.send(Some(conn));
        });
        Lane(opened)
    }

    fn same_store(&self, address: &str, conn: &Conn) -> Result<(), NoConn> {
        let mut known = self.lock();
        let why = match (conn.store, known.store) {
            (Some(there), Some(ours)) if there != ours => NoConn::Never(format!(
                "another store answers at {address}: {} instead of {}. It was restored or \
                 replaced: start this program again to use it",
                hex(&there),
                hex(&ours)
            )),
            (Some(there), _) => {
                known.store = Some(there);
                return Ok(());
            }
            (None, _) => NoConn::Away(format!("{address} has not joined a store yet")),
        };
        // It says which store it has only when a connection begins.
        known.lanes.remove(address);
        Err(why)
    }

    /// Ask again where the keepers are. `true`: they are elsewhere now, or somebody
    /// else has looked meanwhile.
    pub async fn look_again(&self, deadline: Instant) -> RustvelloResult<bool> {
        let before = self.lock().looks;
        let look = async {
            let _looking = self.looking.lock().await;
            if self.lock().looks != before {
                return Ok(true);
            }
            let mut found = self.finds.keepers().await?;
            let mut known = self.lock();
            known.looks += 1;
            if found.is_empty() {
                return Ok(false);
            }
            std::mem::swap(&mut known.addresses, &mut found);
            // `found` has the old ones now; their order says nothing.
            let is_same = found.len() == known.addresses.len()
                && found.iter().all(|old| known.addresses.contains(old));
            if !is_same {
                let Known {
                    addresses,
                    lanes,
                    writer,
                    ..
                } = &mut *known;
                // Connections to a place that nobody names any more.
                lanes.retain(|at, _| {
                    !found.contains(at) || addresses.contains(at) || writer.as_ref() == Some(at)
                });
            }
            RustvelloResult::Ok(!is_same)
        };
        timeout_at(deadline, look).await.unwrap_or(Ok(false))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Nowhere;

    #[async_trait]
    impl Finds for Nowhere {
        async fn keepers(&self) -> RustvelloResult<Vec<String>> {
            Ok(Vec::new())
        }
    }

    fn ways(addresses: &[&str]) -> Ways {
        let addresses = addresses.iter().map(|&at| at.to_owned()).collect();
        let silence = Duration::from_secs(1);
        Ways::new(Arc::new(Nowhere), addresses, Secret::none(), silence, 2)
    }

    #[test]
    fn a_name_that_is_not_found_this_time_still_stands_for_its_keepers() {
        let (a, b) = ("192.0.2.1:7717".to_owned(), "192.0.2.2:7717".to_owned());
        let name = "keepers:7717";
        let named = Named::new(vec![name.to_owned()]);
        let only_the_name = vec![name.to_owned()];
        assert_eq!(named.behind(name, None), only_the_name);
        let both = vec![a.clone(), b];
        assert_eq!(named.behind(name, Some(both.clone())), both);
        assert_eq!(named.behind(name, None), both);
        assert_eq!(named.name_of(&a).as_deref(), Some(name));
        // An answer counts, also when it is a shorter one.
        assert_eq!(named.behind(name, Some(vec![a])), only_the_name);
        assert_eq!(named.behind(name, None), only_the_name);
        assert_eq!(named.name_of(name), None);
    }

    #[tokio::test(start_paused = true)]
    async fn who_did_not_answer_is_asked_after_the_others_for_a_while() {
        let ways = ways(&["a", "b", "c"]);
        let asked = || [0, 1, 2, 3].map(|tries| ways.whom(None, tries));
        assert_eq!(asked(), ["a", "b", "c", "a"]);
        ways.is_silent("a");
        assert_eq!(asked(), ["b", "c", "b", "c"]);
        // Another keeper knows better than this client.
        ways.is_named("a".into());
        assert_eq!(asked(), ["a"; 4]);
        ways.is_silent("a");
        ways.is_silent("b");
        ways.is_silent("c");
        assert_eq!(asked(), ["a", "b", "c", "a"], "somebody has to be asked");
        tokio::time::advance(LAST).await;
        ways.is_silent("b");
        assert_eq!(asked(), ["a", "c", "a", "c"]);
    }

    #[test]
    fn a_late_failure_does_not_make_the_new_writer_unknown() {
        let ways = ways(&["a", "b"]);
        ways.writes("a".into());
        ways.is_named("b".into());
        ways.is_none("a");
        assert_eq!(ways.whom(None, 0), "b");
        ways.is_none("b");
        assert_eq!(ways.whom(None, 0), "a");
    }
}
