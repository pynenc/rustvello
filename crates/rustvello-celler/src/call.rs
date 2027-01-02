//! Calls: the one way to ask or change the store.
//!
//! A call is a struct with its arguments, a function that decides, and an
//! answer. It runs on the state thread with a [`Tx`]; the answer leaves when the
//! frame it could have seen is accepted (rule 11). What needs files or much
//! work goes into [`Reply::Later`] and runs after that on the thread that asked.

use std::sync::Arc;
use std::time::{Duration, Instant};

use rustvello_core::error::{RustvelloError, RustvelloResult};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;
use xxhash_rust::xxh3::Xxh3;

use crate::body::Files;
use crate::calls::broker::GiveBack;
use crate::net::handed::Hand;
use crate::state::{App, State};
use crate::tx::Tx;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// Changes nothing; a copy may answer it.
    Read,
    Write,
    /// Brings new work into the store: refused over a budget (rule 25), and the
    /// answer waits while there is only one copy (rule 4).
    Submit,
}

pub type Later<A> = Box<dyn FnOnce(&dyn Files) -> RustvelloResult<A> + Send>;

pub enum Reply<A> {
    Now(A),
    /// Needs no file, only a little work: whoever sends it does that at once.
    Ready(Box<dyn FnOnce() -> RustvelloResult<A> + Send>),
    /// Only for reads and [`Call::soft`] calls: the answer of a change is stored for
    /// a repeat.
    Later(Later<A>),
    /// This one, and it stands on memory: see [`Job::on_memory`].
    OnMemory(Box<Self>),
}

impl<A> From<A> for Reply<A> {
    fn from(answer: A) -> Self {
        Self::Now(answer)
    }
}

impl<A> Reply<A> {
    pub fn later(rest: impl FnOnce(&dyn Files) -> RustvelloResult<A> + Send + 'static) -> Self {
        Self::Later(Box::new(rest))
    }

    pub fn resolve(self, files: &dyn Files) -> RustvelloResult<A> {
        match self {
            Self::Now(answer) => Ok(answer),
            Self::Ready(rest) => rest(),
            Self::Later(rest) => rest(files),
            Self::OnMemory(reply) => reply.resolve(files),
        }
    }

    /// The answer, and whether it stands on memory.
    pub fn ground(self) -> (Self, bool) {
        match self {
            Self::OnMemory(reply) => (*reply, true),
            reply => (reply, false),
        }
    }
}

pub trait Call: Serialize + DeserializeOwned + Send + Sync + 'static {
    /// On the wire and in reports. Never changes.
    const NAME: &'static str;
    const KIND: Kind;
    type Answer: Serialize + DeserializeOwned + Send + 'static;
    fn run(&self, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Self::Answer>>;

    /// It says "I start this run": a repeat is decided again from the run's
    /// current attempt, and no answer is stored for it (rule 17).
    fn starts(&self) -> bool {
        false
    }

    /// It asks again and again whether there is something to do. When it finds
    /// nothing it leaves nothing in the log, and a repeat is decided again: an idle
    /// worker must not keep the disks of all keepers busy.
    fn asks(&self) -> bool {
        false
    }

    /// What it changes may be lost without harm: a later step decides. Its answer
    /// does not wait for its own changes, only for those of others that it saw. No
    /// answer is stored for it, so a repeat is decided again.
    fn soft(&self) -> bool {
        false
    }

    /// The runs that it brings into the store.
    fn brings(&self) -> usize {
        0
    }

    /// These runs come from outside: no run and no worker of the app brings them.
    /// Only such ones are slowed ([`crate::care`]).
    fn comes_from_outside(&self, app: Option<&App>) -> bool {
        let _ = app;
        false
    }
}

/// Declares a call. The function gets `(&TheCall, &mut Tx)` and gives the answer
/// or a [`Reply`].
///
/// ```ignore
/// call! {
///     /// Queue a run.
///     Write Route { run: InvocationId, queue: String } -> () = route
/// }
/// fn route(call: &Route, tx: &mut Tx<'_>) -> RustvelloResult<()> { .. }
/// ```
///
/// A last `, starts = function` gives [`Call::starts`], `, asks = true` gives
/// [`Call::asks`], `, soft = true` gives [`Call::soft`];
/// `, brings = function, from_outside = function` give the other two.
#[macro_export]
#[doc(hidden)]
macro_rules! call {
    ($(#[$doc:meta])* $kind:ident $name:ident { $($(#[$about:meta])* $field:ident: $type:ty),* $(,)? } -> $answer:ty = $run:path $(, starts = $starts:path)? $(, asks = $asks:literal)? $(, soft = $soft:literal)? $(, brings = $brings:path, from_outside = $outside:path)?) => {
        $(#[$doc])*
        #[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
        pub(crate) struct $name { $($(#[$about])* pub(crate) $field: $type,)* }

        impl $crate::call::Call for $name {
            const NAME: &'static str = stringify!($name);
            const KIND: $crate::call::Kind = $crate::call::Kind::$kind;
            type Answer = $answer;
            fn run(
                &self,
                tx: &mut $crate::tx::Tx<'_>,
            ) -> rustvello_core::error::RustvelloResult<$crate::call::Reply<$answer>> {
                $run(self, tx).map(Into::into)
            }
            $(fn starts(&self) -> bool {
                $starts(self)
            })?
            $(fn asks(&self) -> bool {
                $asks
            })?
            $(fn soft(&self) -> bool {
                $soft
            })?
            $(fn brings(&self) -> usize {
                $brings(self)
            }
            fn comes_from_outside(&self, app: Option<&$crate::state::App>) -> bool {
                $outside(self, app)
            })?
        }
    };
}

/// Which calls are decided first when many wait. Then it is better to end what was
/// begun than to begin more.
///
/// Nobody sees that calls change places: whoever wants two calls in an order sends
/// the second one after the answer to the first. `NotStarted` does not wait for the
/// answer to `Start` or `ClaimAndBegin`, so all three are in one line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Importance {
    /// Ends or frees something, or says that a worker lives.
    Ends,
    /// A worker needs it to begin a run.
    Claims,
    Rest,
}

const ENDS: &[&str] = &[
    "AddRetry",
    "BeginExecution",
    "Change",
    "ClaimAndBegin",
    "EndJoinMember",
    "FinishJoin",
    "GiveBack",
    "GiveBackPlace",
    "Heartbeat",
    "Leave",
    "LeaveLine",
    "NotStarted",
    "ReleaseWaiters",
    "SaveError",
    "SaveResult",
    "SetCarry",
    "SetStatus",
    "Settle",
    "Start",
    "StopWaiting",
];

const CLAIMS: &[&str] = &[
    "Claim",
    "ClaimJoin",
    "ClaimRated",
    "Deliver",
    "DeliverNext",
    "DeliverWaited",
    "GetCall",
    "GetCarry",
    "GetRetries",
    "GetRun",
    "TakePlace",
    "TakeStart",
];

/// The line in which a call of this name waits.
pub fn line_of(name: &str) -> Importance {
    if ENDS.contains(&name) {
        Importance::Ends
    } else if CLAIMS.contains(&name) {
        Importance::Claims
    } else {
        Importance::Rest
    }
}

fn only_asks<C: Call>(call: &C) -> bool {
    C::KIND == Kind::Read || call.soft() || call.asks()
}

/// A call on its way through the door, whatever its type.
pub trait Job: Send {
    fn name(&self) -> &'static str;
    fn kind(&self) -> Kind;
    /// The app it is for; `None` for the store itself.
    fn app(&self) -> Option<&str>;
    /// Decide. `false`: it failed, and its changes have to be taken back.
    fn decide(&mut self, tx: &mut Tx<'_>) -> bool;
    /// It never ran, or its changes were lost: answer this instead.
    fn fail(&mut self, error: RustvelloError);
    /// The same number for the same call with the same fields: it finds a call
    /// again that failed or stopped the process (rule 14).
    fn mark(&self) -> u128 {
        0
    }
    /// See [`Call::soft`].
    fn soft(&self) -> bool {
        false
    }
    /// Without somebody who hears the answer it need not be decided.
    fn only_asks(&self) -> bool {
        self.kind() == Kind::Read
    }
    /// Who asked is gone.
    fn nobody_waits(&self) -> bool {
        false
    }
    /// Who asked has given up by now, and may ask again.
    fn is_late(&self) -> bool {
        false
    }
    /// It was done before: it only gets its first answer again.
    fn is_repeat(&self, state: &State) -> bool {
        let _ = state;
        false
    }
    /// See [`Call::brings`].
    fn brings(&self) -> usize {
        0
    }
    /// See [`Call::comes_from_outside`].
    fn comes_from_outside(&self, state: &State) -> bool {
        let _ = state;
        false
    }
    /// The error it failed with.
    fn error(&self) -> Option<&RustvelloError> {
        None
    }
    /// Said of a submit right before [`Self::finish`]: a place that has to have it has it
    /// in memory only. Who submitted hears that.
    fn on_memory(&mut self) {}
    /// The door is open: the answer leaves. When nobody hears it: what has to be done
    /// then ([`Tx::if_unheard`]).
    fn finish(self: Box<Self>) -> Option<Box<dyn Job>>;
}

type Answered<A> = RustvelloResult<Reply<A>>;

/// The answer of a call, on its way to who asked.
struct Answer<A> {
    reply: Option<Answered<A>>,
    to: oneshot::Sender<Answered<A>>,
    /// See [`Tx::if_unheard`].
    unheard: Option<GiveBack>,
    /// Of the connection that it goes to.
    hand: Option<Hand>,
}

impl<A> Answer<A> {
    fn new(hand: Option<Hand>) -> (Self, oneshot::Receiver<Answered<A>>) {
        let (to, answer) = oneshot::channel();
        let new = Self {
            reply: None,
            to,
            unheard: None,
            hand,
        };
        (new, answer)
    }

    /// Whether the call went well.
    fn decided(&mut self, reply: Answered<A>, tx: &mut Tx<'_>) -> bool {
        let good = reply.is_ok();
        self.unheard = tx.take_unheard().filter(|_| good);
        if let (Some(run), Some(hand)) = (tx.take_taken(), &self.hand) {
            hand.forgets(&run);
        }
        self.reply = Some(reply);
        good
    }

    fn fail(&mut self, error: RustvelloError) {
        self.unheard = None;
        self.reply = Some(Err(error));
    }

    fn error(&self) -> Option<&RustvelloError> {
        self.reply.as_ref().and_then(|reply| reply.as_ref().err())
    }

    /// See [`Job::on_memory`].
    fn on_memory(&mut self) {
        let reply = self.reply.take();
        self.reply = reply.map(|reply| reply.map(|answer| Reply::OnMemory(Box::new(answer))));
    }

    /// See [`Job::finish`].
    fn leave(self, name: &str, app: Option<Arc<str>>) -> Option<Box<dyn Job>> {
        let reply = self.reply.unwrap_or_else(|| {
            Err(RustvelloError::Internal {
                message: format!("{name} was never decided"),
            })
        });
        let (Some(back), hand) = (self.unheard, self.hand) else {
            // Whether somebody hears it or not.
            let _ = self.to.send(reply);
            return None;
        };
        let is_open = hand
            .as_ref()
            .is_none_or(|hand| hand.gives(app.clone(), back.clone()));
        if is_open && self.to.send(reply).is_ok() {
            return None;
        }
        if let Some(hand) = hand {
            hand.forgets(&back.run);
        }
        Some(Local::new(app, back).0)
    }
}

/// Hashes what is written, and keeps nothing of it.
struct Hashed(Xxh3);

impl std::io::Write for Hashed {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(crate) fn mark_of<C: Call>(app: Option<&str>, call: &C) -> u128 {
    let mut hashed = Hashed(Xxh3::new());
    hashed.0.update(C::NAME.as_bytes());
    hashed.0.update(&[0]);
    hashed.0.update(app.unwrap_or_default().as_bytes());
    hashed.0.update(&[0]);
    // A call that cannot be encoded is still told apart by what came before.
    let _ = rmp_serde::encode::write(&mut hashed, call);
    hashed.0.digest128()
}

fn app_in<'a>(state: &'a State, name: Option<&str>) -> Option<&'a App> {
    state.app(state.app_no(name?)?)
}

/// A call from this process.
pub struct Local<C: Call> {
    app: Option<Arc<str>>,
    call: C,
    answer: Answer<C::Answer>,
}

impl<C: Call> Local<C> {
    pub fn new(
        app: Option<Arc<str>>,
        call: C,
    ) -> (Box<Self>, oneshot::Receiver<Answered<C::Answer>>) {
        let (answer, to) = Answer::new(None);
        (Box::new(Self { app, call, answer }), to)
    }
}

impl<C: Call> Job for Local<C> {
    fn name(&self) -> &'static str {
        C::NAME
    }
    fn kind(&self) -> Kind {
        C::KIND
    }
    fn app(&self) -> Option<&str> {
        self.app.as_deref()
    }
    fn decide(&mut self, tx: &mut Tx<'_>) -> bool {
        let reply = self.call.run(tx);
        self.answer.decided(reply, tx)
    }
    fn fail(&mut self, error: RustvelloError) {
        self.answer.fail(error);
    }
    fn mark(&self) -> u128 {
        mark_of(self.app.as_deref(), &self.call)
    }
    fn soft(&self) -> bool {
        self.call.soft()
    }
    fn only_asks(&self) -> bool {
        only_asks(&self.call)
    }
    fn nobody_waits(&self) -> bool {
        self.answer.to.is_closed()
    }
    fn brings(&self) -> usize {
        self.call.brings()
    }
    fn comes_from_outside(&self, state: &State) -> bool {
        self.call.comes_from_outside(app_in(state, self.app()))
    }
    fn error(&self) -> Option<&RustvelloError> {
        self.answer.error()
    }
    fn on_memory(&mut self) {
        self.answer.on_memory();
    }
    fn finish(self: Box<Self>) -> Option<Box<dyn Job>> {
        self.answer.leave(C::NAME, self.app)
    }
}

/// The encoding of calls and answers between processes. It names the fields, so
/// both sides may know different versions of a type.
pub fn to_wire<T: Serialize + ?Sized>(value: &T) -> RustvelloResult<Vec<u8>> {
    rmp_serde::to_vec_named(value).map_err(|error| wire_error(&error))
}

pub fn from_wire<T: DeserializeOwned>(bytes: &[u8]) -> RustvelloResult<T> {
    rmp_serde::from_slice(bytes).map_err(|error| wire_error(&error))
}

fn wire_error(error: &dyn std::fmt::Display) -> RustvelloError {
    RustvelloError::Serialization {
        message: format!("a message of the store cannot be read: {error}"),
    }
}

/// The id a client gives to a changing request (rule 17).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestId {
    /// Drawn by the client when it starts.
    pub client: u64,
    /// Its requests, counted.
    pub no: u64,
    /// It will not repeat any request with a smaller number: the answers to
    /// them can go.
    pub open: u64,
}

/// A call from another process, by its name.
pub struct Wire<C: Call> {
    app: Option<Arc<str>>,
    call: C,
    request: Option<RequestId>,
    answer: Answer<Vec<u8>>,
    /// Then its caller gives up.
    until: Option<Instant>,
}

impl<C: Call> Job for Wire<C> {
    fn name(&self) -> &'static str {
        C::NAME
    }
    fn kind(&self) -> Kind {
        C::KIND
    }
    fn app(&self) -> Option<&str> {
        self.app.as_deref()
    }
    fn decide(&mut self, tx: &mut Tx<'_>) -> bool {
        let reply = self.run(tx);
        self.answer.decided(reply, tx)
    }
    fn fail(&mut self, error: RustvelloError) {
        self.answer.fail(error);
    }
    fn mark(&self) -> u128 {
        mark_of(self.app.as_deref(), &self.call)
    }
    fn soft(&self) -> bool {
        self.call.soft()
    }
    fn only_asks(&self) -> bool {
        only_asks(&self.call)
    }
    fn nobody_waits(&self) -> bool {
        self.answer.to.is_closed()
    }
    fn is_late(&self) -> bool {
        self.until.is_some_and(|until| Instant::now() >= until)
    }
    fn brings(&self) -> usize {
        self.call.brings()
    }
    fn comes_from_outside(&self, state: &State) -> bool {
        self.call.comes_from_outside(app_in(state, self.app()))
    }
    fn is_repeat(&self, state: &State) -> bool {
        let known = |id| crate::calls::repeat::is_known(state, self.app(), id);
        self.request.as_ref().is_some_and(known)
    }
    fn error(&self) -> Option<&RustvelloError> {
        self.answer.error()
    }
    fn on_memory(&mut self) {
        self.answer.on_memory();
    }
    fn finish(self: Box<Self>) -> Option<Box<dyn Job>> {
        self.answer.leave(C::NAME, self.app)
    }
}

impl<C: Call> Wire<C> {
    fn run(&self, tx: &mut Tx<'_>) -> Answered<Vec<u8>> {
        if C::KIND == Kind::Read || self.call.soft() {
            // Nothing is stored for a repeat. The encoding takes no time of the
            // state thread.
            return Ok(match self.call.run(tx)? {
                Reply::Now(answer) => Reply::Ready(Box::new(move || to_wire(&answer))),
                reply => Reply::later(move |files| to_wire(&reply.resolve(files)?)),
            });
        }
        if let Some(id) = &self.request {
            // No answer is stored for "I start", but a copy that comes when its
            // client is done with it is refused too: nobody would run the run.
            if let Some(first) = crate::calls::repeat::first_answer(tx, id)? {
                return Ok(Reply::Now(first));
            }
        }
        let reply = self.call.run(tx)?;
        let answer = to_wire(&reply.resolve(&**tx.files())?)?;
        let is_kept = !self.call.starts() && (tx.changed() || !self.call.asks());
        if let Some(id) = self.request.filter(|_| is_kept) {
            crate::calls::repeat::remember(tx, id, &answer)?;
        }
        Ok(Reply::Now(answer))
    }
}

/// How the network side starts a call that it knows only by name.
pub struct Entry {
    pub name: &'static str,
    pub kind: Kind,
    start: StartFn,
    #[cfg(test)]
    pub(crate) shapes: crate::calls::shapes::OfCall,
}

type StartFn = fn(
    Option<Arc<str>>,
    Option<RequestId>,
    Option<Duration>,
    Option<Hand>,
    &[u8],
) -> RustvelloResult<Started>;

pub type Started = (Box<dyn Job>, oneshot::Receiver<Answered<Vec<u8>>>);

impl Entry {
    pub const fn of<C: Call>() -> Self {
        Self {
            name: C::NAME,
            kind: C::KIND,
            start: start::<C>,
            #[cfg(test)]
            shapes: crate::calls::shapes::of_call::<C>,
        }
    }

    /// `left`: the time after which the caller gives up. `hand`: of its connection.
    pub(crate) fn start(
        &self,
        app: Option<Arc<str>>,
        request: Option<RequestId>,
        left: Option<Duration>,
        hand: Option<Hand>,
        call: &[u8],
    ) -> RustvelloResult<Started> {
        (self.start)(app, request, left, hand, call)
    }
}

fn start<C: Call>(
    app: Option<Arc<str>>,
    request: Option<RequestId>,
    left: Option<Duration>,
    hand: Option<Hand>,
    call: &[u8],
) -> RustvelloResult<Started> {
    let call: C = from_wire(call)?;
    let (answer, to) = Answer::new(hand);
    let job = Wire {
        app,
        call,
        request,
        answer,
        until: left.and_then(|left| Instant::now().checked_add(left)),
    };
    Ok((Box::new(job), to))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A name that is written wrong here would only make its call wait longer.
    #[test]
    fn the_lines_name_calls_that_there_are() {
        let names: Vec<&str> = crate::calls::entries().map(|entry| entry.name).collect();
        for name in ENDS.iter().chain(CLAIMS) {
            assert!(names.contains(name), "{name} is no call");
        }
        assert!(ENDS.iter().all(|name| !CLAIMS.contains(name)));
        // It takes the others back, and nobody waits in between.
        for begins in ["Start", "ClaimAndBegin"] {
            assert_eq!(line_of(begins), line_of("NotStarted"));
        }
    }
}
