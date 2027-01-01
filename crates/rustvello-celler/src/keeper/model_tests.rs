//! Rule 11 against a model: no answer ever shows a change that a lost frame made.
//!
//! The real engine and the real gate, with frames that are accepted late, or lost with
//! everything after them. Each answer is looked at in the moment in which it leaves. When
//! the frame that was open at its decision is not accepted by then, the same call is
//! made once more on a state that knows the accepted frames alone. It has to give the
//! same answer there, and change nothing.

#![allow(clippy::unnecessary_wraps)]

use std::collections::{BTreeMap, VecDeque};
use std::fmt::Debug;
use std::sync::Arc;

use bytes::Bytes;
use parking_lot::Mutex;
use rustvello_celler_log::seeds;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use tokio::sync::oneshot::error::TryRecvError;
use tokio::sync::oneshot::Receiver;

use super::gate::{is_ask_again, Gate};
use crate::body::{sum, Files, There};
use crate::call::{from_wire, to_wire, Call, Entry, Reply, RequestId};
use crate::engine::Engine;
use crate::id::Id;
use crate::rows::store::Turn;
use crate::rows::{Carry, NameKind};
use crate::state::State;
use crate::tx::{Ready, Times, Tx};

// --- Calls that look at the state in every way that there is ---

crate::call! { Write Place { key: u32, value: i64 } -> () = place }
crate::call! { Write Take { key: u32 } -> bool = take }
crate::call! { Write Note { key: u32, text: String } -> () = note }
crate::call! { Write Name { text: String } -> u32 = name }
crate::call! {
    /// Changes the row `other`, then fails and tells what it saw in `key`.
    Write Refuse { key: u32, other: u32 } -> () = refuse
}
crate::call! {
    /// Take the first row with at least this value.
    Write Find { least: i64 } -> Option<String> = find, asks = true
}
crate::call! {
    /// Raise the first even value, and tell what it was.
    Write Pick {} -> Option<(String, i64)> = pick, soft = true
}
crate::call! { Submit Bring { key: u32, value: i64 } -> u64 = bring }
crate::call! { Read See { key: u32 } -> Option<i64> = see }
crate::call! { Read Has { key: u32 } -> bool = has }
crate::call! { Read Text { key: u32 } -> Option<String> = text_now }
crate::call! { Read TextLater { key: u32 } -> Option<String> = text_later }
crate::call! { Read Sum {} -> i64 = sum_of_table }
crate::call! { Read Count {} -> (u64, u64) = count_all }
crate::call! { Read Named { text: String } -> Option<u32> = named }

fn turn(key: u32) -> Arc<str> {
    Arc::from(format!("turn-{key}"))
}

fn run(key: u32) -> Id {
    Id::new(&format!("run-{key}"))
}

fn put(tx: &mut Tx<'_>, key: u32, value: i64) -> RustvelloResult<()> {
    tx.put(Turn {
        service: turn(key),
        runner: Id::new("worker"),
        until: value,
    })
}

/// It does not look first: a row that is like this already is seen by the put.
fn place(call: &Place, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    put(tx, call.key, call.value)
}

fn take(call: &Take, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    tx.delete::<Turn>(&turn(call.key))
}

fn note(call: &Note, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let carry = tx.put_body(call.text.as_bytes())?;
    tx.put(Carry {
        run: run(call.key),
        carry,
    })
}

fn name(call: &Name, tx: &mut Tx<'_>) -> RustvelloResult<u32> {
    tx.sym(NameKind::Queue, &call.text).map(|sym| sym.0)
}

fn refuse(call: &Refuse, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    let was = tx.see::<Turn>(&turn(call.key)).map(|turn| turn.until);
    put(tx, call.other, -1)?;
    tx.next_seq()?;
    Err(RustvelloError::state_backend(format!("it is {was:?}")))
}

fn find(call: &Find, tx: &mut Tx<'_>) -> RustvelloResult<Option<String>> {
    let app = tx.table::<Turn>();
    let found = app.all::<Turn>().find(|turn| turn.until >= call.least);
    let Some(found) = found.map(|turn| turn.service) else {
        return Ok(None);
    };
    tx.delete::<Turn>(&found)?;
    Ok(Some(found.to_string()))
}

fn pick(_: &Pick, tx: &mut Tx<'_>) -> RustvelloResult<Option<(String, i64)>> {
    let app = tx.peek();
    let found = app.all::<Turn>().find(|turn| turn.until % 2 == 0);
    let found = found.and_then(|turn| tx.get::<Turn>(&turn.service));
    let Some(found) = found else {
        return Ok(None);
    };
    let was = (found.service.to_string(), found.until);
    tx.put(Turn {
        until: found.until + 1,
        ..found
    })?;
    Ok(Some(was))
}

fn bring(call: &Bring, tx: &mut Tx<'_>) -> RustvelloResult<u64> {
    put(tx, call.key, call.value)?;
    tx.next_seq()
}

fn see(call: &See, tx: &mut Tx<'_>) -> RustvelloResult<Option<i64>> {
    Ok(tx.get::<Turn>(&turn(call.key)).map(|turn| turn.until))
}

fn has(call: &Has, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    Ok(tx.has::<Carry>(&run(call.key)))
}

fn text_now(call: &Text, tx: &mut Tx<'_>) -> RustvelloResult<Option<String>> {
    let Some(row) = tx.get::<Carry>(&run(call.key)) else {
        return Ok(None);
    };
    let bytes = tx.read_body(&row.carry)?;
    Ok(Some(String::from_utf8_lossy(&bytes).into_owned()))
}

fn text_later(call: &TextLater, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Option<String>>> {
    let Some(row) = tx.get::<Carry>(&run(call.key)) else {
        return Ok(Reply::Now(None));
    };
    Ok(Reply::later(move |files| {
        let bytes = files.body(&row.carry)?;
        Ok(Some(String::from_utf8_lossy(&bytes).into_owned()))
    }))
}

fn sum_of_table(_: &Sum, tx: &mut Tx<'_>) -> RustvelloResult<i64> {
    let all = tx.table::<Turn>().all::<Turn>();
    Ok(all.map(|turn| turn.until).sum())
}

fn count_all(_: &Count, tx: &mut Tx<'_>) -> RustvelloResult<(u64, u64)> {
    let app = tx.app();
    Ok((app.len::<Turn>() as u64, app.len::<Carry>() as u64))
}

fn named(call: &Named, tx: &mut Tx<'_>) -> RustvelloResult<Option<u32>> {
    Ok(tx.sym_of(NameKind::Queue, &call.text).map(|sym| sym.0))
}

// --- The model ---

/// Numbers that look random and are the same in every run.
struct Dice(u64);

impl Dice {
    fn below(&mut self, end: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(0x5851_f42d_4c95_7f2d)
            .wrapping_add(0x1405_7b7e_f767_814f);
        (self.0 >> 33) % end
    }
}

/// The texts of all frames that were closed and are not lost.
#[derive(Default)]
struct Bodies(Mutex<BTreeMap<u64, Bytes>>);

impl Files for Bodies {
    fn there(&self, at: &There) -> RustvelloResult<Bytes> {
        let frames = self.0.lock();
        let frame = frames.get(&at.position);
        let frame = frame.ok_or_else(|| RustvelloError::payload_corrupt("no such frame"))?;
        let start = at.offset as usize;
        let bytes = frame.slice(start..start + at.length as usize);
        assert_eq!(sum(&bytes), at.sum, "the text of another frame");
        Ok(bytes)
    }
    fn blob(&self, _: &str) -> RustvelloResult<Option<Bytes>> {
        Ok(None)
    }
    fn has_blob(&self, _: &str) -> bool {
        false
    }
}

type Left = RustvelloResult<Reply<Vec<u8>>>;

/// A call that can be made again.
struct Ask {
    entry: Entry,
    app: &'static str,
    request: Option<RequestId>,
    call: Vec<u8>,
    /// For people.
    told: String,
}

impl Ask {
    fn of<C: Call + Debug>(app: &'static str, call: &C) -> Self {
        Self {
            entry: Entry::of::<C>(),
            app,
            request: None,
            call: to_wire(call).unwrap(),
            told: format!("{call:?} of {app}"),
        }
    }

    fn start(&self) -> (Box<dyn crate::call::Job>, Receiver<Left>) {
        let app = Some(Arc::from(self.app));
        let started = self.entry.start(app, self.request, None, None, &self.call);
        started.unwrap()
    }

    fn is<C: Call>(&self) -> bool {
        self.entry.name == C::NAME
    }
}

struct Asked {
    ask: Arc<Ask>,
    /// The frame that was open when it was decided.
    open: u64,
    answer: Receiver<Left>,
}

/// How the answers left.
#[derive(Default)]
struct Seen {
    /// Before the frame that was open at their decision was accepted.
    early: usize,
    /// "Ask again": what they rested on is lost.
    lost: usize,
}

struct Model {
    dice: Dice,
    engine: Engine,
    /// Knows the accepted frames alone.
    proven: Engine,
    gate: Gate,
    files: Arc<Bodies>,
    /// The changes of the accepted frames, and of those that are on their way.
    accepted: Vec<Vec<u8>>,
    flying: VecDeque<Vec<u8>>,
    generation: u64,
    /// Nothing may leave; no answer to a submit may.
    is_held: bool,
    is_one_copy: bool,
    asked: Vec<Asked>,
    /// Those with a request id.
    repeats: Vec<Arc<Ask>>,
    seen: Seen,
}

impl Model {
    fn new(seed: u64) -> Self {
        let files = Arc::<Bodies>::default();
        let engine = || Engine::new(State::default(), Arc::<Bodies>::clone(&files));
        let gate = Gate::new(Box::new(|| 1));
        Self {
            dice: Dice(seed),
            engine: engine(),
            proven: engine(),
            generation: gate.next_generation(0),
            gate,
            files,
            accepted: Vec::new(),
            flying: VecDeque::new(),
            is_held: false,
            is_one_copy: false,
            asked: Vec::new(),
            repeats: Vec::new(),
            seen: Seen::default(),
        }
    }

    /// The position of the last frame that was closed.
    fn last(&self) -> u64 {
        (self.accepted.len() + self.flying.len()) as u64
    }

    fn step(&mut self) {
        match self.dice.below(20) {
            0 | 1 => self.close(),
            2..=4 => self.accept(),
            5 => self.engine.accepted(self.accepted.len() as u64),
            6 if self.dice.below(6) == 0 => self.lose(),
            7 => {
                self.is_held = self.dice.below(3) == 0;
                self.gate.hold(self.is_held);
                self.look();
            }
            8 => {
                self.is_one_copy = self.dice.below(3) == 0;
                self.gate.hold_submits(self.is_one_copy);
                self.look();
            }
            9 if !self.repeats.is_empty() => {
                let one = self.dice.below(self.repeats.len() as u64) as usize;
                self.ask(Arc::clone(&self.repeats[one]));
            }
            _ => {
                let ask = self.any();
                self.ask(ask);
            }
        }
    }

    fn any(&mut self) -> Arc<Ask> {
        let dice = &mut self.dice;
        // Few of each, so that they meet.
        let app = if dice.below(4) == 0 { "two" } else { "one" };
        let (key, other) = (dice.below(6) as u32, dice.below(6) as u32);
        let value = dice.below(4) as i64;
        let text = format!("name-{key}");
        let mut ask = match dice.below(20) {
            0..=2 => Ask::of(app, &Place { key, value }),
            3 => Ask::of(app, &Take { key }),
            4 | 5 => {
                let text = "long ".repeat(dice.below(20) as usize);
                Ask::of(app, &Note { key, text })
            }
            6 => Ask::of(app, &Name { text }),
            7 => Ask::of(app, &Refuse { key, other }),
            8 => Ask::of(app, &Find { least: value + 1 }),
            9 | 10 => Ask::of(app, &Pick {}),
            11 => Ask::of(app, &Bring { key, value }),
            12 | 13 => Ask::of(app, &See { key }),
            14 => Ask::of(app, &Has { key }),
            15 => Ask::of(app, &Text { key }),
            16 => Ask::of(app, &TextLater { key }),
            17 => Ask::of(app, &Sum {}),
            18 => Ask::of(app, &Count {}),
            _ => Ask::of(app, &Named { text }),
        };
        if ask.entry.kind == crate::call::Kind::Read || self.dice.below(4) > 0 {
            return Arc::new(ask);
        }
        ask.request = Some(RequestId {
            client: self.dice.below(3),
            no: self.repeats.len() as u64,
            open: 0,
        });
        let ask = Arc::new(ask);
        self.repeats.push(Arc::clone(&ask));
        ask
    }

    fn ask(&mut self, ask: Arc<Ask>) {
        let open = self.last() + 1;
        if !self.engine.changed() {
            self.engine.begin(Some(open), Times::default());
        }
        let (mut job, answer) = ask.start();
        self.engine.run(&mut *job).unwrap();
        let waits_for = self.engine.waits_for();
        self.gate
            .add(self.generation, waits_for, [job], Ready::default());
        self.asked.push(Asked { ask, open, answer });
        self.look();
    }

    fn close(&mut self) {
        let position = self.last() + 1;
        let Some(drafted) = self.engine.end().0 else {
            return;
        };
        self.files.0.lock().insert(position, drafted.bodies.into());
        self.flying.push_back(drafted.changes);
        self.engine.sent(position, drafted.rows);
    }

    /// The answers leave before the engine hears of it, sometimes long before.
    fn accept(&mut self) {
        let Some(changes) = self.flying.pop_front() else {
            return;
        };
        self.proven.state.apply(&changes).unwrap();
        self.accepted.push(changes);
        let position = self.accepted.len() as u64;
        self.gate.accepted(position);
        self.look();
        if self.dice.below(2) == 0 {
            self.engine.accepted(position);
        }
    }

    /// Another keeper writes from here on, and this one begins again with what counts.
    fn lose(&mut self) {
        self.flying.clear();
        let position = self.last();
        self.files.0.lock().retain(|at, _| *at <= position);
        let mut state = State::default();
        for changes in &self.accepted {
            state.apply(changes).unwrap();
        }
        assert_eq!(state.hash(), self.proven.state.hash());
        self.engine = Engine::new(state, Arc::<Bodies>::clone(&self.files));
        self.generation = self.gate.next_generation(position);
        self.look();
        assert!(self.asked.is_empty(), "who asked before waits for ever");
    }

    /// Every answer that has left by now.
    fn look(&mut self) {
        for mut one in std::mem::take(&mut self.asked) {
            match one.answer.try_recv() {
                Err(TryRecvError::Empty) => self.asked.push(one),
                Err(TryRecvError::Closed) => panic!("no answer to {}", one.ask.told),
                Ok(answer) => self.check(&one, answer),
            }
        }
    }

    fn resolved(&self, answer: Left) -> RustvelloResult<Vec<u8>> {
        answer?.resolve(&*self.files)
    }

    fn check(&mut self, one: &Asked, answer: Left) {
        let ask = &one.ask;
        let answer = self.resolved(answer);
        if answer.as_ref().is_err_and(is_ask_again) {
            self.seen.lost += 1;
            return;
        }
        assert!(!self.is_held, "{} left while nothing may", ask.told);
        let waits = self.is_one_copy && ask.is::<Bring>();
        assert!(!waits, "{} left with one copy", ask.told);
        let accepted = self.accepted.len() as u64;
        if one.open <= accepted {
            return;
        }
        self.seen.early += 1;
        if ask.is::<Pick>() {
            // It only says what this one row was, and not that it was the first.
            let told: Option<(String, i64)> = from_wire(&answer.unwrap()).unwrap();
            if let Some((service, until)) = told {
                let state = &self.proven.state;
                let app = state.app(state.app_no(ask.app).unwrap()).unwrap();
                let row = app.get::<Turn>(&Arc::from(service));
                assert_eq!(row.map(|row| row.until), Some(until), "{}", ask.told);
            }
            return;
        }
        let before = self.proven.state.hash();
        self.proven.begin(None, Times::default());
        let (mut job, mut again) = ask.start();
        self.proven.run(&mut *job).unwrap();
        job.finish();
        let again = self.resolved(again.try_recv().unwrap());
        let words = |answer: RustvelloResult<Vec<u8>>| answer.map_err(|error| error.to_string());
        assert_eq!(words(answer), words(again), "{} at {accepted}", ask.told);
        let _ = self.proven.end_without_log();
        assert_eq!(
            self.proven.state.hash(),
            before,
            "{} told of a change that is not accepted at {accepted}",
            ask.told
        );
    }

    /// Everything is accepted: nobody waits any more.
    fn end(mut self) -> Seen {
        self.is_held = false;
        self.is_one_copy = false;
        self.gate.hold(false);
        self.gate.hold_submits(false);
        self.close();
        while !self.flying.is_empty() {
            self.accept();
        }
        self.look();
        let waits: Vec<&str> = self.asked.iter().map(|one| &*one.ask.told).collect();
        assert!(waits.is_empty(), "without an answer: {waits:?}");
        assert_eq!(self.engine.state.hash(), self.proven.state.hash());
        self.seen
    }
}

#[test]
fn no_answer_shows_a_change_that_a_lost_frame_made() {
    let all = seeds::play(&seeds::and_new(0..40), |seed| {
        let mut model = Model::new(seed);
        for _ in 0..400 {
            model.step();
        }
        model.end()
    });
    let early: usize = all.iter().map(|seen| seen.early).sum();
    let lost: usize = all.iter().map(|seen| seen.lost).sum();
    // Else it says nothing about answers that do not wait, or about lost frames.
    assert!(early > 200 && lost > 50, "{early} early, {lost} lost");
}

/// What the whole thing is for: work on other rows holds nobody up.
#[test]
fn an_answer_waits_only_for_frames_that_changed_what_the_call_looked_at() {
    let mut model = Model::new(1);
    let place = |key| Arc::new(Ask::of("one", &Place { key, value: 1 }));
    let look = |key| Arc::new(Ask::of("one", &See { key }));
    model.ask(place(1));
    model.close();
    model.accept();
    model.engine.accepted(1);
    // One frame is on its way, and the next one is open.
    model.ask(place(2));
    model.close();
    model.ask(place(3));
    assert_eq!(model.asked.len(), 2, "the changes wait");
    model.ask(look(1));
    model.ask(look(4));
    let text = Ask::of("one", &Text { key: 1 });
    model.ask(Arc::new(text));
    assert_eq!((model.asked.len(), model.seen.early), (2, 3));
    // These saw what may still be lost.
    model.ask(look(2));
    model.ask(look(3));
    model.ask(Arc::new(Ask::of("one", &Sum {})));
    model.ask(Arc::new(Ask::of("one", &Count {})));
    model.ask(place(2));
    assert_eq!(model.asked.len(), 7);
    model.accept();
    let waits: Vec<u64> = model.asked.iter().map(|one| one.open).collect();
    // The look at 2 and the put that found 2 like this have left with their frame.
    assert_eq!(waits.len(), 4, "{waits:?}");
    model.end();
}

/// Only an answer that needs a file has to go to a thread that may wait for the disk.
#[test]
fn an_answer_says_whether_it_needs_a_file() {
    let mut model = Model::new(2);
    let answer_to = |model: &mut Model, ask: &Ask| {
        let (mut job, mut answer) = ask.start();
        model.engine.run(&mut *job).unwrap();
        job.finish();
        answer.try_recv().unwrap().unwrap()
    };
    let text = "long ".repeat(20);
    model.ask(Arc::new(Ask::of("one", &Note { key: 1, text })));
    let see = answer_to(&mut model, &Ask::of("one", &See { key: 1 }));
    assert!(matches!(see, Reply::Ready(_)));
    let text = answer_to(&mut model, &Ask::of("one", &TextLater { key: 1 }));
    assert!(matches!(text, Reply::Later(_)));
    model.end();
}
