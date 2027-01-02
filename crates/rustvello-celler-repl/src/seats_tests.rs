//! Seats, keepers that ask them, a network and disks in one thread, all from one
//! seed.
//!
//! The seats are real ones on simulated disks, the questions run the real
//! [`Attempt`]. What goes wrong: messages are lost, doubled, late and out of
//! order; seats lose power between any two steps of a write, are cut off, have a
//! disk that fails, or lose it with all that it had (always fewer than half of
//! them); the keepers that ask start again, or do not wait for an answer
//! and ask anew while the old question still goes on.
//!
//! The checker looks at the whole history of a seed ([`check`]): there is one
//! chain of records in which every write follows the version it expected, and a
//! moment for each, between the begin and the end of its question, that fits all
//! answers. A write that was told `Changed` or `Away` is not in the chain.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Mutex;

use rustvello_celler_log::seeds;
use rustvello_celler_log::sim::{Faults, SimDisk};

use super::*;

/// How long things go wrong, simulated milliseconds.
const FAULTS: u64 = 1_500;
const ANSWER: u64 = 60;
const CALL: u64 = 300;
const CLIENTS: usize = 3;
/// The end of a question that nobody heard of again.
const NEVER: u64 = u64::MAX;

/// Seats of two versions talk to the same keepers while a store is updated, and a seat
/// has to read the votes that an older version wrote.
#[test]
fn what_a_seat_keeps_and_says_has_the_same_bytes_for_ever() {
    fn hex(value: &impl Serialize) -> String {
        let bytes = postcard::to_allocvec(value).unwrap();
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }
    let (ones, twos) = ("01".repeat(16), "02".repeat(16));
    let (group, tokens) = ([1; 16], vec![[2; 16]]);
    let ballot = Ballot {
        count: 300,
        by: [2; 16],
    };
    let value = Value {
        number: 7,
        made: ballot,
        record: b"ab".to_vec(),
    };
    let vote = Vote {
        ballot,
        value: value.clone(),
    };
    let asks = [
        (SeatAsk::Look, "00".to_owned()),
        (
            SeatAsk::Note {
                group,
                tokens: tokens.clone(),
            },
            format!("01 {ones} 01 {twos}"),
        ),
        (
            SeatAsk::Prepare { group, ballot },
            format!("02 {ones} ac02 {twos}"),
        ),
        (
            SeatAsk::Accept {
                group,
                ballot,
                value,
            },
            format!("03 {ones} ac02 {twos} 07 ac02 {twos} 02 6162"),
        ),
    ];
    let seats = Seats::parse("a:1,b:1,c:1").unwrap();
    for (ask, bytes) in asks {
        let letter = Letter {
            seats: seats.clone(),
            to: 2,
            ask,
        };
        let bytes = format!("03 03 613a31 03 623a31 03 633a31 02 {bytes}");
        assert_eq!(hex(&letter), bytes.replace(' ', ""), "{letter:?}");
    }
    let open = Stage::Open {
        group,
        promised: ballot,
        vote: Some(vote.clone()),
    };
    let voted = format!("01 ac02 {twos} 07 ac02 {twos} 02 6162");
    let stages = [
        (Stage::New, "00".to_owned()),
        (
            Stage::Noted { group, tokens },
            format!("01 {ones} 01 {twos}"),
        ),
        (open.clone(), format!("02 {ones} ac02 {twos} {voted}")),
    ];
    for (stage, bytes) in stages {
        let here = SeatAnswer::Here {
            token: [1; 16],
            stage: stage.clone(),
        };
        let said = format!("00 {ones} {bytes}");
        assert_eq!(hex(&here), said.replace(' ', ""), "{here:?}");
        let paper = Paper {
            seats: seats.clone(),
            token: [1; 16],
            stage,
        };
        let kept = format!("03 03 613a31 03 623a31 03 633a31 {ones} {bytes}");
        assert_eq!(hex(&paper), kept.replace(' ', ""), "{paper:?}");
    }
    for (answer, bytes) in [
        (
            SeatAnswer::Promised {
                ballot,
                vote: Some(vote),
            },
            format!("01 ac02 {twos} {voted}"),
        ),
        (SeatAnswer::Accepted { ballot }, format!("02 ac02 {twos}")),
        (
            SeatAnswer::Refused { promised: ballot },
            format!("03 ac02 {twos}"),
        ),
    ] {
        assert_eq!(hex(&answer), bytes.replace(' ', ""), "{answer:?}");
    }
    assert_eq!(FIRST_LINE, "celler seat 1", "the version of the file");
}

fn folder() -> PathBuf {
    PathBuf::from("/keeper/seat")
}

fn seats_of(count: usize) -> Seats {
    let names: Vec<String> = (1..=count)
        .map(|n| format!("keeper-{n}.example.org:7717"))
        .collect();
    Seats::parse(&names.join(",")).unwrap()
}

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, end: u64) -> u64 {
        self.next() % end.max(1)
    }

    fn between(&mut self, from: u64, to: u64) -> u64 {
        from + self.below(to - from + 1)
    }

    fn id(&mut self) -> [u8; 16] {
        let mut id = [0; 16];
        id[..8].copy_from_slice(&self.next().to_le_bytes());
        id[8..].copy_from_slice(&self.next().to_le_bytes());
        id
    }

    /// The ballots of a new process.
    fn ballots(&mut self, mistake: Option<Broken>) -> Arc<Ballots> {
        let same = mistake == Some(Broken::ReusesBallots);
        let by = if same { [1; 16] } else { self.id() };
        Arc::new(Ballots::new(by))
    }

    /// Of a thousand.
    fn chance(&mut self, of_thousand: u64) -> bool {
        self.below(1_000) < of_thousand
    }
}

#[derive(Clone)]
enum Event {
    Ask {
        call: u64,
        round: u64,
        seat: usize,
        ask: SeatAsk,
    },
    Answer {
        call: u64,
        round: u64,
        seat: usize,
        answer: Result<SeatAnswer, String>,
    },
    /// Nobody waits longer for the answers of this round.
    Over {
        call: u64,
        round: u64,
    },
    /// The pause is over.
    Again {
        call: u64,
        round: u64,
    },
    /// Whoever asked does not wait for this call any more, but it goes on.
    Leave(u64),
    Begin(usize),
    Up(usize),
    Fault,
}

/// One question as its caller saw it.
struct Op {
    start: u64,
    end: u64,
    read: bool,
    expect: Option<Version>,
    /// `None`: the caller never heard.
    result: Option<Outcome>,
}

struct Call {
    client: usize,
    op: usize,
    attempt: Attempt,
    round: u64,
    ends: u64,
    left: bool,
}

struct Machine {
    disk: SimDisk,
    seat: Option<Seat>,
    cut_until: u64,
}

struct Client {
    ballots: Arc<Ballots>,
    known: Option<Version>,
    older: Option<Version>,
    /// After an unclear answer: the same write again, as a keeper does.
    again: Option<Option<Version>>,
}

type Counts = BTreeMap<&'static str, u64>;

struct Sim {
    random: Random,
    mistake: Option<Broken>,
    seats: Seats,
    now: u64,
    /// Orders events of one millisecond, and the begins and ends of questions.
    ticks: u64,
    queue: BTreeMap<(u64, u64), Event>,
    machines: Vec<Machine>,
    clients: Vec<Client>,
    calls: BTreeMap<u64, Call>,
    ops: Vec<Op>,
    faulty: bool,
    may_lose: usize,
    counts: Counts,
}

fn run(seed: u64, mistake: Option<Broken>) -> Result<Counts, String> {
    let mut sim = Sim::new(seed, mistake);
    sim.live()
        .map_err(|why| format!("seed {seed}, {} seats: {why}", sim.machines.len()))?;
    Ok(sim.counts)
}

impl Sim {
    fn new(seed: u64, mistake: Option<Broken>) -> Self {
        let mut random = Random(seed);
        let count = match random.below(12) {
            0 => 1,
            1..=3 => 5,
            _ => 3,
        };
        let machines = (0..count)
            .map(|_| Machine {
                disk: SimDisk::new(random.next()),
                seat: None,
                cut_until: 0,
            })
            .collect();
        let clients = (0..CLIENTS)
            .map(|_| Client {
                ballots: random.ballots(mistake),
                known: None,
                older: None,
                again: None,
            })
            .collect();
        Self {
            random,
            mistake,
            seats: seats_of(count),
            now: 0,
            ticks: 0,
            queue: BTreeMap::new(),
            machines,
            clients,
            calls: BTreeMap::new(),
            ops: Vec::new(),
            faulty: true,
            may_lose: (count - 1) / 2,
            counts: Counts::new(),
        }
    }

    fn live(&mut self) -> Result<(), String> {
        for seat in 0..self.machines.len() {
            let at = self.random.below(80);
            self.at(at, Event::Up(seat));
        }
        for client in 0..CLIENTS {
            let at = self.random.below(80);
            self.at(at, Event::Begin(client));
        }
        self.at(5, Event::Fault);
        while self.now < FAULTS {
            self.step();
        }
        // All lose power once more, then everything works. What is still on its
        // way arrives.
        self.faulty = false;
        for seat in 0..self.machines.len() {
            self.machines[seat].disk.set_faults(Faults::default());
            self.machines[seat].cut_until = 0;
            self.machines[seat].disk.crash();
            self.machines[seat].seat = None;
            self.boot(seat);
        }
        while self.step() {}
        let last = self.last_read()?;
        let Some(last) = last else {
            self.count("never began");
            return Ok(());
        };
        check(&self.ops, last.as_ref())
    }

    /// `None`: a seat lost its file while they began, before anything was settled.
    fn last_read(&mut self) -> Result<Option<Option<Value>>, String> {
        let mut why = String::new();
        for _ in 0..20 {
            let op = self.ops.len();
            self.ask(0, true, None);
            while self.step() {}
            match &self.ops[op].result {
                Some(Ok(value)) => return Ok(Some(value.clone())),
                other => why = format!("{other:?}"),
            }
        }
        let settled = |op: &Op| matches!(op.result, Some(Ok(Some(_))));
        if self.counts.contains_key("files lost") && !self.ops.iter().any(settled) {
            return Ok(None);
        }
        Err(format!("all is well again, and still no answer: {why}"))
    }

    fn at(&mut self, at: u64, event: Event) {
        self.ticks += 1;
        self.queue.insert((at, self.ticks), event);
    }

    fn tick(&mut self) -> u64 {
        self.ticks += 1;
        self.ticks
    }

    fn count(&mut self, what: &'static str) {
        *self.counts.entry(what).or_default() += 1;
    }

    /// `false`: nothing is left to do.
    fn step(&mut self) -> bool {
        let Some(((at, _), event)) = self.queue.pop_first() else {
            self.now = self.now.max(FAULTS);
            return false;
        };
        self.now = at;
        match event {
            Event::Ask {
                call,
                round,
                seat,
                ask,
            } => self.asked(call, round, seat, ask),
            Event::Answer {
                call,
                round,
                seat,
                answer,
            } => {
                let cut = self.machines[seat].cut_until > self.now;
                if let Some(open) = self.open(call, round).filter(|_| !cut) {
                    let step = open.attempt.heard(seat, answer);
                    self.go(call, step);
                }
            }
            Event::Over { call, round } => {
                if let Some(open) = self.open(call, round) {
                    let step = open.attempt.no_more();
                    self.go(call, step);
                }
            }
            Event::Again { call, round } => {
                if self.open(call, round).is_some() {
                    self.go(call, Step::Ask);
                }
            }
            Event::Leave(call) => self.leave(call),
            Event::Begin(client) => self.begin(client),
            Event::Up(seat) => {
                if self.machines[seat].seat.is_none() {
                    self.boot(seat);
                }
            }
            Event::Fault => self.fault(),
        }
        true
    }

    fn open(&mut self, call: u64, round: u64) -> Option<&mut Call> {
        self.calls.get_mut(&call).filter(|open| open.round == round)
    }

    // --- The network ---

    fn post(&mut self, event: &Event) {
        if self.faulty && self.random.chance(50) {
            return self.count("messages lost");
        }
        let copies = if self.faulty && self.random.chance(50) {
            2
        } else {
            1
        };
        for _ in 0..copies {
            // Some come long after the question was given up.
            let late = if self.faulty && self.random.chance(50) {
                self.random.between(ANSWER, 2 * CALL)
            } else {
                self.random.between(1, 8)
            };
            self.at(self.now + late, event.clone());
        }
    }

    // --- The seats ---

    fn boot(&mut self, seat: usize) {
        let machine = &mut self.machines[seat];
        let mut held = Seat::new(machine.disk.boot(), folder(), self.seats.clone(), seat);
        held.fresh = self.random.id();
        held.mistake = self.mistake;
        machine.seat = Some(held);
    }

    fn asked(&mut self, call: u64, round: u64, seat: usize, ask: SeatAsk) {
        let machine = &mut self.machines[seat];
        if machine.cut_until > self.now {
            return;
        }
        let Some(held) = &mut machine.seat else {
            return;
        };
        let answer = held.answer(&Letter {
            seats: self.seats.clone(),
            to: seat,
            ask,
        });
        if machine.disk.has_stopped() {
            self.count("stops in the middle of a write");
            return self.crash(seat);
        }
        if answer.is_err() {
            self.count("silent seats");
        }
        self.post(&Event::Answer {
            call,
            round,
            seat,
            answer,
        });
    }

    fn crash(&mut self, seat: usize) {
        self.machines[seat].disk.crash();
        self.down(seat);
    }

    fn down(&mut self, seat: usize) {
        self.machines[seat].seat = None;
        let up = self.now + self.random.between(5, 200);
        self.at(up, Event::Up(seat));
    }

    fn fault(&mut self) {
        if !self.faulty {
            return;
        }
        let seat = self.random.below(self.machines.len() as u64) as usize;
        match self.random.below(9) {
            0 | 1 => {
                self.count("power cuts");
                self.crash(seat);
            }
            2 => {
                self.machines[seat].disk.kill();
                self.down(seat);
            }
            3 => {
                let calls = self.random.below(12);
                self.machines[seat].disk.stop_after(calls);
            }
            4 => self.machines[seat].disk.set_faults(Faults {
                sync_fails: 3_000,
                write_fails: 1_000,
                read_fails: 1_000,
                ..Faults::default()
            }),
            5 => self.machines[seat].disk.set_faults(Faults::default()),
            6 => {
                self.machines[seat].cut_until = self.now + self.random.between(20, 300);
            }
            7 => self.restart_client(),
            _ if self.may_lose > 0 => {
                self.may_lose -= 1;
                self.count("files lost");
                self.machines[seat].disk = SimDisk::new(self.random.next());
                self.down(seat);
            }
            _ => {}
        }
        let next = self.now + self.random.between(5, 70);
        self.at(next, Event::Fault);
    }

    // --- Those who ask ---

    fn restart_client(&mut self) {
        let client = self.random.below(CLIENTS as u64) as usize;
        let waited = self
            .calls
            .values()
            .any(|call| call.client == client && !call.left);
        self.calls.retain(|_, call| call.client != client);
        self.clients[client] = Client {
            ballots: self.random.ballots(self.mistake),
            known: None,
            older: None,
            again: None,
        };
        if waited {
            self.begin_soon(client);
        }
    }

    fn begin_soon(&mut self, client: usize) {
        let at = self.now + self.random.between(1, 30);
        self.at(at, Event::Begin(client));
    }

    fn begin(&mut self, client: usize) {
        if !self.faulty {
            return;
        }
        if let Some(expect) = self.clients[client].again.take() {
            return self.ask(client, false, expect);
        }
        if self.random.chance(400) {
            return self.ask(client, true, None);
        }
        let old = self.random.chance(100);
        let known = &self.clients[client];
        let expect = if old { &known.older } else { &known.known };
        let expect = expect.clone();
        self.ask(client, false, expect);
    }

    fn ask(&mut self, client: usize, read: bool, expect: Option<Version>) {
        let op = self.ops.len();
        let want = if read {
            Want::Read
        } else {
            Want::Write {
                expect: expect.clone(),
                record: (op as u64).to_le_bytes().to_vec(),
            }
        };
        let ballots = Arc::clone(&self.clients[client].ballots);
        let mut attempt = Attempt::new(self.seats.clone(), ballots, want);
        attempt.mistake = self.mistake;
        let start = self.tick();
        self.ops.push(Op {
            start,
            end: NEVER,
            read,
            expect,
            result: None,
        });
        let call = Call {
            client,
            op,
            attempt,
            round: 0,
            ends: self.now + CALL,
            left: false,
        };
        self.calls.insert(op as u64, call);
        if self.faulty && self.random.chance(100) {
            let at = self.now + self.random.between(5, CALL);
            self.at(at, Event::Leave(op as u64));
        }
        self.go(op as u64, Step::Ask);
    }

    /// What [`SeatsReferee::run`] does with a step.
    fn go(&mut self, no: u64, step: Step) {
        let now = self.now;
        let Some(call) = self.calls.get_mut(&no) else {
            return;
        };
        match step {
            Step::Wait => {}
            Step::Ask if now >= call.ends => {
                let late = call.attempt.no_answer("too late".to_owned());
                self.done(no, Err(late));
            }
            Step::Ask => {
                call.round += 1;
                let (round, ask) = (call.round, call.attempt.ask());
                for seat in 0..self.machines.len() {
                    self.post(&Event::Ask {
                        call: no,
                        round,
                        seat,
                        ask: ask.clone(),
                    });
                }
                self.at(now + ANSWER, Event::Over { call: no, round });
            }
            Step::Pause(tries) => {
                call.round += 1;
                let round = call.round;
                let wait = self.random.between(1, 20_u64 << tries.min(4));
                self.at(now + wait, Event::Again { call: no, round });
            }
            Step::Done(outcome) => self.done(no, outcome),
        }
    }

    fn done(&mut self, no: u64, outcome: Outcome) {
        let Some(call) = self.calls.remove(&no).filter(|call| !call.left) else {
            return;
        };
        let read = self.ops[call.op].read;
        self.count(match (&outcome, read) {
            (Ok(_), true) => "reads",
            (Ok(_), false) => "writes",
            (Err(RefereeError::Changed), _) => "changed",
            (Err(RefereeError::Unclear(_)), _) => "unclear",
            _ => "away",
        });
        let repeats = self.random.chance(700);
        let expect = self.ops[call.op].expect.clone();
        let client = &mut self.clients[call.client];
        match &outcome {
            Ok(value) => {
                let version = value.as_ref().map(Value::version);
                client.older = std::mem::replace(&mut client.known, version);
            }
            Err(RefereeError::Unclear(_)) if repeats => client.again = Some(expect),
            Err(_) => {}
        }
        self.ops[call.op].end = self.tick();
        self.ops[call.op].result = Some(outcome);
        self.begin_soon(call.client);
    }

    fn leave(&mut self, no: u64) {
        let Some(call) = self.calls.get_mut(&no) else {
            return;
        };
        call.left = true;
        let (client, op) = (call.client, call.op);
        self.count("left");
        self.ops[op].end = self.tick();
        self.ops[op].result = Some(Err(RefereeError::Unclear("not waited for".to_owned())));
        if !self.ops[op].read {
            self.clients[client].again = Some(self.ops[op].expect.clone());
        }
        self.begin_soon(client);
    }
}

// --- The checker ---

/// The question whose record this is.
fn writer_of(value: &Value) -> usize {
    u64::from_le_bytes(value.record[..].try_into().unwrap()) as usize
}

/// Whether one register can have given all these answers. `last` is what it had
/// when all was over.
///
/// The end and the expected versions give the one chain of records. The moment in
/// which record `k` of it came has to be after the begin of its write and of
/// every read that still saw an earlier one, and before the end of its write, of
/// every read that saw it or a later one, and of every `Changed` that is due to
/// it. If each moment has room, and later ones not less, then the history is that
/// of one register.
fn check(ops: &[Op], last: Option<&Value>) -> Result<(), String> {
    let mut by_version = BTreeMap::new();
    for op in ops {
        if let Some(Ok(Some(value))) = &op.result {
            let writer = writer_of(value);
            let before = by_version.insert(value.version().0, writer);
            if before.is_some_and(|before| before != writer) {
                return Err(format!("two records are both {:?}", value.version()));
            }
        }
    }
    let of_version = |version: &Version| {
        let writer = by_version.get(&version.0).copied();
        writer.ok_or_else(|| format!("nobody ever saw {version:?}"))
    };

    let mut chain = Vec::new();
    let mut at = last.map(writer_of);
    while let Some(op) = at {
        if chain.contains(&op) {
            return Err(format!("the write {op} happened twice"));
        }
        chain.push(op);
        at = ops[op].expect.as_ref().map(of_version).transpose()?;
    }
    chain.reverse();
    let length = chain.len();
    let place: BTreeMap<usize, usize> = chain.iter().copied().zip(1..).collect();

    let mut after = vec![0; length + 2];
    let mut before = vec![NEVER; length + 2];
    for (n, op) in ops.iter().enumerate() {
        if let Some(Ok(value)) = &op.result {
            let number = value.as_ref().map_or(0, |value| value.number as usize);
            let known = value.as_ref().map(|v| place.get(&writer_of(v)).copied());
            if known.is_some_and(|known| known != Some(number)) {
                return Err(format!(
                    "the question {n} got record {number}, and that is lost"
                ));
            }
            before[number] = before[number].min(op.end);
            if op.read {
                after[number + 1] = after[number + 1].max(op.start);
            } else if place.get(&n) != Some(&number) {
                return Err(format!("the write {n} was told of another record"));
            }
        }
        if op.read {
            continue;
        }
        if let Some(number) = place.get(&n) {
            after[*number] = after[*number].max(op.start);
            if matches!(
                op.result,
                Some(Err(RefereeError::Changed | RefereeError::Away(_)))
            ) {
                return Err(format!(
                    "the write {n} was told {:?}, and it is record {number}",
                    op.result
                ));
            }
        }
        if matches!(op.result, Some(Err(RefereeError::Changed))) {
            let expected = match &op.expect {
                None => 0,
                Some(version) => {
                    let writer = of_version(version)?;
                    *place.get(&writer).ok_or("a record that was read is lost")?
                }
            };
            if expected == length {
                return Err(format!(
                    "the write {n} was told `Changed`, and nobody changed record {expected}"
                ));
            }
            before[expected + 1] = before[expected + 1].min(op.end);
        }
    }
    for number in 1..=length {
        after[number] = after[number].max(after[number - 1]);
    }
    for number in (1..length).rev() {
        before[number] = before[number].min(before[number + 1]);
    }
    for number in 1..=length {
        if after[number] > before[number] {
            return Err(format!(
                "record {number} was seen before it can have come, or an older one after it \
                 (after {}, before {})",
                after[number], before[number]
            ));
        }
    }
    Ok(())
}

// --- Many seeds ---

fn run_some(seeds: &[u64], mistake: Option<Broken>) -> (Counts, Vec<String>) {
    let (all, failed) = seeds::run(seeds, 1, |seed| run(seed, mistake));
    let mut sums = Counts::new();
    for (what, count) in all.into_iter().flatten() {
        *sums.entry(what).or_default() += count;
    }
    let failed = failed.iter().map(|(seed, why)| seeds::told(*seed, why));
    (sums, failed.collect())
}

#[test]
fn every_history_of_the_seats_is_that_of_one_register() {
    let seeds = seeds::and_new(0..2_000);
    let (counts, failed) = run_some(&seeds, None);
    assert!(failed.is_empty(), "{}\n{counts:?}", failed[0]);
    for what in [
        "reads",
        "writes",
        "changed",
        "unclear",
        "left",
        "messages lost",
        "power cuts",
        "stops in the middle of a write",
        "silent seats",
        "files lost",
    ] {
        let often = counts.get(what).copied().unwrap_or_default();
        assert!(often > 200, "{what}: {counts:?}");
    }
    let never = counts.get("never began").copied().unwrap_or_default();
    let half = seeds.len() as u64 / 2;
    assert!(never < half, "most seeds have to begin: {counts:?}");
}

fn caught(mistake: Broken) {
    const WITHIN: u64 = 10_000;
    let seeds: Vec<u64> = (0..WITHIN).collect();
    let (counts, failed) = run_some(&seeds, Some(mistake));
    assert!(
        !failed.is_empty(),
        "nobody noticed {mistake:?} in {WITHIN} seeds\n{counts:?}"
    );
}

#[test]
fn it_is_noticed_when_a_seat_answers_before_its_vote_is_on_the_disk() {
    caught(Broken::AnswersBeforeDisk);
}

#[test]
fn it_is_noticed_when_two_keepers_use_the_same_ballot() {
    caught(Broken::ReusesBallots);
}

#[test]
fn it_is_noticed_when_a_seat_that_lost_its_file_votes() {
    caught(Broken::LostSeatVotes);
}

#[test]
fn it_is_noticed_when_a_slow_write_is_called_one_that_was_not_sent() {
    caught(Broken::HidesSlowWrite);
}

/// Many more seeds: `CELLER_SEEDS` of them, from `CELLER_SEED` on.
#[test]
#[ignore = "runs as long as you like"]
fn long_run() {
    let count = std::env::var("CELLER_SEEDS").map_or(200_000, |text| text.parse().unwrap());
    let (counts, failed) = run_some(&seeds::only_new(count), None);
    assert!(failed.is_empty(), "{}\n{counts:?}", failed[0]);
    println!("{counts:?}");
}

// --- The referee as a keeper sees it ---

/// Seats in this process. `None`: this one is stopped.
struct Near {
    seats: Seats,
    held: Vec<Mutex<Option<Seat>>>,
    disks: Vec<SimDisk>,
}

impl SeatTransport for Arc<Near> {
    fn ask_all(
        &self,
        ask: &SeatAsk,
        _at_most: Duration,
        each: &mut dyn FnMut(usize, Result<SeatAnswer, String>) -> bool,
    ) {
        for to in 0..self.held.len() {
            let answer = match &mut *self.held[to].lock().unwrap() {
                None => Err("it is stopped".to_owned()),
                Some(seat) => seat.answer(&Letter {
                    seats: self.seats.clone(),
                    to,
                    ask: ask.clone(),
                }),
            };
            if !each(to, answer) {
                return;
            }
        }
    }
}

impl Near {
    fn new(count: usize) -> Arc<Self> {
        let near = Self {
            seats: seats_of(count),
            held: (0..count).map(|_| Mutex::new(None)).collect(),
            disks: (0..count).map(|n| SimDisk::new(n as u64)).collect(),
        };
        (0..count).for_each(|n| near.start(n));
        Arc::new(near)
    }

    fn start(&self, n: usize) {
        self.start_on(n, &self.disks[n]);
    }

    fn start_on(&self, n: usize, disk: &SimDisk) {
        disk.kill();
        let seat = Seat::new(disk.boot(), folder(), self.seats.clone(), n);
        *self.held[n].lock().unwrap() = Some(seat);
    }

    fn stop(&self, n: usize) {
        *self.held[n].lock().unwrap() = None;
    }

    fn look(&self, n: usize) -> Result<SeatAnswer, String> {
        self.held[n].lock().unwrap().as_mut().unwrap().look()
    }

    fn referee(self: &Arc<Self>) -> SeatsReferee<Arc<Self>> {
        SeatsReferee::new(self.seats.clone(), Arc::clone(self), SeatTimes::below(0))
    }
}

fn record(epoch: u64) -> Record {
    Record {
        store: [1; 16],
        format: 1,
        epoch,
        writer: [2; 16],
        limit_ms: 5_000,
        list: Vec::new(),
        epochs: vec![(epoch, 1)],
        notes: Vec::new(),
        forced: false,
    }
}

fn epoch(read: Result<Option<(Version, Record)>, RefereeError>) -> Option<u64> {
    read.unwrap().map(|(_, record)| record.epoch)
}

fn away<T: fmt::Debug>(answer: Result<T, RefereeError>) -> String {
    match answer {
        Err(RefereeError::Away(why)) => why,
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_record_at_the_seats_changes_only_if_nobody_changed_it() {
    for count in [1, 3, 5] {
        let near = Near::new(count);
        let (referee, other) = (near.referee(), near.referee());
        assert_eq!(referee.read(), Ok(None));
        let first = referee.write(None, &record(1)).unwrap();
        assert_eq!(other.write(None, &record(9)), Err(RefereeError::Changed));
        assert_eq!(other.read(), Ok(Some((first.clone(), record(1)))));
        let second = other.write(Some(&first), &record(2)).unwrap();
        assert_ne!(first, second);
        assert_eq!(
            referee.write(Some(&first), &record(9)),
            Err(RefereeError::Changed)
        );
        assert_eq!(referee.read(), Ok(Some((second, record(2)))));
    }
}

#[test]
fn a_settled_record_is_read_without_a_write_to_any_disk() {
    let near = Near::new(3);
    let referee = near.referee();
    referee.write(None, &record(1)).unwrap();
    let writes = || -> u64 { near.disks.iter().map(|disk| disk.counts().writes).sum() };
    let before = writes();
    for _ in 0..10 {
        assert_eq!(epoch(referee.read()), Some(1));
    }
    assert_eq!(writes(), before);
}

#[test]
fn the_seats_begin_only_when_all_have_answered_and_then_more_than_half_are_enough() {
    let near = Near::new(3);
    let referee = near.referee();
    near.stop(2);
    let why = away(referee.write(None, &record(1)));
    assert!(why.contains("keeper-3.example.org:7717"), "{why}");
    near.start(2);
    let first = referee.write(None, &record(1)).unwrap();

    near.stop(0);
    let second = referee.write(Some(&first), &record(2)).unwrap();
    near.stop(1);
    away(referee.read());
    away(referee.write(Some(&second), &record(3)));
    near.start(0);
    assert_eq!(epoch(referee.read()), Some(2), "nothing was written");
}

#[test]
fn a_seat_that_lost_its_file_does_not_vote_until_a_person_gives_it_one() {
    let near = Near::new(3);
    let referee = near.referee();
    let first = referee.write(None, &record(1)).unwrap();
    let empty = SimDisk::new(9);
    near.start_on(0, &empty);
    assert_eq!(epoch(referee.read()), Some(1), "the two others are enough");
    near.stop(1);
    let why = away(referee.write(Some(&first), &record(2)));
    assert!(why.contains("fewer than half"), "{why}");
    near.start(1);
    let second = referee.write(Some(&first), &record(2)).unwrap();
    // Asked for a vote, it says what to do.
    let ask = SeatAsk::Prepare {
        group: Group::default(),
        ballot: Ballot::default(),
    };
    let letter = Letter {
        seats: near.seats.clone(),
        to: 0,
        ask,
    };
    let silent = near.held[0]
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .answer(&letter);
    assert!(silent.unwrap_err().contains("lost its file"));

    // As the text says: all stopped, the file with the highest vote.
    let file = folder().join(FILE);
    let best = near.disks[1].on_disk(&file).unwrap();
    near.stop(0);
    let disk = empty.boot();
    disk.remove(&file).unwrap();
    let copy = disk.create(&file, 0).unwrap();
    copy.write_at(0, &best).unwrap();
    near.start_on(0, &empty);
    near.stop(1);
    assert_eq!(epoch(referee.read()), Some(2));
    referee.write(Some(&second), &record(3)).unwrap();
}

/// Fails if the first seat that fails is not told: the store goes on without it,
/// and stands still with the next one.
#[test]
fn the_first_seat_that_does_not_vote_is_told_with_what_to_do() {
    let near = Near::new(3);
    let referee = near.referee();
    // The seats have not begun, and all are there.
    referee.check();
    assert_eq!(referee.trouble(), None);
    referee.write(None, &record(1)).unwrap();
    referee.check();
    assert_eq!(referee.trouble(), None);

    // One that starts again is no trouble, one that stays away is.
    near.stop(1);
    referee.check();
    assert_eq!(referee.trouble(), None);
    referee.check();
    let told = referee.trouble().unwrap();
    assert!(told.contains("2 of 3 seats"), "{told}");
    assert!(told.contains("keeper-2.example.org:7717"), "{told}");
    assert!(told.contains("With one more"), "{told}");
    assert!(!told.contains("lost its file"), "{told}");

    // A new machine at the old address: it answers, and has no vote.
    near.start_on(1, &SimDisk::new(9));
    referee.check();
    let told = referee.trouble().unwrap();
    assert!(told.contains("has lost its file"), "{told}");
    assert!(told.contains("the highest vote"), "{told}");
    assert_eq!(epoch(referee.read()), Some(1));

    // The next one: now it stands still, and says so.
    near.start_on(2, &SimDisk::new(10));
    referee.check();
    let told = referee.trouble().unwrap();
    assert!(told.contains("Fewer than half"), "{told}");
    away(referee.read());

    near.start(1);
    near.start(2);
    referee.check();
    assert_eq!(referee.trouble(), None);
}

#[test]
fn a_damaged_file_is_said_and_never_replaced() {
    let near = Near::new(3);
    near.referee().write(None, &record(1)).unwrap();
    let file = folder().join(FILE);
    let size = near.disks[0].on_disk(&file).unwrap().len() as u64;
    for byte in [0, 20, size - 1] {
        assert!(near.disks[0].flip_bit(&file, byte, 0));
        let damaged = near.disks[0].on_disk(&file);
        near.start(0);
        let why = near.look(0).unwrap_err();
        assert!(why.contains("DAMAGE"), "byte {byte}: {why}");
        assert_eq!(near.disks[0].on_disk(&file), damaged);
        assert!(near.disks[0].flip_bit(&file, byte, 0));
    }
    near.start(0);
    near.look(0).unwrap();
}

#[test]
fn a_seat_with_a_disk_that_fails_is_silent_until_it_works_again() {
    let near = Near::new(1);
    let referee = near.referee();
    let first = referee.write(None, &record(1)).unwrap();
    let new: &Path = &folder().join(NEW_FILE);
    near.disks[0].fail_next_sync(new);
    away(referee.write(Some(&first), &record(2)));
    // Also a look: nobody knows what the disk has now.
    near.disks[0].fail_next_sync(new);
    assert!(near
        .look(0)
        .unwrap_err()
        .contains("disk of this seat fails"));
    assert_eq!(epoch(referee.read()), Some(1));
    referee.write(Some(&first), &record(2)).unwrap();
    near.disks[0].crash();
    near.start(0);
    assert_eq!(epoch(referee.read()), Some(2));
}

#[test]
fn a_seat_is_one_vote_and_keeps_its_set() {
    let near = Near::new(3);
    near.referee().write(None, &record(1)).unwrap();
    let ask = |seats: &Seats, to| Letter {
        seats: seats.clone(),
        to,
        ask: SeatAsk::Look,
    };
    let mut seat = near.held[0].lock().unwrap().take().unwrap();
    seat.answer(&ask(&near.seats, 0)).unwrap();
    let two = seat.answer(&ask(&near.seats, 1)).unwrap_err();
    assert!(two.contains("two names"), "{two}");
    let others = Seats::parse("keeper-1.example.org:7717").unwrap();
    assert!(seat.answer(&ask(&others, 0)).is_err());
    drop(seat);
    near.disks[0].kill();
    let mut moved = Seat::new(near.disks[0].boot(), folder(), others, 0);
    assert!(moved.look().unwrap_err().contains("stay the same"));
}

#[test]
fn two_processes_on_one_folder_are_not_two_votes() {
    let disk = SimDisk::new(1);
    let new = || Seat::new(disk.boot(), folder(), seats_of(1), 0);
    let (mut one, mut two) = (new(), new());
    one.look().unwrap();
    two.look().unwrap_err();
    drop(one);
    two.look().unwrap();
}

#[test]
fn the_seats_in_the_settings_are_checked() {
    let seats = Seats::parse(" c:7717, A:7717,b:7717").unwrap();
    assert_eq!(seats.names(), ["a:7717", "b:7717", "c:7717"]);
    assert_eq!(seats.position("a:7717"), Some(0));
    assert_eq!(seats.position("d:7717"), None);
    assert!(Seats::parse("[2001:db8::1]:7717").is_ok());
    for (text, why) in [
        ("", "host:port"),
        ("a:7717,b:7717", "1, 3 or 5"),
        ("a:1,b:1,c:1,d:1", "1, 3 or 5"),
        ("a:7717,b:7717,A:7717", "twice"),
        ("a,b:7717,c:7717", "host:port"),
        ("a:0", "host:port"),
        (":7717", "host:port"),
        ("2001:db8::1:7717", "host:port"),
        ("0.0.0.0:7717", "nobody can reach"),
        ("[::]:7717", "nobody can reach"),
        ("word@a:7717", "secret"),
    ] {
        let error = Seats::parse(text).unwrap_err();
        assert!(error.contains(why), "{text}: {error}");
    }
}
