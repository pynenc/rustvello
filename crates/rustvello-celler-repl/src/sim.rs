//! Keepers, a referee, a network and disks in one thread, all from one seed.
//!
//! The keepers run the real [`Node`]. Everything around it is made up here and
//! goes wrong on purpose:
//!
//! - messages are late, lost, repeated and out of order; links are cut one way;
//! - a disk keeps only what was synced, and a sync can fail; now and then a disk
//!   loses frames that it had synced, while the other places are well;
//! - a process dies between any two outputs, comes back with its folder or with
//!   an empty one, or stands still for a while and goes on; all may die at once;
//! - steady clocks run up to 4.5% too fast or too slow, wall clocks are wrong for
//!   a while, and sometimes that of every keeper looks wrong for good: a clock that
//!   was ahead has led the time of the store away from them;
//! - the referee is away, loses answers, and writes after it was given up;
//! - a disk goes away and the keeper goes on in the memory of its machine; the disk
//!   comes back and gets everything, or the process dies and finds the memory
//!   again, or the machine dies and the disk is as it was when it went away;
//! - some stores have a bucket on the list: it is away, loses answers, takes
//!   writes long after they were given up, also after the closing marker, and
//!   closing it can take longer than the time limit;
//! - some stores have a person who forces the keeper with the longest log when
//!   nobody answers. There every copy may get lost at once.
//!
//! After every step the checker looks at the whole store ([`Sim::checks`]):
//!
//! - an accepted frame is in the log of every later writer, and on every place
//!   that the referee lists and that is not destroyed;
//! - no two frames are accepted at one position, and there are no gaps;
//! - a frame is accepted only when every place on the writer's list has synced it;
//! - no copy applies a frame that is not accepted, or answers with such a state;
//! - a new writer serves only when all listed places end like its log;
//! - once a writer serves, nobody answers in an older epoch any more, and a
//!   writer that answers knows of everything that was accepted;
//! - no answer to a submit leaves while the referee lists fewer places than the
//!   floor;
//! - a frame with a wrong state hash is never accepted;
//! - when the faults stop, all keepers are listed and frames are accepted again
//!   within a set time; without a person, unless every listed place was destroyed
//!   or a disk lost what it had synced.
//!
//! A place that the referee's record marks as standing on memory may hold a frame in
//! memory only. When every listed place lost its memory, what only they had is
//! given up, by a person's word or because the place was the only one.
//!
//! Besides that, only two things loosen this: accepted frames that a forced keeper lacks count
//! as given up from the moment it serves, and a disk that lost its end is no
//! fault of the keepers.
//!
//! Some runs go another way ([`scenes`]): one keeper stays broken for good, groups
//! grow and shrink quickly or stop all together, keepers have other time limits.
//!
//! To prove that the checker sees something, tests switch one rule off
//! ([`Broken`]) and expect a broken promise within some seeds.
//!
//! Not in here: damaged files, a referee whose record is set back, and a bucket
//! whose lists are behind (see the tests of [`crate::bucket`]).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use rustvello_celler_log::folder::Facts;
use rustvello_celler_log::frame::hash;
use rustvello_celler_log::{End, Frame, Head};

use crate::message::Message;
use crate::node::{Broken, Input, Node, Output, Settings};
use crate::referee::{
    Ground, KeeperId, MemoryReferee, Place, PlaceKind, Record, Referee, RefereeError, Version,
};

mod scenes;

const LIMIT: u64 = 1_000;
const SILENT: u64 = 1_600;
const START: u64 = 4_000;
/// The other time limit of [`Plan::times`], the shortest that fits [`LIMIT`]. The other
/// times are in proportion.
const SHORT: u64 = 500;
/// How long faults go on, and how soon after them everything has to be well.
const FAULTS: u64 = 25_000;
const WELL_WITHIN: u64 = 4 * START;
/// A clock that is off for good.
const NEVER: u64 = u64::MAX / 2;
/// A person looks this often, and acts when nobody answered for so long.
const PERSON_LOOKS: u64 = 1_000;
const PERSON_WAITS: u64 = 2 * START;
const BUCKET: KeeperId = [250; 16];

/// What a run does, besides the seed.
#[derive(Debug, Clone, Default)]
pub(crate) struct Plan {
    /// Rules that are switched off in every keeper.
    pub broken: Vec<Broken>,
    /// Only flipped bits in the memory of keepers, no other faults.
    pub flips: bool,
    /// Look only for lost and doubled frames, not for old answers.
    pub only_loss: bool,
    /// Writers are cut off, and after a change of writer comes a storm
    /// ([`Sim::storm`]). Few frames, so that logs often end alike.
    pub stormy: bool,
    /// Many messages come twice, or long after later ones.
    pub muddled: bool,
    /// Disks go away and machines lose their memory, again and again.
    pub forgetful: bool,
    /// A keeper may have a shorter time limit than the others, another one after
    /// each start.
    pub times: bool,
    /// After the faults one keeper stays broken for good ([`scenes::Ill`]).
    pub lasting: bool,
    /// Six keepers that come and go together, and no other faults than a referee
    /// that does not answer clearly.
    pub crowd: bool,
}

/// The longest time after the faults until all was well, in milliseconds.
const SLOWEST: &str = "slowest to be well";

/// How often things happened, to see that a run was worth it.
pub(crate) type Counts = BTreeMap<&'static str, u64>;

/// Runs one seed; `Err` is the broken promise with the last steps before it.
pub(crate) fn run(seed: u64, plan: &Plan) -> Result<Counts, String> {
    let mut sim = Sim::new(seed, plan.clone(), false);
    if sim.live().is_ok() {
        return Ok(sim.counts);
    }
    // The same seed gives the same run: now write down what happens.
    let mut sim = Sim::new(seed, plan.clone(), true);
    let Err(broken) = sim.live() else {
        return Err(format!("seed {seed} failed once and not again"));
    };
    let from = sim.trace.len().saturating_sub(4000);
    Err(format!(
        "seed {seed}, {} ms: {broken}\n{}",
        sim.now,
        sim.trace[from..].join("\n")
    ))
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

    /// Of a thousand.
    fn chance(&mut self, of_thousand: u64) -> bool {
        self.below(1_000) < of_thousand
    }
}

/// What is on one disk under one folder id.
struct Folder {
    id: KeeperId,
    machine: usize,
    facts: Facts,
    /// The log begins after this, with this state: a full copy, or nothing.
    base: End,
    base_state: [u8; 16],
    frames: Vec<Frame>,
    /// So many frames are on the disk.
    synced: usize,
    /// A failed sync: from this frame on nothing reached the disk.
    hole: Option<usize>,
    /// Destroyed or given up.
    gone: bool,
    /// What the disk had when it went away: since then all is in memory only.
    disk: Option<OnDisk>,
    /// The memory got lost, and with it the end of the log.
    lost: bool,
    /// How far it went then: a word about that may still count.
    had: u64,
}

/// `None` for the frames: the folder was made while the disk was away.
struct OnDisk {
    frames: Option<Vec<Frame>>,
    facts: Facts,
}

impl Folder {
    fn new(machine: usize, generation: u8) -> Self {
        let mut id = [7; 16];
        id[0] = u8::try_from(machine).unwrap_or(u8::MAX);
        id[1] = generation;
        Self {
            id,
            machine,
            facts: Facts::default(),
            base: End::default(),
            base_state: [0; 16],
            frames: Vec::new(),
            synced: 0,
            hole: None,
            gone: false,
            disk: None,
            lost: false,
            had: 0,
        }
    }

    /// As [`Self::holds`]: what is only in memory counts for a place that is
    /// marked, in the list that somebody goes by.
    fn holds_as(&self, end: End, marked: Ground) -> bool {
        match &self.disk {
            Some(disk) if !marked.memory => {
                end.position <= self.base.position && disk.frames.is_some()
                    || disk.frames.iter().flatten().any(|frame| frame.end() == end)
            }
            _ => self.holds(end),
        }
    }

    fn end(&self) -> End {
        self.frames.last().map_or(self.base, Frame::end)
    }

    fn index(&self, position: u64) -> Option<usize> {
        let after = position.checked_sub(self.base.position + 1)?;
        usize::try_from(after).ok()
    }

    fn frame(&self, position: u64) -> Option<&Frame> {
        self.frames.get(self.index(position)?)
    }

    fn end_at(&self, position: u64) -> Option<End> {
        if position == self.base.position {
            return Some(self.base);
        }
        self.frame(position).map(Frame::end)
    }

    fn durable(&self) -> usize {
        self.synced.min(self.hole.unwrap_or(usize::MAX))
    }

    /// The frame would survive a power cut. What a full copy covers counts.
    fn holds(&self, end: End) -> bool {
        if end.position < self.base.position {
            return true;
        }
        self.end_at(end.position) == Some(end)
            && self
                .index(end.position)
                .is_none_or(|index| index < self.durable())
    }

    fn durable_end(&self) -> End {
        match self.durable() {
            0 => self.base,
            count => self.frames[count - 1].end(),
        }
    }
}

/// What lies under one name of the bucket's log.
#[derive(Debug, Clone, PartialEq)]
enum Object {
    Frame(Frame),
    /// Closes the epoch; this one goes on.
    Marker(u64),
}

/// A bucket that keeps conditions: each name is written once.
#[derive(Default)]
struct Bucket {
    /// By epoch and position.
    objects: BTreeMap<(u64, u64), Object>,
    /// The log: what the markers lead to, from the first epoch on.
    frames: Vec<Frame>,
    /// The epoch that nobody closed; 0: there is no log yet.
    open: u64,
    away_until: u64,
    /// A frame of its log does not follow the one before.
    torn: bool,
}

impl Bucket {
    fn end(&self) -> End {
        self.frames.last().map_or_else(End::default, Frame::end)
    }

    fn holds(&self, end: End) -> bool {
        let Some(index) = end.position.checked_sub(1) else {
            return true;
        };
        let index = usize::try_from(index).unwrap_or(usize::MAX);
        self.frames.get(index).map(Frame::end) == Some(end)
    }

    fn first_free(&self) -> (u64, u64) {
        (self.open, self.frames.len() as u64 + 1)
    }

    /// `None`: it is created. Otherwise what has the name already.
    fn create(&mut self, name: (u64, u64), object: Object) -> Option<Object> {
        if let Some(there) = self.objects.get(&name) {
            return Some(there.clone());
        }
        self.objects.insert(name, object);
        while let Some(next) = self.objects.get(&self.first_free()) {
            match next {
                Object::Frame(frame) => {
                    self.torn |= frame.head.prev != self.end().hash;
                    self.frames.push(frame.clone());
                }
                Object::Marker(by) => self.open = *by,
            }
        }
        None
    }
}

/// The engine: its whole state is one hash over all changes.
#[derive(Debug, Clone, Copy, Default)]
struct Engine {
    state: [u8; 16],
    applied: u64,
}

fn next_state(state: &[u8; 16], changes: &[u8]) -> [u8; 16] {
    let mut bytes = state.to_vec();
    bytes.extend_from_slice(changes);
    hash(&bytes)
}

/// One machine: it runs at most one keeper process.
struct Machine {
    folder: usize,
    generation: u8,
    node: Option<Node>,
    /// Goes up when the process ends: what was meant for it is dropped.
    life: u32,
    frozen_until: u64,
    clock_offset: u64,
    /// Of a thousand.
    clock_speed: u64,
    /// Until then its wall clock is wrong.
    clock_off_until: u64,
    /// The time limit of its process.
    limit: u64,
    disk_free: u64,
    engine_free: u64,
    fail_next_sync: bool,
    /// Its disk is away until then; 0: it is there.
    disk_away_until: u64,
    /// So often its disk went away, and what the process was told of it: which of
    /// these times it stands on, 0 for the disk.
    stays_away: u64,
    told: u64,
    retiring: bool,
    engine: Engine,
    leading: Option<u64>,
    /// The epoch in which this process may write to the bucket, and the last
    /// frame that the bucket confirmed to it.
    bucket: Option<(u64, End)>,
    door_shut: bool,
    submits_wait: bool,
    waiting_submits: bool,
    accepted: u64,
}

#[derive(Clone)]
enum Step {
    Tick,
    Input(Input),
    /// Look whether the wall clock is right.
    Clock,
    Synced {
        end: End,
    },
    Read,
    Write(Option<Version>, Record, bool),
    Propose(u64),
    /// The disk is there again, if nothing else came between.
    DiskBack(u64),
    /// The driver waited long enough for `MayLeave`.
    Exit,
    /// Close the bucket's log for this epoch; then: it is closed, and ends here.
    Close(u64),
    Closed(u64, End),
    /// Write a frame of this epoch to the bucket.
    Put(u64, Frame),
    /// Look whether somebody closed the bucket's log; the time it was asked.
    Look(u64, u64),
}

enum Event {
    /// For one life of the process on one machine.
    Of(usize, u32, Step),
    Deliver(KeeperId, KeeperId, Message),
    /// A referee write lands after its process may be gone.
    Late(Option<Version>, Record),
    Copied(usize, KeeperId),
    Start(usize),
    Fault,
    /// A write to the bucket arrives long after its writer gave up on it.
    Lands((u64, u64), Object),
    /// Somebody looks at the store.
    Person,
    Storm,
    /// The one that dies again and again does it now.
    Ill,
}

pub(crate) struct Sim {
    random: Random,
    plan: Plan,
    now: u64,
    number: u64,
    events: BTreeMap<(u64, u64), Event>,
    machines: Vec<Machine>,
    folders: Vec<Folder>,
    referee: MemoryReferee,
    away_until: u64,
    /// The referee's record, also while it is away.
    record: Option<Record>,
    cuts: BTreeMap<(usize, usize), u64>,
    /// Who copies the store from whom, or did, and is not on the list yet.
    copying: BTreeMap<usize, KeeperId>,
    /// The machine that stays broken.
    ill: Option<(usize, scenes::Ill)>,
    /// The machines of a crowd that are to have no keeper, and since when.
    stops: BTreeMap<usize, u64>,
    /// They come back with their folders.
    keep_folders: bool,
    /// When the last message on a link arrives: the next one comes after it.
    links: BTreeMap<(KeeperId, KeeperId), u64>,
    faults: bool,
    loss: u64,
    twice: u64,
    slow: u64,
    fault_pause: u64,
    /// Faults hit the writer, and processes come back quickly: the change of
    /// writer again and again.
    hunt: bool,
    /// A person looks after the store, so everything may break at once.
    people: bool,
    bucket: Option<Bucket>,
    /// Hash and state of every accepted frame, the first position first.
    accepted: Vec<([u8; 16], [u8; 16])>,
    /// The newest epoch in which somebody served.
    led: u64,
    /// When a writer answered last, and when a person forced a keeper last.
    answered_at: u64,
    forced_at: u64,
    /// The epochs for which a person forced a keeper, until somebody serves in
    /// them or in a later one.
    open_forces: BTreeSet<u64>,
    /// The same for the keepers that started from the bucket.
    open_starts: BTreeMap<KeeperId, u64>,
    /// Accepted frames that a person gave up.
    given_up: BTreeSet<[u8; 16]>,
    /// Every frame that was ever accepted, with the one before it and its state.
    once: BTreeMap<[u8; 16], ([u8; 16], [u8; 16])>,
    /// The folder whose disk lost frames that it had synced, and how it ended.
    short: Option<(usize, End)>,
    /// Frames accepted since the faults ended.
    since_healed: u64,
    /// When a process began last.
    started_at: u64,
    /// Until then a write to the referee may still arrive there.
    writes_until: u64,
    /// The first strange thing that was seen where no error can be returned.
    strange: Option<String>,
    counts: Counts,
    tracing: bool,
    trace: Vec<String>,
}

type Checked = Result<(), String>;

impl Sim {
    fn new(seed: u64, plan: Plan, tracing: bool) -> Self {
        let mut random = Random(seed.wrapping_mul(0xD134_2543_DE82_EF95) ^ 0x5EED);
        let keepers = if plan.flips {
            3
        } else if plan.crowd {
            6
        } else if plan.lasting {
            usize::try_from(random.between(3, 4)).unwrap_or(3)
        } else {
            // One keeper is on a disk that outlives its machine.
            usize::try_from(random.between(1, 4)).unwrap_or(2)
        };
        let quiet = plan.flips || plan.crowd;
        // One seed in four has a bad network.
        let most = if random.chance(250) { 300 } else { 60 };
        let (loss, twice, slow) = if quiet {
            (0, 0, 0)
        } else {
            (
                random.below(most / 2),
                random.below(most),
                random.below(most),
            )
        };
        let (loss, twice, slow) = if plan.muddled {
            (0, 300, 300)
        } else {
            (loss, twice, slow)
        };
        let hunt = plan.stormy || random.chance(250);
        let people = !quiet && random.chance(200) && !plan.lasting;
        let bucket = (!quiet && random.chance(300)).then(Bucket::default);
        let fault_pause = random.between(200, if hunt { 800 } else { 3_000 });
        let mut sim = Self {
            random,
            plan,
            now: 0,
            number: 0,
            events: BTreeMap::new(),
            machines: Vec::new(),
            folders: Vec::new(),
            referee: MemoryReferee::new(),
            away_until: 0,
            record: None,
            cuts: BTreeMap::new(),
            copying: BTreeMap::new(),
            ill: None,
            stops: BTreeMap::new(),
            keep_folders: false,
            links: BTreeMap::new(),
            faults: true,
            loss,
            twice,
            slow,
            fault_pause,
            hunt,
            people,
            bucket,
            accepted: Vec::new(),
            led: 0,
            answered_at: 0,
            forced_at: 0,
            open_forces: BTreeSet::new(),
            open_starts: BTreeMap::new(),
            given_up: BTreeSet::new(),
            once: BTreeMap::new(),
            short: None,
            since_healed: 0,
            started_at: 0,
            writes_until: 0,
            strange: None,
            counts: Counts::new(),
            tracing,
            trace: Vec::new(),
        };
        for machine in 0..keepers {
            let folder = sim.folders.len();
            sim.folders.push(Folder::new(machine, 0));
            let clock_offset = sim.random.below(1_000_000);
            let clock_speed = sim.random.between(955, 1_045);
            sim.machines.push(Machine {
                folder,
                generation: 0,
                node: None,
                life: 0,
                frozen_until: 0,
                clock_offset,
                clock_speed,
                clock_off_until: 0,
                limit: LIMIT,
                disk_free: 0,
                engine_free: 0,
                fail_next_sync: false,
                disk_away_until: 0,
                stays_away: 0,
                told: 0,
                retiring: false,
                engine: Engine::default(),
                leading: None,
                bucket: None,
                door_shut: true,
                submits_wait: true,
                waiting_submits: false,
                accepted: 0,
            });
            if sim.plan.crowd && machine > 0 {
                sim.stops.insert(machine, 0);
                continue;
            }
            // Some keepers come later, with an empty folder.
            let late = if machine == 0 || quiet {
                0
            } else {
                sim.random.below(4) * 1_500
            };
            let at = sim.random.between(0, 300) + late;
            sim.at(at, Event::Start(machine));
        }
        let first = sim.fault_pause;
        if !sim.plan.crowd {
            sim.at(first, Event::Fault);
        }
        if people {
            sim.at(PERSON_LOOKS, Event::Person);
        }
        sim
    }

    fn live(&mut self) -> Checked {
        if self.plan.crowd {
            return self.live_as_crowd();
        }
        while self.now < FAULTS {
            self.step()?;
        }
        self.heal();
        let healed = self.led;
        // A person needs longer than the store by itself.
        let mut patient = self.people;
        // Keepers with a wrong clock first wait for one that has a good clock.
        let clocks = self
            .machines
            .iter()
            .any(|this| this.clock_off_until == NEVER);
        let times = match (patient, clocks) {
            (true, _) => 4,
            (false, true) => 2,
            (false, false) => 1,
        };
        let mut until = self.now + times * WELL_WITHIN;
        while !self.well() {
            if self.now > until {
                if !patient && (self.people || self.no_listed_place_left()) {
                    self.count("not well without a person");
                    self.call_person();
                    patient = true;
                    until = self.now + 4 * WELL_WITHIN;
                    continue;
                }
                if !patient && self.started_at + WELL_WITHIN > until {
                    // One was still on its way back when the faults ended.
                    until = self.started_at + WELL_WITHIN;
                    continue;
                }
                return Err(format!(
                    "no faults for {WELL_WITHIN} ms, and still not every keeper is listed, or \
                     nothing is accepted: {:?}",
                    self.record
                ));
            }
            self.step()?;
        }
        self.count("runs");
        if self.people {
            self.count("runs with a person");
        } else {
            self.counts.insert(SLOWEST, self.now - FAULTS);
        }
        if self.bucket.is_some() {
            self.count("runs with a bucket");
        }
        if self.plan.lasting && !self.people {
            self.live_with_ill_one()?;
        }
        if self.led > healed {
            self.count("changes of writer after the faults");
        }
        *self.counts.entry("frames").or_default() += self.accepted.len() as u64;
        Ok(())
    }

    fn step(&mut self) -> Checked {
        let Some(((at, _), event)) = self.events.pop_first() else {
            return Err("nothing happens any more".to_owned());
        };
        self.now = self.now.max(at);
        if self.away_until > 0 && self.now >= self.away_until {
            self.away_until = 0;
            self.referee.set_away(false);
        }
        match event {
            Event::Of(machine, life, step) => self.of_machine(machine, life, step)?,
            Event::Deliver(from, to, message) => self.deliver(from, to, message)?,
            Event::Late(expect, record) => {
                let _ = self.write(expect.as_ref(), &record);
            }
            Event::Copied(machine, writer) => self.copied(machine, writer),
            Event::Start(machine) => self.start(machine),
            Event::Fault => self.fault(),
            Event::Lands(name, object) => {
                if let Some(bucket) = &mut self.bucket {
                    let there = bucket.create(name, object);
                    if there.is_none() {
                        self.count("late writes that landed in the bucket");
                    }
                }
            }
            Event::Person => self.person(),
            Event::Storm => self.storm(),
            Event::Ill => self.dies_again(),
        }
        self.checks()?;
        let last = self.last_accepted();
        let newest = self.record.as_ref().map_or(0, |record| record.epoch);
        for folder in &mut self.folders {
            // A frame that was set aside in the lost memory may be back.
            let stale = folder
                .frame(last.position + 1)
                .is_some_and(|frame| frame.head.epoch < newest);
            folder.lost &= !folder.holds(last) || last.position < folder.had || stale;
        }
        if (0..self.machines.len()).any(|machine| self.answers(machine)) {
            self.answered_at = self.now;
        }
        Ok(())
    }

    fn at(&mut self, at: u64, event: Event) {
        self.number += 1;
        self.events.insert((at, self.number), event);
    }

    fn count(&mut self, what: &'static str) {
        *self.counts.entry(what).or_default() += 1;
    }

    fn note(&mut self, text: impl FnOnce(&Self) -> String) {
        if self.tracing {
            let line = format!("{:>6} {}", self.now, text(self));
            self.trace.push(line);
        }
    }

    /// The steady clock of a machine.
    fn local(&self, machine: usize) -> u64 {
        let machine = &self.machines[machine];
        machine.clock_offset + self.now * machine.clock_speed / 1_000
    }

    fn folder_of(&self, id: KeeperId) -> Option<&Folder> {
        self.folders.iter().find(|folder| folder.id == id)
    }

    fn last_accepted(&self) -> End {
        self.accepted
            .last()
            .map_or_else(End::default, |(hash, _)| End {
                position: self.accepted.len() as u64,
                hash: *hash,
            })
    }

    // ---- the checker ----

    /// Looked at after every step.
    fn checks(&self) -> Checked {
        if let Some(text) = &self.strange {
            return Err(text.clone());
        }
        if self.bucket.as_ref().is_some_and(|bucket| bucket.torn) {
            return Err("the log in the bucket is no chain".to_owned());
        }
        if !self.plan.only_loss {
            for machine in 0..self.machines.len() {
                self.answers_are_new(machine)?;
            }
        }
        let last = self.last_accepted();
        let Some(record) = &self.record else {
            return Ok(());
        };
        for place in &record.list {
            if !self.open_forces.is_empty() || self.open_starts.contains_key(&place.id) {
                // It is on the list already, and gets the log before it serves.
                continue;
            }
            let folder = self.folder_of(place.id).filter(|folder| !folder.gone);
            let lacks = match (&self.bucket, folder) {
                (Some(bucket), _) if place.id == BUCKET => !bucket.holds(last),
                // It lost some, and the record tells everybody that it may.
                (_, Some(folder)) if folder.lost && place.ground.memory => false,
                // The only place goes on with what it has, and says what it lost.
                _ if self.memory_only_lost(place.id) => false,
                (_, Some(_)) if place.ground.lost => false,
                (_, Some(folder)) => {
                    !folder.holds_as(last, place.ground) && !self.is_short(place.id)
                }
                _ => false,
            };
            if lacks {
                return Err(format!(
                    "{} is listed, but its disk lacks the accepted frame {}",
                    name(place.id),
                    show(last)
                ));
            }
        }
        Ok(())
    }

    fn is_short(&self, id: KeeperId) -> bool {
        self.short
            .is_some_and(|(short, _)| self.folders[short].id == id)
    }

    /// Would this keeper answer now, and does it know of everything that was
    /// answered so far?
    fn answers_are_new(&self, machine: usize) -> Checked {
        let this = &self.machines[machine];
        if self.answers(machine) {
            if this.leading != Some(self.led) {
                return Err(format!(
                    "{} answers in epoch {:?}, but epoch {} has served",
                    letter(machine),
                    this.leading,
                    self.led
                ));
            }
            if this.accepted < self.accepted.len() as u64 {
                return Err(format!(
                    "writer {} answers at position {}, but {} is accepted",
                    letter(machine),
                    this.accepted,
                    self.accepted.len()
                ));
            }
        }
        let until = this.node.as_ref().map_or(0, Node::answers_until);
        let copy_reads = this.leading.is_none() && self.local(machine) < until;
        if copy_reads && !self.plan.flips && self.given_up.is_empty() {
            let Engine { state, applied } = this.engine;
            let index = usize::try_from(applied).unwrap_or(usize::MAX);
            let accepted = match index.checked_sub(1) {
                None => Some([0; 16]),
                Some(index) => self.accepted.get(index).map(|(_, state)| *state),
            };
            if accepted != Some(state) {
                return Err(format!(
                    "copy {} answers with a state at {applied} that is not the accepted one",
                    letter(machine)
                ));
            }
        }
        Ok(())
    }

    /// A writer whose answers leave at this moment.
    fn answers(&self, machine: usize) -> bool {
        let this = &self.machines[machine];
        let until = this.node.as_ref().map_or(0, Node::answers_until);
        this.leading.is_some()
            && !this.door_shut
            && this.frozen_until <= self.now
            && self.local(machine) < until
    }

    fn accept(&mut self, machine: usize, position: u64) -> Checked {
        let folder = &self.folders[self.machines[machine].folder];
        while (self.accepted.len() as u64) < position {
            let next = self.accepted.len() as u64 + 1;
            let Some(frame) = folder.frame(next) else {
                return Err(format!("there is a gap at position {next}"));
            };
            let before = self.accepted.last().map_or([0; 16], |(_, state)| *state);
            let state = next_state(&before, &frame.changes);
            if state != frame.head.state {
                return Err(format!("frame {next} is accepted with a wrong state hash"));
            }
            let hash = frame.end().hash;
            self.once.insert(hash, (frame.head.prev, state));
            self.accepted.push((hash, state));
        }
        self.is_accepted(folder, position)
            .map_err(|text| format!("two frames accepted at one position: {text}"))
    }

    fn is_accepted(&self, folder: &Folder, position: u64) -> Checked {
        if position <= folder.base.position {
            return Ok(());
        }
        let index = usize::try_from(position).unwrap_or(usize::MAX);
        let accepted = self.accepted.get(index - 1).map(|(hash, _)| *hash);
        let own = folder.frame(position).map(|frame| frame.end().hash);
        if own.is_some_and(|own| Some(own) == accepted || self.given_up.contains(&own)) {
            return Ok(());
        }
        Err(format!(
            "position {position} of {} is not the accepted frame ({} are accepted)",
            name(folder.id),
            self.accepted.len()
        ))
    }

    /// A person made a keeper the writer that lacks accepted frames.
    fn give_up(&mut self, folder: usize) {
        let folder = &self.folders[folder];
        let mut keep = self
            .accepted
            .len()
            .min(usize::try_from(folder.end().position).unwrap_or(0));
        while keep as u64 > folder.base.position
            && folder.end_at(keep as u64).map(|end| end.hash) != Some(self.accepted[keep - 1].0)
        {
            keep -= 1;
        }
        // It may come from a full copy that is longer than what is left since a
        // person gave up some: then the frames before it are accepted again.
        let mut again = Vec::new();
        if folder.base.position >= keep as u64 {
            let mut hash = folder.base.hash;
            keep = usize::try_from(folder.base.position).unwrap_or(0);
            while keep > 0 && self.accepted.get(keep - 1).map(|(own, _)| *own) != Some(hash) {
                let Some((prev, state)) = self.once.get(&hash) else {
                    break;
                };
                again.push((hash, *state));
                hash = *prev;
                keep -= 1;
            }
        }
        let lost: Vec<[u8; 16]> = self.accepted[keep.min(self.accepted.len())..]
            .iter()
            .map(|(hash, _)| *hash)
            .collect();
        self.note(|_| format!("a person gives up {} accepted frames", lost.len()));
        self.given_up.extend(lost);
        self.accepted.truncate(keep);
        self.accepted.extend(again.into_iter().rev());
        self.count("accepted frames given up by a person");
    }

    fn leads(&mut self, machine: usize, epoch: u64, after: End) -> Checked {
        let index = self.machines[machine].folder;
        let id = self.folders[index].id;
        let forced = self.open_forces.iter().any(|by| *by <= epoch) || self.memory_only_lost(id);
        let folder = &self.folders[index];
        let beyond = folder.base.position > self.accepted.len() as u64;
        if forced && (beyond || !folder.holds(self.last_accepted())) {
            self.give_up(index);
        }
        let last = self.last_accepted();
        if !self.folders[index].holds(last) {
            return Err(format!(
                "{} serves without the accepted frame {}",
                name(id),
                show(last)
            ));
        }
        if epoch <= self.led {
            return Err(format!(
                "{} serves in epoch {epoch}, but epoch {} has served",
                name(id),
                self.led
            ));
        }
        self.led = epoch;
        self.open_forces.retain(|by| *by > epoch);
        self.open_starts.retain(|_, by| *by > epoch);
        let Some(record) = self.record.clone() else {
            return Err("a writer without a referee record".to_owned());
        };
        let mut list = record.list;
        if record.writer != id || record.epoch != epoch {
            // Another keeper wrote itself into the record, and has not served yet
            // (see above). Until it does, this one contradicts nobody: a frame is
            // accepted only with the places that the other one needs too.
            if record.epoch <= epoch {
                return Err(format!(
                    "{} serves, but the referee names another",
                    name(id)
                ));
            }
            self.count("served before a newer writer did");
            let node = self.machines[machine].node.as_ref();
            list = node
                .and_then(Node::record)
                .map_or_else(Vec::new, |own| own.list.clone());
        }
        let folder = &self.folders[self.machines[machine].folder];
        let after_is_end = folder.durable_end() == after;
        if !after_is_end {
            return Err(format!("{} serves with a log it has not synced", name(id)));
        }
        for place in &list {
            let folder = self.folder_of(place.id).filter(|folder| !folder.gone);
            let bucket = self.bucket.as_ref().filter(|_| place.id == BUCKET);
            if bucket.is_some_and(|bucket| bucket.end() != after)
                || folder.is_some_and(|folder| {
                    let excused = folder.lost && place.ground.memory;
                    !excused && (folder.durable_end() != after || folder.end() != after)
                })
            {
                return Err(format!(
                    "{} serves, but {} does not end like its log",
                    name(id),
                    name(place.id)
                ));
            }
        }
        for other in 0..self.machines.len() {
            if other != machine && !self.plan.only_loss && self.answers(other) {
                return Err(format!(
                    "{} serves, but {} still answers",
                    name(id),
                    letter(other)
                ));
            }
        }
        self.accept(machine, after.position)
    }

    /// Every place on the writer's own list has the frame on its disk.
    fn list_holds(&self, machine: usize, position: u64) -> Checked {
        let this = &self.machines[machine];
        let end = self.folders[this.folder].end_at(position);
        let record = this.node.as_ref().and_then(Node::record);
        let (Some(end), Some(record)) = (end, record) else {
            return Err("accepted without a log or a list".to_owned());
        };
        for place in &record.list {
            let holds = match &self.bucket {
                Some(bucket) if place.id == BUCKET => bucket.holds(end),
                _ => self.folder_of(place.id).is_some_and(|f| {
                    // Its word stood on memory, everybody could know it, and
                    // then the memory was lost.
                    let told = place.ground.memory || place.ground.lost;
                    f.holds_as(end, place.ground) || (f.lost && told)
                }),
            };
            if !holds && !self.is_short(place.id) {
                return Err(format!(
                    "{} accepts {}, but {} on its list has not synced it",
                    letter(machine),
                    show(end),
                    name(place.id)
                ));
            }
        }
        Ok(())
    }

    /// Answers to submits leave when nothing holds them.
    fn submits(&mut self, machine: usize) -> Checked {
        let this = &mut self.machines[machine];
        if this.door_shut || this.submits_wait || !this.waiting_submits {
            return Ok(());
        }
        this.waiting_submits = false;
        let listed = self.record.as_ref().map_or(0, |record| record.list.len());
        if listed < 2 && self.machines.len() > 1 && !self.plan.only_loss {
            return Err(format!(
                "{} answers a submit while the referee lists {listed} place",
                letter(machine)
            ));
        }
        Ok(())
    }

    fn well(&self) -> bool {
        let writer = (0..self.machines.len()).find(|machine| self.answers(*machine));
        let places = self.machines.len() + usize::from(self.bucket.is_some());
        let all = self.record.as_ref().is_some_and(|record| {
            record.list.len() == places
                && self.machines.iter().all(|m| {
                    record
                        .list
                        .iter()
                        .any(|p| p.id == self.folders[m.folder].id)
                })
        });
        all && self.since_healed > 2
            && writer.is_some_and(|writer| !self.machines[writer].submits_wait)
    }

    fn no_listed_place_left(&self) -> bool {
        self.record.as_ref().is_some_and(|record| {
            record.list.iter().all(|place| {
                place.id != BUCKET
                    && self.folder_of(place.id).is_none_or(|folder| {
                        let node = self.machines[folder.machine].node.as_ref();
                        folder.gone || folder.lost || node.is_some_and(|node| node.ground().lost)
                    })
            })
        })
    }

    /// This keeper is the only place, and its machine lost its memory.
    fn memory_only_lost(&self, id: KeeperId) -> bool {
        self.folder_of(id).is_some_and(|folder| folder.lost)
            && self.record.as_ref().is_some_and(|record| {
                let mut list = record.list.iter();
                list.all(|place| place.id == id)
            })
    }

    // ---- faults ----

    /// Another listed place keeps everything, so this one may be destroyed.
    fn may_lose(&self, machine: usize) -> bool {
        let id = self.folders[self.machines[machine].folder].id;
        self.record.as_ref().is_some_and(|record| {
            let listed = record.list.iter().any(|place| place.id == id);
            let others = record.list.iter().filter(|place| place.id != id);
            let safe = self.bucket.is_some()
                || others
                    .filter_map(|place| self.folder_of(place.id))
                    .filter(|folder| !folder.gone && !folder.lost)
                    .any(|folder| !self.machines[folder.machine].fail_next_sync);
            !listed || safe
        })
    }

    fn fault(&mut self) {
        if !self.faults {
            return;
        }
        // Bits flip rarely enough that the store gets past one before the next: a
        // keeper that was wrong writes no more before the log is longer.
        let pause = if self.plan.flips {
            self.random.between(5_000, 8_000)
        } else {
            self.random.between(1, 2 * self.fault_pause)
        };
        self.at(self.now + pause, Event::Fault);
        let count = self.machines.len() as u64;
        let mut machine = usize::try_from(self.random.below(count)).unwrap_or(0);
        if self.plan.flips {
            if self
                .record
                .as_ref()
                .is_none_or(|record| record.list.len() < 3)
            {
                // Nobody can see it with a single copy.
                return;
            }
            self.count("bits flipped");
            self.note(|_| format!("a bit flips in the memory of {}", letter(machine)));
            let bit = self.random.below(128);
            let byte = usize::try_from(bit / 8).unwrap_or(0);
            self.machines[machine].engine.state[byte] ^= 1 << (bit % 8);
            return;
        }
        if let Some((short, end)) = self.short {
            let folder = &self.folders[short];
            let again = folder.durable_end().position >= end.position;
            if folder.gone || (again && folder.holds(self.last_accepted())) {
                self.short = None;
            } else {
                // One disk may lie: the frame is safe as long as the others live.
                return;
            }
        }
        let kind = if self.plan.stormy {
            8
        } else if self.plan.forgetful {
            [0, 4, 8, 21, 18, 18, 18, 20, 20, 20]
                [usize::try_from(self.random.below(10)).unwrap_or(0)]
        } else {
            self.random.below(22)
        };
        if self.hunt && matches!(kind, 4..=8) {
            let writer = self.machines.iter().position(|this| this.leading.is_some());
            machine = writer.unwrap_or(machine);
        }
        match kind {
            0..=2 => {
                if self.machines[machine].node.is_some() {
                    self.crash(machine);
                }
            }
            3 => {
                if self.machines[machine].node.is_some() && (self.people || self.may_lose(machine))
                {
                    self.crash(machine);
                    self.new_folder(machine);
                    self.count("folders lost");
                }
            }
            4 | 5 => {
                let longest = if self.people && self.random.chance(200) {
                    20_000
                } else {
                    5_000
                };
                let long = self.random.between(100, longest);
                self.count("freezes");
                self.note(|_| format!("{} stands still for {long} ms", letter(machine)));
                let until = &mut self.machines[machine].frozen_until;
                *until = (*until).max(self.now + long);
            }
            6 | 7 => {
                let other = usize::try_from(self.random.below(count)).unwrap_or(0);
                let long = self.random.between(100, 6_000);
                self.count("links cut");
                self.note(|_| format!("cut: {} to {}, {long} ms", letter(machine), letter(other)));
                self.cuts.insert((machine, other), self.now + long);
            }
            8 => {
                let long = self.random.between(100, 5_000);
                self.count("keepers cut off");
                self.note(|_| format!("{} is cut off for {long} ms", letter(machine)));
                for other in 0..self.machines.len() {
                    self.cuts.insert((machine, other), self.now + long);
                    self.cuts.insert((other, machine), self.now + long);
                }
            }
            9 => {
                let long = self.random.between(100, 5_000);
                self.count("referee away");
                self.note(|_| format!("the referee is away for {long} ms"));
                self.away_until = self.now + long;
                self.referee.set_away(true);
            }
            10 => {
                // Of the only place too: then it stops and reads its disk again.
                if self.may_lose(machine) || self.random.chance(300) {
                    self.machines[machine].fail_next_sync = true;
                }
            }
            12 => self.lose_end(machine),
            13 => self.storm(),
            14 => {
                self.count("clocks off");
                let long = self.random.between(1, 5_000);
                if long.is_multiple_of(8) && !self.plan.lasting {
                    self.count("all clocks off for good");
                    for machine in 0..self.machines.len() {
                        self.clock_off(machine, NEVER);
                    }
                } else {
                    self.clock_off(machine, self.now + long);
                }
            }
            15 | 16 => {
                let long = self.random.between(100, 6_000);
                if let Some(bucket) = &mut self.bucket {
                    bucket.away_until = self.now + long;
                    self.count("bucket away");
                    self.note(|_| format!("the bucket is away for {long} ms"));
                }
            }
            17 => {
                self.count("power cuts");
                for machine in 0..self.machines.len() {
                    // A cut of the power for all may lose all memory.
                    if self.people || self.may_lose(machine) {
                        self.lose_memory(machine);
                    }
                    if self.machines[machine].node.is_some() {
                        self.crash(machine);
                    }
                }
            }
            18 | 19 => self.lose_disk(machine),
            20 => {
                if self.folders[self.machines[machine].folder].disk.is_some()
                    && self.machines[machine].node.is_some()
                    && (self.people || self.may_lose(machine))
                {
                    self.lose_memory(machine);
                    self.crash(machine);
                }
            }
            21 => self.hand_over(),
            _ => {
                let life = self.machines[machine].life;
                self.count("leaving");
                self.machines[machine].retiring = true;
                let step = Step::Input(Input::Retire);
                self.at(self.now, Event::Of(machine, life, step));
                self.at(self.now + 3_000, Event::Of(machine, life, Step::Exit));
            }
        }
    }

    /// Somebody thinks that another keeper would do better.
    fn hand_over(&mut self) {
        let writer = self.machines.iter().position(|this| this.leading.is_some());
        let (Some(writer), Some(record)) = (writer, &self.record) else {
            return;
        };
        let of = self.random.below(record.list.len() as u64);
        let to = record.list[usize::try_from(of).unwrap_or(0)].id;
        self.count("hand-overs wanted");
        let life = self.machines[writer].life;
        let step = Step::Input(Input::HandOver { to });
        self.at(self.now, Event::Of(writer, life, step));
    }

    /// The disk goes away; the keeper goes on in memory.
    fn lose_disk(&mut self, machine: usize) {
        let this = &mut self.machines[machine];
        let folder = &mut self.folders[this.folder];
        if folder.disk.is_some() || this.fail_next_sync || folder.hole.is_some() {
            return;
        }
        let long = self.random.between(50, 6_000);
        folder.disk = Some(OnDisk {
            frames: Some(folder.frames[..folder.synced].to_vec()),
            facts: folder.facts.clone(),
        });
        this.disk_away_until = self.now + long;
        this.stays_away += 1;
        let until = this.disk_away_until;
        self.count("disks away");
        self.note(|_| format!("the disk of {} is away for {long} ms", letter(machine)));
        self.step_in(long, machine, Step::DiskBack(until));
    }

    /// Everything is written to the disk that came back.
    fn disk_back(&mut self, machine: usize) {
        let this = &mut self.machines[machine];
        this.disk_away_until = 0;
        let folder = &mut self.folders[this.folder];
        if folder.disk.take().is_none() {
            return;
        }
        self.count("disks back");
        self.note(|_| format!("the disk of {} is back", letter(machine)));
    }

    /// The driver looks at the disk before anything that it tells the node: a sync
    /// that went only to the memory is never told as one of the disk. Away, back
    /// and away again between two looks are two stays in the memory.
    fn tell_of_disk(&mut self, machine: usize) -> Checked {
        let this = &mut self.machines[machine];
        let stands = match self.folders[this.folder].disk {
            Some(_) => this.stays_away,
            None => 0,
        };
        let told = std::mem::replace(&mut this.told, stands);
        if stands == told {
            return Ok(());
        }
        let life = this.life;
        if told != 0 {
            self.handle(machine, Input::OnMemory(false))?;
        }
        if stands != 0 && self.machines[machine].life == life {
            self.handle(machine, Input::OnMemory(true))?;
        }
        Ok(())
    }

    /// The machine stops, and the disk has what it had when it went away.
    fn lose_memory(&mut self, machine: usize) {
        let index = self.machines[machine].folder;
        let Some(disk) = self.folders[index].disk.take() else {
            return;
        };
        self.machines[machine].disk_away_until = 0;
        self.count("memories lost");
        self.note(|_| format!("the machine of {} loses its memory", letter(machine)));
        let Some(frames) = disk.frames else {
            // The folder was never on the disk.
            self.end_life(machine);
            self.new_folder(machine);
            return;
        };
        let folder = &mut self.folders[index];
        // The log may have been cut and written again meanwhile: the disk does not
        // know it.
        if folder.frames[..folder.durable()] != frames[..] {
            folder.lost = true;
            folder.had = folder.had.max(folder.end().position);
        }
        folder.synced = frames.len();
        folder.frames = frames;
        folder.facts = disk.facts;
        self.machines[machine].accepted =
            self.machines[machine].accepted.min(folder.facts.accepted);
        folder.hole = None;
    }

    /// A disk loses the last frames that it had synced, while all is well with
    /// the other places.
    fn lose_end(&mut self, machine: usize) {
        let index = self.machines[machine].folder;
        let last = self.last_accepted();
        let id = self.folders[index].id;
        let Some(record) = &self.record else {
            return;
        };
        let calm = self.machines.iter().all(|this| {
            this.node.as_ref().is_some_and(|node| !node.ground().lost)
                && self.folders[this.folder].disk.is_none()
                && !self.folders[this.folder].lost
                && this.frozen_until <= self.now
                && !this.fail_next_sync
                && !this.retiring
        });
        let on_list = record.list.iter().any(|place| place.id == id);
        let all_there = record.list.iter().all(|place| {
            place.id == BUCKET
                || self
                    .folder_of(place.id)
                    .is_some_and(|folder| !folder.gone && folder.holds(last))
        });
        // A list without the others may be on its way.
        let written = self.now > self.writes_until;
        let served = record.epoch == self.led && self.away_until == 0 && written;
        if self.people || !calm || !on_list || !all_there || !served || record.list.len() < 2 {
            return;
        }
        let lose = usize::try_from(self.random.between(1, 3)).unwrap_or(1);
        self.cuts.clear();
        self.crash_for(machine, 300);
        let folder = &mut self.folders[index];
        let before = folder.end();
        let keep = folder.frames.len().saturating_sub(lose);
        folder.frames.truncate(keep);
        folder.synced = keep;
        self.count("disks that lost their end");
        self.short = Some((index, before));
        self.note(|sim| {
            let end = sim.folders[index].end();
            format!("the disk of {} lies: it ends at {}", name(id), show(end))
        });
    }

    /// The referee is away, and all processes but the one that knows least start
    /// again.
    fn storm(&mut self) {
        if !self.faults {
            return;
        }
        let long = self.random.between(1_000, 5_000);
        self.count("storms");
        self.note(|_| format!("a storm: the referee is away for {long} ms"));
        self.away_until = self.now + long;
        self.referee.set_away(true);
        let survivor = (0..self.machines.len())
            .filter(|machine| self.machines[*machine].node.is_some())
            .min_by_key(|machine| self.folders[self.machines[*machine].folder].facts.epoch);
        for machine in 0..self.machines.len() {
            if Some(machine) != survivor && self.machines[machine].node.is_some() {
                self.crash_for(machine, 300);
            }
        }
        self.cuts.clear();
    }

    /// From now on a person looks after the store.
    fn call_person(&mut self) {
        if !self.people {
            self.people = true;
            self.at(self.now, Event::Person);
        }
    }

    /// A person looks at the store, and makes the best keeper the writer when
    /// nobody has answered for long.
    fn person(&mut self) {
        self.at(self.now + PERSON_LOOKS, Event::Person);
        if self.now < self.answered_at.max(self.forced_at) + PERSON_WAITS {
            return;
        }
        let best = (0..self.machines.len())
            .filter(|machine| {
                let this = &self.machines[*machine];
                this.node.is_some() && this.frozen_until <= self.now
            })
            .max_by_key(|machine| self.folders[self.machines[*machine].folder].end().position);
        let Some(machine) = best else {
            return;
        };
        self.count("forced by a person");
        self.forced_at = self.now;
        let step = Step::Input(Input::Force {
            note: "a person".to_owned(),
        });
        let life = self.machines[machine].life;
        self.at(self.now, Event::Of(machine, life, step));
    }

    fn heal(&mut self) {
        self.note(|_| "---- no more faults ----".to_owned());
        self.faults = false;
        self.cuts.clear();
        (self.loss, self.twice, self.slow) = (0, 0, 0);
        self.away_until = 0;
        self.referee.set_away(false);
        if let Some(bucket) = &mut self.bucket {
            bucket.away_until = 0;
        }
        for machine in 0..self.machines.len() {
            self.machines[machine].fail_next_sync = false;
            let until = self.machines[machine].disk_away_until;
            if until > 0 {
                self.step_in(1, machine, Step::DiskBack(until));
            }
            self.at(self.now + 1, Event::Start(machine));
        }
    }

    /// The process ends here; what was not synced may or may not be on the disk.
    fn end_life(&mut self, machine: usize) {
        let this = &mut self.machines[machine];
        this.node = None;
        this.life += 1;
        this.retiring = false;
        this.bucket = None;
        this.leading = None;
        this.door_shut = true;
        this.submits_wait = true;
        this.waiting_submits = false;
        this.frozen_until = 0;
        this.disk_free = 0;
        this.engine_free = 0;
        self.copying.remove(&machine);
        let folder = &mut self.folders[this.folder];
        let mut keep = folder.durable();
        if folder.hole.is_none() {
            let unsynced = (folder.frames.len() - keep) as u64;
            keep += usize::try_from(self.random.between(0, unsynced)).unwrap_or(0);
        }
        folder.frames.truncate(keep);
        folder.synced = keep;
        folder.hole = None;
    }

    fn crash(&mut self, machine: usize) {
        self.crash_for(machine, if self.hunt { 100 } else { 4_000 });
    }

    /// The process dies, and comes back after `longest` ms or sooner.
    fn crash_for(&mut self, machine: usize, longest: u64) {
        self.end_life(machine);
        self.count("crashes");
        let pause = self.random.between(1, longest);
        self.note(|sim| {
            let folder = &sim.folders[sim.machines[machine].folder];
            format!(
                "{} dies; its disk ends at {}",
                letter(machine),
                show(folder.end())
            )
        });
        self.at(self.now + pause, Event::Start(machine));
    }

    fn new_folder(&mut self, machine: usize) {
        self.note(|_| format!("{} gets an empty folder", letter(machine)));
        let this = &mut self.machines[machine];
        self.folders[this.folder].gone = true;
        this.generation += 1;
        this.fail_next_sync = false;
        this.folder = self.folders.len();
        let mut folder = Folder::new(machine, this.generation);
        if this.disk_away_until > 0 {
            folder.disk = Some(OnDisk {
                frames: None,
                facts: Facts::default(),
            });
        }
        self.folders.push(folder);
    }

    fn clock_off(&mut self, machine: usize, until: u64) {
        let this = &mut self.machines[machine];
        this.clock_off_until = this.clock_off_until.max(until);
        self.tell_clock(machine);
    }

    /// The process hears that its clock is off, and later that it is right again.
    fn tell_clock(&mut self, machine: usize) {
        let this = &self.machines[machine];
        let (life, until) = (this.life, this.clock_off_until);
        if until > self.now {
            for at in [self.now, until] {
                self.at(at, Event::Of(machine, life, Step::Clock));
            }
        }
    }

    fn start(&mut self, machine: usize) {
        if self.machines[machine].node.is_some() || self.stops.contains_key(&machine) {
            return;
        }
        self.started_at = self.now;
        self.machines[machine].retiring = false;
        let limit = if self.plan.times && self.random.chance(400) {
            self.count("starts with a shorter time limit");
            SHORT
        } else {
            LIMIT
        };
        let folder = &self.folders[self.machines[machine].folder];
        let address = letter(machine).to_string();
        let kind = if self.machines.len() == 1 && self.bucket.is_none() {
            PlaceKind::Disk
        } else {
            PlaceKind::Keeper
        };
        let mut settings = Settings::new(folder.id, address, kind);
        settings.with = self.bucket.iter().map(|_| bucket_place()).collect();
        settings.limit_ms = limit;
        settings.silent_ms = SILENT * limit / LIMIT;
        settings.slow_ms = limit / 50;
        settings.start_ms = START * limit / LIMIT;
        settings.life = u64::from(self.machines[machine].life) + 1;
        // Its process died, and the memory of the machine has everything.
        let on_memory = folder.disk.is_some();
        let mut node = Node::new(
            settings,
            folder.facts.clone(),
            folder.end(),
            folder.frames.last(),
        );
        self.note(|sim| {
            let folder = &sim.folders[sim.machines[machine].folder];
            format!(
                "{} starts, log ends at {}, has seen epoch {}, accepted {}",
                name(folder.id),
                show(folder.end()),
                folder.facts.epoch,
                folder.facts.accepted
            )
        });
        node.broken.clone_from(&self.plan.broken);
        let this = &mut self.machines[machine];
        this.node = Some(node);
        this.limit = limit;
        this.told = 0;
        let (life, until) = (this.life, this.disk_away_until);
        if on_memory {
            self.count("memories found again");
            let left = until.saturating_sub(self.now);
            self.step_in(left, machine, Step::DiskBack(until));
        }
        self.tell_clock(machine);
        self.at(self.now, Event::Of(machine, life, Step::Tick));
    }

    /// The full copy is there: a new folder with what the other keeper had while
    /// it was copied, also the frame that is not accepted yet, and also when that
    /// one is not the writer any more.
    fn copied(&mut self, machine: usize, writer: KeeperId) {
        if self.machines[machine].node.is_some() || self.stops.contains_key(&machine) {
            return;
        }
        let from = self.folder_of(writer).map(|folder| folder.machine);
        let from = from.filter(|from| {
            let this = &self.machines[*from];
            this.node.is_some() && self.folders[this.folder].id == writer
        });
        if let Some(from) = from {
            self.count("full copies");
            self.new_folder(machine);
            let source = &self.folders[self.machines[from].folder];
            // What the last frame says is accepted, or what the writer knows.
            let known = source.frames.last().map_or(0, |frame| frame.head.accepted);
            let known = known
                .max(self.machines[from].accepted)
                .max(source.base.position);
            let base = source.end_at(known).unwrap_or(source.base);
            let base_state = source
                .frame(base.position)
                .map_or(source.base_state, |frame| frame.head.state);
            let after = source.index(base.position).map_or(0, |index| index + 1);
            let frames = source.frames[after..].to_vec();
            let store = self.record.as_ref().map(|record| record.store);
            let folder = &mut self.folders[self.machines[machine].folder];
            folder.synced = frames.len();
            folder.frames = frames;
            folder.base = base;
            folder.base_state = base_state;
            folder.facts = Facts {
                store,
                epoch: 0,
                accepted: base.position,
                format: 1,
                grounds: Vec::new(),
            };
        }
        self.start(machine);
    }

    // ---- a machine ----

    fn of_machine(&mut self, machine: usize, life: u32, step: Step) -> Checked {
        if self.machines[machine].life != life || self.machines[machine].node.is_none() {
            return Ok(());
        }
        if let Step::Synced { end } = &step {
            // The disk goes on while the process stands still.
            let end = *end;
            let input = self.disk_synced(machine, end);
            return self.of_machine(machine, life, Step::Input(input));
        }
        let frozen = self.machines[machine].frozen_until;
        if frozen > self.now {
            self.at(frozen, Event::Of(machine, life, step));
            return Ok(());
        }
        if matches!(step, Step::Tick | Step::Input(Input::Retire)) {
            let copied = self.is_copied(machine);
            let linked = self.linked(machine);
            if let Some(node) = &mut self.machines[machine].node {
                node.others_copy(copied);
                node.others_live(linked);
            }
        }
        match step {
            Step::Tick => {
                let next = self.now + self.machines[machine].limit / 10;
                self.at(next, Event::Of(machine, life, Step::Tick));
                self.input(machine, Input::Tick)
            }
            Step::Input(input) => self.input(machine, input),
            Step::Clock => {
                let off = self.machines[machine].clock_off_until > self.now;
                self.input(machine, Input::ClockOff(off))
            }
            Step::Synced { .. } => Ok(()),
            Step::DiskBack(until) => {
                if self.machines[machine].disk_away_until == until {
                    self.disk_back(machine);
                }
                Ok(())
            }
            Step::Exit if self.plan.crowd => {
                self.waited_enough(machine);
                Ok(())
            }
            Step::Exit => {
                self.crash(machine);
                Ok(())
            }
            Step::Read => {
                let result = self.referee.read();
                self.referee_answers(machine, Input::RefereeRead(result));
                Ok(())
            }
            Step::Write(expect, record, answers) => {
                let result = self.write(expect.as_ref(), &record);
                if answers {
                    self.referee_answers(machine, Input::RefereeWrote(result));
                }
                Ok(())
            }
            Step::Propose(epoch) => {
                if self.machines[machine].leading != Some(epoch) {
                    return Ok(());
                }
                let frame = self.make_frame(machine, epoch);
                self.input(machine, Input::Propose { frame })
            }
            Step::Close(epoch) => self.close_bucket(machine, epoch),
            Step::Closed(epoch, end) => self.bucket_closed(machine, epoch, end),
            Step::Put(epoch, frame) => self.put_in_bucket(machine, epoch, frame),
            Step::Look(epoch, at) => {
                self.look_at_bucket(machine, epoch, at);
                Ok(())
            }
        }
    }

    // ---- what the driver of a writer does with the bucket ----

    fn step_in(&mut self, late: u64, machine: usize, step: Step) {
        let life = self.machines[machine].life;
        self.at(self.now + late, Event::Of(machine, life, step));
    }

    fn bucket_says(&mut self, machine: usize, message: Message) {
        let late = self.random.between(1, 30);
        let from = BUCKET;
        self.step_in(late, machine, Step::Input(Input::From { from, message }));
    }

    fn close_bucket(&mut self, machine: usize, epoch: u64) -> Checked {
        let late = self.faults && self.random.chance(200);
        let again = self.random.between(1, 40);
        let Some(bucket) = &mut self.bucket else {
            return Err("there is no bucket".to_owned());
        };
        if bucket.away_until > self.now {
            self.step_in(300, machine, Step::Close(epoch));
            return Ok(());
        }
        if bucket.open > epoch {
            let epoch = bucket.open;
            self.bucket_says(machine, Message::Refused { epoch });
            return Ok(());
        }
        if bucket.open == 0 {
            bucket.open = epoch;
        }
        if bucket.open < epoch {
            let (name, marker) = (bucket.first_free(), Object::Marker(epoch));
            if late {
                let at = self.now + self.random.between(1, 2_000);
                self.at(at, Event::Lands(name, marker));
            } else {
                bucket.create(name, marker);
            }
            self.step_in(again, machine, Step::Close(epoch));
            return Ok(());
        }
        // Closed. First set aside what only the own folder has.
        let end = bucket.end();
        let folder = &mut self.folders[self.machines[machine].folder];
        let mut keep = folder.frames.len();
        while keep > 0 && !bucket.holds(folder.frames[keep - 1].end()) {
            keep -= 1;
        }
        if folder.facts.accepted > end.position || (keep == 0 && !bucket.holds(folder.base)) {
            return Err(format!(
                "{} knows of more accepted frames than the bucket, which ends at {}",
                letter(machine),
                show(end)
            ));
        }
        folder.frames.truncate(keep);
        folder.synced = folder.synced.min(keep);
        let long = if self.random.chance(100) {
            self.count("slow closings of the bucket");
            self.random.between(LIMIT, 3 * LIMIT)
        } else {
            self.random.between(1, 200)
        };
        self.step_in(long, machine, Step::Closed(epoch, end));
        Ok(())
    }

    /// Then fetch what it lacks.
    fn bucket_closed(&mut self, machine: usize, epoch: u64, end: End) -> Checked {
        let Some(bucket) = &self.bucket else {
            return Ok(());
        };
        let index = |position| usize::try_from(position).unwrap_or(usize::MAX);
        let folder = &mut self.folders[self.machines[machine].folder];
        let have = index(folder.end().position);
        let Some(lacks) = bucket.frames.get(have..index(end.position)) else {
            return Err(format!(
                "the folder of {} got longer while its bucket was closed",
                letter(machine)
            ));
        };
        folder.frames.extend_from_slice(lacks);
        folder.synced = folder.frames.len();
        let last = bucket.frames[..index(end.position)].last().cloned();
        self.machines[machine].bucket = Some((epoch, end));
        self.count("buckets closed");
        let place = BUCKET;
        self.input(machine, Input::BucketClosed { place, end, last })
    }

    /// The driver speaks for the bucket.
    fn tell_bucket(&mut self, machine: usize, message: Message) {
        match message {
            Message::Frame { epoch, bytes } => {
                let long = if self.random.chance(100) { 600 } else { 60 };
                let late = self.random.between(1, long);
                if let Ok(Some(frame)) = Frame::read(&bytes) {
                    self.step_in(late, machine, Step::Put(epoch, frame));
                }
            }
            Message::Accepted {
                epoch,
                at: Some(at),
                ..
            } => {
                let late = self.random.between(1, 40);
                self.step_in(late, machine, Step::Look(epoch, at));
            }
            Message::Accepted { .. } => {}
            other => {
                let text = format!("the bucket is asked: {}", show_message(&other));
                self.strange.get_or_insert(text);
            }
        }
    }

    fn put_in_bucket(&mut self, machine: usize, epoch: u64, frame: Frame) -> Checked {
        if self.machines[machine].bucket.map(|(epoch, _)| epoch) != Some(epoch) {
            return Ok(());
        }
        let name = (epoch, frame.head.position);
        let lost = self.faults && self.random.chance(100);
        let done = self.random.chance(500);
        let late = self.random.between(1, 2_000);
        let Some(bucket) = &mut self.bucket else {
            return Ok(());
        };
        if bucket.away_until > self.now || lost {
            // No answer. It may have been carried out, or arrive later.
            if lost && done {
                bucket.create(name, Object::Frame(frame.clone()));
            } else if lost {
                let object = Object::Frame(frame.clone());
                self.at(self.now + late, Event::Lands(name, object));
            }
            self.step_in(200, machine, Step::Put(epoch, frame));
            return Ok(());
        }
        let end = frame.end();
        match bucket.create(name, Object::Frame(frame.clone())) {
            Some(Object::Marker(epoch)) => {
                self.bucket_says(machine, Message::Refused { epoch });
                return Ok(());
            }
            Some(Object::Frame(there)) if there != frame => {
                return Err(format!("two frames want the name {name:?} in the bucket"));
            }
            _ => {}
        }
        self.machines[machine].bucket = Some((epoch, end));
        self.bucket_says(machine, bucket_ends(epoch, None, end));
        Ok(())
    }

    fn look_at_bucket(&mut self, machine: usize, epoch: u64, at: u64) {
        let (Some(bucket), Some((own, end))) = (&self.bucket, self.machines[machine].bucket) else {
            return;
        };
        if own != epoch || bucket.away_until > self.now {
            return;
        }
        // An own frame may be there without a clear answer, and a marker behind it.
        let after = (end.position + 1..).map(|next| bucket.objects.get(&(epoch, next)));
        let found = after.take_while(Option::is_some).flatten().last();
        let message = match found {
            Some(Object::Marker(by)) => Message::Refused { epoch: *by },
            _ => bucket_ends(epoch, Some(at), end),
        };
        self.bucket_says(machine, message);
    }

    fn referee_answers(&mut self, machine: usize, input: Input) {
        let life = self.machines[machine].life;
        let late = self.random.between(1, 30);
        self.at(
            self.now + late,
            Event::Of(machine, life, Step::Input(input)),
        );
    }

    fn write(
        &mut self,
        expect: Option<&Version>,
        record: &Record,
    ) -> Result<Version, RefereeError> {
        let result = self.referee.write(expect, record);
        if result.is_ok() {
            self.count("referee writes");
            let notes = self.record.as_ref().map_or(0, |old| old.notes.len());
            if let Some(note) = record.notes.get(notes) {
                if note.starts_with("started from the bucket") {
                    self.count("starts from the bucket");
                    self.open_starts.insert(record.writer, record.epoch);
                } else {
                    self.open_forces.insert(record.epoch);
                }
            }
            self.record = Some(record.clone());
            self.note(|_| format!("the referee has now {}", show_record(record)));
        }
        result
    }

    fn disk_synced(&mut self, machine: usize, end: End) -> Input {
        let fails = std::mem::take(&mut self.machines[machine].fail_next_sync);
        let folder = &mut self.folders[self.machines[machine].folder];
        if fails {
            folder.hole = folder.hole.or(Some(folder.synced));
            self.count("syncs failed");
            return Input::DiskFailed;
        }
        if folder.end_at(end.position) == Some(end) {
            let count = folder.index(end.position).map_or(0, |index| index + 1);
            folder.synced = folder.synced.max(count);
        }
        Input::Synced { end }
    }

    fn make_frame(&mut self, machine: usize, epoch: u64) -> Frame {
        let changes = self.random.next().to_le_bytes();
        let this = &mut self.machines[machine];
        let folder = &self.folders[this.folder];
        let end = folder.end();
        // The memory of the writer runs ahead of what is accepted.
        this.engine.state = next_state(&this.engine.state, &changes);
        this.engine.applied = end.position + 1;
        let head = Head {
            store: folder.facts.store.unwrap_or_default(),
            format: 1,
            epoch,
            position: end.position + 1,
            prev: end.hash,
            accepted: end.position,
            state: this.engine.state,
            store_time: 0,
            wall_time: 0,
        };
        Frame::new(head, &changes, &[])
    }

    fn input(&mut self, machine: usize, input: Input) -> Checked {
        let life = self.machines[machine].life;
        if self.machines[machine].node.is_some() {
            self.tell_of_disk(machine)?;
        }
        if self.machines[machine].life != life {
            return Ok(());
        }
        self.handle(machine, input)
    }

    fn handle(&mut self, machine: usize, input: Input) -> Checked {
        if self.tracing && input != Input::Tick {
            let text = show_input(&input);
            self.note(|_| format!("{} <- {text}", letter(machine)));
        }
        let local = self.local(machine);
        let Some(node) = &mut self.machines[machine].node else {
            return Ok(());
        };
        let outputs = node.handle(local, input);
        // A process may die between any two outputs.
        let calm = self.plan.flips || self.plan.crowd;
        let may_die = self.faults && !calm && self.short.is_none();
        let dies = may_die && outputs.len() > 1 && self.random.chance(1);
        let last = if dies {
            usize::try_from(self.random.below(outputs.len() as u64)).unwrap_or(0)
        } else {
            usize::MAX
        };
        let life = self.machines[machine].life;
        for (number, output) in outputs.into_iter().enumerate() {
            if number == last {
                self.crash(machine);
            }
            if self.machines[machine].life != life {
                break;
            }
            if self.tracing {
                let text = show_output(&output);
                self.note(|_| format!("  {} -> {text}", letter(machine)));
            }
            self.output(machine, output)?;
        }
        if self.machines[machine]
            .node
            .as_ref()
            .is_some_and(Node::is_over)
        {
            // It asks for a new one, when all work for the old one has ended.
            self.count("new nodes for a folder");
            self.end_life(machine);
            let late = self.random.between(1, 200);
            self.at(self.now + late, Event::Start(machine));
        }
        Ok(())
    }

    fn engine_answers(&mut self, machine: usize, input: Input) {
        let late = self.random.between(0, 4);
        let this = &mut self.machines[machine];
        this.engine_free = this.engine_free.max(self.now) + late;
        let (at, life) = (this.engine_free, this.life);
        self.at(at, Event::Of(machine, life, Step::Input(input)));
    }

    fn output(&mut self, machine: usize, output: Output) -> Checked {
        let index = self.machines[machine].folder;
        let life = self.machines[machine].life;
        match output {
            Output::Send { to, message } => self.send(machine, to, message),
            Output::Facts(facts) => {
                let newer = facts.epoch > self.folders[index].facts.epoch;
                if newer && self.plan.forgetful && self.faults && self.random.chance(100) {
                    // It goes away with this very note: the node hears that later.
                    self.count("notes that took the disk away");
                    self.lose_disk(machine);
                }
                let node = self.machines[machine].node.as_ref();
                let may = node.is_some_and(Node::epoch_may_be_in_memory)
                    || facts.epoch <= self.folders[index].facts.epoch;
                if self.folders[index].disk.is_some() && !may {
                    self.count("facts that had no disk");
                    self.step_in(0, machine, Step::Input(Input::DiskFailed));
                }
                self.folders[index].facts = facts;
            }
            Output::Append(frame) => {
                let folder = &mut self.folders[index];
                let end = folder.end();
                if frame.head.position != end.position + 1 || frame.head.prev != end.hash {
                    return Err(format!(
                        "{} writes {} after {}",
                        letter(machine),
                        show(frame.end()),
                        show(end)
                    ));
                }
                let end = frame.end();
                folder.frames.push(frame);
                let slow = if self.random.chance(self.slow) {
                    300
                } else {
                    12
                };
                let long = if self.ill == Some((machine, scenes::Ill::SlowDisk)) {
                    self.random.between(SILENT / 4, 2 * SILENT)
                } else {
                    self.random.between(1, slow)
                };
                let this = &mut self.machines[machine];
                this.disk_free = this.disk_free.max(self.now) + long;
                let at = this.disk_free;
                self.at(at, Event::Of(machine, life, Step::Synced { end }));
            }
            Output::SetAside { after } => {
                self.count("set aside");
                let folder = &mut self.folders[index];
                if folder.end_at(after.position) != Some(after) {
                    return Err(format!(
                        "{} cuts its log at a strange place",
                        letter(machine)
                    ));
                }
                let keep = folder.index(after.position).map_or(0, |index| index + 1);
                folder.frames.truncate(keep);
                folder.synced = folder.synced.min(keep);
            }
            Output::ReadReferee => {
                let at = self.now + self.random.between(1, 30);
                self.at(at, Event::Of(machine, life, Step::Read));
            }
            Output::WriteReferee { expect, record } => {
                self.write_soon(machine, expect, record);
            }
            Output::Check(frame) => {
                let engine = self.machines[machine].engine;
                if engine.applied + 1 != frame.head.position {
                    return Err(format!(
                        "{} is to check frame {} with the state of {}",
                        letter(machine),
                        frame.head.position,
                        engine.applied
                    ));
                }
                let good = next_state(&engine.state, &frame.changes) == frame.head.state;
                let end = frame.end();
                self.engine_answers(machine, Input::Checked { end, good });
            }
            Output::Apply { up_to } => {
                self.is_accepted(&self.folders[index], up_to)
                    .map_err(|text| format!("a copy applies what is not accepted: {text}"))?;
                self.apply(machine, up_to);
            }
            Output::Follow { accepted } => {
                if accepted > 0 {
                    self.is_accepted(&self.folders[index], accepted)
                        .map_err(|text| format!("a copy loads what is not accepted: {text}"))?;
                }
                let folder = &self.folders[index];
                let this = &mut self.machines[machine];
                this.leading = None;
                this.door_shut = true;
                this.submits_wait = true;
                this.waiting_submits = false;
                this.engine = Engine {
                    state: folder.base_state,
                    applied: folder.base.position,
                };
                self.apply(machine, accepted);
            }
            Output::Lead { epoch, after } => {
                self.leads(machine, epoch, after)?;
                self.count("takeovers");
                if self.plan.stormy && self.faults && self.random.chance(500) {
                    let soon = self.random.between(1, 1_500);
                    self.at(self.now + soon, Event::Storm);
                }
                self.apply(machine, after.position);
                let this = &mut self.machines[machine];
                this.leading = Some(epoch);
                this.door_shut = true;
                this.submits_wait = true;
                // Somebody may ask again for a submit that was inherited.
                this.waiting_submits = true;
                this.accepted = after.position;
                self.propose_soon(machine, epoch);
            }
            Output::Accepted { position } => {
                if self.machines[machine].door_shut {
                    return Err(format!("{} accepts behind a shut door", letter(machine)));
                }
                self.list_holds(machine, position)?;
                self.accept(machine, position)?;
                self.since_healed += u64::from(!self.faults);
                self.machines[machine].accepted = position;
                self.machines[machine].waiting_submits = true;
                self.submits(machine)?;
                if let Some(epoch) = self.machines[machine].leading {
                    self.propose_soon(machine, epoch);
                }
            }
            Output::HoldDoor(shut) => {
                self.machines[machine].door_shut = shut;
                self.submits(machine)?;
            }
            Output::HoldSubmits(wait) => {
                self.machines[machine].submits_wait = wait;
                self.submits(machine)?;
            }
            Output::Find { of, ends } => {
                let folder = &self.folders[index];
                let found = ends
                    .into_iter()
                    .find(|end| folder.end_at(end.position) == Some(*end));
                // Far behind: a full copy is quicker.
                let end = found.filter(|end| end.position + 60 > folder.end().position);
                self.engine_answers(machine, Input::Found { of, end });
            }
            Output::SendLog { to, epoch, after } => {
                let folder = &self.folders[index];
                let first = folder.index(after.position).map_or(0, |index| index + 1);
                let frames: Vec<Frame> = folder.frames[first..].to_vec();
                for frame in frames {
                    let bytes = frame.bytes().clone();
                    self.send(machine, to, Message::Frame { epoch, bytes });
                }
            }
            Output::CopyFrom { writer, .. } => {
                let id = self.folders[index].id;
                let record = self.record.as_ref();
                if record.is_some_and(|record| record.list.iter().any(|place| place.id == id)) {
                    return Err(format!("{} gives up its folder, but is listed", name(id)));
                }
                self.end_life(machine);
                self.copying.insert(machine, writer);
                let at = self.now + self.random.between(20, 500);
                self.at(at, Event::Copied(machine, writer));
            }
            Output::NewFolder => {
                self.count("new folders after a failed sync");
                self.end_life(machine);
                self.new_folder(machine);
                let at = self.now + self.random.between(1, 500);
                self.at(at, Event::Start(machine));
            }
            Output::MayLeave if self.plan.crowd => {
                self.count("left");
                self.goes(machine);
            }
            Output::MayLeave => {
                self.count("left");
                self.end_life(machine);
                let at = self.now + self.random.between(1, 3_000);
                self.at(at, Event::Start(machine));
            }
            Output::Stop(text)
                if text.contains("`accept-loss`")
                    && (self.people
                        || text.starts_with("this keeper lost what only the memory")
                        || self.is_short(self.folders[index].id)) =>
            {
                // Folders got lost, a person began to go on without some frames, or
                // a keeper that lost some took the others off its list first.
                self.count("a person was called");
                self.call_person();
            }
            Output::Stop(text) => {
                if !text.starts_with("the disk of the only place") {
                    return Err(format!("{} stops: {text}", letter(machine)));
                }
                self.count("stops of the only place");
                self.end_life(machine);
                let at = self.now + self.random.between(1, 500);
                self.at(at, Event::Start(machine));
            }
            Output::CloseBucket { epoch, .. } => {
                let late = self.random.between(1, 50);
                self.step_in(late, machine, Step::Close(epoch));
            }
            Output::Say(_) => {}
        }
        Ok(())
    }

    fn apply(&mut self, machine: usize, up_to: u64) {
        let this = &mut self.machines[machine];
        let folder = &self.folders[this.folder];
        while this.engine.applied < up_to {
            let Some(frame) = folder.frame(this.engine.applied + 1) else {
                break;
            };
            this.engine.state = next_state(&this.engine.state, &frame.changes);
            this.engine.applied += 1;
        }
        let Engine { state, applied } = this.engine;
        if applied == up_to {
            let position = up_to;
            self.engine_answers(machine, Input::Applied { position, state });
        }
    }

    fn propose_soon(&mut self, machine: usize, epoch: u64) {
        let life = self.machines[machine].life;
        let pause = if self.plan.stormy || self.random.chance(20) {
            self.random.between(500, 3_000)
        } else {
            self.random.between(1, 150)
        };
        let at = self.now + pause;
        self.at(at, Event::Of(machine, life, Step::Propose(epoch)));
    }

    fn write_soon(&mut self, machine: usize, expect: Option<Version>, record: Record) {
        self.writes_until = self.writes_until.max(self.now + 2_400);
        let life = self.machines[machine].life;
        let soon = self.now + self.random.between(1, 30);
        let given_up = self.now + self.random.between(100, 300);
        let kind = if self.faults && !self.plan.flips {
            self.random.below(12)
        } else {
            99
        };
        if kind > 3 {
            let step = Step::Write(expect, record, true);
            self.at(soon, Event::Of(machine, life, step));
            return;
        }
        self.count("unclear referee answers");
        self.note(|_| "the answer to this write gets lost".to_owned());
        let unclear = Input::RefereeWrote(Err(RefereeError::Unclear("no answer".to_owned())));
        self.at(given_up, Event::Of(machine, life, Step::Input(unclear)));
        match kind {
            0 => {}
            1 => {
                let late = given_up + self.random.between(1, 2_000);
                self.at(late, Event::Late(expect, record));
            }
            _ => self.at(soon, Event::Late(expect, record)),
        }
    }

    // ---- the network ----

    fn send(&mut self, machine: usize, to: KeeperId, message: Message) {
        if to == BUCKET {
            self.tell_bucket(machine, message);
            return;
        }
        let from = self.folders[self.machines[machine].folder].id;
        if self.random.chance(self.loss) {
            return;
        }
        let copies = if self.random.chance(self.twice) { 2 } else { 1 };
        for copy in 0..copies {
            let slow = copy > 0 || self.random.chance(self.slow);
            let at = if slow {
                // Overtaken by later ones.
                let often = if self.plan.muddled { 500 } else { 100 };
                let longest = if self.random.chance(often) {
                    4_000
                } else {
                    900
                };
                self.now + self.random.between(1, longest)
            } else {
                let soon = self.now + self.random.between(1, 12);
                let link = self.links.entry((from, to)).or_default();
                *link = soon.max(*link);
                *link
            };
            self.at(at, Event::Deliver(from, to, message.clone()));
        }
    }

    /// Those that this machine has a connection to: what it says arrives there. That
    /// nothing comes back does not end one that it opened itself.
    fn linked(&self, machine: usize) -> Vec<KeeperId> {
        let there = self.machines.iter().enumerate().filter(|(other, this)| {
            let cut = self.cuts.get(&(machine, *other));
            *other != machine
                && this.node.is_some()
                && this.frozen_until <= self.now
                && cut.is_none_or(|until| *until <= self.now)
        });
        there
            .map(|(_, this)| self.folders[this.folder].id)
            .collect()
    }

    fn deliver(&mut self, from: KeeperId, to: KeeperId, message: Message) -> Checked {
        let machine_of = |id| self.folder_of(id).map(|folder| folder.machine);
        let (Some(sender), Some(machine)) = (machine_of(from), machine_of(to)) else {
            return Ok(());
        };
        let cut = self.cuts.get(&(sender, machine));
        if cut.is_some_and(|until| *until > self.now) {
            return Ok(());
        }
        let this = &self.machines[machine];
        let there = this.node.is_some() && self.folders[this.folder].id == to;
        // Its machine says so, if that is heard. Now and then it says so of one that
        // is there.
        let back = self.cuts.get(&(machine, sender));
        let heard = back.is_none_or(|until| *until <= self.now);
        let wrong = self.faults && !self.plan.flips && !self.plan.crowd && self.random.chance(1);
        if heard && (!there || wrong) {
            self.count("nobody there");
            let step = Step::Input(Input::NobodyThere { keeper: to });
            self.step_in(5, sender, step);
        }
        if !there {
            return Ok(());
        }
        let life = self.machines[machine].life;
        let step = Step::Input(Input::From { from, message });
        self.of_machine(machine, life, step)
    }
}

fn bucket_place() -> Place {
    Place {
        id: BUCKET,
        kind: PlaceKind::Bucket,
        address: "memory://bucket".to_owned(),
        ground: Ground::default(),
    }
}

/// What the driver passes in for a bucket whose log ends here.
fn bucket_ends(epoch: u64, at: Option<u64>, end: End) -> Message {
    Message::Mine {
        epoch,
        at,
        end,
        before: None,
        accepted: 0,
        state: None,
        ground: Ground::default(),
        holds: u64::MAX,
        refused: false,
    }
}

// ---- traces ----

fn letter(machine: usize) -> char {
    char::from(b'A' + u8::try_from(machine).unwrap_or(25))
}

fn name(id: KeeperId) -> String {
    if id == BUCKET {
        return "bucket".to_owned();
    }
    let letter = letter(usize::from(id[0]));
    match id[1] {
        0 => letter.to_string(),
        generation => format!("{letter}{generation}"),
    }
}

fn show(end: End) -> String {
    format!("{}#{:02x}{:02x}", end.position, end.hash[0], end.hash[1])
}

fn show_record(record: &Record) -> String {
    let list: Vec<String> = record
        .list
        .iter()
        .map(|place| format!("{}{}", name(place.id), show_ground(place.ground)))
        .collect();
    format!(
        "epoch {}, writer {}, list [{}]",
        record.epoch,
        name(record.writer),
        list.join(" ")
    )
}

fn show_ground(ground: Ground) -> String {
    let what = match (ground.memory, ground.lost) {
        (false, false) => return String::new(),
        (true, false) => "memory",
        (false, true) => "lost",
        (true, true) => "memory, lost",
    };
    format!("({what} {}.{})", ground.life, ground.turn)
}

fn show_message(message: &Message) -> String {
    let mut text = format!("e{} ", message.epoch());
    let _ = match message {
        Message::Frame { bytes, .. } => match Frame::read(bytes) {
            Ok(Some(frame)) => write!(text, "Frame {}", show(frame.end())),
            _ => write!(text, "Frame, damaged"),
        },
        Message::Accepted { at, end, .. } => {
            let kind = if at.is_some() { "sign of life" } else { "word" };
            write!(text, "Accepted {} ({kind})", show(*end))
        }
        Message::Ask { .. } => write!(text, "Ask"),
        Message::SetAside { after, end, .. } => {
            write!(text, "SetAside {} after {}", show(*end), show(*after))
        }
        Message::CopyAll { .. } => write!(text, "CopyAll"),
        Message::Gone { next, leaves, .. } => {
            write!(text, "Gone, next {:?}, leaves {leaves}", next.map(name))
        }
        Message::Mine {
            end,
            accepted,
            state,
            at,
            ground,
            ..
        } => write!(
            text,
            "Mine {} accepted {accepted}{}{}{}",
            show(*end),
            if state.is_some() { " proved" } else { "" },
            if at.is_some() { "" } else { " (no time)" },
            show_ground(*ground)
        ),
        Message::Refused { .. } => write!(text, "Refused"),
        Message::Join { .. } => write!(text, "Join"),
        Message::Leave { .. } => write!(text, "Leave"),
        Message::WrongState { position, .. } => write!(text, "WrongState {position}"),
    };
    text
}

fn show_input(input: &Input) -> String {
    match input {
        Input::From { from, message } => {
            format!("from {}: {}", name(*from), show_message(message))
        }
        Input::Synced { end } => format!("Synced {}", show(*end)),
        Input::Checked { end, good } => format!("Checked {} {good}", show(*end)),
        Input::Applied { position, .. } => format!("Applied {position}"),
        Input::Found { of, end } => format!("Found for {} {:?}", name(*of), end.map(show)),
        Input::Propose { frame } => format!("Propose {}", show(frame.end())),
        Input::NobodyThere { keeper } => format!("nobody is there for {}", name(*keeper)),
        Input::RefereeRead(Ok(Some((_, record)))) => format!("read {}", show_record(record)),
        other => format!("{other:?}"),
    }
}

fn show_output(output: &Output) -> String {
    match output {
        Output::Send { to, message } => format!("to {}: {}", name(*to), show_message(message)),
        Output::Facts(facts) => format!(
            "Facts epoch {} accepted {}{}",
            facts.epoch,
            facts.accepted,
            show_ground(facts.ground())
        ),
        Output::Append(frame) => format!("Append {}", show(frame.end())),
        Output::Check(frame) => format!("Check {}", show(frame.end())),
        Output::SetAside { after } => format!("SetAside after {}", show(*after)),
        Output::WriteReferee { record, .. } => format!("write {}", show_record(record)),
        Output::Lead { epoch, after } => format!("LEAD epoch {epoch} after {}", show(*after)),
        Output::Find { of, ends } => {
            let ends: Vec<String> = ends.iter().map(|end| show(*end)).collect();
            format!("Find for {} [{}]", name(*of), ends.join(" "))
        }
        Output::SendLog { to, after, .. } => {
            format!("SendLog to {} after {}", name(*to), show(*after))
        }
        Output::CopyFrom { writer, .. } => format!("CopyFrom {}", name(*writer)),
        other => format!("{other:?}"),
    }
}

#[cfg(test)]
mod tests {
    use rustvello_celler_log::seeds;

    use super::*;

    /// Runs the seeds on many cores until `enough` have failed: the counts of all,
    /// and the failures.
    fn run_some(seeds: &[u64], plan: &Plan, enough: usize) -> (Counts, Vec<String>) {
        let (all, failed) = seeds::run(seeds, enough, |seed| run(seed, plan));
        let mut sums = Counts::new();
        for (what, count) in all.into_iter().flatten() {
            let sum = sums.entry(what).or_default();
            if what == SLOWEST {
                *sum = count.max(*sum);
            } else {
                *sum += count;
            }
        }
        let failed = failed.iter().map(|(seed, why)| seeds::told(*seed, why));
        (sums, failed.collect())
    }

    #[test]
    fn nothing_accepted_is_lost_and_the_store_serves_again_after_any_faults() {
        let (counts, failed) = run_some(&seeds::and_new(0..650), &Plan::default(), 3);
        let all: Vec<_> = failed
            .iter()
            .filter_map(|text| text.lines().next())
            .collect();
        assert!(
            failed.is_empty(),
            "seeds failed:\n{}\n\n{}\n{counts:?}",
            all.join("\n"),
            failed[0]
        );
        // A run in which nothing went wrong proves nothing.
        for what in [
            "crashes",
            "folders lost",
            "freezes",
            "full copies",
            "keepers cut off",
            "left",
            "links cut",
            "new folders after a failed sync",
            "referee away",
            "set aside",
            "stops of the only place",
            "takeovers",
            "unclear referee answers",
            "accepted frames given up by a person",
            "bucket away",
            "buckets closed",
            "disks that lost their end",
            "forced by a person",
            "late writes that landed in the bucket",
            "slow closings of the bucket",
            "starts from the bucket",
            "storms",
            "disks away",
            "disks back",
            "memories found again",
            "memories lost",
            "nobody there",
            "all clocks off for good",
        ] {
            let count = counts.get(what).copied().unwrap_or(0);
            assert!(count >= 10, "{what}: only {count} times in {counts:?}");
        }
    }

    #[test]
    fn the_same_holds_in_storms_and_with_muddled_messages() {
        for (stormy, muddled, forgetful) in [
            (true, false, false),
            (false, true, false),
            (false, false, true),
            (false, true, true),
        ] {
            let plan = Plan {
                stormy,
                muddled,
                forgetful,
                ..Plan::default()
            };
            let (counts, failed) = run_some(&seeds::and_new(0..150), &plan, 3);
            assert!(failed.is_empty(), "{}\n{counts:?}", failed[0]);
        }
    }

    /// Fails if one keeper that is broken for good stops the others.
    #[test]
    fn the_others_go_on_when_one_keeper_stays_broken_for_good() {
        let plan = Plan {
            lasting: true,
            ..Plan::default()
        };
        let (counts, failed) = run_some(&seeds::and_new(0..50), &plan, 3);
        assert!(failed.is_empty(), "{}\n{counts:?}", failed[0]);
        for what in [
            "a disk stays slow",
            "nobody hears a keeper",
            "a keeper hears nobody",
            "a keeper dies again and again",
        ] {
            assert!(counts.contains_key(what), "{what}: never in {counts:?}");
        }
    }

    /// Fails if the last full copy leaves while others need it, or if keepers that
    /// stop together lose something or wait for each other.
    #[test]
    fn a_group_that_grows_and_shrinks_quickly_loses_nothing() {
        let plan = Plan {
            crowd: true,
            ..Plan::default()
        };
        let (counts, failed) = run_some(&seeds::and_new(0..40), &plan, 3);
        assert!(failed.is_empty(), "{}\n{counts:?}", failed[0]);
        for what in ["the one that stays still copies", "all stop together"] {
            assert!(counts.contains_key(what), "{what}: never in {counts:?}");
        }
    }

    #[test]
    fn keepers_with_other_time_limits_do_no_harm() {
        let plan = Plan {
            times: true,
            ..Plan::default()
        };
        let (counts, failed) = run_some(&seeds::and_new(0..50), &plan, 3);
        assert!(failed.is_empty(), "{}\n{counts:?}", failed[0]);
        assert!(
            counts["starts with a shorter time limit"] > 50,
            "{counts:?}"
        );
    }

    /// Fails when a store without this rule keeps all promises in all seeds.
    fn caught(rule: Broken, within: u64) {
        let plan = Plan {
            broken: vec![rule],
            flips: rule == Broken::SkipsCheck,
            only_loss: false,
            stormy: rule == Broken::ForgetsEpoch,
            muddled: rule == Broken::CutsBlindly,
            forgetful: matches!(rule, Broken::CountsUnmarked | Broken::TakesOverAfterLoss),
            times: rule == Broken::CountsOwnLimit,
            crowd: rule == Broken::LeavesCopiers,
            lasting: false,
        };
        let seeds: Vec<u64> = (0..within).collect();
        let (counts, failed) = run_some(&seeds, &plan, 1);
        assert!(
            !failed.is_empty(),
            "nobody noticed in {within} seeds that keepers go without the rule: {rule:?}\n{counts:?}"
        );
    }

    #[test]
    fn a_wrong_state_in_memory_never_gets_into_an_accepted_frame() {
        let plan = Plan {
            flips: true,
            ..Plan::default()
        };
        let (counts, failed) = run_some(&seeds::and_new(0..200), &plan, 3);
        assert!(failed.is_empty(), "{}\n{counts:?}", failed[0]);
        assert!(counts["bits flipped"] > 200, "{counts:?}");
    }

    /// The time limits keep old answers from leaving. That nothing accepted is
    /// lost does not depend on any clock.
    #[test]
    fn without_a_time_limit_answers_may_be_old_but_nothing_is_lost() {
        let plan = Plan {
            broken: vec![Broken::IgnoresTimeLimit],
            only_loss: true,
            ..Plan::default()
        };
        let (counts, failed) = run_some(&seeds::and_new(0..500), &plan, 3);
        assert!(failed.is_empty(), "{}\n{counts:?}", failed[0]);
    }

    #[test]
    fn the_same_seed_gives_the_same_run() {
        for seed in 0..20 {
            let runs = [(); 2].map(|()| run(seed, &Plan::default()).unwrap());
            assert_eq!(runs[0], runs[1]);
        }
    }

    /// Many more seeds: `CELLER_SEEDS` of them, from `CELLER_SEED` on.
    #[test]
    #[ignore = "runs as long as you like"]
    fn long_run() {
        let count = std::env::var("CELLER_SEEDS");
        let count = count.map_or(20_000, |text| text.parse().expect("a number"));
        let is = |name: &str| std::env::var_os(name).is_some();
        let plan = Plan {
            stormy: is("CELLER_STORMY"),
            muddled: is("CELLER_MUDDLED"),
            forgetful: is("CELLER_FORGETFUL"),
            times: is("CELLER_TIMES"),
            lasting: is("CELLER_LASTING"),
            crowd: is("CELLER_CROWD"),
            ..Plan::default()
        };
        let (counts, failed) = run_some(&seeds::only_new(count), &plan, 3);
        assert!(failed.is_empty(), "{}\n{counts:?}", failed.join("\n\n"));
        println!("{counts:?}");
    }

    // Each rule is switched off once: the checker has to see it.

    #[test]
    fn it_is_noticed_when_a_place_confirms_before_its_sync() {
        caught(Broken::ConfirmsBeforeSync, 50);
    }

    #[test]
    fn it_is_noticed_when_a_failed_sync_is_taken_for_a_good_one() {
        caught(Broken::TrustsFailedSync, 100);
    }

    #[test]
    fn it_is_noticed_when_a_word_on_memory_counts_before_its_mark() {
        caught(Broken::CountsUnmarked, 1_000);
    }

    #[test]
    fn it_is_noticed_when_a_keeper_takes_over_that_lost_its_memory() {
        caught(Broken::TakesOverAfterLoss, 20_000);
    }

    #[test]
    fn it_is_noticed_when_a_confirmation_counts_by_address() {
        caught(Broken::CountsByAddress, 2_000);
    }

    #[test]
    fn it_is_noticed_when_a_new_writer_shortens_the_list_at_once() {
        caught(Broken::ShortensAtOnce, 100);
    }

    #[test]
    fn it_is_noticed_when_a_new_writer_serves_before_all_places_are_equal() {
        caught(Broken::ServesUnequal, 300);
    }

    #[test]
    fn it_is_noticed_when_a_new_writer_cuts_the_end_of_its_log() {
        caught(Broken::CutsUnknownEnd, 50);
    }

    #[test]
    fn it_is_noticed_when_a_keeper_off_the_list_takes_over() {
        caught(Broken::AnyoneTakesOver, 50);
    }

    #[test]
    fn it_is_noticed_when_the_door_opens_before_the_list_write_is_known() {
        caught(Broken::OpensDoorEarly, 100);
    }

    #[test]
    fn it_is_noticed_when_a_writer_goes_on_after_an_unclear_answer() {
        caught(Broken::GoesOnAfterUnclear, 300);
    }

    #[test]
    fn it_is_noticed_when_submits_are_answered_below_the_floor() {
        caught(Broken::AnswersBelowFloor, 50);
    }

    #[test]
    fn it_is_noticed_when_a_place_forgets_the_epoch_it_has_seen() {
        caught(Broken::ForgetsEpoch, 1_500);
    }

    #[test]
    #[ignore = "takes long: about one seed in 600 shows it"]
    fn it_is_noticed_when_a_late_request_to_set_aside_is_obeyed() {
        caught(Broken::CutsBlindly, 3_000);
    }

    #[test]
    fn it_is_noticed_when_a_writer_answers_after_its_time_limit() {
        caught(Broken::IgnoresTimeLimit, 200);
    }

    #[test]
    fn it_is_noticed_when_a_writer_counts_with_its_own_time_limit() {
        caught(Broken::CountsOwnLimit, 300);
    }

    #[test]
    fn it_is_noticed_when_the_last_copy_leaves_while_others_copy_from_it() {
        caught(Broken::LeavesCopiers, 100);
    }

    #[test]
    fn it_is_noticed_when_a_start_replays_what_may_not_be_accepted() {
        caught(Broken::ReplaysAll, 50);
    }

    #[test]
    fn it_is_noticed_when_nobody_looks_at_the_state_hash() {
        caught(Broken::SkipsCheck, 50);
    }
}
