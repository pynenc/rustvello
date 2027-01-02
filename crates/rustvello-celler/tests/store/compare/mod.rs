//! Random sequences of calls go to the store and to the SQLite backend, and the
//! answers must be the same.
//!
//! A case is a few hundred calls from one seed. After each call both answers are
//! compared, now and then everything a monitor can ask, and at the end the queues
//! to their last entry. What two correct backends may differ in is left out in
//! [`say`]. A failing case prints its seed and the few calls that still show it.
//!
//! The long run: `CELLER_COMPARE_CASES=20000 cargo test --release -p rustvello-celler
//! --test store compare:: -- --ignored`. One case again: `CELLER_SEED=<seed>
//! CELLER_COMPARE_CASES=1` with the same command.

mod generate;
mod look;
pub mod names;
mod say;
mod step;

use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::common::layouts::{celler, faults, network, small, Machine, Store};
use crate::common::{self, setting, Backends};
use generate::{Generator, Known};
use names::{As, RUNNERS};
use rustvello_celler::link::Door;
use rustvello_celler::{Link, MemoryStore};
use rustvello_celler_log::seeds;
use rustvello_celler_log::sim::Away;
use say::Say;
use step::{Side, Step};

const CALLS: usize = 300;
const LOOK_EVERY: usize = 40;
const RESTART_EVERY: usize = 37;

/// A store that is held against SQLite.
trait Layout: Sized {
    async fn open(seed: u64) -> Self;

    fn backends(&self) -> Backends;

    /// Close it, or cut the power, and start it from its disk, if it has one. Nobody
    /// else may hold it.
    fn restart(&mut self, _cut: bool) {}

    /// What the store finds wrong in its own books.
    fn faults(&self) -> Option<String> {
        None
    }

    /// The call as this store gets it.
    fn heard(step: &Step) -> Step {
        step.clone()
    }
}

/// The reference against itself: the comparison calls nothing a difference that
/// two correct stores may have.
struct Reference(Backends);

impl Layout for Reference {
    async fn open(_seed: u64) -> Self {
        Self(common::sqlite())
    }

    fn backends(&self) -> Backends {
        self.0.clone()
    }
}

/// A store with a fault: it puts one run into the wrong queue and says nothing.
struct WrongQueue(Backends);

impl Layout for WrongQueue {
    async fn open(_seed: u64) -> Self {
        Self(common::sqlite())
    }

    fn backends(&self) -> Backends {
        self.0.clone()
    }

    fn heard(step: &Step) -> Step {
        match step {
            Step::Submit(works) => Step::Submit(
                works
                    .iter()
                    .map(|work| match work {
                        (4, As::First) => (4, As::OtherQueue),
                        other => *other,
                    })
                    .collect(),
            ),
            other => other.clone(),
        }
    }
}

struct InMemory(Arc<MemoryStore>);

impl Layout for InMemory {
    async fn open(_seed: u64) -> Self {
        Self(Arc::new(MemoryStore::new()))
    }

    fn backends(&self) -> Backends {
        let door: Arc<dyn Door> = Arc::<MemoryStore>::clone(&self.0);
        celler(Link::here(door, "shop"))
    }

    fn faults(&self) -> Option<String> {
        faults(&self.0.engine().state)
    }
}

/// On a disk that keeps only what was synced. The power goes now and then. With every
/// second seed the store has shared memory too, and there the disk hangs in every second
/// life: what is answered then is in the memory when the power goes.
struct InFolder {
    machine: Machine,
    has_memory: bool,
    lives: usize,
}

impl Layout for InFolder {
    async fn open(seed: u64) -> Self {
        let has_memory = seed.is_multiple_of(2);
        let machine = if has_memory {
            Machine::with_memory(seed, small())
        } else {
            Machine::new(seed, small())
        };
        machine.start_at_last();
        Self {
            machine,
            has_memory,
            lives: 0,
        }
    }

    fn backends(&self) -> Backends {
        self.machine.backends()
    }

    fn restart(&mut self, cut: bool) {
        if cut {
            self.machine.power_cut();
            self.machine.disk.set_away(Away::No);
        } else {
            self.machine.disk.set_away(Away::No);
            self.machine.close().unwrap();
            if self.has_memory {
                self.machine.until_ended();
            }
        }
        self.machine.start_at_last();
        self.lives += 1;
        if self.has_memory && self.lives % 2 == 1 {
            self.machine.disk.set_away(Away::SyncsHang);
        }
    }

    fn faults(&self) -> Option<String> {
        self.machine.faults()
    }
}

/// Every call goes over TCP to a keeper and back.
struct OverTheNetwork(Store);

impl Layout for OverTheNetwork {
    async fn open(_seed: u64) -> Self {
        Self(network().await)
    }

    fn backends(&self) -> Backends {
        self.0.shop()
    }
}

enum Calls {
    Random { generator: Generator, left: usize },
    These(std::vec::IntoIter<Step>),
}

impl Calls {
    async fn next(&mut self, reference: &Backends) -> Option<Step> {
        match self {
            Self::These(steps) => steps.next(),
            Self::Random { left: 0, .. } => None,
            Self::Random { generator, left } => {
                *left -= 1;
                if left.is_multiple_of(LOOK_EVERY) {
                    return Some(Step::Look);
                }
                if left.is_multiple_of(RESTART_EVERY) {
                    let cut = left.is_multiple_of(2);
                    return Some(Step::Restart { cut });
                }
                Some(generator.next(&known(reference).await))
            }
        }
    }
}

async fn known(on: &Backends) -> Known {
    let mut known = Known::default();
    for (n, of) in known.iter_mut().enumerate() {
        if let Ok(record) = on.control.get_invocation_status(&names::run(n)).await {
            let owner = (0..RUNNERS).find(|n| record.runner_id == Some(names::runner(*n)));
            *of = Some((record.status, owner));
        }
    }
    known
}

struct Played {
    /// The calls up to the first difference.
    steps: Vec<Step>,
    differences: Vec<String>,
}

impl Played {
    /// Where the first difference is, without the numbers: the same fault shows in
    /// the same place when some calls are left out.
    fn place(&self) -> Option<String> {
        let first = self.differences.first()?;
        let path = first.split(": ").next().unwrap_or_default();
        Some(path.chars().filter(|c| !c.is_ascii_digit()).collect())
    }
}

async fn play<L: Layout>(seed: u64, mut calls: Calls) -> Played {
    let say = Say::new();
    let mut layout = L::open(seed).await;
    let mut right = Side::new(common::sqlite(), say);
    let mut tried = Side::new(layout.backends(), say);
    let mut played = Played {
        steps: Vec::new(),
        differences: Vec::new(),
    };
    while let Some(step) = calls.next(&right.on).await {
        if let Step::Restart { cut } = step {
            restart(&mut layout, cut, &right, &mut tried);
        }
        both::<L>(&mut right, &mut tried, &step, &mut played.differences).await;
        played.steps.push(step);
        if !played.differences.is_empty() {
            return played;
        }
    }
    for step in [Step::Look, Step::Look, Step::Drain, Step::Look] {
        if played.differences.is_empty() {
            both::<L>(&mut right, &mut tried, &step, &mut played.differences).await;
            restart(&mut layout, true, &right, &mut tried);
        }
    }
    if played.differences.is_empty() {
        let faults = layout.faults();
        played
            .differences
            .extend(faults.map(|fault| format!("books: {fault}")));
    }
    played
}

fn restart<L: Layout>(layout: &mut L, cut: bool, right: &Side, tried: &mut Side) {
    // Lets go of the store before it ends.
    tried.on = right.on.clone();
    layout.restart(cut);
    tried.on = layout.backends();
}

async fn both<L: Layout>(right: &mut Side, tried: &mut Side, step: &Step, into: &mut Vec<String>) {
    let name = format!("{step:?}");
    let name: String = name.chars().take_while(|c| c.is_alphanumeric()).collect();
    loop {
        let minute = minute();
        let expected = right.apply(step).await;
        let answer = tried.apply(&L::heard(step)).await;
        let mut found = Vec::new();
        say::differences(&name, &expected, &answer, &mut found);
        // Time windows end with a minute. When one did between the two answers, a
        // look that changes nothing is made again.
        let between = minute != self::minute();
        if found.is_empty() || !between || !matches!(step, Step::Look) {
            into.extend(found);
            return;
        }
    }
}

fn minute() -> i64 {
    chrono::Utc::now().timestamp().div_euclid(60)
}

/// The fewest calls found in `most` that still differ in the same place.
async fn shrink<L: Layout>(seed: u64, mut found: Played, most: Duration) -> Played {
    let began = Instant::now();
    let place = found.place();
    let mut size = found.steps.len() / 2;
    loop {
        size = size.max(1);
        let mut at = 0;
        let mut fewer = false;
        while at < found.steps.len() {
            if began.elapsed() > most {
                return found;
            }
            let mut steps = found.steps.clone();
            steps.drain(at..(at + size).min(steps.len()));
            let played = play::<L>(seed, Calls::These(steps.into_iter())).await;
            if played.place() == place {
                found = played;
                fewer = true;
            } else {
                at += size;
            }
        }
        if size == 1 && !fewer {
            return found;
        }
        size /= 2;
    }
}

async fn find<L: Layout>(seed: u64) -> Option<Played> {
    let calls = Calls::Random {
        generator: Generator::new(seed),
        left: CALLS,
    };
    let played = play::<L>(seed, calls).await;
    (!played.differences.is_empty()).then_some(played)
}

async fn report<L: Layout>(seed: u64) -> Option<String> {
    const SHRINKING: Duration = Duration::from_secs(20);
    let found = find::<L>(seed).await?;
    let first = format!(
        "after {} calls (SQLite | store):\n  {}",
        found.steps.len(),
        found.differences.join("\n  "),
    );
    let again = play::<L>(seed, Calls::These(found.steps.clone().into_iter())).await;
    if again.place() != found.place() {
        // Then it hangs on the moment: a time window that ended in between.
        return Some(format!(
            "{first}\nIt does not show again with the same calls."
        ));
    }
    let few = shrink::<L>(seed, found, SHRINKING).await;
    let calls: Vec<String> = few.steps.iter().map(|step| format!("{step:?}")).collect();
    Some(format!(
        "{first}\nThe same after these {} calls:\n  {}\n{}",
        calls.len(),
        calls.join("\n  "),
        few.differences.join("\n"),
    ))
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// These cases, in a few threads, up to the first that differs.
fn compare<L: Layout>(seeds: &[u64]) {
    let (_, failed) = seeds::run(seeds, 1, |seed| {
        let report = runtime().block_on(report::<L>(seed));
        report.map_or(Ok(()), Err)
    });
    let failed = failed.iter().map(|(seed, why)| seeds::told(*seed, why));
    let failed: Vec<String> = failed.collect();
    assert!(failed.is_empty(), "{}", failed.join("\n\n"));
}

/// Other seeds on each run, unless one is asked for.
fn compare_long<L: Layout>() {
    let cases = setting("CELLER_COMPARE_CASES", 500);
    compare::<L>(&seeds::only_new(cases));
}

#[test]
fn a_store_in_memory_answers_as_sqlite() {
    compare::<InMemory>(&seeds::and_new(1..9));
}

#[test]
fn a_store_in_a_folder_answers_as_sqlite_after_power_cuts_too() {
    compare::<InFolder>(&seeds::and_new(1001..1009));
}

#[test]
fn a_store_behind_the_network_answers_as_sqlite() {
    compare::<OverTheNetwork>(&seeds::and_new(2001..2004));
}

#[test]
#[ignore = "long: cases from CELLER_COMPARE_CASES"]
fn a_store_behind_the_network_answers_as_sqlite_long() {
    compare_long::<OverTheNetwork>();
}

#[test]
#[ignore = "long: cases from CELLER_COMPARE_CASES"]
fn a_store_in_memory_answers_as_sqlite_long() {
    compare_long::<InMemory>();
}

#[test]
#[ignore = "long: cases from CELLER_COMPARE_CASES"]
fn a_store_in_a_folder_answers_as_sqlite_after_power_cuts_too_long() {
    compare_long::<InFolder>();
}

#[test]
fn sqlite_agrees_with_itself() {
    compare::<Reference>(&seeds::and_new(1..3));
}

#[test]
#[ignore = "long: checks the comparison, not the store"]
fn sqlite_agrees_with_itself_long() {
    compare_long::<Reference>();
}

#[test]
fn a_run_in_the_wrong_queue_is_found_and_shown_in_few_calls() {
    let found = runtime().block_on(async {
        // Now and then the run comes in by three calls, which have no fault.
        for seed in 1..=5 {
            if let Some(found) = find::<WrongQueue>(seed).await {
                return shrink::<WrongQueue>(seed, found, Duration::from_secs(60)).await;
            }
        }
        panic!("the fault is not found");
    });
    let calls = found.steps.len();
    assert!(calls <= 5, "{calls} calls: {:?}", found.steps);
}
