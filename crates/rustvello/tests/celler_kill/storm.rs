//! A storm: workers come and go by the hundred, keepers too, while runs are submitted
//! all the time.
//!
//! One process holds many workers, like a machine: a kill takes all of them at once.
//! Every round plays each [`Step`] once, in a random order and before the last one is
//! over. In the end every answered submit has its result, from the last start that the
//! store allowed, and the files of all keepers are whole.
//!
//! What it prints is for the question how fast and how calm the store is meanwhile: how
//! long after each step the first body runs, how long submits waited, how long until all
//! keepers have everything again, and what hundreds of idle workers cost.
//!
//! `make store-storm WORKERS=300 ROUNDS=3 SEED=..` plays a long one. `CELLER_STORM_OUT=
//! <file>` gets the numbers as JSON, `CELLER_STORM_STEPS=WorkersCome,Burst` plays only these.

use rustvello::celler::keeper::KeeperStatus;
use serde_json::json;

use super::*;

/// How many workers there are at the top.
const MOST_WORKERS: &str = "CELLER_STORM_WORKERS";
const ROUNDS: &str = "CELLER_STORM_ROUNDS";
const OUT: &str = "CELLER_STORM_OUT";
/// Only these steps, in this order: `WorkersCome,Burst`.
const ONLY: &str = "CELLER_STORM_STEPS";

const KEEPERS: usize = 3;
/// They come at once, and go at once.
const MORE_KEEPERS: usize = 2;
/// How long a body takes: short, so that the store is what has to be fast.
const BODY: Duration = Duration::from_millis(50);
/// Of one lane between two submits.
const BREATH: Duration = Duration::from_millis(10);
/// Lanes make a break while so many runs wait. More than the workers do in a second.
const MOST_WAITING: usize = 4_000;
/// Runs of a burst that one submit brings.
const BLOCK: usize = 250;
/// How long everything stands still: longer than a keeper or a worker may be silent.
const FREEZE: Duration = Duration::from_millis(3_500);
/// How long the idle workers are watched.
const IDLE: Duration = Duration::from_secs(5);
const LOOKS: Duration = Duration::from_millis(200);
/// Numbers of runs that come in a burst; those of the lanes are smaller.
const OF_A_BURST: u32 = 1 << 30;

struct Size {
    machines: usize,
    /// Workers of one machine.
    crowd: usize,
    rounds: usize,
    lanes: usize,
    burst: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    /// From what there is to all workers at once.
    WorkersCome,
    /// Down to none, by a kill.
    WorkersDie,
    /// Down to none, told to stop.
    WorkersStop,
    /// Down to one machine, by a kill.
    OneMachineLeft,
    /// All come, and die before they have begun; four times.
    Flicker,
    /// Two more keepers at once, with empty folders.
    KeepersCome,
    /// Those go for good, and one of the others dies at the same moment.
    KeepersGo,
    /// The writer dies, and another machine with an empty disk takes its address.
    WriterReplaced,
    /// All keepers but one die at once.
    OneKeeperLeft,
    /// Keepers and workers stand still for longer than each of them may be silent.
    Freeze,
    /// Thousands of submits as fast as they are taken.
    Burst,
}

const STEPS: [Step; 11] = [
    Step::WorkersCome,
    Step::WorkersDie,
    Step::WorkersStop,
    Step::OneMachineLeft,
    Step::Flicker,
    Step::KeepersCome,
    Step::KeepersGo,
    Step::WriterReplaced,
    Step::OneKeeperLeft,
    Step::Freeze,
    Step::Burst,
];

/// A run that was submitted, and how long that took.
struct Asked {
    run: InvocationId,
    n: u32,
    at: i64,
    answered: i64,
}

/// A step as it went.
struct Played {
    step: Step,
    at: i64,
    /// Workers and keepers after it.
    workers: usize,
    keepers: usize,
    /// How long it took until all keepers had everything, for a step that has to wait
    /// for that before it may take one away.
    waited: Duration,
}

/// What the writer said at one moment.
#[derive(Clone, Copy)]
struct Look {
    at: i64,
    writer: bool,
    /// Keepers that do their part.
    well: usize,
    calls: u64,
    changes: u64,
    waiting: u64,
    /// Of all calls together, in microseconds: until every place had what they show.
    accept: u64,
    /// Of the log of this keeper, and how long they took together.
    flushes: u64,
    flush: u64,
}

struct Storm<'a> {
    processes: Processes,
    client: &'a Client,
    size: &'a Size,
    dice: StdRng,
    played: Vec<Played>,
    bursts: Vec<Asked>,
    next_of_a_burst: u32,
    /// Workers that were killed, stopped or stood still, and when that began.
    disturbed: HashMap<usize, i64>,
    /// How long told workers took to stop, the longest of each step.
    stops: Vec<Duration>,
}

impl Storm<'_> {
    fn pause(&mut self, from_ms: u64, to_ms: u64) {
        let ms = self.dice.random_range(from_ms..=to_ms);
        std::thread::sleep(Duration::from_millis(ms));
    }

    fn workers_come(&mut self) {
        while self.processes.workers.len() < self.size.machines {
            let machine = self.processes.machine(self.size.crowd, BODY);
            self.processes.workers.push(machine);
        }
    }

    /// Kill all machines but so many.
    fn workers_die(&mut self, left: usize) {
        let left = left.min(self.processes.workers.len());
        for (mut machine, number) in self.processes.workers.split_off(left) {
            self.disturbed.insert(number, now());
            machine.end();
        }
    }

    fn workers_stop(&mut self) {
        let mut machines = std::mem::take(&mut self.processes.workers);
        let numbers = machines.iter().map(|(_, number)| (*number, now()));
        self.disturbed.extend(numbers);
        let ends: Vec<_> = std::thread::scope(|scope| {
            let ends = machines
                .iter_mut()
                .map(|(machine, _)| scope.spawn(|| machine.ends(NOTHING_MOVES)));
            let ends: Vec<_> = ends.collect();
            ends.into_iter().map(|end| end.join().unwrap()).collect()
        });
        let took = ends.into_iter().map(|end| {
            let (took, end) = end.expect("workers that are told to stop end");
            // No code: it was told before it had begun to listen.
            assert!(end.success() || end.code().is_none(), "they ended: {end}");
            took
        });
        self.stops.extend(took.max());
    }

    /// The keeper that writes, as an index.
    fn writer(&self) -> usize {
        let mut writer = None;
        until("one keeper writes", || {
            let pages = self.processes.pages(self.client);
            let writes = pages.iter().filter(|page| page.role == KeeperRole::Writer);
            let newest = writes.max_by_key(|page| page.epoch);
            writer = newest.and_then(|page| {
                let mut keepers = self.processes.keepers.iter();
                keepers.position(|(_, address)| *address == page.address)
            });
            writer.is_some()
        });
        writer.unwrap()
    }

    fn folder_of(&self, keeper: usize) -> PathBuf {
        self.processes.folder.join(format!("keeper-{keeper}"))
    }

    fn keeper_starts(&mut self, n: usize) {
        let address = self.processes.keepers[n].1.clone();
        self.processes.keepers[n] = self.processes.keeper(n, &address);
    }

    fn keepers_come(&mut self) {
        for n in self.processes.keepers.len()..KEEPERS + MORE_KEEPERS {
            let keeper = self.processes.keeper(n, "127.0.0.1:0");
            self.processes.keepers.push(keeper);
        }
    }

    /// The last ones go with their folders, and one of the others dies with them.
    fn keepers_go(&mut self) {
        let dies = self.dice.random_range(0..KEEPERS);
        for n in KEEPERS..self.processes.keepers.len() {
            self.processes.keepers[n].0.end();
            std::fs::remove_dir_all(self.folder_of(n)).unwrap();
        }
        self.processes.keepers.truncate(KEEPERS);
        self.processes.keepers[dies].0.end();
        self.pause(0, 500);
        self.keeper_starts(dies);
    }

    fn writer_replaced(&mut self) {
        let writer = self.writer();
        self.processes.keepers[writer].0.end();
        std::fs::remove_dir_all(self.folder_of(writer)).unwrap();
        self.keeper_starts(writer);
    }

    fn one_keeper_left(&mut self) {
        let all = self.processes.keepers.len();
        let left = self.dice.random_range(0..all);
        for n in (0..all).filter(|n| *n != left) {
            self.processes.keepers[n].0.end();
        }
        self.pause(0, 2_500);
        for n in (0..all).filter(|n| *n != left) {
            self.keeper_starts(n);
        }
    }

    fn freeze(&mut self) {
        let numbers = self.processes.workers.iter();
        let numbers = numbers.map(|(_, number)| (*number, now()));
        self.disturbed.extend(numbers.collect::<Vec<_>>());
        let keepers = self.processes.keepers.iter().map(|(one, _)| one);
        let machines = self.processes.workers.iter().map(|(one, _)| one);
        let held: Vec<_> = keepers.chain(machines).map(Program::held).collect();
        std::thread::sleep(FREEZE);
        drop(held);
    }

    fn burst(&mut self) {
        let first = self.next_of_a_burst;
        let blocks = self.size.burst.div_ceil(BLOCK);
        self.next_of_a_burst += u32::try_from(blocks * BLOCK).unwrap();
        let client = self.client;
        let blocks = (first..self.next_of_a_burst).step_by(BLOCK);
        let asked = std::thread::scope(|scope| {
            let blocks = blocks.map(|first| scope.spawn(move || client.submit_a_block(first)));
            let blocks: Vec<_> = blocks.collect();
            let answers = blocks.into_iter().map(|block| block.join().unwrap());
            answers.flatten().collect::<Vec<_>>()
        });
        self.bursts.extend(asked);
    }

    fn step(&mut self, step: Step) {
        self.processes.note(&format!("{step:?}"));
        let at = now();
        // Not before the others have everything: the only place that has the newest
        // answers may not go for good.
        let takes_a_folder = matches!(step, Step::KeepersGo | Step::WriterReplaced);
        let waited = takes_a_folder.then(|| self.until_whole());
        match step {
            Step::WorkersCome => self.workers_come(),
            Step::WorkersDie => self.workers_die(0),
            Step::WorkersStop => self.workers_stop(),
            Step::OneMachineLeft => self.workers_die(1),
            Step::Flicker => {
                for _ in 0..4 {
                    self.workers_die(0);
                    self.workers_come();
                    self.pause(20, 600);
                }
            }
            Step::KeepersCome => self.keepers_come(),
            Step::KeepersGo => self.keepers_go(),
            Step::WriterReplaced => self.writer_replaced(),
            Step::OneKeeperLeft => self.one_keeper_left(),
            Step::Freeze => self.freeze(),
            Step::Burst => self.burst(),
        }
        self.played.push(Played {
            step,
            at,
            workers: self.processes.workers.len() * self.size.crowd,
            keepers: self.processes.keepers.len(),
            waited: waited.unwrap_or_default(),
        });
    }

    fn until_whole(&self) -> Duration {
        let began = Instant::now();
        self.processes.until_whole(self.client);
        began.elapsed()
    }

    fn round(&mut self) {
        if let Ok(names) = std::env::var(ONLY) {
            for name in names.split(',') {
                let step = STEPS.iter().find(|step| format!("{step:?}") == name);
                self.step(*step.unwrap_or_else(|| panic!("{ONLY}: there is no {name}")));
                self.pause(0, 1_500);
            }
            return;
        }
        let mut steps = STEPS;
        steps.shuffle(&mut self.dice);
        for step in steps {
            // After some steps nobody works any more: half of the time that stays so
            // for the next one.
            if self.processes.workers.is_empty() && self.dice.random_bool(0.5) {
                self.step(Step::WorkersCome);
                self.pause(0, 1_500);
            }
            self.step(step);
            self.pause(0, 1_500);
        }
    }
}

impl Client {
    /// Submit one run after the other until it is over.
    fn submit_on(&self, lane: u32, lanes: usize, stop: &AtomicBool) -> Vec<Asked> {
        let task = DoubleTask::new();
        let mut asked = Vec::new();
        for n in (lane..).step_by(lanes) {
            // Not at each turn: this asks the store too.
            while asked.len() % 20 == 0
                && !stop.load(Ordering::Relaxed)
                && self.queued() > MOST_WAITING
            {
                std::thread::sleep(PAUSE);
            }
            if stop.load(Ordering::Relaxed) {
                break;
            }
            let (run, at) = (InvocationId::new(), now());
            let submit = self
                .app
                .submit_call_with_id(run.clone(), &task, DoubleParams { n }, None);
            self.wait(submit)
                .unwrap_or_else(|error| panic!("a submit fails: {error}"));
            asked.push(Asked {
                run,
                n,
                at,
                answered: now(),
            });
            std::thread::sleep(BREATH);
        }
        asked
    }

    fn submit_a_block(&self, first: u32) -> Vec<Asked> {
        let numbers = first..first + u32::try_from(BLOCK).unwrap();
        let params = numbers.clone().map(|n| DoubleParams { n }).collect();
        let at = now();
        let handles = self.wait(self.app.submit_many_calls(&DoubleTask::new(), params));
        let handles = handles.unwrap_or_else(|error| panic!("a block fails: {error}"));
        let answered = now();
        assert_eq!(handles.len(), BLOCK);
        let asked = handles.iter().zip(numbers).map(|(handle, n)| Asked {
            run: handle.invocation_id().clone(),
            n,
            at,
            answered,
        });
        asked.collect()
    }

    /// Look at the store until it is over, from the addresses of the beginning.
    fn watch(&self, address: &str, stop: &AtomicBool) -> Vec<Look> {
        let mut looks = Vec::new();
        while !stop.load(Ordering::Relaxed) {
            let pages = self.wait(keeper_status(address, None)).unwrap_or_default();
            looks.push(look(&pages));
            std::thread::sleep(LOOKS);
        }
        looks
    }

    /// The token of the result of each run. Several at a time: there are thousands.
    fn check_all<'a>(
        &self,
        asked: &'a [Asked],
        starts: &HashMap<&str, &Start>,
    ) -> HashMap<&'a InvocationId, String> {
        std::thread::scope(|scope| {
            let parts = asked.chunks(asked.len().div_ceil(16).max(1)).map(|part| {
                scope.spawn(move || {
                    let checked = part
                        .iter()
                        .map(|one| (&one.run, self.check(&one.run, one.n, starts)));
                    checked.collect::<Vec<_>>()
                })
            });
            let parts: Vec<_> = parts.collect();
            let checked = parts.into_iter().map(|part| part.join().unwrap());
            checked.flatten().collect()
        })
    }
}

fn look(pages: &[KeeperStatus]) -> Look {
    let writes = |page: &&KeeperStatus| page.role == KeeperRole::Writer;
    let writer = pages.iter().filter(writes).max_by_key(|page| page.epoch);
    let accept = |page: &KeeperStatus| {
        let mut stages = page.flow.stages.iter();
        stages
            .find(|one| one.stage == "accept")
            .map_or(0, |one| one.micros)
    };
    Look {
        at: now(),
        writer: writer.is_some(),
        well: pages.iter().filter(|page| page.takes_part()).count(),
        calls: writer.map_or(0, |page| page.store.calls_answered),
        changes: writer.map_or(0, |page| page.store.position),
        waiting: writer.map_or(0, |page| page.store.calls_waiting),
        accept: writer.map_or(0, accept),
        flushes: writer.map_or(0, |page| page.store.flushes),
        flush: writer.map_or(0, |page| page.store.flush_micros),
    }
}

/// Processor time and memory of a process, as `ps` says it: seconds and MiB.
fn cost_of(program: &Program) -> (f64, f64) {
    let ps = std::process::Command::new("ps")
        .args(["-o", "time=,rss=", "-p", &program.id().to_string()])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&ps.stdout).into_owned();
    let mut words = text.split_whitespace();
    let time = words.next().unwrap_or("0").split([':', '-']);
    let seconds = time.fold(0.0, |sum, part| {
        sum * 60.0 + part.parse::<f64>().unwrap_or(0.0)
    });
    let kib = words.next().and_then(|word| word.parse::<f64>().ok());
    (seconds, kib.unwrap_or(0.0) / 1024.0)
}

fn seconds(from: i64, to: i64) -> f64 {
    #[allow(clippy::cast_precision_loss)]
    let micros = (to - from) as f64;
    micros / 1e6
}

fn storm(size: &Size, seed: u64) {
    let _playing = Playing { name: SEED, seed };
    let most = size.machines * size.crowd;
    let folder = tempfile::TempDir::new().unwrap();
    println!(
        "{SEED}={seed}, {most} workers, {} rounds, in {}",
        size.rounds,
        folder.path().display()
    );
    // Ended before the folder is removed.
    // All keepers share one disk. With a file for every few runs of so many workers it has no
    // time left, and a new keeper never comes as far as the writer.
    let times = if most > 40 { 40 } else { 1 };
    let processes = Processes::only_keepers(folder.path(), KEEPERS, times);
    let address = processes.address();
    let client = Client::new(folder.path(), &address);
    let mut storm = Storm {
        processes,
        client: &client,
        size,
        dice: StdRng::seed_from_u64(seed),
        played: Vec::new(),
        bursts: Vec::new(),
        next_of_a_burst: OF_A_BURST,
        disturbed: HashMap::new(),
        stops: Vec::new(),
    };

    let (stop, quiet) = (AtomicBool::new(false), AtomicBool::new(false));
    let (mut asked, looks, calm, idle) = std::thread::scope(|scope| {
        let _quiet = AtTheEnd(&quiet);
        let watch = scope.spawn(|| client.watch(&address, &quiet));
        let lanes: Vec<_> = (0..size.lanes)
            .map(|lane| {
                let (client, stop, lane) = (&client, &stop, u32::try_from(lane).unwrap());
                scope.spawn(move || client.submit_on(lane, size.lanes, stop))
            })
            .collect();
        let over = AtTheEnd(&stop);
        for _ in 0..size.rounds {
            storm.round();
        }
        drop(over);
        let asked = lanes.into_iter().flat_map(|lane| lane.join().unwrap());
        let asked: Vec<Asked> = asked.collect();
        storm.workers_come();
        let last = now();
        client.until_no_run_is_open();
        storm.until_whole();
        let calm = seconds(last, now());
        let idle = storm.idle();
        quiet.store(true, Ordering::Relaxed);
        (asked, watch.join().unwrap(), calm, idle)
    });
    asked.append(&mut storm.bursts);
    asked.sort_by_key(|one| one.at);

    let (starts, ends) = client.bodies();
    let results = client.check_all(&asked, &by_token(&starts));
    storm.workers_stop();
    let report = Report {
        seed,
        most,
        asked: &asked,
        starts: &starts,
        ends: &ends,
        looks: &looks,
        calm,
        idle,
        repeated: repeated(&starts, &ends, &results, &storm.disturbed),
        storm: &storm,
    };
    report.print();

    let keepers = storm.processes.keepers.len();
    drop(storm);
    for n in 0..keepers {
        let stopped = Stopped::open(&folder.path().join(format!("keeper-{n}")));
        let checked = verify(&stopped.unwrap());
        assert!(checked.is_whole(), "keeper {n}: {:?}", checked.faults);
    }
}

/// Bodies that ran more than once.
#[derive(Default)]
struct Repeated {
    runs: usize,
    /// The body came to its end, for nothing, in a worker that nobody had touched.
    for_nothing: usize,
    /// Two bodies of one run at the same time, both in workers that nobody had touched.
    at_once: usize,
}

fn repeated(
    starts: &[Start],
    ends: &HashMap<String, i64>,
    results: &HashMap<&InvocationId, String>,
    disturbed: &HashMap<usize, i64>,
) -> Repeated {
    let mut of_run: HashMap<&InvocationId, Vec<&Start>> = HashMap::new();
    for start in starts {
        of_run.entry(&start.run).or_default().push(start);
    }
    // Two seconds later it was still untouched: a result has long been published then.
    let untouched = |start: &Start, end: i64| {
        let machine = start.token.split('-').next().unwrap();
        let at = disturbed.get(&machine.parse().unwrap());
        at.is_none_or(|at| *at > end + 2_000_000)
    };
    let mut found = Repeated::default();
    for (run, starts) in of_run.iter_mut().filter(|(_, starts)| starts.len() > 1) {
        found.runs += 1;
        starts.sort_by_key(|start| start.at);
        let whole = |start: &&&Start| {
            let end = ends.get(&start.token);
            end.is_some_and(|end| untouched(start, *end))
        };
        let result = results.get(*run);
        let vain = |start: &&&Start| Some(&start.token) != result;
        found.for_nothing += starts.iter().filter(whole).filter(vain).count();
        let at_once = starts
            .windows(2)
            .filter(|two| whole(&&two[0]) && whole(&&two[1]) && two[1].at < ends[&two[0].token]);
        found.at_once += at_once.count();
    }
    found
}

/// What all workers cost while there is nothing to do, per second.
#[derive(Clone, Copy)]
struct Idle {
    calls: f64,
    changes: f64,
    /// Of the keeper that writes: seconds of a processor per second, and MiB.
    processor: f64,
    memory: f64,
}

impl Storm<'_> {
    fn idle(&self) -> Idle {
        std::thread::sleep(Duration::from_secs(1));
        let writer = self.writer();
        let look = || {
            let pages = self.processes.pages(self.client);
            (look(&pages), cost_of(&self.processes.keepers[writer].0))
        };
        let (before, (used, _)) = look();
        std::thread::sleep(IDLE);
        let (after, (used_then, memory)) = look();
        let took = seconds(before.at, after.at);
        #[allow(clippy::cast_precision_loss)]
        let per_second = |from: u64, to: u64| to.saturating_sub(from) as f64 / took;
        Idle {
            calls: per_second(before.calls, after.calls),
            changes: per_second(before.changes, after.changes),
            processor: (used_then - used) / took,
            memory,
        }
    }
}

struct Report<'a> {
    seed: u64,
    most: usize,
    asked: &'a [Asked],
    starts: &'a [Start],
    ends: &'a HashMap<String, i64>,
    looks: &'a [Look],
    calm: f64,
    idle: Idle,
    repeated: Repeated,
    storm: &'a Storm<'a>,
}

impl Report<'_> {
    /// The longest time without an answer to any submit, of those that waited in it.
    fn longest_silence(&self, from: i64, to: i64) -> f64 {
        let mut answers: Vec<i64> = self.asked.iter().map(|one| one.answered).collect();
        answers.sort_unstable();
        let inside = answers.iter().filter(|at| (from..to).contains(at));
        let mut last = from;
        let mut longest = 0.0_f64;
        for at in inside.chain([&to]) {
            longest = longest.max(seconds(last, *at));
            last = *at;
        }
        longest
    }

    fn print(&self) {
        let played = &self.storm.played;
        let mut starts: Vec<i64> = self.starts.iter().map(|start| start.at).collect();
        starts.sort_unstable();
        let over = self.asked.last().map_or(0, |one| one.at);
        println!(
            "{:<16}{:>8}{:>9}{:>9}{:>10}{:>12}{:>12}{:>10}{:>10}",
            "step",
            "at, s",
            "workers",
            "keepers",
            "submits",
            "silent, s",
            "slowest, s",
            "body, s",
            "bodies"
        );
        let mut steps = Vec::new();
        for (nth, one) in played.iter().enumerate() {
            let next = played.get(nth + 1).map_or(over, |next| next.at);
            let inside = |at: i64| (one.at..next).contains(&at);
            let asked = self.asked.iter().filter(|asked| inside(asked.at));
            let slowest = asked.clone().map(|one| seconds(one.at, one.answered));
            let slowest = slowest.fold(0.0, f64::max);
            let first = starts.iter().find(|at| **at >= one.at);
            let row = json!({
                "step": format!("{:?}", one.step),
                "at_s": seconds(played[0].at, one.at),
                "workers": one.workers,
                "keepers": one.keepers,
                "submits": asked.count(),
                "silent_s": self.longest_silence(one.at, next),
                "slowest_submit_s": slowest,
                "first_body_after_s": first.map(|at| seconds(one.at, *at)),
                "bodies": starts.iter().filter(|at| inside(**at)).count(),
                "waited_until_whole_s": one.waited.as_secs_f64(),
            });
            let number = |name: &str| row[name].as_f64().unwrap_or(f64::NAN);
            println!(
                "{:<16}{:>8.1}{:>9}{:>9}{:>10}{:>12.2}{:>12.2}{:>10.2}{:>10}",
                row["step"].as_str().unwrap(),
                number("at_s"),
                number("workers"),
                number("keepers"),
                number("submits"),
                number("silent_s"),
                number("slowest_submit_s"),
                number("first_body_after_s"),
                number("bodies")
            );
            steps.push(row);
        }

        let rate = |of: fn(&Look) -> u64| {
            let two = self.looks.windows(2);
            let rates = two.filter(|two| two[0].writer && two[1].writer).map(|two| {
                #[allow(clippy::cast_precision_loss)]
                let more = of(&two[1]).saturating_sub(of(&two[0])) as f64;
                more / seconds(two[0].at, two[1].at)
            });
            rates.fold(0.0, f64::max)
        };
        // Over all moments in which the same keeper wrote before and after.
        let mean = |of: fn(&Look) -> u64, per: fn(&Look) -> u64| {
            let (mut sum, mut number) = (0, 0);
            for two in self.looks.windows(2) {
                if two[0].writer && of(&two[1]) >= of(&two[0]) && per(&two[1]) >= per(&two[0]) {
                    sum += of(&two[1]) - of(&two[0]);
                    number += per(&two[1]) - per(&two[0]);
                }
            }
            #[allow(clippy::cast_precision_loss)]
            let mean = sum as f64 / number.max(1) as f64;
            mean
        };
        let stops = self.storm.stops.iter().map(Duration::as_secs_f64);
        let stops: Vec<f64> = stops.collect();
        let sum = json!({
            "seed": self.seed,
            "workers": self.most,
            "submits": self.asked.len(),
            "starts": self.starts.len(),
            "ends": self.ends.len(),
            "runs_started_again": self.repeated.runs,
            "bodies_for_nothing": self.repeated.for_nothing,
            "bodies_at_once": self.repeated.at_once,
            "most_calls_per_s": rate(|look| look.calls),
            "most_changes_per_s": rate(|look| look.changes),
            "most_calls_waiting": self.looks.iter().map(|look| look.waiting).max(),
            "until_calm_s": self.calm,
            "ms_until_accepted": mean(|look| look.accept, |look| look.calls) / 1e3,
            "ms_of_a_flush": mean(|look| look.flush, |look| look.flushes) / 1e3,
            "calls_per_change": mean(|look| look.calls, |look| look.changes),
            "stops_s": stops,
            "idle_calls_per_s": self.idle.calls,
            "idle_changes_per_s": self.idle.changes,
            "idle_processor": self.idle.processor,
            "keeper_memory_mib": self.idle.memory,
        });
        println!("{sum}");
        if let Ok(out) = std::env::var(OUT) {
            let looks = self.looks.iter().map(|look| {
                json!([
                    look.at,
                    look.writer,
                    look.well,
                    look.calls,
                    look.changes,
                    look.waiting
                ])
            });
            let submits = self.asked.iter().map(|one| json!([one.at, one.answered]));
            let all = json!({
                "sum": sum,
                "steps": steps,
                "began": played[0].at,
                "looks": looks.collect::<Vec<_>>(),
                "submits": submits.collect::<Vec<_>>(),
                "bodies": starts,
            });
            std::fs::write(out, all.to_string()).unwrap();
        }
    }
}

/// Fails if a run is lost or published twice when workers and keepers come and go in
/// big steps, or if the store does not come to rest after it.
#[test]
fn celler_no_run_is_lost_in_a_storm_of_workers_and_keepers() {
    let size = Size {
        machines: 4,
        crowd: 10,
        rounds: 1,
        lanes: 8,
        burst: 1_000,
    };
    storm(&size, *seeds(SEED).last().unwrap());
}

#[test]
#[ignore = "long: CELLER_STORM_WORKERS and CELLER_STORM_ROUNDS"]
fn celler_no_run_is_lost_in_a_storm_long() {
    let workers = setting(MOST_WORKERS).unwrap_or(300);
    let rounds = setting(ROUNDS).unwrap_or(3);
    let crowd = 25;
    let size = Size {
        machines: usize::try_from(workers).unwrap().div_ceil(crowd),
        crowd,
        rounds: usize::try_from(rounds).unwrap(),
        lanes: 32,
        burst: 5_000,
    };
    storm(&size, *seeds(SEED).last().unwrap());
}
