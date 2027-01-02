//! Who waits, who wakes, and how many calls it takes.

use rustvello_core::broker::WorkWants;
use tokio::task::{yield_now, JoinHandle};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::rows::NameKind;

fn queues(names: &[&str]) -> Vec<String> {
    names.iter().map(|&name| name.to_owned()).collect()
}

/// A run without limits costs three calls, and an idle worker one in ten seconds,
/// however many workers there are.
#[tokio::test(start_paused = true)]
async fn a_run_costs_three_calls_and_forty_idle_workers_nearly_none() {
    let shop = shop();
    let id = shop.submit(submission(1, "pay")).await;
    shop.store.take_asked();
    let delivery = shop.next().await.unwrap();
    let trace = TraceContextCarrier::default();
    let entry = delivery.entry.unwrap();
    let publication = &shop.publication;
    let begun = publication
        .claim_and_begin(&id, &worker(0), entry, 0, &trace)
        .await;
    assert!(begun.unwrap().is_some());
    let success = PublicationChange::Success("1".into());
    shop.change(&id, &worker(0), success).await.unwrap();
    let asked = shop.store.take_asked();
    assert_eq!(asked, ["DeliverNext", "ClaimAndBegin", "Change"]);

    let idle: Vec<JoinHandle<Delivery>> = (0..40)
        .map(|_| {
            let broker = CellerBroker::new(shop.link.clone());
            tokio::spawn(async move {
                let (queues, cancel) = (queues(&["main"]), CancellationToken::new());
                let wants = WorkWants {
                    language: TaskLanguage::Rust,
                    queues: &queues,
                };
                loop {
                    let next = broker.next_delivery(wants.language, &queues).await;
                    if let Some(delivery) = next.unwrap() {
                        return delivery;
                    }
                    assert!(broker.wait_for_work(&wants, &cancel).await);
                }
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_secs(59)).await;
    let asked = shop.store.take_asked().len();
    assert!((40..=240).contains(&asked), "{asked} calls in a minute");

    // One new run wakes one of them.
    let id = shop.submit(submission(2, "pay")).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(shop.store.take_asked(), ["Submit", "DeliverNext"]);
    let mut found = Vec::new();
    for worker in idle {
        if worker.is_finished() {
            found.push(worker.await.unwrap().invocation_id);
        } else {
            worker.abort();
        }
    }
    assert_eq!(found, [id]);
}

#[tokio::test(start_paused = true)]
async fn who_waits_for_the_end_of_a_run_hears_of_it_at_once() {
    let shop = shop();
    for n in 0..3 {
        let id = shop.submit(submission(n, "pay")).await;
        shop.start(&id, &worker(0)).await;
    }
    let (minute, control) = (Duration::from_secs(60), &shop.control);
    let waited = async |ids: &[InvocationId]| {
        let began = tokio::time::Instant::now();
        control.wait_for_end(ids, minute).await.unwrap();
        began.elapsed()
    };
    let end = async |n: usize| {
        yield_now().await;
        let success = PublicationChange::Success("1".into());
        shop.change(&run_id(n), &worker(0), success).await.unwrap();
    };
    let (both, unknown) = ([0, 1].map(run_id), [0, 9].map(run_id));
    let (time, ()) = tokio::join!(waited(&both[..]), end(1));
    assert_eq!(time, Duration::ZERO);
    // It ended before, or nobody knows it.
    assert_eq!(waited(&both[..]).await, Duration::ZERO);
    assert_eq!(waited(&unknown[..]).await, Duration::ZERO);
    // The end of another run is none of its business.
    let (time, ()) = tokio::join!(waited(&both[..1]), end(2));
    assert!(time >= minute, "{time:?}");
}

// ---------------------------------------------------------------------------
// Workers that sleep, wake and vanish
// ---------------------------------------------------------------------------

/// Nobody in these tests wakes because its time is over.
const HOUR: Duration = Duration::from_secs(3_600);
const QUEUES: [&str; 3] = ["a", "b", "c"];

struct Night {
    shop: Shop,
    dice: Dice,
    submitted: usize,
    /// The queues of the workers that look next.
    awake: Vec<Vec<String>>,
    asleep: Vec<(Vec<String>, JoinHandle<()>)>,
    /// Those that come back later.
    gone: Vec<Vec<String>>,
}

impl Night {
    fn new(seed: u64) -> Self {
        let shop = shop();
        shop.store.audits.store(false, Ordering::Relaxed);
        let kinds: [&[&str]; 5] = [&["a"], &["a", "b"], &["b", "c"], &["c", "a"], &["b"]];
        Self {
            shop,
            dice: Dice(seed),
            submitted: 0,
            awake: kinds.iter().cycle().take(8).map(|of| queues(of)).collect(),
            asleep: Vec::new(),
            gone: Vec::new(),
        }
    }

    /// One new run in a queue, ready at once or after `delay` seconds.
    async fn submit(&mut self, queue: &str, delay: u64) {
        let id = run_id(self.submitted);
        self.submitted += 1;
        let delay = Duration::from_secs(delay);
        let broker = &self.shop.broker;
        let queued = broker.route_invocation_after(&id, None, queue, 0.0, delay);
        queued.await.unwrap();
    }

    /// Everybody does what it can do now; who woke is awake.
    async fn turn(&mut self) {
        for _ in 0..3 {
            yield_now().await;
        }
        let all = std::mem::take(&mut self.asleep);
        for (queues, wait) in all {
            if wait.is_finished() {
                self.awake.push(queues);
            } else {
                self.asleep.push((queues, wait));
            }
        }
    }

    /// A worker looks into its queues, and goes to sleep when it finds nothing.
    /// Some die with the run they got when `may_die`.
    async fn look(&mut self, may_die: bool) {
        if self.awake.is_empty() {
            return;
        }
        let n = self.dice.next(self.awake.len());
        let queues = self.awake.swap_remove(n);
        let seen = self.shop.store.work_seen();
        let broker = &self.shop.broker;
        let next = broker.next_delivery(TaskLanguage::Rust, &queues).await;
        if let Some(delivery) = next.unwrap() {
            if may_die && self.dice.next(4) == 0 {
                self.gone.push(queues);
                return;
            }
            let (id, entry) = (delivery.invocation_id, delivery.entry.unwrap());
            broker.settle(&id, entry).await.unwrap();
            self.awake.push(queues);
            return;
        }
        if may_die && self.dice.next(3) == 0 {
            // Work comes between the look and the sleep.
            let queue = QUEUES[self.dice.next(3)];
            self.submit(queue, 0).await;
        }
        let wants = Wants {
            app: Arc::from("app"),
            language: Some(TaskLanguage::Rust),
            queues: queues.clone(),
            runs: Vec::new(),
        };
        let store = Arc::clone(&self.shop.store);
        let wait = tokio::spawn(async move { store.wait(seen, &wants, HOUR).await });
        self.asleep.push((queues, wait));
        self.turn().await;
    }

    /// A worker vanishes in its sleep, sometimes right after it was woken for a run.
    async fn vanish(&mut self) {
        if self.asleep.is_empty() {
            return;
        }
        let n = self.dice.next(self.asleep.len());
        if self.dice.next(2) == 0 {
            let queue = self.asleep[n].0[0].clone();
            self.submit(&queue, 0).await;
        }
        let (queues, wait) = self.asleep.swap_remove(n);
        wait.abort();
        let _ = wait.await;
        self.gone.push(queues);
        self.turn().await;
    }

    fn sleepers(&self) -> [usize; 3] {
        QUEUES.map(|queue| {
            let all = self.asleep.iter();
            all.filter(|(queues, _)| queues.iter().any(|of| of == queue))
                .count()
        })
    }

    /// After a tick somebody is awake for every run that is ready, or nobody of its
    /// queue sleeps.
    async fn tick(&mut self) {
        self.turn().await;
        let before = self.sleepers();
        self.shop.store.tick();
        let ready = self.shop.store.look(|app| {
            QUEUES.map(|queue| {
                let queue = app.sym(NameKind::Queue, queue);
                queue.map_or(0, |queue| app.index().queue.count_ready(queue, 0, 100))
            })
        });
        self.turn().await;
        let after = self.sleepers();
        for n in [0, 1, 2] {
            let woken = before[n] - after[n];
            let runs = ready[n].min(before[n]);
            assert!(woken >= runs, "{woken} woke for {runs} runs in {n}");
        }
    }

    /// One new run wakes one of those who sleep in its queue, and nobody else.
    async fn wake_one(&mut self) {
        // What is due already has its own signal.
        self.tick().await;
        let n = self.dice.next(3);
        let (before, all) = (self.sleepers()[n], self.asleep.len());
        self.submit(QUEUES[n], 0).await;
        self.turn().await;
        assert_eq!(all - self.asleep.len(), before.min(1));
    }

    async fn step(&mut self) {
        match self.dice.next(12) {
            0 | 1 => self.wake_one().await,
            2 => {
                let (queue, delay) = (QUEUES[self.dice.next(3)], self.dice.next(90));
                self.submit(queue, delay as u64).await;
                self.turn().await;
            }
            3..=6 => self.look(true).await,
            7 => self.vanish().await,
            8 => self.awake.extend(self.gone.pop()),
            9 => self.tick().await,
            _ => self.shop.store.pass(self.dice.next(20) as i64),
        }
    }

    fn left(&self) -> usize {
        self.shop.store.look(App::len::<Entry>)
    }
}

async fn night(seed: u64, steps: usize) {
    let mut night = Night::new(seed);
    night.submit("a", 0).await;
    for _ in 0..steps {
        night.step().await;
    }
    // Everybody comes back. Only wakes bring them to the runs that are left.
    let gone = std::mem::take(&mut night.gone);
    night.awake.extend(gone);
    let mut seconds = 0;
    while night.left() > 0 {
        seconds += 1;
        assert!(seconds < 200, "seed {seed}: {} runs wait", night.left());
        while !night.awake.is_empty() {
            night.look(false).await;
        }
        night.shop.store.pass(1);
        night.tick().await;
    }
    check(&night.shop.store.engine().state);
}

#[test]
fn no_run_waits_while_a_worker_of_its_queue_sleeps() {
    in_threads(&seeds::and_new(1..=20), |seed| night(seed, 200));
}
