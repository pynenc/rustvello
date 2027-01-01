//! Statuses, places and lines are kept here, and the queue is in another system: the
//! single calls that take the place of one step then, with workers that die between
//! them.

use rustvello_core::orchestrator::PLACE_GRACE;
use rustvello_core::rate::{RateAnswer, RateCall};
use rustvello_test_suite::whole::WholeControl;

use super::*;
use crate::calls::broker::{entries_of, micros};
use crate::rows::queue::Shown;

struct Elsewhere {
    shop: Shop,
    dice: Dice,
    submitted: usize,
    /// The other queue: a run, and from which wall time it is handed out. It hands
    /// out again what nobody settled.
    queue: Vec<(InvocationId, i64)>,
    running: Vec<(InvocationId, RunnerId)>,
    ended: HashSet<InvocationId>,
}

fn name_of(id: &InvocationId) -> &'static str {
    ["plain", "rated", "limited"][kind_of(id)]
}

impl Elsewhere {
    fn new(seed: u64) -> Self {
        let shop = shop();
        shop.store.audits.store(false, Ordering::Relaxed);
        Self {
            shop,
            dice: Dice(seed),
            submitted: 0,
            queue: Vec::new(),
            running: Vec::new(),
            ended: HashSet::new(),
        }
    }

    fn wall(&self) -> i64 {
        self.shop.store.wall.load(Ordering::Relaxed)
    }

    fn dies(&mut self) -> bool {
        self.dice.next(10) == 0
    }

    fn queue_calls(&mut self, calls: Vec<RateCall>) {
        for call in calls {
            let due = self.wall() + micros(call.delay);
            self.queue.push((call.invocation_id, due));
        }
    }

    async fn set(&self, id: &InvocationId, status: InvocationStatus, worker: &RunnerId) -> bool {
        let control = &self.shop.control;
        match control
            .set_invocation_status(id, status, Some(worker))
            .await
        {
            Ok(_) => true,
            Err(
                RustvelloError::OwnershipViolation { .. }
                | RustvelloError::InvalidStatusTransition { .. },
            ) => false,
            Err(error) => panic!("{error}"),
        }
    }

    async fn submit(&mut self) {
        let id = run_id(self.submitted);
        self.submitted += 1;
        let call = CallDTO::new(task(name_of(&id)), SerializedArguments::new());
        self.shop
            .control
            .register_invocation_with_id(&id, &call, Some(&worker(9)))
            .await
            .unwrap();
        if kind_of(&id) == 1 {
            let rate = rate(customer_of(&id), "1/s");
            let calls = self.shop.rates.join_line(&id, &rate).await.unwrap();
            self.queue_calls(calls);
        } else {
            self.queue.push((id, 0));
        }
    }

    async fn work(&mut self) {
        let worker = worker(self.dice.next(3));
        let control = &self.shop.control;
        control.register_heartbeat(&worker, true).await.unwrap();
        let now = self.wall();
        let is_due = |(_, due): &(InvocationId, i64)| *due <= now;
        let Some(at) = self.queue.iter().position(is_due) else {
            return;
        };
        let (id, due) = self.queue.remove(at);
        if self.dies() {
            return self.queue.push((id, due));
        }
        if !self.shop.status(&id).await.is_available_for_run() {
            // An entry that is left over.
            return;
        }
        if kind_of(&id) == 2 {
            if !self.get_place(&id).await {
                return self.park(&id, &worker).await;
            }
            if self.dies() {
                return self.queue.push((id, due));
            }
        }
        if kind_of(&id) == 1 {
            let rate = rate(customer_of(&id), "1/s");
            match self.shop.rates.take_start(&id, &rate).await.unwrap() {
                RateAnswer::Wait { calls } => return self.queue_calls(calls),
                RateAnswer::Start { calls, .. } => self.queue_calls(calls),
            }
            if self.dies() {
                return self.queue.push((id, due));
            }
        }
        assert!(self.set(&id, InvocationStatus::Pending, &worker).await);
        if self.dies() {
            return;
        }
        assert!(self.set(&id, InvocationStatus::Running, &worker).await);
        self.running.push((id, worker));
    }

    async fn get_place(&self, id: &InvocationId) -> bool {
        let (task, arguments) = (task("limited"), arguments(customer_of(id)));
        self.shop
            .control
            .try_acquire_concurrency_slot(id, &task, &one_place(), Some(&arguments))
            .await
            .unwrap()
    }

    async fn park(&mut self, id: &InvocationId, worker: &RunnerId) {
        let waits = InvocationStatus::ConcurrencyControlled;
        assert!(self.set(id, waits, worker).await);
        let (task, arguments) = (task("limited"), arguments(customer_of(id)));
        let parked = ParkedInvocation::new(id.clone(), task, Some(&arguments), 1, "main", 0.0);
        self.shop.control.park_invocation(&parked).await.unwrap();
        self.wake_parked().await;
    }

    async fn wake_parked(&mut self) {
        let keys = self.shop.control.get_parked_keys(None).await.unwrap();
        for (task, key) in keys {
            let woken = self.shop.control.wake_next_parked(&task, &key).await;
            if let Some(parked) = woken.unwrap() {
                self.reroute(parked.invocation_id).await;
            }
        }
    }

    async fn reroute(&mut self, id: InvocationId) {
        assert!(self.set(&id, InvocationStatus::Rerouted, &worker(8)).await);
        self.queue.push((id, 0));
    }

    async fn end(&mut self, always_well: bool) {
        if self.running.is_empty() {
            return;
        }
        let n = self.dice.next(self.running.len());
        let (id, worker) = self.running.swap_remove(n);
        let is_retry = !always_well && self.dice.next(3) == 0;
        let status = if is_retry {
            InvocationStatus::Retry
        } else {
            InvocationStatus::Success
        };
        if !self.set(&id, status, &worker).await {
            return;
        }
        self.give_back(&id).await;
        if is_retry {
            self.queue.push((id, 0));
        } else {
            assert!(self.ended.insert(id));
        }
    }

    async fn give_back(&mut self, id: &InvocationId) {
        let control = &self.shop.control;
        control.remove_from_concurrency_index(id).await.unwrap();
        self.wake_parked().await;
    }

    async fn maintain(&mut self) {
        let control = &self.shop.control;
        let pending = control.get_stale_pending_invocations(30).await.unwrap();
        let running = control.get_stale_running_invocations(30).await.unwrap();
        let ways = [
            (pending, InvocationStatus::PendingRecovery),
            (running, InvocationStatus::RunningRecovery),
        ];
        for (runs, status) in ways {
            for id in runs {
                assert!(self.set(&id, status, &worker(8)).await);
                self.give_back(&id).await;
                self.reroute(id).await;
            }
        }
        for key in self.shop.rates.lines(None, 100).await.unwrap() {
            let policy = rate(0, "1/s").policy;
            let calls = self.shop.rates.repair_line(&key, Some(policy)).await;
            self.queue_calls(calls.unwrap());
        }
        let released = self
            .shop
            .control
            .release_stale_places(PLACE_GRACE, 100)
            .await;
        released.unwrap();
        self.wake_parked().await;
    }

    async fn step(&mut self) {
        match self.dice.next(12) {
            0 | 1 => self.submit().await,
            2..=6 => self.work().await,
            7 | 8 => self.end(false).await,
            9 => self.maintain().await,
            _ => self.shop.store.pass(self.dice.next(25) as i64),
        }
        self.nothing_is_lost();
    }

    /// Who may run is in the other queue or waits in a line here.
    fn nothing_is_lost(&self) {
        let queued: HashSet<_> = self.queue.iter().map(|(id, _)| id.clone()).collect();
        self.shop.store.look(|app| {
            for stat in app.all::<Stat>() {
                let status = stat.status.status();
                let entries = entries_of(app, &stat.id);
                assert!(entries.iter().all(|entry| entry.shown == Shown::Elsewhere));
                let lines = entries.iter().filter_map(|entry| entry.line.as_ref());
                let waits = lines.filter(|line| line.called.is_none()).count() == 1;
                let is_known = waits || queued.contains(&stat.id.run());
                assert!(is_known || !can_start(status), "{stat:?} {entries:?}");
                let is_parked = status == InvocationStatus::ConcurrencyControlled;
                assert_eq!(app.has::<Parked>(&stat.id), is_parked, "{stat:?}");
                if status.is_terminal() {
                    assert!(!app.has::<Place>(&stat.id), "{stat:?}");
                }
            }
            let mut places = app.index().work.places_whole.values();
            assert!(
                places.all(|places| *places <= 1),
                "one place for each customer"
            );
        });
    }
}

async fn elsewhere(seed: u64) {
    println!("seed {seed}");
    let mut it = Elsewhere::new(seed);
    it.submit().await;
    for step in 0..200 {
        it.step().await;
        if step % 10 == 0 {
            check(&it.shop.store.engine().state);
        }
    }
    let mut rounds = 0;
    while it.ended.len() < it.submitted {
        rounds += 1;
        assert!(rounds < 3_000, "something is left over");
        it.work().await;
        it.end(true).await;
        it.shop.store.pass(2);
        if rounds % 5 == 0 {
            it.maintain().await;
            it.nothing_is_lost();
        }
    }
    check(&it.shop.store.engine().state);
    it.shop.store.look(|app| {
        assert_eq!(app.len::<Entry>(), 0);
        assert_eq!(app.len::<Place>(), 0);
        assert_eq!(app.len::<Parked>(), 0);
    });
}

#[test]
fn with_the_queue_in_another_system_no_run_is_lost() {
    in_threads(&seeds::and_new(1..=3), elsewhere);
}
