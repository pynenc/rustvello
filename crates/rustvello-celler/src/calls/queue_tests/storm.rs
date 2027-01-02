//! Workers that die, freeze and come back, calls that arrive late or twice, users
//! that cancel, signal and purge: whatever happens, a run is in one pair of hands
//! at most, and nobody loses it.

use std::collections::HashMap;

use rustvello_core::orchestrator::PLACE_GRACE;
use rustvello_core::state_backend::StateBackendCore;
use rustvello_core::suspension::SignalOutcome;
use rustvello_test_suite::whole::WholeControl;

use super::*;
use crate::calls::publication::ClaimAndBegin;
use crate::calls::runs::CellerStateBackend;
use crate::rows::work::Wait;

/// Store time after which a silent worker is dead, and a pending run left over.
const DEAD: u64 = 30;
const WORKERS: usize = 5;

/// Something a client sends later than it should.
#[derive(Clone)]
enum Letter {
    Claim(InvocationId, RunnerId, Option<i64>),
    /// It got no answer to its start. What the store still gets: starts (`true`)
    /// and "not started"; the last word is always the second. With the number of a
    /// delivery the start takes the run too.
    Unsure(InvocationId, RunnerId, Option<i64>, u32, Vec<bool>),
    End(InvocationId, RunnerId, PublicationChange),
    Settle(InvocationId, i64),
    Submit(Box<SubmissionPublication>),
    PurgeState(InvocationId),
    PurgeControl(InvocationId),
}

struct Storm {
    shop: Shop,
    state: CellerStateBackend,
    dice: Dice,
    submitted: usize,
    letters: Vec<Letter>,
    /// Who executes a run, by the starts and ends that the store accepted, and
    /// since which store time. Key: the number of the run.
    hands: BTreeMap<usize, (RunnerId, i64)>,
    /// Workers that do nothing until their late letter is sent.
    frozen: HashSet<RunnerId>,
    /// Store time of the last heartbeat.
    signs: HashMap<RunnerId, i64>,
    ended: HashSet<InvocationId>,
    purged: HashSet<InvocationId>,
    starts: u32,
}

/// A start and the claim before it as one call.
fn claim_and_begin(run: &InvocationId, by: &RunnerId, entry: i64, start: u32) -> ClaimAndBegin {
    ClaimAndBegin {
        run: run.clone(),
        runner: by.clone(),
        delivery: entry,
        start,
        retries: 0,
        incoming: TraceContextCarrier::default(),
        fresh: TraceContextCarrier::default(),
    }
}

/// 0: plain, 1: with a rate limit, 2: with a concurrency limit, 3: with both,
/// 4: a workflow that waits for signals.
fn kind(id: &InvocationId) -> usize {
    number(id) % 5
}

fn key(id: &InvocationId) -> usize {
    number(id) / 5 % 2
}

fn name(id: &InvocationId) -> &'static str {
    ["plain", "rated", "limited", "both", "flow"][kind(id)]
}

fn policy(quota: &str) -> RatePolicy {
    RatePolicy::new(quota.parse().unwrap(), Some(2)).unwrap()
}

fn limit(id: &InvocationId, quota: &str) -> RateRequest {
    let key = RateKey::new(task(name(id)), format!("key-{}", key(id)));
    RateRequest::new(key, "", policy(quota), route(0.0))
}

fn is_refusal(error: &RustvelloError) -> bool {
    matches!(
        error,
        RustvelloError::OwnershipViolation { .. }
            | RustvelloError::InvalidStatusTransition { .. }
            | RustvelloError::StatusRaceCondition { .. }
            | RustvelloError::InvocationNotFound { .. }
    )
}

impl Storm {
    fn new(seed: u64) -> Self {
        let shop = shop();
        shop.store.audits.store(false, Ordering::Relaxed);
        Self {
            state: CellerStateBackend::new(shop.link.clone()),
            shop,
            dice: Dice(seed),
            submitted: 0,
            letters: Vec::new(),
            hands: BTreeMap::new(),
            frozen: HashSet::new(),
            signs: HashMap::new(),
            ended: HashSet::new(),
            purged: HashSet::new(),
            starts: 0,
        }
    }

    fn store_now(&self) -> i64 {
        self.shop.store.store.load(Ordering::Relaxed)
    }

    fn any_run(&mut self) -> InvocationId {
        run_id(self.dice.next(self.submitted))
    }

    fn one_in(&mut self, n: usize) -> bool {
        self.dice.next(n) == 0
    }

    async fn submit(&mut self) {
        let mut block = Vec::new();
        for _ in 0..=self.dice.next(4) {
            let id = run_id(self.submitted);
            let mut submission = submission(self.submitted, name(&id));
            submission.route = route(self.dice.next(3) as f64);
            if matches!(kind(&id), 1 | 3) {
                submission.rate = Some(limit(&id, "1/s"));
            }
            if kind(&id) == 2 && self.one_in(3) {
                submission.cc_arguments = Some(arguments(key(&id)));
            }
            self.submitted += 1;
            block.push(submission);
        }
        if self.one_in(3) {
            let again = Letter::Submit(Box::new(block[0].clone()));
            self.letters.push(again);
        }
        let created = self.shop.publication.submit_block(block).await;
        assert!(created.unwrap().into_iter().all(|is_new| is_new));
        let (waiter, on) = (self.any_run(), self.any_run());
        if self.one_in(4) && !self.ended.contains(&on) {
            let control = &self.shop.control;
            control.set_waiting_for(&waiter, &on).await.unwrap();
        }
    }

    async fn work(&mut self) {
        let worker = worker(self.dice.next(WORKERS));
        if self.frozen.contains(&worker) {
            return;
        }
        self.signs.insert(worker.clone(), self.store_now());
        let control = &self.shop.control;
        control.register_heartbeat(&worker, true).await.unwrap();
        let delivery = match self.dice.next(6) {
            0 => {
                let waited = control.get_waited_for(10).await.unwrap();
                let queues = ["main".to_owned()];
                let broker = &self.shop.broker;
                let next = broker.deliver_waited(&waited, TaskLanguage::Rust, &queues);
                next.await.unwrap()
            }
            1 | 2 => self.shop.deliver().await,
            _ => self.shop.next().await,
        };
        let Some(delivery) = delivery else { return };
        let (id, entry) = (delivery.invocation_id, delivery.entry);
        match self.dice.next(12) {
            0 => return,
            1 => return self.letters.push(Letter::Claim(id, worker, entry)),
            2 => self
                .letters
                .push(Letter::Settle(id.clone(), entry.unwrap())),
            _ => {}
        }
        self.take(&id, &worker, entry).await;
    }

    /// Take a run and start it.
    async fn take(&mut self, id: &InvocationId, worker: &RunnerId, entry: Option<i64>) {
        // Without a limit the claim and the start can be one step.
        let at_once = entry.filter(|_| matches!(kind(id), 0 | 4) && self.dice.next(2) == 0);
        if at_once.is_none() && !self.claim(id, worker, entry).await {
            return;
        }
        self.starts += 1;
        let start = self.starts;
        match self.dice.next(12) {
            // It dies before.
            0 => {}
            1 => {
                let sent = [vec![true, false], vec![false, true, false]];
                let sent = sent[self.dice.next(2)].clone();
                let letter = Letter::Unsure(id.clone(), worker.clone(), at_once, start, sent);
                self.letters.push(letter);
            }
            _ => match at_once {
                Some(entry) => self.start_at_once(id, worker, entry, start).await,
                None => self.start(id, worker, start).await,
            },
        }
    }

    /// Whether the run is `Pending` for the worker now.
    async fn claim(&mut self, id: &InvocationId, worker: &RunnerId, entry: Option<i64>) -> bool {
        let (control, publication) = (&self.shop.control, &self.shop.publication);
        if matches!(kind(id), 2 | 3) {
            let Ok(record) = control.get_invocation_status(id).await else {
                return false;
            };
            if !record.status.is_available_for_run() {
                return false;
            }
            let (task, arguments) = (task(name(id)), arguments(key(id)));
            let limit = 1 + self.dice.next(2) as u32;
            let mut config = one_place();
            config.running_concurrency = Some(limit);
            let has_place = control
                .try_acquire_concurrency_slot(id, &task, &config, Some(&arguments))
                .await
                .unwrap();
            if !has_place {
                let parked =
                    ParkedInvocation::new(id.clone(), task, Some(&arguments), limit, "main", 1.0);
                let park = PublicationChange::Park(parked);
                self.shop.change(id, worker, park).await.unwrap();
                return false;
            }
        }
        let taken = if matches!(kind(id), 1 | 3) {
            let limit = limit(id, ["1/s", "5/s", "2/s"][self.dice.next(3)]);
            let claim = publication.claim_rated(id, worker, entry, &limit).await;
            claim.map(|claim| matches!(claim, Some(RatedClaim::Started { .. })))
        } else if let Some(entry) = entry {
            let claim = publication.claim_delivered(id, worker, entry).await;
            claim.map(|claim| claim.is_some())
        } else {
            let claim = publication.claim_not_started(id, worker).await;
            claim.map(|claim| claim.is_some())
        };
        taken.unwrap_or_else(|error| {
            assert!(is_refusal(&error), "{error}");
            false
        })
    }

    async fn start_at_once(&mut self, id: &InvocationId, by: &RunnerId, entry: i64, start: u32) {
        let call = claim_and_begin(id, by, entry, start);
        match self.shop.link.call(call.clone()).await {
            Err(error) => assert!(is_refusal(&error), "{error}"),
            Ok(first) => {
                self.has_started(id, by);
                let again = self.shop.link.call(call).await.unwrap();
                assert_eq!(again.0, first.0, "the same start gets the same yes");
            }
        }
    }

    fn has_started(&mut self, id: &InvocationId, by: &RunnerId) {
        let since = self.store_now();
        let before = self.hands.insert(number(id), (by.clone(), since));
        assert_eq!(before, None, "{id} is started twice");
        assert!(!self.ended.contains(id), "{id} starts after its end");
    }

    async fn start(&mut self, id: &InvocationId, worker: &RunnerId, start: u32) {
        let call = Start {
            run: id.clone(),
            runner: worker.clone(),
            history: true,
            start,
        };
        if let Err(error) = self.shop.link.call(call.clone()).await {
            assert!(is_refusal(&error), "{error}");
            return;
        }
        self.has_started(id, worker);
        // The same start once more gets the same yes.
        self.shop.link.call(call).await.unwrap();
        let trace = TraceContextCarrier::default();
        let publication = &self.shop.publication;
        let begun = publication.begin_execution(id, worker, 0, &trace).await;
        begun.unwrap();
    }

    fn end_of(&mut self, id: &InvocationId) -> PublicationChange {
        let route = route(1.0);
        match self.dice.next(9) {
            0..=2 => PublicationChange::Success("1".into()),
            3 => PublicationChange::Failure(TaskError {
                error_type: "Refused".to_owned(),
                message: "no".to_owned(),
                traceback: None,
            }),
            4 => PublicationChange::Status(InvocationStatus::Cancelled),
            5 => PublicationChange::Retry { route, error: None },
            6 if kind(id) != 4 => PublicationChange::DelayedRetry {
                route,
                delay: Duration::from_secs(self.dice.next(90) as u64),
                error: None,
            },
            _ => {
                let name = ["paid", "sent"][self.dice.next(2)];
                let waiting = Waiting {
                    kind: WaitKind::Signal,
                    name: name.to_owned(),
                    until: None,
                    since: Utc::now(),
                    attempt: self.dice.next(2) as u32,
                };
                PublicationChange::Suspend(SuspendPublication {
                    route,
                    delay: Duration::from_secs(40),
                    waiting: waiting.encode().unwrap(),
                    signal_key: Some(signal_key(name)),
                })
            }
        }
    }

    async fn end(&mut self) {
        if self.hands.is_empty() {
            return;
        }
        let n = self.dice.next(self.hands.len());
        let (id, (worker, _)) = self.hands.iter().nth(n).unwrap();
        let (id, worker) = (run_id(*id), worker.clone());
        if self.frozen.contains(&worker) {
            return;
        }
        let change = self.end_of(&id);
        if self.one_in(6) {
            // The machine sleeps before the end is sent.
            self.frozen.insert(worker.clone());
            return self.letters.push(Letter::End(id, worker, change));
        }
        self.change(&id, &worker, change).await;
    }

    async fn change(&mut self, id: &InvocationId, by: &RunnerId, change: PublicationChange) {
        let is_cancel = matches!(change, PublicationChange::Status(_));
        let ends = is_cancel
            || matches!(
                change,
                PublicationChange::Success(_) | PublicationChange::Failure(_)
            );
        let is_mine = self.hands.get(&number(id)).is_some_and(|(is, _)| is == by);
        match self.shop.publication.change(id, by, change, true).await {
            Ok(_) => {
                assert!(
                    is_mine || is_cancel,
                    "{by} changed {id}, which it does not have"
                );
                self.hands.remove(&number(id));
                assert!(!ends || self.ended.insert(id.clone()), "{id} ended twice");
            }
            Err(error) => {
                assert!(is_refusal(&error), "{error}");
                assert!(!is_mine, "the end of {id} by {by} is refused: {error}");
            }
        }
    }

    async fn late(&mut self) {
        if !self.letters.is_empty() {
            let n = self.dice.next(self.letters.len());
            let letter = self.letters.swap_remove(n);
            self.send(letter).await;
        }
    }

    async fn send(&mut self, letter: Letter) {
        match letter {
            Letter::Claim(id, worker, entry) => self.take(&id, &worker, entry).await,
            Letter::Unsure(run, runner, entry, start, mut left) => {
                let history = true;
                if left.remove(0) {
                    let link = &self.shop.link;
                    let sent = if let Some(entry) = entry {
                        let call = claim_and_begin(&run, &runner, entry, start);
                        link.call(call).await.map(drop)
                    } else {
                        let (run, runner) = (run.clone(), runner.clone());
                        let call = Start {
                            run,
                            runner,
                            history,
                            start,
                        };
                        link.call(call).await.map(drop)
                    };
                    if let Err(error) = sent {
                        assert!(is_refusal(&error), "{error}");
                    }
                } else {
                    let (run, runner) = (run.clone(), runner.clone());
                    let call = NotStarted {
                        run,
                        runner,
                        history,
                        start,
                    };
                    self.shop.link.call(call).await.unwrap();
                }
                if !left.is_empty() {
                    let letter = Letter::Unsure(run, runner, entry, start, left);
                    self.letters.push(letter);
                }
            }
            Letter::End(id, worker, change) => {
                self.frozen.remove(&worker);
                self.change(&id, &worker, change).await;
            }
            Letter::Settle(id, entry) => self.shop.broker.settle(&id, entry).await.unwrap(),
            Letter::Submit(submission) => {
                let id = submission.invocation.invocation_id.clone();
                let is_purged = self.purged.contains(&id);
                match self.shop.publication.submit(*submission).await {
                    Ok(is_new) => assert!(!is_new && !is_purged, "{id} is new again"),
                    Err(error) => {
                        assert!(is_purged, "{error}");
                        assert!(error.to_string().contains("was removed"), "{error}");
                    }
                }
            }
            Letter::PurgeState(id) => {
                self.state.purge_invocation(&id).await.map(drop).unwrap();
            }
            Letter::PurgeControl(id) => self.shop.control.remove_invocation(&id).await.unwrap(),
        }
    }

    async fn purge(&mut self) {
        let left = self.ended.difference(&self.purged);
        let Some(id) = left.min_by_key(|id| number(id)).cloned() else {
            return;
        };
        self.purged.insert(id.clone());
        let mut letters = [Letter::PurgeState(id.clone()), Letter::PurgeControl(id)];
        if self.one_in(2) {
            letters.reverse();
        }
        let [first, second] = letters;
        self.send(first).await;
        if self.one_in(3) {
            self.letters.push(second);
        } else {
            self.send(second).await;
        }
    }

    async fn signal(&mut self) {
        let id = self.any_run();
        let name = ["paid", "sent"][self.dice.next(2)];
        let publication = &self.shop.publication;
        match publication.send_signal(&id, name, &"1".into()).await {
            Ok(outcome) => {
                let is_over = outcome == SignalOutcome::Finished;
                assert_eq!(is_over, self.ended.contains(&id));
            }
            Err(error) => assert!(self.purged.contains(&id), "{error}"),
        }
    }

    async fn maintain(&mut self) {
        let control = &self.shop.control;
        let pending = control.get_stale_pending_invocations(DEAD).await.unwrap();
        let running = control.get_stale_running_invocations(DEAD).await.unwrap();
        for id in pending {
            self.recover(&id, InvocationStatus::PendingRecovery).await;
        }
        for id in running {
            self.recover(&id, InvocationStatus::RunningRecovery).await;
        }
        let rates = &self.shop.rates;
        for key in rates.lines(None, 100).await.unwrap() {
            let quota = [Some("1/s"), Some("5/s"), None][self.dice.next(3)];
            rates.repair_line(&key, quota.map(policy)).await.unwrap();
        }
        rates
            .forget_idle(Duration::from_secs(120), 100)
            .await
            .unwrap();
        let control = &self.shop.control;
        control
            .release_stale_places(PLACE_GRACE, 100)
            .await
            .unwrap();
        let publication = &self.shop.publication;
        for name in ["limited", "both"] {
            let woken = publication.wake_parked(&task(name), &worker(98)).await;
            woken.unwrap();
        }
    }

    async fn recover(&mut self, id: &InvocationId, status: InvocationStatus) {
        let gives_up = self.one_in(6);
        let recover = if gives_up {
            PublicationChange::GiveUp {
                status,
                stale_after_seconds: DEAD,
                error: TaskError {
                    error_type: "Lost".to_owned(),
                    message: "recovered too often".to_owned(),
                    traceback: None,
                },
            }
        } else {
            PublicationChange::Recover {
                status,
                stale_after_seconds: DEAD,
                route: route(1.0),
            }
        };
        let by = worker(98);
        match self.shop.publication.change(id, &by, recover, false).await {
            Ok(None) => {}
            Ok(Some(_)) => {
                assert!(
                    !gives_up || self.ended.insert(id.clone()),
                    "{id} ended twice"
                );
                if let Some((worker, since)) = self.hands.remove(&number(id)) {
                    let silent = self.store_now() - since.max(self.signs[&worker]);
                    assert!(
                        silent > DEAD as i64 * SECOND,
                        "{worker} lives and lost {id}"
                    );
                }
            }
            Err(error) => assert!(is_refusal(&error), "{error}"),
        }
    }

    async fn step(&mut self) {
        match self.dice.next(20) {
            0 | 1 => self.submit().await,
            2..=7 => self.work().await,
            8 | 9 => self.end().await,
            10 | 11 => self.late().await,
            12 => self.signal().await,
            13 => {
                let id = self.any_run();
                let cancel = PublicationChange::Status(InvocationStatus::Cancelled);
                self.change(&id, &worker(99), cancel).await;
            }
            14 => self.maintain().await,
            15 => self.purge().await,
            16 => {
                // Any run, left over or not.
                let id = self.any_run();
                let ways = [
                    InvocationStatus::PendingRecovery,
                    InvocationStatus::RunningRecovery,
                ];
                let way = ways[self.dice.next(2)];
                self.recover(&id, way).await;
            }
            17 => self.shop.store.pass_wall(self.dice.next(40) as i64),
            18 => self.shop.store.pass_store(self.dice.next(40) as i64),
            _ => self.shop.store.pass(self.dice.next(20) as i64),
        }
        self.nothing_is_lost();
    }

    fn nothing_is_lost(&self) {
        self.shop.store.look(|app| {
            let mut running = BTreeMap::new();
            for stat in app.all::<Stat>() {
                let status = stat.status.status();
                let run = &stat.id;
                let entries = crate::calls::broker::entries_of(app, run).len();
                assert_eq!(entries, usize::from(can_start(status)), "{stat:?}");
                let is_parked = status == InvocationStatus::ConcurrencyControlled;
                assert_eq!(app.has::<Parked>(run), is_parked, "{stat:?}");
                if status.is_terminal() {
                    assert!(!app.has::<Place>(run), "{stat:?}");
                } else if status == InvocationStatus::Running {
                    running.insert(number(&run.run()), stat.runner.unwrap().runner());
                } else if status == InvocationStatus::Pending {
                    assert!(stat.runner.is_some(), "{stat:?}");
                } else {
                    assert!(is_parked || can_start(status), "{stat:?}");
                }
            }
            for (run, (worker, _)) in &self.hands {
                assert_eq!(running.remove(run).as_ref(), Some(worker), "run {run}");
            }
            // The store has a start whose worker does not know it, for a while.
            for run in running.keys() {
                let mut letters = self.letters.iter();
                let is_unsure = letters
                    .any(|letter| matches!(letter, Letter::Unsure(of, ..) if number(of) == *run));
                assert!(is_unsure, "run {run} runs, and nobody works on it");
            }
            let work = &app.index().work;
            let both = app.task_sym(&task("both"));
            for ((task, _), places) in &work.places_whole {
                // The others can have a place since their submission.
                assert!(Some(*task) != both || *places <= 2, "{places} places");
            }
            for (task, place, key) in work.parked_with.keys() {
                let is_taken = work.places_whole.contains_key(&(*task, *place));
                assert!(is_taken, "runs wait for the free place {key}");
            }
            let is_gone = |id: &&InvocationId| !app.has::<Stat>(&(*id).into());
            let gone = self.purged.iter().filter(is_gone).count();
            assert_eq!(app.len::<Stat>() + gone, self.submitted);
        });
    }
}

async fn storm(seed: u64, steps: usize) {
    println!("seed {seed}");
    let mut storm = Storm::new(seed);
    storm.submit().await;
    for step in 0..steps {
        storm.step().await;
        if step % 10 == 0 {
            check(&storm.shop.store.engine().state);
        }
    }
    // Everybody comes back, and what is left gets done.
    let mut rounds = 0;
    while storm.ended.len() < storm.submitted || !storm.letters.is_empty() {
        rounds += 1;
        assert!(rounds < 5_000, "seed {seed}: something is left over");
        storm.late().await;
        storm.work().await;
        storm.end().await;
        storm.shop.store.pass(2);
        if rounds % 5 == 0 {
            storm.maintain().await;
            storm.nothing_is_lost();
        }
    }
    check(&storm.shop.store.engine().state);
    storm.shop.store.look(|app| {
        assert_eq!(app.len::<Entry>(), 0);
        assert_eq!(app.len::<Place>(), 0);
        assert_eq!(app.len::<Parked>(), 0);
        assert_eq!(app.len::<Wait>(), 0, "every run is over");
    });
}

#[test]
fn in_a_storm_of_late_calls_and_dead_workers_every_run_is_in_one_pair_of_hands() {
    in_threads(&seeds::and_new(1..=4), |seed| storm(seed, 200));
}

#[test]
#[ignore = "takes minutes"]
fn in_very_many_storms_every_run_is_in_one_pair_of_hands() {
    in_threads(&seeds::only_new(300), |seed| storm(seed, 400));
}
