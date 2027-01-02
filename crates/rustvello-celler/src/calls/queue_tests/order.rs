//! Who goes first, and numbers and texts at their limits.

use rustvello_proto::config::{MAX_PRIORITY, MIN_PRIORITY};
use rustvello_test_suite::whole::WholeControl;

use super::*;

struct Queued {
    id: InvocationId,
    queue: &'static str,
    task: Option<TaskId>,
    priority: f64,
    /// Who waits for it.
    waiter: Option<InvocationId>,
}

impl Queued {
    /// Work without a task is for Rust.
    fn language(&self) -> TaskLanguage {
        let of_task = self.task.as_ref().map(TaskId::language);
        of_task.unwrap_or(TaskLanguage::Rust)
    }
}

/// Where the next one is: of the highest priority the oldest.
fn first_of(all: &[Queued], is_asked: impl Fn(&Queued) -> bool) -> Option<usize> {
    let mut first: Option<usize> = None;
    for (at, entry) in all.iter().enumerate() {
        let is_before = first.is_none_or(|first| entry.priority > all[first].priority);
        if is_asked(entry) && is_before {
            first = Some(at);
        }
    }
    first
}

/// Queues, languages and tasks in one store: whatever a worker asks for, it gets
/// the entry with the highest priority, and of those the oldest. With the one call
/// for all its queues it gets a run that somebody waits for first.
#[tokio::test]
async fn a_queue_hands_out_what_a_search_through_all_entries_finds() {
    let shop = shop();
    shop.store.audits.store(false, Ordering::Relaxed);
    let (broker, control) = (&shop.broker, &shop.control);
    let mut dice = Dice(7);
    let queues = ["main", "Main", "a-b.c_d"];
    let python = |module: &str| TaskId::for_language(TaskLanguage::Python, module, "pay");
    let tasks = [
        None,
        Some(task("pay")),
        Some(task("PAY")),
        Some(python("shop")),
        Some(python("shop.pay")),
    ];
    let priorities = [
        MIN_PRIORITY,
        -1.0,
        -0.0,
        0.0,
        f64::MIN_POSITIVE,
        1.0,
        MAX_PRIORITY,
    ];
    let mut all: Vec<Queued> = Vec::new();
    for n in 0..1_500 {
        let queue = queues[dice.next(queues.len())];
        let task = tasks[dice.next(tasks.len())].clone();
        if n < 100 || dice.next(2) == 0 {
            let entry = Queued {
                id: run_id(n),
                queue,
                task,
                priority: priorities[dice.next(priorities.len())],
                waiter: None,
            };
            broker
                .route_invocation_with_options(
                    &entry.id,
                    entry.task.as_ref(),
                    queue,
                    entry.priority,
                )
                .await
                .unwrap();
            all.push(entry);
            continue;
        }
        if !all.is_empty() && dice.next(3) == 0 {
            // Somebody begins to wait for one of them, or stops.
            let at = dice.next(all.len());
            if let Some(waiter) = all[at].waiter.take() {
                control.clear_waiting(&waiter).await.unwrap();
            } else {
                let waiter = run_id(10_000 + n);
                control.set_waiting_for(&waiter, &all[at].id).await.unwrap();
                all[at].waiter = Some(waiter);
            }
        }
        if dice.next(3) == 0 {
            let language = [TaskLanguage::Rust, TaskLanguage::Python][dice.next(2)];
            let asked = [queue, queues[dice.next(queues.len())]];
            let named = asked.map(str::to_owned);
            let next = broker.next_delivery(language, &named).await.unwrap();
            let waited = first_of(&all, |entry| {
                entry.waiter.is_some()
                    && entry.language() == language
                    && asked.contains(&entry.queue)
            });
            let in_queue = |queue| {
                first_of(&all, |entry| {
                    entry.queue == queue && entry.language() == language
                })
            };
            let first = waited.or_else(|| asked.into_iter().find_map(in_queue));
            let expected = first.map(|at| all.remove(at).id);
            let found = next.as_ref().map(|next| &next.invocation_id);
            assert_eq!(found, expected.as_ref(), "step {n}");
            if let Some(next) = next {
                let entry = next.entry.unwrap();
                broker.settle(&next.invocation_id, entry).await.unwrap();
            }
            continue;
        }
        let languages = [None, Some(TaskLanguage::Rust), Some(TaskLanguage::Python)];
        let language = languages[dice.next(languages.len())];
        let is_asked = |entry: &Queued| {
            let is_right = match (&task, language) {
                (Some(_), _) => entry.task == task,
                (None, Some(language)) => entry.language() == language,
                (None, None) => true,
            };
            is_right && entry.queue == queue
        };
        let first = first_of(&all, is_asked);
        let next = match (&task, language) {
            (None, Some(language)) => {
                broker
                    .retrieve_invocation_for_language_from_queue(language, queue)
                    .await
            }
            _ => {
                broker
                    .retrieve_invocation_from_queue(queue, task.as_ref())
                    .await
            }
        };
        let expected = first.map(|at| all.remove(at).id);
        assert_eq!(next.unwrap(), expected, "step {n}");
    }
    let mine = all.iter().filter(|entry| entry.queue != "main").count();
    let named = ["Main".to_owned(), "a-b.c_d".to_owned()];
    let counted = broker.count_invocations_in_queues(&named, None).await;
    assert_eq!(counted.unwrap(), mine);
    check(&shop.store.engine().state);
}

#[tokio::test]
async fn ids_that_look_alike_are_different_runs() {
    let shop = shop();
    let long = "x".repeat(70_000);
    let texts = [
        "6f9619ff-8b86-4d01-b42d-00cf4fc964ff",
        "6F9619FF-8B86-4D01-B42D-00CF4FC964FF",
        "6f9619ff8b864d01b42d00cf4fc964ff",
        "run",
        "Run",
        "run\n",
        " run",
        "run\0",
        "",
        "\u{e9}",
        "e\u{301}",
        long.as_str(),
    ];
    for (n, text) in texts.iter().enumerate() {
        let id = InvocationId::from_string(*text);
        let mut submission = submission(n, "pay");
        submission.invocation.invocation_id = id.clone();
        submission.invocation.workflow = Some(WorkflowIdentity::root(id, task("pay")));
        shop.submit(submission).await;
    }
    let parent = shop.submit(submission(99, "pay")).await;
    let all: Vec<_> = texts.map(InvocationId::from_string).into();
    let control = &shop.control;
    control.set_waiting_for_many(&parent, &all).await.unwrap();
    let mut waited = control.get_waited_for(100).await.unwrap();
    let listed = shop.list(100, 0).await;
    assert_eq!(listed.len(), all.len() + 1);
    assert!(all.iter().all(|id| listed.contains(id)));
    for (n, id) in all.iter().enumerate() {
        let at = waited.iter().position(|waited| waited == id);
        waited.remove(at.unwrap());
        let delivery = shop.deliver().await.unwrap();
        assert_eq!(delivery.invocation_id, *id);
        shop.start(id, &worker(n)).await;
        assert_eq!(
            control.get_waiters(id).await.unwrap(),
            std::slice::from_ref(&parent)
        );
    }
    assert!(waited.is_empty(), "{waited:?}");
    for (n, id) in all.iter().enumerate().step_by(2) {
        let success = PublicationChange::Success("1".into());
        shop.change(id, &worker(n), success).await.unwrap();
        control.remove_invocation(id).await.unwrap();
    }
    for (n, id) in all.iter().enumerate() {
        let record = control.get_invocation_status(id).await;
        assert_eq!(record.is_ok(), n % 2 == 1, "{:?}", texts[n]);
        if let Ok(record) = record {
            assert_eq!(record.runner_id, Some(worker(n)));
        }
    }
}

/// The wall clock says when a delay ends and what people read. A store on a
/// machine whose clock stands at any date runs everything.
#[tokio::test]
async fn a_wall_clock_at_any_date_stops_no_run() {
    let year = 366 * 86_400 * SECOND;
    for years in [-3_000, -40, 0, 3_000, 250_000] {
        let shop = shop();
        shop.store.wall.store(years * year, Ordering::Relaxed);
        for n in 0..3 {
            let mut submission = submission(n, "rated");
            submission.rate = (n > 0).then(|| rate(0, "1/s"));
            shop.submit(submission).await;
        }
        let forever = shop
            .broker
            .route_invocation_after(&run_id(9), None, "main", 0.0, Duration::MAX)
            .await;
        forever.unwrap();
        let plain = shop.deliver().await.unwrap();
        assert_eq!(plain.invocation_id, run_id(0));
        shop.start(&run_id(0), &worker(0)).await;
        let later = |seconds| PublicationChange::DelayedRetry {
            route: route(0.0),
            delay: Duration::from_secs(seconds),
            error: None,
        };
        shop.change(&run_id(0), &worker(0), later(5)).await.unwrap();
        for n in 1..3 {
            let delivery = shop.deliver().await.unwrap();
            assert_eq!(delivery.invocation_id, run_id(n), "{years}");
            let claim = shop
                .publication
                .claim_rated(&run_id(n), &worker(0), delivery.entry, &rate(0, "1/s"))
                .await;
            let is_started = matches!(claim, Ok(Some(RatedClaim::Started { .. })));
            assert!(is_started, "{years}: {claim:?}");
            assert!(shop.deliver().await.is_none(), "{years}");
            shop.store.pass(1);
        }
        shop.store.pass(4);
        let again = shop.deliver().await.unwrap();
        assert_eq!(again.invocation_id, run_id(0), "{years}");
        let claim = shop
            .publication
            .claim_delivered(&run_id(0), &worker(0), again.entry.unwrap())
            .await;
        claim.unwrap();
        let running = PublicationChange::Status(InvocationStatus::Running);
        shop.change(&run_id(0), &worker(0), running).await.unwrap();
        // For ever, but not an error.
        let never = later(u64::MAX);
        shop.change(&run_id(0), &worker(0), never).await.unwrap();
        shop.store.pass(86_400);
        assert!(shop.deliver().await.is_none(), "{years}");
        let view = shop.rates.get_rate_limit(&rate(0, "1/s").key).await;
        assert_eq!(view.unwrap().unwrap().waiting, 0);
    }
}
