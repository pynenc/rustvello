//! What a page and a count do when they cannot look at everything. The usual lists are in
//! the common suite, which every backend passes.

use std::time::Duration;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::page::{Count, Page, PageSize, SinceCursor};
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::status::InvocationStatus;

use super::pages::{fill, walk, Tally, STEPS};
use super::worker_pages::ListStale;
use crate::call::{Call as _, Reply};
use crate::cold::merge::{Items, Source};
use crate::id::Id;
use crate::memory::MemoryStore;
use crate::rows::Stat;
use crate::tx::{Times, Tx};

/// One call never looks at the whole of a long list. Its page then has fewer lines, none
/// from behind the place that it got to, and says where to go on.
#[test]
fn a_walk_over_very_many_that_do_not_fit_goes_on_in_the_next_page() {
    let (size, last) = (PageSize::new(10), STEPS + 4);
    let page = |from: usize| {
        let in_file = [5, STEPS + 1].into_iter().filter(move |key| *key >= from);
        let file = Source {
            floor: None,
            open: Box::new(move || {
                let items: Items<'_, usize, ()> = Box::new(in_file.map(|key| Ok((key, ()))));
                Ok(Some(items))
            }),
        };
        let live = walk(from..=last, size, |key| {
            (*key == 3 || *key == last).then_some(())
        });
        live.page(vec![file], size, |key| key, |key, ()| Ok(Some(*key)))
            .unwrap()
    };
    let first = Page {
        items: vec![3, 5],
        next: Some(STEPS - 1),
    };
    assert_eq!(page(0), first);
    let rest = Page {
        items: vec![STEPS + 1, last],
        next: None,
    };
    assert_eq!(page(STEPS), rest);
}

#[tokio::test]
async fn short_answers_are_put_together_to_a_page() {
    // Five lines, one in each answer.
    let ask = |after: Option<usize>, _: PageSize| async move {
        let line = after.map_or(0, |after| after + 1);
        Ok::<_, RustvelloError>(Page {
            items: vec![line],
            next: (line < 4).then_some(line),
        })
    };
    let size = PageSize::new(3);
    let first = fill(size, None, ask).await.unwrap();
    assert_eq!((first.items, first.next), (vec![0, 1, 2], Some(2)));
    let rest = fill(size, first.next, ask).await.unwrap();
    assert_eq!((rest.items, rest.next), (vec![3, 4], None));
}

#[test]
fn a_count_that_stops_says_so() {
    let count = |most: u64, visits: usize| {
        let mut tally = Tally::new(most);
        tally.walk((0..5).map(|n| Ok(n != 1)), visits).unwrap();
        tally.count()
    };
    assert_eq!(count(10, 10), Count::Exact(4));
    assert_eq!(count(4, 5), Count::Exact(4));
    assert_eq!(count(3, 10), Count::AtLeast(3));
    assert_eq!(count(10, 3), Count::AtLeast(2), "it looked at three only");
}

/// The clock of a machine can jump. Its times are for people and give the order; whether
/// a run is lost is decided by the store's own time.
#[test]
fn the_time_of_the_store_says_which_runs_are_lost() {
    const HOUR: i64 = 3_600_000_000;
    let pending = InvocationStatus::Pending;
    let ask = |tx: &mut Tx<'_>, after: Option<SinceCursor>| -> RustvelloResult<_> {
        let stale = ListStale {
            status: pending,
            older: Duration::from_secs(3600),
            after,
            size: PageSize::new(2),
        };
        let Reply::Now(page) = stale.run(tx)? else {
            panic!("it needs no file");
        };
        let ids = page.items.iter().map(|run| run.invocation_id.to_string());
        Ok((ids.collect::<Vec<_>>(), page.next))
    };

    let store = MemoryStore::new();
    let mut engine = store.engine();
    let times = Times {
        wall: 10 * HOUR,
        store: 10 * HOUR,
    };
    engine.begin(None, times);
    let (first, rest) = engine
        .upkeep(|tx| {
            tx.enter("app")?;
            let task = tx.task(&TaskId::new("shop", "pay"))?;
            for (name, since, held) in [
                ("lost", 8, 8),
                ("fresh, and the clock was set forward since", 1, 10),
                ("lost before", 3, 2),
                ("lost, and the clock was set back since", 20, 1),
            ] {
                tx.put(Stat {
                    id: Id::new(name),
                    status: pending.into(),
                    since: since * HOUR,
                    runner: None,
                    task,
                    call: 0,
                    retries: 0,
                    purge_at: None,
                    held: held * HOUR,
                    start: 0,
                    created: 0,
                    args: None,
                })?;
            }
            let (first, next) = ask(tx, None)?;
            assert!(next.is_some());
            Ok((first, ask(tx, next)?))
        })
        .unwrap();
    assert_eq!(first, ["lost before", "lost"]);
    let last = vec!["lost, and the clock was set back since".to_owned()];
    assert_eq!(rest, (last, None));
}
