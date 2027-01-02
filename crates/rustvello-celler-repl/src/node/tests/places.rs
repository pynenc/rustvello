//! How a writer deals with places that differ from the others, and how keepers
//! leave.

use super::*;

/// What `out` says about the end of a reign: to whom, and who is named.
fn gone(out: &[Output]) -> Vec<(KeeperId, Option<KeeperId>)> {
    out.iter()
        .filter_map(|output| match output {
            Output::Send {
                to,
                message:
                    Message::Gone {
                        next, leaves: true, ..
                    },
            } => Some((*to, *next)),
            _ => None,
        })
        .collect()
}

fn joins(bench: &mut Bench, number: u8) {
    let place = place(number, PlaceKind::Keeper);
    bench.from(number, Message::Join { epoch: 0, place });
}

// ---- time limits ----

/// Fails if a writer answers after a place with a shorter time limit may follow
/// another one already.
#[test]
fn a_writer_counts_with_what_a_place_really_promised() {
    let first = frame(1, End::default(), 1);
    for (broken, holds, counts) in [
        (vec![], 600, 540),
        (vec![], 1_500, 900),
        (vec![Broken::CountsOwnLimit], 600, 900),
    ] {
        let mut bench = writer_with_a_copy(&first);
        bench.node.broken = broken;
        bench.now += 10;
        bench.mine_for(2, first.end(), Some(1), holds);
        assert_eq!(bench.node.answers_until(), bench.now + counts, "{holds}");
    }
}

#[test]
fn a_keeper_with_quite_other_time_limits_is_no_place() {
    let first = frame(1, End::default(), 1);
    let mut bench = writer_with(&first, &[2, 3]);
    joins(&mut bench, 4);
    for holds in [400, 3_000] {
        assert!(!has_write(&bench.mine_for(4, first.end(), Some(1), holds)));
    }
    // One that was listed before leaves, but not below the floor.
    let out = bench.mine_for(3, first.end(), Some(1), 400);
    assert_eq!(Bench::written(&out).list.len(), 2);
    bench.wrote(3);
    assert!(!has_write(&bench.mine_for(2, first.end(), Some(1), 400)));
    assert!(has_write(&bench.mine(4, first.end(), Some(1))));
}

/// Fails if a keeper that starts again with a shorter time limit takes over while
/// the old writer still answers on what the earlier process promised.
#[test]
fn a_promise_from_before_a_restart_ends_with_the_time_limit_of_the_writer() {
    let first = frame(1, End::default(), 1);
    let mut short = settings(2, PlaceKind::Keeper);
    short.limit_ms = 300;
    let mut bench = Bench::new(short, facts(1, 1), Some(&first));
    bench.does(Input::Tick);
    let begin = bench.now;
    while !has_write(&bench.read(1, record(1, 1, &[1, 2, 3]))) {
        bench.wait(50);
        assert!(bench.now < begin + 10 * LIMIT, "it never takes over");
    }
    assert!(bench.now >= begin + LIMIT);
}

// ---- places that are not there, or slow ----

/// Fails if a store waits for the silence of a copy whose machine says that it is
/// not there, or if it goes below the floor for that.
#[test]
fn a_copy_that_is_not_there_leaves_at_once_if_enough_others_are_left() {
    let first = frame(1, End::default(), 1);
    let nobody = |number| Input::NobodyThere { keeper: id(number) };
    let mut bench = writer_with(&first, &[2, 3]);
    let out = bench.does(nobody(3));
    assert_eq!(Bench::written(&out).list.len(), 2);
    assert!(!has_write(&bench.wrote(3)), "it comes back without a word");
    assert!(!has_write(&bench.does(nobody(2))));
    // It has started again, and another one comes: the old word is forgotten.
    bench.mine(2, first.end(), Some(1));
    joins(&mut bench, 4);
    assert!(has_write(&bench.mine(4, first.end(), Some(1))));
    assert!(!has_write(&bench.wrote(4)));
}

/// Fails if a writer forgets a silent newcomer while the referee may have listed
/// it: then a frame counts that a listed copy does not have.
#[test]
fn a_silent_newcomer_counts_until_the_referee_says_whether_it_is_listed() {
    let first = frame(1, End::default(), 1);
    let mut bench = writer_with(&first, &[2]);
    joins(&mut bench, 3);
    assert!(has_write(&bench.mine(3, first.end(), Some(1))));
    let unclear = RefereeError::Unclear("no answer".to_owned());
    bench.does(Input::RefereeWrote(Err(unclear)));
    // Keeper 3 says nothing more, and nobody can ask the referee.
    let silent = 4 * bench.node.settings.silent_ms;
    let mut out = Vec::new();
    for _ in 0..silent / 50 {
        out.extend(bench.wait(50));
        out.extend(bench.mine(2, first.end(), Some(1)));
    }
    assert!(out.contains(&Output::HoldDoor(true)));
    assert!(!out.contains(&Output::HoldDoor(false)));
    let next = frame(2, first.end(), 1);
    let end = next.end();
    out = bench.does(Input::Propose { frame: next });
    out.extend(bench.does(Input::Synced { end }));
    out.extend(bench.mine(2, end, Some(1)));
    out.extend(bench.wait(100));
    let accepted = |output: &Output| matches!(output, Output::Accepted { .. });
    assert!(!out.iter().any(accepted), "{out:?}");
}

/// Fails if a newcomer that went away comes onto the list all the same, or if the
/// writer goes on before it knows that the first write can no longer arrive.
#[test]
fn a_newcomer_that_went_away_is_withdrawn_and_counts_until_that_is_clear() {
    let first = frame(1, End::default(), 1);
    let mut bench = writer_with(&first, &[2]);
    joins(&mut bench, 3);
    assert!(has_write(&bench.mine(3, first.end(), Some(1))));
    let old = bench.node.record.clone();
    bench.does(Input::NobodyThere { keeper: id(3) });
    let unclear = || Input::RefereeWrote(Err(RefereeError::Unclear("no answer".to_owned())));
    for _ in 0..2 {
        // The referee has the old record: the write may still be on its way.
        bench.does(unclear());
        let out = bench.does(Input::RefereeRead(Ok(old.clone())));
        assert_eq!(Bench::written(&out).list.len(), 2, "without the newcomer");
        assert!(bench.node.adding().is_some(), "it may be on the list");
    }
    bench.wrote(4);
    assert!(bench.node.adding().is_none());
    assert_eq!(bench.node.record().unwrap().list.len(), 2);
}

/// Keeper 1 writes a frame. Keeper 2 has it at once, keeper 3 after `late` ms.
fn turn(bench: &mut Bench, late: u64) -> Vec<Output> {
    let next = frame(2, bench.node.log.written(), 1);
    let end = next.end();
    let mut out = bench.does(Input::Propose { frame: next });
    out.extend(bench.does(Input::Synced { end }));
    out.extend(bench.mine(2, end, Some(1)));
    out.extend(bench.wait_with_referee(late));
    out.extend(bench.mine(3, end, Some(1)));
    out.extend(bench.wait_with_referee(50));
    out
}

/// The next list that the writer wants, while keeper 3 is so late each time.
fn next_list(bench: &mut Bench, late: u64) -> Option<Vec<Place>> {
    (0..200).find_map(|_| {
        let out = turn(bench, late);
        has_write(&out).then(|| Bench::written(&out).list.clone())
    })
}

/// Fails if one bad disk or link sets the speed of the whole store, or if a copy
/// never comes back when it is fast again.
#[test]
fn a_copy_that_is_much_slower_than_the_others_is_off_the_list_until_it_is_fast() {
    let first = frame(1, End::default(), 1);
    let mut bench = writer_with(&first, &[2, 3]);
    let list = next_list(&mut bench, 150).expect("it leaves");
    assert!(list.iter().all(|place| place.id != id(3)));
    bench.wrote(3);
    let slow = bench.node.slow_places();
    assert_eq!(slow[0].address, "keeper-3:7000");
    assert!(
        slow[0].takes_ms >= 150 && slow[0].others_ms < 20,
        "{slow:?}"
    );
    assert_eq!(next_list(&mut bench, 150), None, "it is still slow");
    let list = next_list(&mut bench, 0).expect("it comes back");
    assert_eq!(list.len(), 3);
    bench.wrote(4);
    assert!(bench.node.slow_places().is_empty());
}

/// Fails if a newcomer waits longer for its place, and a person reads of a bad disk, only
/// because it had a long way to go.
#[test]
fn a_newcomer_that_catches_up_is_not_slow() {
    let first = frame(1, End::default(), 1);
    let mut bench = writer_with(&first, &[2]);
    joins(&mut bench, 3);
    bench.mine(3, first.end(), None);
    let mut ends = vec![first.end()];
    for made in 1..200 {
        let next = frame(2, bench.node.log.written(), 1);
        let end = next.end();
        ends.push(end);
        bench.does(Input::Propose { frame: next });
        bench.does(Input::Synced { end });
        bench.mine(2, end, Some(1));
        bench.wait_with_referee(50);
        if made > 20 {
            bench.mine(3, ends[made - 20], Some(1));
        }
    }
    assert_eq!(bench.node.slow_places(), []);
    let out = bench.mine(3, *ends.last().unwrap(), Some(1));
    assert_eq!(
        Bench::written(&out).list.len(),
        3,
        "it has its place at once"
    );
}

#[test]
fn a_slow_copy_stays_when_too_few_others_are_left_or_it_was_slow_once() {
    let first = frame(1, End::default(), 1);
    let mut bench = writer_with(&first, &[3]);
    assert_eq!(next_list(&mut bench, 150), None);

    let mut bench = writer_with(&first, &[2, 3]);
    for _ in 0..5 {
        assert!(!has_write(&turn(&mut bench, 600)), "a hiccup");
        for _ in 0..80 {
            assert!(!has_write(&turn(&mut bench, 0)));
        }
    }
}

// ---- leaving ----

/// Fails if the only keeper with everything stops while another one still copies
/// from it: then the store would be gone.
#[test]
fn the_last_copy_hands_over_to_whoever_copies_from_it() {
    let ends = |out: &[Output]| out.contains(&Output::MayLeave);
    let first = frame(1, End::default(), 1);
    let begin = || {
        let mut bench = alone(PlaceKind::Keeper);
        let frame = first.clone();
        bench.does(Input::Propose { frame });
        bench.does(Input::Synced { end: first.end() });
        bench
    };
    // Nobody is there: it has nothing to wait for.
    assert!(ends(&begin().does(Input::Retire)));

    let mut bench = begin();
    bench.node.others_copy(true);
    assert!(!ends(&bench.does(Input::Retire)));
    assert!(!ends(&bench.wait_with_referee(5 * LIMIT)));
    assert!(
        bench.node.answers_until() > bench.now,
        "it goes on meanwhile"
    );
    // The files are there; now it follows.
    joins(&mut bench, 3);
    bench.node.others_copy(false);
    assert!(!ends(&bench.mine(3, End::default(), Some(0))));
    let out = bench.mine(3, first.end(), Some(1));
    assert_eq!(Bench::written(&out).list.len(), 2);
    let out = bench.wrote(2);
    assert_eq!(gone(&out), [(id(3), Some(id(3)))]);
    assert!(ends(&out));

    let mut bench = begin();
    bench.node.broken = vec![Broken::LeavesCopiers];
    bench.node.others_copy(true);
    assert!(ends(&bench.does(Input::Retire)));
}

/// Fails if a writer names a keeper that was told to stop at the same moment.
#[test]
fn a_writer_that_leaves_names_only_who_answers_after_that() {
    let first = frame(1, End::default(), 1);
    let leave = Message::Leave { epoch: 2 };
    let retired = || {
        let mut bench = writer_with(&first, &[2, 3]);
        bench.now += 10;
        // Both confirmed a moment ago, but that says nothing about now.
        assert!(gone(&bench.does(Input::Retire)).is_empty());
        bench
    };
    let mut bench = retired();
    let out = bench.from(2, leave.clone());
    assert_eq!(Bench::written(&out).list.len(), 2);
    bench.mine(3, first.end(), Some(1));
    let out = bench.wrote(3);
    assert_eq!(gone(&out), [(id(3), Some(id(3)))]);
    assert!(out.contains(&Output::MayLeave));

    // All go: nobody is named, and nobody waits, not even for the referee.
    let mut bench = retired();
    assert!(has_write(&bench.from(2, leave.clone())));
    let out = bench.from(3, leave);
    assert_eq!(gone(&out), [(id(2), None), (id(3), None)]);
    assert!(out.contains(&Output::MayLeave));

    // Nobody says anything: it does not wait for long.
    assert!(retired().wait(300).contains(&Output::MayLeave));
}

/// Fails if the others wait out the time limit for a keeper that was named and
/// goes away too, or if a keeper that stops waits for a writer that never comes.
#[test]
fn a_keeper_that_was_named_and_leaves_passes_the_role_on() {
    let named = |next| Message::Gone {
        epoch: 1,
        next,
        leaves: true,
    };
    let (mut bench, _) = copy();
    let out = bench.does(Input::Retire);
    assert!(sent(&out).contains(&&Message::Leave { epoch: 1 }));
    let out = bench.from(1, named(Some(id(2))));
    assert_eq!(gone(&out), [(id(1), None), (id(3), None)]);
    // The referee cannot be asked: it does not stay for ever.
    assert!(bench.wait(3 * LIMIT).contains(&Output::MayLeave));

    // The other side: only the word of the one that was named counts.
    let (mut bench, _) = copy();
    assert!(!bench.from(3, named(None)).contains(&Output::ReadReferee));
    bench.from(1, named(Some(id(3))));
    assert!(bench.from(3, named(None)).contains(&Output::ReadReferee));
    let out = bench.read(1, record(1, 1, &[1, 2, 3]));
    let list = &Bench::written(&out).list;
    assert_eq!(list.len(), 1, "both that left are off the list");
}

/// Fails if the last keepers with everything stop one right after the other while a
/// new one is not on the list yet: then the store would be gone.
#[test]
fn the_last_one_to_leave_listens_for_somebody_who_needs_its_copy() {
    let left = |by| Message::Gone {
        epoch: 1,
        next: Some(id(2)),
        leaves: by == 1,
    };
    let last = || {
        let (mut bench, first) = copy();
        bench.does(Input::Retire);
        bench.from(1, left(1));
        bench.read(1, record(1, 1, &[1, 2, 3]));
        // Nobody else took the role, so this one does.
        let out = bench.wait_with_referee(LIMIT);
        assert!(!out.contains(&Output::MayLeave));
        assert_eq!(Bench::written(&out).writer, id(2));
        let out = bench.wrote(2);
        assert!(!out.contains(&Output::MayLeave));
        (bench, first)
    };
    // Keeper 3 is dead, so this one serves only when it is off the list.
    for comes in [false, true] {
        let (mut bench, first) = last();
        let longest = bench.node.settings.silent_ms + 3 * LIMIT;
        let mut version = 2;
        let named = (0..longest / 50).find_map(|_| {
            let mut out = bench.wait_with_referee(50);
            if comes {
                joins(&mut bench, 4);
                out.extend(bench.mine(4, first.end(), Some(1)));
            }
            if has_write(&out) {
                version += 1;
                out.extend(bench.wrote(version));
            }
            let leaves = out.contains(&Output::MayLeave);
            leaves.then(|| gone(&out).contains(&(id(4), Some(id(4)))))
        });
        // The new one has what is there and writes next, and then this one goes.
        assert_eq!(named.expect("it never leaves"), comes);
    }
}

/// Fails if a writer whose other keeper is dead gives the role away again and again,
/// to nobody, because a new keeper speaks to it that is not on the list yet. That is
/// what happens when a machine is replaced: the store stood still for a minute.
#[test]
fn a_writer_that_a_newcomer_hears_goes_on_without_the_dead_one() {
    let (mut bench, first) = copy();
    // Keeper 1 wrote, and it dies.
    bench.read(2, record(1, 1, &[1, 2]));
    while !has_write(&bench.wait_with_referee(50)) {}
    bench.wrote(3);
    let mut version = 3;
    for _ in 0..200 {
        let mut out = bench.wait_with_referee(50);
        let asked = |out: &mut Vec<Output>, bench: &mut Bench| {
            let place = place(4, PlaceKind::Keeper);
            let more = bench.from(4, Message::Join { epoch: 2, place });
            // Without a question it says nothing.
            if sent(&more).iter().any(|m| matches!(m, Message::Ask { .. })) {
                out.extend(bench.mine(4, first.end(), Some(1)));
            }
            out.extend(more);
        };
        asked(&mut out, &mut bench);
        if has_write(&out) {
            version += 1;
            out.extend(bench.wrote(version));
        }
        assert!(bench.node.reign.is_some(), "it gave the role away");
        if bench.node.serving() {
            return;
        }
    }
    panic!("it never serves");
}

/// Fails if a writer that dies each time before it serves keeps the role for ever,
/// because each start is a new epoch.
#[test]
fn a_writer_that_starts_again_and_again_and_never_serves_is_replaced() {
    let (mut bench, _) = copy();
    let begin = bench.now;
    for epoch in 2.. {
        let mut out = bench.from(1, Message::Ask { epoch, at: 9 });
        out.extend(bench.wait(300));
        out.extend(bench.read(1, record(epoch, 1, &[1, 2, 3])));
        if has_write(&out) {
            // On the list it could take the role once more.
            let list = &Bench::written(&out).list;
            assert!(list.iter().all(|place| place.id != id(1)), "{list:?}");
            break;
        }
        assert!(bench.now < begin + 10_000, "it follows it for ever");
    }
    assert!(bench.now >= begin + bench.node.settings.start_ms);
}

/// Fails if a writer that hears nobody takes all the others off the list: they hear
/// it, so none of them would ever go on.
#[test]
fn a_writer_that_hears_none_of_several_places_lets_them_go_on() {
    let first = frame(1, End::default(), 1);
    let mut bench = writer_with(&first, &[2, 3]);
    let silent = bench.node.settings.silent_ms;
    let out = bench.wait_with_referee(silent + 300);
    assert!(!has_write(&out));
    let told = |m: &&Message| matches!(m, Message::Gone { next: None, .. });
    assert_eq!(sent(&out).into_iter().filter(told).count(), 2);
    // Nobody did: they are gone, and this one goes on alone.
    let end = bench.now + 2 * (LIMIT + silent);
    let mut epoch = 2;
    loop {
        let out = bench.wait_with_referee(50);
        assert!(bench.now < end, "it never goes on");
        if has_write(&out) {
            let record = Bench::written(&out).clone();
            bench.wrote(9);
            if record.epoch == epoch {
                assert_eq!(record.list.len(), 1);
                break;
            }
            epoch = record.epoch;
        }
    }
    assert!(bench.node.serving());
}

/// Fails if an answer that was long on its way says that somebody hears this writer now: it
/// would take the others off the list and be the only place for good.
#[test]
fn a_late_answer_does_not_say_that_this_writer_is_heard() {
    let first = frame(1, End::default(), 1);
    let mut bench = writer_with(&first, &[2, 3]);
    let (begin, silent) = (bench.now, bench.node.settings.silent_ms);
    let mut out = bench.wait_with_referee(silent - 100);
    // Keeper 4 is not on the list.
    let late = Message::Mine {
        epoch: 2,
        at: Some(begin),
        end: End::default(),
        before: None,
        accepted: 0,
        state: None,
        ground: Ground::default(),
        holds: LIMIT,
        refused: false,
    };
    out.extend(bench.from(4, late));
    out.extend(bench.wait_with_referee(400));
    assert!(!has_write(&out));
    let told = |m: &&Message| matches!(m, Message::Gone { next: None, .. });
    assert_eq!(sent(&out).into_iter().filter(told).count(), 2);
}

/// Fails if a keeper that hears nobody takes the role again before the others may take it:
/// they are bound to the writer before it, and that one may have had a longer time limit.
#[test]
fn a_keeper_that_nobody_answers_gives_the_others_the_longer_time_limit() {
    let first = frame(1, End::default(), 1);
    let mut short = settings(1, PlaceKind::Keeper);
    (short.limit_ms, short.silent_ms) = (LIMIT / 2, 800);
    let mut bench = Bench::new(short, facts(1, 0), Some(&first));
    bench.does(Input::Tick);
    bench.read(1, record(1, 1, &[1, 2, 3]));
    bench.wrote(2);
    let gone = |out: &[Output]| {
        let told = |m: &&Message| matches!(m, Message::Gone { next: None, .. });
        sent(out).into_iter().any(|m| told(&m))
    };
    let begin = bench.now;
    while !gone(&bench.wait_with_referee(50)) {
        assert!(
            bench.now < begin + 3 * LIMIT,
            "it never gives the role away"
        );
    }
    let begin = bench.now;
    while !has_write(&bench.wait_with_referee(50)) {
        assert!(bench.now < begin + 3 * LIMIT, "it never goes on");
    }
    assert!(bench.now >= begin + LIMIT);
}

/// Fails if a copy whose turn has come looks at the referee only now and then: one that hears
/// nobody, and gave the role away for that, would have it again before this one looks.
#[test]
fn a_copy_takes_the_role_as_soon_as_its_promise_ends() {
    let (mut bench, _) = copy();
    let confirmed = bench.now;
    bench.wait(150);
    // It is still bound to keeper 1.
    assert!(!confirms(&bench.from(3, Message::Ask { epoch: 2, at: 1 })));
    bench.read(2, record(2, 3, &[1, 2, 3]));
    let gone = Message::Gone {
        epoch: 2,
        next: None,
        leaves: false,
    };
    bench.from(3, gone);
    while !has_write(&bench.wait_with_referee(50)) {
        assert!(bench.now < confirmed + 2 * LIMIT, "it never goes on");
    }
    let took = bench.now - confirmed;
    assert!((LIMIT..=LIMIT + 50).contains(&took), "{took} ms");
}
