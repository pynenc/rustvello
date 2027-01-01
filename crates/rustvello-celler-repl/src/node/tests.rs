use rustvello_celler_log::Head;

use super::*;

mod places;

const LIMIT: u64 = 1_000;

fn id(number: u8) -> KeeperId {
    [number; 16]
}

fn place(number: u8, kind: PlaceKind) -> Place {
    Place {
        id: id(number),
        kind,
        address: format!("keeper-{number}:7000"),
        ground: Ground::default(),
    }
}

fn settings(number: u8, kind: PlaceKind) -> Settings {
    let mut settings = Settings::new(id(number), format!("keeper-{number}:7000"), kind);
    settings.limit_ms = LIMIT;
    settings.silent_ms = 1_600;
    settings.slow_ms = 20;
    settings.start_ms = 4_000;
    settings
}

fn record(epoch: u64, writer: u8, list: &[u8]) -> Record {
    Record {
        store: id(1),
        format: 1,
        epoch,
        writer: id(writer),
        limit_ms: LIMIT,
        list: list
            .iter()
            .map(|number| place(*number, PlaceKind::Keeper))
            .collect(),
        epochs: vec![(epoch, 1)],
        notes: Vec::new(),
    }
}

/// A frame of `epoch` after `end`; `state` stands for its state hash.
fn frame(epoch: u64, end: End, state: u8) -> Frame {
    let head = Head {
        store: id(1),
        format: 1,
        epoch,
        position: end.position + 1,
        prev: end.hash,
        accepted: end.position,
        state: [state; 16],
        store_time: 0,
        wall_time: 0,
    };
    Frame::new(head, &[state], &[])
}

fn facts(epoch: u64, accepted: u64) -> Facts {
    Facts {
        store: (epoch > 0).then(|| id(1)),
        epoch,
        accepted,
        format: 1,
        grounds: Vec::new(),
    }
}

/// One node with its clock.
struct Bench {
    node: Node,
    now: u64,
}

impl Bench {
    fn new(settings: Settings, facts: Facts, last: Option<&Frame>) -> Self {
        let end = last.map_or_else(End::default, Frame::end);
        Self {
            node: Node::new(settings, facts, end, last),
            now: 50_000,
        }
    }

    fn does(&mut self, input: Input) -> Vec<Output> {
        self.node.handle(self.now, input)
    }

    fn from(&mut self, number: u8, message: Message) -> Vec<Output> {
        let from = id(number);
        self.does(Input::From { from, message })
    }

    /// The referee answers with this record, as version `version`.
    fn read(&mut self, version: u8, record: Record) -> Vec<Output> {
        let version = Version(version.to_string());
        self.does(Input::RefereeRead(Ok(Some((version, record)))))
    }

    fn wrote(&mut self, version: u8) -> Vec<Output> {
        self.does(Input::RefereeWrote(Ok(Version(version.to_string()))))
    }

    /// Time goes on in small steps; everything that was said meanwhile.
    fn wait(&mut self, ms: u64) -> Vec<Output> {
        let mut out = Vec::new();
        for _ in 0..ms / 50 {
            self.now += 50;
            out.extend(self.does(Input::Tick));
        }
        out
    }

    /// The same, and the referee answers each time that nothing has changed.
    fn wait_with_referee(&mut self, ms: u64) -> Vec<Output> {
        let mut out = Vec::new();
        for _ in 0..ms / 50 {
            out.extend(self.wait(50));
            if self.node.reading {
                let same = self.node.record.clone();
                out.extend(self.does(Input::RefereeRead(Ok(same))));
            }
        }
        out
    }

    /// A place answers the writer `node`: this is how its log ends.
    fn mine(&mut self, number: u8, end: End, state: Option<u8>) -> Vec<Output> {
        self.mine_for(number, end, state, LIMIT)
    }

    /// The same, and it follows no other writer for so long.
    fn mine_for(&mut self, number: u8, end: End, state: Option<u8>, holds: u64) -> Vec<Output> {
        let message = Message::Mine {
            epoch: self.node.facts.epoch,
            at: Some(self.now),
            end,
            before: None,
            accepted: 0,
            state: state.map(|state| [state; 16]),
            ground: Ground::default(),
            holds,
            refused: false,
        };
        self.from(number, message)
    }

    /// The first write to the referee in `out`.
    fn written(out: &[Output]) -> &Record {
        out.iter()
            .find_map(|output| match output {
                Output::WriteReferee { record, .. } => Some(record),
                _ => None,
            })
            .unwrap_or_else(|| panic!("no write to the referee in {out:?}"))
    }
}

fn sent(out: &[Output]) -> Vec<&Message> {
    out.iter()
        .filter_map(|output| match output {
            Output::Send { message, .. } => Some(message),
            _ => None,
        })
        .collect()
}

fn confirms(out: &[Output]) -> bool {
    sent(out)
        .iter()
        .any(|message| matches!(message, Message::Mine { .. }))
}

/// Keeper 1 serves a store that it founded, alone on its list.
fn alone(kind: PlaceKind) -> Bench {
    let mut bench = Bench::new(settings(1, kind), Facts::default(), None);
    bench.does(Input::Tick);
    let out = bench.does(Input::RefereeRead(Ok(None)));
    assert_eq!(Bench::written(&out).epoch, 1);
    let out = bench.wrote(1);
    assert!(out.contains(&Output::Lead {
        epoch: 1,
        after: End::default()
    }));
    bench
}

/// Keeper 2, a copy of writer 1 with one accepted frame, that just confirmed.
fn copy() -> (Bench, Frame) {
    let first = frame(1, End::default(), 1);
    let mut bench = Bench::new(settings(2, PlaceKind::Keeper), facts(1, 1), Some(&first));
    bench.does(Input::Tick);
    bench.read(1, record(1, 1, &[1, 2, 3]));
    let out = bench.from(
        1,
        Message::Accepted {
            epoch: 1,
            at: Some(5),
            end: first.end(),
            life: 1,
            heard: true,
        },
    );
    assert!(confirms(&out));
    (bench, first)
}

#[test]
fn one_keeper_on_a_disk_is_enough_for_submits_and_restarts_at_once() {
    let mut bench = alone(PlaceKind::Disk);
    let first = frame(1, End::default(), 1);
    bench.does(Input::Propose {
        frame: first.clone(),
    });
    let out = bench.does(Input::Synced { end: first.end() });
    assert!(out.contains(&Output::Accepted { position: 1 }));
    assert!(bench.node.answers_until() > bench.now);
    let served = bench.node.record().cloned().unwrap();
    assert!(!bench.node.below_floor());

    // The process is started again: it waits for nobody, but takes a new epoch.
    let mut again = Bench::new(settings(1, PlaceKind::Disk), facts(1, 0), Some(&first));
    let out = again.does(Input::Tick);
    assert_eq!(out[0], Output::Follow { accepted: 0 });
    let out = again.read(1, served);
    assert_eq!(Bench::written(&out).epoch, 2);
    let out = again.wrote(2);
    assert!(out.contains(&Output::Lead {
        epoch: 2,
        after: first.end()
    }));
    assert!(out.contains(&Output::HoldSubmits(false)));
    assert!(out.contains(&Output::HoldDoor(false)));
}

#[test]
fn below_the_floor_only_the_answers_to_submits_wait() {
    let mut bench = alone(PlaceKind::Keeper);
    assert!(bench.node.below_floor());
    assert_eq!(bench.node.role(), Role::OneCopy { epoch: 1 });
    assert!(bench.node.answers_until() > bench.now);
    let first = frame(1, End::default(), 1);
    bench.does(Input::Propose {
        frame: first.clone(),
    });
    let out = bench.does(Input::Synced { end: first.end() });
    assert!(out.contains(&Output::Accepted { position: 1 }));
    assert!(!out.contains(&Output::HoldSubmits(false)));
}

#[test]
fn a_place_refuses_an_older_writer_also_after_a_restart() {
    let first = frame(1, End::default(), 1);
    let ask = Message::Ask { epoch: 2, at: 9 };
    for (broken, refuses) in [(vec![], true), (vec![Broken::ForgetsEpoch], false)] {
        let mut bench = Bench::new(settings(2, PlaceKind::Keeper), facts(3, 1), Some(&first));
        bench.node.broken = broken;
        bench.does(Input::Tick);
        let mut out = bench.from(1, ask.clone());
        out.extend(bench.wait(LIMIT));
        out.extend(bench.from(1, ask.clone()));
        let refused = sent(&out).contains(&&Message::Refused { epoch: 3 });
        assert_eq!(refused, refuses);
        assert_eq!(confirms(&out), !refuses);
    }
}

#[test]
fn a_newer_epoch_is_on_the_disk_before_anything_is_answered_to_it() {
    let (mut bench, _) = copy();
    bench.from(
        1,
        Message::Gone {
            epoch: 1,
            next: Some(id(3)),
            leaves: false,
        },
    );
    let out = bench.from(3, Message::Ask { epoch: 2, at: 9 });
    let facts = out
        .iter()
        .position(|output| matches!(output, Output::Facts(facts) if facts.epoch == 2));
    let answer = out
        .iter()
        .position(|output| matches!(output, Output::Send { .. }));
    assert!(facts.unwrap() < answer.unwrap());
}

#[test]
fn a_place_that_just_confirmed_follows_no_other_writer_until_the_limit_is_over() {
    let (mut bench, _) = copy();
    let ask = Message::Ask { epoch: 2, at: 9 };
    assert!(!confirms(&bench.from(3, ask.clone())));
    // The old writer gets nothing more either.
    let beat = Message::Ask { epoch: 1, at: 9 };
    assert_eq!(sent(&bench.from(1, beat)), [&Message::Refused { epoch: 2 }]);
    bench.wait(LIMIT - 100);
    assert!(!confirms(&bench.from(3, ask.clone())));
    bench.wait(100);
    assert!(confirms(&bench.from(3, ask)));
}

#[test]
fn a_writer_that_comes_back_with_its_folder_is_followed_at_once() {
    let (mut bench, _) = copy();
    assert!(confirms(&bench.from(1, Message::Ask { epoch: 2, at: 9 })));
}

#[test]
fn a_late_request_to_set_a_frame_aside_cuts_nothing_else() {
    let (mut bench, first) = copy();
    let stray = frame(1, first.end(), 2);
    bench.from(
        1,
        Message::Frame {
            epoch: 1,
            bytes: stray.bytes().clone(),
        },
    );
    bench.does(Input::Checked {
        end: stray.end(),
        good: true,
    });
    bench.does(Input::Synced { end: stray.end() });
    let request = |end| Message::SetAside {
        epoch: 1,
        after: first.end(),
        end,
    };
    // It is about another frame at the same position.
    let other = frame(1, first.end(), 3).end();
    let out = bench.from(1, request(other));
    assert!(!out.iter().any(|o| matches!(o, Output::SetAside { .. })));
    let out = bench.from(1, request(stray.end()));
    assert!(out.contains(&Output::SetAside { after: first.end() }));
    assert!(confirms(&out));
}

#[test]
fn an_accepted_frame_is_never_set_aside() {
    let (mut bench, first) = copy();
    let out = bench.from(
        1,
        Message::SetAside {
            epoch: 1,
            after: End::default(),
            end: first.end(),
        },
    );
    let gone = |o: &Output| matches!(o, Output::SetAside { .. } | Output::CopyFrom { .. });
    assert!(!out.iter().any(gone), "{out:?}");
    assert!(!bench.node.is_over());
}

#[test]
fn a_silent_writer_is_replaced_and_leaves_the_list_only_later() {
    let (mut bench, first) = copy();
    bench.wait(LIMIT - 50);
    assert!(bench.node.role() != Role::Unsure);
    let out = bench.wait(100);
    assert!(out.contains(&Output::ReadReferee));
    let out = bench.read(1, record(1, 1, &[1, 2, 3]));
    let write = Bench::written(&out);
    assert_eq!((write.epoch, write.writer, write.list.len()), (2, id(2), 3));
    let out = bench.wrote(2);
    assert!(sent(&out)
        .iter()
        .all(|message| matches!(message, Message::Ask { epoch: 2, .. })));
    // One place ends like the log, the old writer says nothing.
    let out = bench.mine(3, first.end(), Some(1));
    assert!(!out.iter().any(|o| matches!(o, Output::Lead { .. })));
    let mut out = Vec::new();
    while !out.iter().any(|o| matches!(o, Output::WriteReferee { .. })) {
        out = bench.wait_with_referee(50);
        bench.mine(3, first.end(), Some(1));
        assert!(bench.now < 60_000);
    }
    assert_eq!(Bench::written(&out).list.len(), 2);
    let out = bench.wrote(3);
    assert!(out.contains(&Output::Lead {
        epoch: 2,
        after: first.end()
    }));
}

#[test]
fn a_process_that_stood_still_takes_nobody_for_silent() {
    let (mut bench, first) = copy();
    bench.now += 60_000;
    let out = bench.does(Input::Tick);
    assert!(!out.contains(&Output::ReadReferee));
    assert!(bench.node.answers_until() <= bench.now, "but it reads old");

    // The same for a writer.
    let mut writer = writer_with_a_copy(&first);
    assert!(writer.node.answers_until() > writer.now);
    writer.now += 60_000;
    let out = writer.does(Input::Tick);
    assert!(out.contains(&Output::HoldDoor(true)));
    assert!(!out.iter().any(|o| matches!(o, Output::WriteReferee { .. })));
}

/// Keeper 1 serves with keeper 2 on its list; both end with `last`.
fn writer_with_a_copy(last: &Frame) -> Bench {
    writer_with(last, &[2])
}

/// The same with these copies.
fn writer_with(last: &Frame, copies: &[u8]) -> Bench {
    let mut bench = Bench::new(settings(1, PlaceKind::Keeper), facts(1, 0), Some(last));
    bench.does(Input::Tick);
    let out = bench.read(1, record(1, 1, &[&[1], copies].concat()));
    assert_eq!(Bench::written(&out).epoch, 2);
    bench.wrote(2);
    let mut out = Vec::new();
    for copy in copies {
        out = bench.mine(*copy, last.end(), Some(1));
    }
    assert!(out.contains(&Output::Lead {
        epoch: 2,
        after: last.end()
    }));
    assert!(out.contains(&Output::HoldDoor(false)));
    bench
}

#[test]
fn a_newcomer_is_listed_only_with_the_same_end_and_the_stated_hash() {
    let first = frame(1, End::default(), 1);
    let mut bench = writer_with_a_copy(&first);
    let join = Message::Join {
        epoch: 0,
        place: place(3, PlaceKind::Keeper),
    };
    assert_eq!(sent(&bench.from(3, join)).len(), 1);
    let writes = |out: &[Output]| out.iter().any(|o| matches!(o, Output::WriteReferee { .. }));
    assert!(!writes(&bench.mine(3, End::default(), Some(0))));
    assert!(!writes(&bench.mine(3, first.end(), None)));
    assert!(!writes(&bench.mine(3, first.end(), Some(9))));
    let out = bench.mine(3, first.end(), Some(1));
    assert_eq!(Bench::written(&out).list.len(), 3);
    // It has everything, so nobody waits for the referee.
    assert!(!out.contains(&Output::HoldDoor(true)), "{out:?}");
    assert!(bench.node.answers_until() > bench.now);
    bench.wrote(3);
    assert_eq!(bench.node.record().unwrap().list.len(), 3);
}

/// Keeper 1 writes alone, below its floor, as fast as it may, and keeper 3 takes
/// `each` frames of the log for every ten of time. When is it listed?
fn listed_after(broken: Vec<Broken>, each: u64) -> Option<(u64, u64)> {
    let mut frames = vec![frame(1, End::default(), 1)];
    let mut bench = alone(PlaceKind::Keeper);
    bench.node.broken = broken;
    let join = Message::Join {
        epoch: 0,
        place: place(3, PlaceKind::Keeper),
    };
    bench.from(3, join);
    bench.mine(3, End::default(), Some(0));
    let mut has = 0;
    for turn in 1..2_000 {
        for step in 0..10 {
            let next = frames.last().unwrap().clone();
            let mut out = Vec::new();
            if bench.node.reign.as_ref().unwrap().flight.is_none() {
                let end = next.end();
                bench.does(Input::Propose { frame: next });
                out = bench.does(Input::Synced { end });
            }
            if step == 9 {
                has = (has + each).min(bench.node.log.written().position);
                bench.now += 10;
                let end = frames[(has - 1) as usize].end();
                out.extend(bench.mine(3, end, Some(1)));
            }
            if out.iter().any(|o| matches!(o, Output::Accepted { .. })) {
                frames.push(frame(1, frames.last().unwrap().end(), 1));
            }
            if has_write(&out) {
                assert_eq!(Bench::written(&out).list.len(), 2);
                return Some((turn, has));
            }
        }
    }
    None
}

/// Below the floor no submit is answered, so a writer that a newcomer never reaches
/// is a store that stands still. Fails if one that is slower does not reach it.
#[test]
fn below_the_floor_a_slow_newcomer_reaches_the_writer() {
    for each in [1, 3, 9] {
        let never = listed_after(vec![Broken::OutrunsNewcomers], each);
        assert_eq!(never, None, "{each} of ten are enough without the pace");
        let (turns, frames) = listed_after(vec![], each).expect("it is listed");
        assert!(turns < 100, "{each}: {frames} frames in {turns} turns");
    }
}

/// Fails if a newcomer that went away holds the writer for longer than its silence.
#[test]
fn below_the_floor_the_writer_waits_for_nobody_who_does_not_move() {
    let mut bench = alone(PlaceKind::Keeper);
    let join = Message::Join {
        epoch: 0,
        place: place(3, PlaceKind::Keeper),
    };
    bench.from(3, join);
    bench.mine(3, End::default(), None);
    let first = frame(1, End::default(), 1);
    let end = first.end();
    bench.does(Input::Propose { frame: first });
    let is_accepted = |out: &[Output]| out.contains(&Output::Accepted { position: 1 });
    assert!(!is_accepted(&bench.does(Input::Synced { end })));
    let silent = bench.node.settings.silent_ms;
    assert!(!is_accepted(&bench.wait_with_referee(silent - 100)));
    assert!(is_accepted(&bench.wait_with_referee(200)));
}

/// Fails if the store stands still while the referee does not say whether it has
/// the newcomer, or goes on without the newcomer.
#[test]
fn while_the_answer_of_the_referee_is_unclear_a_newcomer_counts_like_a_listed_one() {
    let first = frame(1, End::default(), 1);
    let mut bench = writer_with_a_copy(&first);
    let before = bench.node.record().cloned().unwrap();
    bench.from(
        3,
        Message::Join {
            epoch: 0,
            place: place(3, PlaceKind::Keeper),
        },
    );
    let out = bench.mine(3, first.end(), Some(1));
    let wanted = Bench::written(&out).clone();
    let unclear = || Input::RefereeWrote(Err(RefereeError::Unclear("slow".to_owned())));
    assert!(bench.does(unclear()).contains(&Output::ReadReferee));
    // Not written yet, but it may still arrive: write it again.
    let out = bench.read(2, before);
    assert_eq!(Bench::written(&out), &wanted);
    let second = frame(2, first.end(), 2);
    let end = second.end();
    bench.does(Input::Propose { frame: second });
    bench.does(Input::Synced { end });
    let accepted = Output::Accepted { position: 2 };
    assert!(!bench.mine(2, end, Some(2)).contains(&accepted));
    assert!(bench.mine(3, end, Some(2)).contains(&accepted));
    // It may have the role as soon as the referee has it: no answer without it.
    let mut out = Vec::new();
    for _ in 0..10 {
        out.extend(bench.wait(100));
        out.extend(bench.mine(2, end, Some(2)));
    }
    assert!(out.contains(&Output::HoldDoor(true)));
    // The first try arrived meanwhile, so the second one is refused.
    let out = bench.does(Input::RefereeWrote(Err(RefereeError::Changed)));
    assert!(out.contains(&Output::ReadReferee));
    bench.read(3, wanted);
    assert_eq!(bench.node.record().unwrap().list.len(), 3);
    let out = bench.mine(3, end, Some(2));
    assert!(out.contains(&Output::HoldDoor(false)));
}

#[test]
fn a_wrong_state_hash_is_confirmed_by_nobody() {
    let (mut bench, first) = copy();
    let bad = frame(1, first.end(), 2);
    let bytes = bad.bytes().clone();
    let end = bad.end();
    let out = bench.from(1, Message::Frame { epoch: 1, bytes });
    assert!(out.contains(&Output::Check(bad.clone())));
    // Once more after a reload: the own memory may be the wrong one.
    let out = bench.does(Input::Checked { end, good: false });
    assert!(out.contains(&Output::Follow { accepted: 1 }));
    assert!(out.contains(&Output::Check(bad)));
    let out = bench.does(Input::Checked { end, good: false });
    let wrong = Message::WrongState {
        epoch: 1,
        position: 2,
    };
    assert_eq!(sent(&out), [&wrong]);
}

#[test]
fn a_writer_with_a_wrong_hash_does_not_write_that_position_again() {
    let first = frame(1, End::default(), 1);
    let mut bench = writer_with_a_copy(&first);
    let bad = frame(2, first.end(), 2);
    bench.does(Input::Propose { frame: bad.clone() });
    bench.does(Input::Synced { end: bad.end() });
    let wrong = Message::WrongState {
        epoch: 2,
        position: 2,
    };
    let out = bench.from(2, wrong);
    assert!(out.contains(&Output::Follow { accepted: 1 }));
    assert!(sent(&out)
        .iter()
        .any(|m| matches!(m, Message::Gone { next, .. } if *next == Some(id(2)))));
    // Nobody takes over: it says so, and does not go on with the bad frame.
    let mut out = bench.wait(5 * LIMIT);
    out.extend(bench.read(2, record(2, 1, &[1, 2])));
    assert!(!out.iter().any(|o| matches!(o, Output::WriteReferee { .. })));
    assert!(out
        .iter()
        .any(|o| matches!(o, Output::Stop(text) if text.starts_with("HASH DIFFERENCE"))));
}

#[test]
fn a_failed_sync_ends_the_folder_and_the_only_place_stops() {
    let first = frame(1, End::default(), 1);
    let mut bench = writer_with_a_copy(&first);
    let out = bench.does(Input::DiskFailed);
    assert!(out.contains(&Output::NewFolder));
    assert!(sent(&out)
        .iter()
        .any(|m| matches!(m, Message::Gone { leaves: true, .. })));
    assert_eq!(bench.wait(LIMIT), []);

    let mut bench = alone(PlaceKind::Disk);
    let out = bench.does(Input::DiskFailed);
    assert!(!out.contains(&Output::NewFolder));
    assert!(out.iter().any(|o| matches!(o, Output::Stop(_))));
    assert_eq!(bench.node.answers_until(), 0);
}

#[test]
fn a_writer_leaves_after_its_last_frame_and_the_next_one_takes_over_at_once() {
    let first = frame(1, End::default(), 1);
    let mut bench = writer_with_a_copy(&first);
    let second = frame(2, first.end(), 2);
    bench.does(Input::Propose {
        frame: second.clone(),
    });
    bench.does(Input::Synced { end: second.end() });
    assert!(!bench.does(Input::Retire).contains(&Output::MayLeave));
    let out = bench.mine(2, second.end(), Some(2));
    assert!(out.contains(&Output::Accepted { position: 2 }));
    assert!(out.contains(&Output::MayLeave));

    let (mut next, _) = copy();
    let out = next.from(
        1,
        Message::Gone {
            epoch: 1,
            next: Some(id(2)),
            leaves: true,
        },
    );
    assert!(out.contains(&Output::ReadReferee));
    let out = next.read(1, record(1, 1, &[1, 2, 3]));
    let write = Bench::written(&out);
    assert_eq!((write.epoch, write.list.len()), (2, 2));
    assert!(write.list.iter().all(|place| place.id != id(1)));
}

#[test]
fn a_keeper_with_a_wrong_clock_or_an_old_program_is_passed_over() {
    let read = |bench: &mut Bench, record: Record| {
        bench.wait(LIMIT + 100);
        let out = bench.read(1, record);
        out.iter().any(|o| matches!(o, Output::WriteReferee { .. }))
    };
    let (mut bench, _) = copy();
    bench.does(Input::ClockOff(true));
    assert_eq!(bench.node.role(), Role::ClockOff);
    assert!(!read(&mut bench, record(1, 1, &[1, 2, 3])));
    bench.does(Input::ClockOff(false));
    let mut newer = record(1, 1, &[1, 2, 3]);
    newer.format = 2;
    assert!(!read(&mut bench, newer));
    assert!(read(&mut bench, record(1, 1, &[1, 2, 3])));
}

/// Fails if a store stays away for good because every copy that is left has a clock that
/// does not fit: then a wrong time is better than no store.
#[test]
fn a_copy_with_a_wrong_clock_goes_last_and_takes_over_when_no_other_one_does() {
    let writes = |out: &[Output]| {
        let mut all = out.iter();
        all.any(|o| matches!(o, Output::WriteReferee { .. }))
    };
    let (mut bench, _) = copy();
    bench.does(Input::ClockOff(true));
    // The time limit, and the time in which another one would have begun to serve.
    let others = LIMIT + bench.node.settings.start_ms;
    assert!(!writes(&bench.wait_with_referee(others - 100)));
    assert!(writes(&bench.wait_with_referee(1_000)));
}

#[test]
fn a_folder_with_a_log_never_begins_an_empty_store() {
    let first = frame(1, End::default(), 1);
    let mut bench = Bench::new(settings(2, PlaceKind::Keeper), facts(4, 1), Some(&first));
    bench.does(Input::Tick);
    let out = bench.does(Input::RefereeRead(Ok(None)));
    assert!(!out.iter().any(|o| matches!(o, Output::WriteReferee { .. })));
    assert!(matches!(bench.node.role(), Role::Stopped(_)));
    // A person says that this is the best copy.
    bench.does(Input::Force {
        note: "start --from keeper-2".to_owned(),
    });
    bench.wait(LIMIT);
    let out = bench.does(Input::RefereeRead(Ok(None)));
    let write = Bench::written(&out);
    assert_eq!((write.epoch, write.store), (5, id(1)));
    assert_eq!(write.notes, ["start --from keeper-2"]);
}

#[test]
fn a_keeper_off_the_list_takes_over_only_when_a_person_says_so_and_waits_the_limit() {
    let first = frame(1, End::default(), 1);
    let mut bench = Bench::new(settings(4, PlaceKind::Keeper), facts(1, 1), Some(&first));
    bench.does(Input::Tick);
    bench.wait(10 * LIMIT);
    let out = bench.read(1, record(1, 1, &[1]));
    assert!(!out.iter().any(|o| matches!(o, Output::WriteReferee { .. })));
    assert_eq!(
        bench.node.role(),
        Role::WaitingFor(vec!["keeper-1:7000".to_owned()])
    );
    assert!(out.contains(&Output::ReadReferee), "it goes on looking");
    bench.does(Input::Force {
        note: "accept-loss".to_owned(),
    });
    let out = bench.read(1, record(1, 1, &[1]));
    let write = Bench::written(&out);
    assert_eq!((write.epoch, write.list.len()), (2, 2));
    bench.wrote(2);
    // The old writer may still answer: nothing changes before it has looked.
    let out = bench.wait_with_referee(FORCED_WAITS * LIMIT - 50);
    assert!(!out.iter().any(|o| matches!(o, Output::WriteReferee { .. })));
    let out = bench.wait_with_referee(100);
    assert_eq!(Bench::written(&out).list.len(), 1);
    assert!(bench
        .wrote(3)
        .iter()
        .any(|o| matches!(o, Output::Lead { epoch: 2, .. })));
}

fn bucket_record(epoch: u64, writer: u8) -> Record {
    let mut record = record(epoch, writer, &[writer]);
    record.list.push(place(200, PlaceKind::Bucket));
    record
}

#[test]
fn with_a_bucket_its_log_up_to_the_marker_is_the_truth() {
    let first = frame(1, End::default(), 1);
    let second = frame(1, first.end(), 2);
    // Keeper 1 was the writer; the bucket never got its last frame.
    let mut bench = Bench::new(settings(1, PlaceKind::Keeper), facts(1, 1), Some(&second));
    bench.does(Input::Tick);
    bench.read(1, bucket_record(1, 1));
    let out = bench.wrote(2);
    assert!(out.contains(&Output::CloseBucket {
        epoch: 2,
        place: place(200, PlaceKind::Bucket)
    }));
    assert_eq!(sent(&out), [] as [&Message; 0]);
    let out = bench.does(Input::BucketClosed {
        place: id(200),
        end: first.end(),
        last: Some(first.clone()),
    });
    assert!(out.contains(&Output::Lead {
        epoch: 2,
        after: first.end()
    }));
    assert!(out.contains(&Output::HoldSubmits(false)));

    // A frame counts when the bucket has it, however long that takes.
    let third = frame(2, first.end(), 3);
    let out = bench.does(Input::Propose {
        frame: third.clone(),
    });
    assert!(out
        .iter()
        .any(|o| matches!(o, Output::Send { to, .. } if *to == id(200))));
    bench.does(Input::Synced { end: third.end() });
    let out = bench.wait_with_referee(10 * LIMIT);
    assert!(!out.contains(&Output::Accepted { position: 2 }));
    assert!(!out.iter().any(|o| matches!(o, Output::WriteReferee { .. })));
    let out = bench.mine(200, third.end(), None);
    assert!(out.contains(&Output::Accepted { position: 2 }));
}

#[test]
fn a_new_keeper_starts_from_the_bucket_when_no_listed_one_does() {
    let mut bench = Bench::new(settings(4, PlaceKind::Keeper), Facts::default(), None);
    bench.does(Input::Tick);
    bench.read(1, bucket_record(1, 1));
    bench.wait(3_900);
    let writes = |out: &[Output]| out.iter().any(|o| matches!(o, Output::WriteReferee { .. }));
    assert!(!writes(&bench.read(1, bucket_record(1, 1))));
    bench.wait(200);
    let out = bench.read(1, bucket_record(1, 1));
    let write = Bench::written(&out);
    assert_eq!(write.writer, id(4));
    assert!(write.notes[0].contains("started from the bucket"));
    bench.wrote(2);
    let first = frame(1, End::default(), 1);
    let (closed, end) = (bench.now, first.end());
    bench.does(Input::BucketClosed {
        place: id(200),
        end,
        last: Some(first),
    });
    // The old writer last looked at the bucket before the marker was there.
    let mut out = Vec::new();
    while !writes(&out) {
        out = bench.wait_with_referee(50);
        assert!(bench.now < closed + 3 * LIMIT);
    }
    assert!(bench.now >= closed + LIMIT);
    let out = [bench.wrote(3), bench.mine(200, end, None)].concat();
    assert!(out.iter().any(|o| matches!(o, Output::Lead { .. })));
}

#[test]
fn only_the_writer_raises_the_format() {
    let mut bench = alone(PlaceKind::Disk);
    bench.node.settings.format = 2;
    let out = bench.does(Input::RaiseFormat(2));
    assert_eq!(Bench::written(&out).format, 2);
    bench.wrote(2);
    let out = bench.does(Input::RaiseFormat(3));
    assert!(!out.iter().any(|o| matches!(o, Output::WriteReferee { .. })));
}

// ---- found by attacking the node ----

fn has_write(out: &[Output]) -> bool {
    out.iter().any(|o| matches!(o, Output::WriteReferee { .. }))
}

fn says_stop(out: &[Output], words: &str) -> bool {
    out.iter()
        .any(|o| matches!(o, Output::Stop(text) if text.contains(words)))
}

/// Keeper 2, listed with keeper 1 and a bucket, has just become the writer and
/// waits for the bucket to be closed.
fn closing() -> (Bench, Frame) {
    let first = frame(1, End::default(), 1);
    let mut bench = Bench::new(settings(2, PlaceKind::Keeper), facts(1, 1), Some(&first));
    bench.does(Input::Tick);
    let mut record = record(1, 1, &[1, 2, 3]);
    record.list.push(place(200, PlaceKind::Bucket));
    bench.read(1, record.clone());
    bench.wait(LIMIT);
    assert!(has_write(&bench.read(1, record)));
    let out = bench.wrote(2);
    assert!(out
        .iter()
        .any(|o| matches!(o, Output::CloseBucket { epoch: 2, .. })));
    (bench, first)
}

#[test]
fn a_writer_that_closes_a_bucket_shows_the_places_that_it_lives() {
    let (mut bench, first) = closing();
    let out = bench.wait(2 * LIMIT);
    let asks = sent(&out)
        .iter()
        .filter(|message| matches!(message, Message::Ask { epoch: 2, .. }))
        .count();
    assert!(asks >= 10, "{asks} signs of life in {out:?}");
    // Its own log may still change: what a place says about its end is no reason
    // to cut that place.
    let more = frame(1, first.end(), 2);
    let message = Message::Mine {
        epoch: 2,
        at: Some(bench.now),
        end: more.end(),
        before: Some(first.end()),
        accepted: 1,
        state: None,
        ground: Ground::default(),
        holds: LIMIT,
        refused: false,
    };
    let out = bench.from(3, message);
    assert!(!out.iter().any(|o| matches!(o, Output::Find { .. })));
    assert!(sent(&out).is_empty(), "{out:?}");
}

#[test]
fn a_writer_replaced_while_it_closes_a_bucket_does_not_know_its_folder_any_more() {
    let (mut bench, _) = closing();
    // The driver may have cut or filled the folder already.
    let out = bench.from(3, Message::Ask { epoch: 3, at: 9 });
    assert!(!confirms(&out));
    assert!(out
        .iter()
        .any(|o| matches!(o, Output::Facts(facts) if facts.epoch == 3)));
    assert!(bench.node.is_over(), "the driver has to make a new node");
}

#[test]
fn a_writer_that_never_begins_to_serve_is_replaced_although_it_goes_on_asking() {
    let (mut bench, _) = copy();
    let gone = Message::Gone {
        epoch: 1,
        next: Some(id(3)),
        leaves: false,
    };
    bench.from(1, gone);
    let mut waited = 0;
    loop {
        let ask = Message::Ask {
            epoch: 2,
            at: waited,
        };
        let mut out = bench.from(3, ask);
        out.extend(bench.wait(200));
        if out.contains(&Output::ReadReferee) {
            out.extend(bench.read(2, record(2, 3, &[1, 2, 3])));
        }
        waited += 200;
        if has_write(&out) {
            break;
        }
        assert!(waited < 7_000, "it confirms a writer that never serves");
    }
    assert!(waited >= 4_000);
}

#[test]
fn a_new_writer_leaves_the_role_to_a_place_whose_log_goes_on_longer() {
    let first = frame(1, End::default(), 1);
    let second = frame(1, first.end(), 2);
    let mut bench = Bench::new(settings(1, PlaceKind::Keeper), facts(1, 0), Some(&first));
    bench.does(Input::Tick);
    bench.read(1, record(1, 1, &[1, 2]));
    bench.wrote(2);
    // The disk of this keeper lost the second frame, which may be accepted.
    let longer = |epoch| Message::Mine {
        epoch,
        at: Some(1),
        end: second.end(),
        before: Some(first.end()),
        accepted: 1,
        state: None,
        ground: Ground::default(),
        holds: LIMIT,
        refused: false,
    };
    let out = bench.from(2, longer(2));
    let gone = Message::Gone {
        epoch: 2,
        next: Some(id(2)),
        leaves: false,
    };
    assert_eq!(sent(&out), [&gone]);
    // The other one does not take over. It gets the role some times more, and more
    // time each time, for it may have lost a race; then its frame goes.
    let mut waits = Vec::new();
    for (epoch, version) in (3u64..).zip(2..) {
        let begin = bench.now;
        let theirs = record(epoch - 1, 1, &[1, 2]);
        while !has_write(&bench.read(version, theirs.clone())) {
            bench.wait(50);
            assert!(bench.now < begin + 10 * LIMIT, "it never goes on");
        }
        waits.push(bench.now - begin);
        bench.wrote(version + 1);
        let out = bench.from(2, longer(epoch));
        if out.iter().any(|o| matches!(o, Output::Find { .. })) {
            break;
        }
        assert!(waits.len() < 20, "{waits:?}");
    }
    let all: u64 = waits.iter().sum();
    assert!(waits[1] > waits[0] && all > 4 * waits[1], "{waits:?}");
}

#[test]
fn a_person_can_force_a_keeper_when_the_referee_was_set_back() {
    let first = frame(1, End::default(), 1);
    let mut bench = Bench::new(settings(2, PlaceKind::Keeper), facts(7, 1), Some(&first));
    bench.does(Input::Tick);
    let old = record(4, 1, &[1, 2]);
    for _ in 0..25 {
        bench.wait(200);
        assert!(!has_write(&bench.read(1, old.clone())));
    }
    assert!(matches!(bench.node.role(), Role::Stopped(text) if text.contains("takeover --force")));
    bench.does(Input::Force {
        note: "takeover --force".to_owned(),
    });
    bench.wait(200);
    let out = bench.read(1, old);
    assert_eq!(Bench::written(&out).epoch, 8);
    let out = bench.wrote(2);
    assert!(sent(&out)
        .iter()
        .any(|m| matches!(m, Message::Ask { epoch: 8, .. })));
}

#[test]
fn a_forced_takeover_goes_on_after_the_record_got_another_version() {
    let first = frame(1, End::default(), 1);
    let mut bench = Bench::new(settings(4, PlaceKind::Keeper), facts(1, 1), Some(&first));
    bench.does(Input::Tick);
    bench.does(Input::Force {
        note: "accept-loss".to_owned(),
    });
    let same = record(1, 1, &[1]);
    assert!(has_write(&bench.read(1, same.clone())));
    // Somebody put a label on the object: another version, the same record.
    bench.does(Input::RefereeWrote(Err(RefereeError::Changed)));
    let mut out = bench.read(2, same.clone());
    if !has_write(&out) {
        bench.wait(200);
        out = bench.read(2, same.clone());
    }
    assert!(has_write(&out), "the person's word was forgotten");
    // But not when another keeper has become the writer meanwhile.
    bench.does(Input::RefereeWrote(Err(RefereeError::Changed)));
    assert!(!has_write(&bench.read(3, record(2, 1, &[1]))));
    bench.wait(200);
    assert!(!has_write(&bench.read(3, record(2, 1, &[1]))));
}

#[test]
fn a_program_that_cannot_read_the_store_is_not_forced_and_says_why() {
    let first = frame(1, End::default(), 1);
    let mut bench = Bench::new(settings(2, PlaceKind::Keeper), facts(1, 1), Some(&first));
    bench.does(Input::Tick);
    bench.does(Input::Force {
        note: "takeover --force".to_owned(),
    });
    let mut newer = record(1, 1, &[1, 2]);
    newer.format = 2;
    let out = bench.read(1, newer);
    assert!(!has_write(&out));
    assert!(says_stop(&out, "format 2"), "{out:?}");
}

#[test]
fn a_copy_with_accepted_frames_that_a_person_gave_up_takes_a_full_copy() {
    let (mut bench, first) = copy();
    // A person made keeper 4 the writer, with an empty log and another list.
    bench.wait(LIMIT);
    let mut new = record(2, 4, &[4]);
    new.notes = vec!["accept-loss".to_owned()];
    bench.read(2, new);
    let message = Message::SetAside {
        epoch: 2,
        after: End::default(),
        end: first.end(),
    };
    let out = bench.from(4, message);
    assert!(
        out.iter()
            .any(|o| matches!(o, Output::CopyFrom { writer, .. } if *writer == id(4))),
        "it refuses for ever: {out:?}"
    );
}

#[test]
fn a_writer_alone_on_its_list_looks_at_the_referee_after_it_stood_still() {
    let mut bench = alone(PlaceKind::Disk);
    // The process may stop between two looks at its clock at any time.
    assert!(bench.node.answers_until() <= bench.now + LIMIT);
    bench.now += 60_000;
    let out = bench.does(Input::Tick);
    assert!(out.contains(&Output::HoldDoor(true)), "{out:?}");
    assert!(out.contains(&Output::ReadReferee));
    assert_eq!(bench.node.answers_until(), 0);
    let mut same = record(1, 1, &[1]);
    same.list[0].kind = PlaceKind::Disk;
    let out = bench.read(1, same);
    assert!(out.contains(&Output::HoldDoor(false)), "{out:?}");
    assert!(bench.node.answers_until() > bench.now);

    // Somebody was made the writer meanwhile.
    bench.now += 60_000;
    bench.does(Input::Tick);
    let out = bench.read(2, record(2, 4, &[1, 4]));
    assert!(out.contains(&Output::Follow { accepted: 0 }));
}

#[test]
fn a_forced_writer_waits_until_the_old_one_has_looked_at_the_referee() {
    // How long a writer that hears nothing goes on without a look.
    let mut old = alone(PlaceKind::Disk);
    let begin = old.now;
    while !old.wait(50).contains(&Output::ReadReferee) {
        assert!(old.now < begin + 100 * LIMIT, "it never looks");
    }
    let looks = old.now - begin;

    let first = frame(1, End::default(), 1);
    let mut bench = Bench::new(settings(4, PlaceKind::Keeper), facts(1, 1), Some(&first));
    bench.does(Input::Tick);
    bench.does(Input::Force {
        note: "accept-loss".to_owned(),
    });
    bench.read(1, record(1, 1, &[1]));
    bench.wrote(2);
    let begin = bench.now;
    while !has_write(&bench.wait_with_referee(50)) {
        assert!(bench.now < begin + 100 * LIMIT, "it never begins");
    }
    let waits = bench.now - begin;
    assert!(
        waits >= looks + LIMIT,
        "a look after {looks} ms, but the new writer waits only {waits} ms"
    );
}

#[test]
fn a_promise_to_one_writer_does_not_end_because_another_one_started_again() {
    let (mut bench, _) = copy();
    // A forced keeper 3 wrote itself into the referee, and starts again at once.
    bench.does(Input::Retire);
    bench.read(2, record(2, 3, &[1, 2, 3]));
    assert!(!confirms(&bench.from(3, Message::Ask { epoch: 3, at: 9 })));
    bench.wait(LIMIT);
    assert!(confirms(&bench.from(3, Message::Ask { epoch: 3, at: 9 })));

    let (mut bench, _) = copy();
    bench.does(Input::Retire);
    bench.read(2, record(2, 3, &[1, 2, 3]));
    let gone = Message::Gone {
        epoch: 2,
        next: None,
        leaves: false,
    };
    bench.from(3, gone);
    assert!(!confirms(&bench.from(1, Message::Ask { epoch: 3, at: 9 })));
}

#[test]
fn a_writer_that_finds_another_one_in_its_epoch_steps_down() {
    let first = frame(1, End::default(), 1);
    let mut bench = writer_with_a_copy(&first);
    // The referee was set back, and somebody else got the same number.
    let other = record(2, 3, &[2, 3]);
    let version = Version("9".to_owned());
    let read = Input::RefereeRead(Ok(Some((version, other))));
    let out = bench.does(read);
    assert!(
        out.iter().any(|o| matches!(o, Output::Follow { .. })),
        "{out:?}"
    );
    assert_eq!(bench.node.answers_until(), 0);
}

#[test]
fn the_last_epoch_there_is_stops_the_keeper_and_not_the_process() {
    let first = frame(1, End::default(), 1);
    let last = u64::MAX;
    let mut bench = Bench::new(settings(1, PlaceKind::Disk), facts(last, 1), Some(&first));
    bench.does(Input::Tick);
    let out = bench.read(1, record(last, 1, &[1]));
    assert!(!has_write(&out));
    assert!(says_stop(&out, "epoch"), "{out:?}");

    let mut bench = Bench::new(settings(1, PlaceKind::Disk), facts(last, 1), Some(&first));
    bench.does(Input::Tick);
    bench.does(Input::Force {
        note: "start --from".to_owned(),
    });
    let out = bench.does(Input::RefereeRead(Ok(None)));
    assert!(says_stop(&out, "epoch"), "{out:?}");
}

#[test]
fn a_keeper_whose_disk_lost_accepted_frames_says_so_when_nobody_else_serves() {
    // It was told that two frames are accepted, and its log has one.
    let first = frame(1, End::default(), 1);
    let mut bench = Bench::new(settings(1, PlaceKind::Disk), facts(1, 2), Some(&first));
    bench.does(Input::Tick);
    let mut out = Vec::new();
    for _ in 0..25 {
        out.extend(bench.wait(200));
        out.extend(bench.read(1, record(1, 1, &[1])));
    }
    assert!(!has_write(&out), "it serves without them");
    assert!(says_stop(&out, "accept-loss"), "nobody hears of it");
    assert!(matches!(bench.node.role(), Role::Stopped(text) if text.contains("accept-loss")));
    // It is said, and a person decides.
    bench.does(Input::Force {
        note: "accept-loss".to_owned(),
    });
    bench.wait(200);
    assert!(has_write(&bench.read(1, record(1, 1, &[1]))));
    bench.wrote(2);
    let out = bench.wait(FORCED_WAITS * LIMIT);
    let noted = |o: &Output| matches!(o, Output::Facts(facts) if facts.accepted == 1);
    assert!(out.iter().any(|o| matches!(o, Output::Lead { .. })));
    assert!(out.iter().any(noted), "the next start is stopped again");
}

#[test]
fn a_bucket_that_no_longer_has_its_last_frame_still_says_where_its_log_ends() {
    let (mut bench, first) = closing();
    let out = bench.does(Input::BucketClosed {
        place: id(200),
        end: first.end(),
        last: None,
    });
    assert!(sent(&out).iter().any(|m| matches!(m, Message::Ask { .. })));
    // Keeper 3 answers all the time, the old writer never.
    let mut out = Vec::new();
    for _ in 0..2 * LIMIT / 200 {
        out.extend(bench.mine(3, first.end(), None));
        out.extend(bench.wait_with_referee(200));
    }
    let shorter = out.iter().find_map(|o| match o {
        Output::WriteReferee { record, .. } => Some(record.list.len()),
        _ => None,
    });
    assert_eq!(shorter, Some(3), "only the old writer leaves the list");
    let out = [
        bench.wrote(3),
        bench.mine(200, first.end(), None),
        bench.mine(3, first.end(), None),
    ]
    .concat();
    assert!(out.contains(&Output::Lead {
        epoch: 2,
        after: first.end()
    }));
}

#[test]
fn a_keeper_whose_disk_lost_its_end_gets_it_back_from_the_bucket() {
    // It is the only keeper, and its log lacks a frame that the bucket has.
    let first = frame(1, End::default(), 1);
    let second = frame(1, first.end(), 2);
    let mut bench = Bench::new(settings(1, PlaceKind::Keeper), facts(1, 2), Some(&first));
    bench.does(Input::Tick);
    let out = bench.read(1, bucket_record(1, 1));
    assert!(has_write(&out), "nobody serves: {out:?}");
    bench.wrote(2);
    let out = bench.does(Input::BucketClosed {
        place: id(200),
        end: second.end(),
        last: Some(second.clone()),
    });
    let after = second.end();
    assert!(out.contains(&Output::Lead { epoch: 2, after }));
}

#[test]
fn a_bucket_that_lost_accepted_frames_is_said_and_not_taken_for_the_truth() {
    let (mut bench, first) = closing();
    assert_eq!(first.end().position, 1);
    let out = bench.does(Input::BucketClosed {
        place: id(200),
        end: End::default(),
        last: None,
    });
    assert!(says_stop(&out, "accept-loss"), "{out:?}");
    assert!(bench.node.is_over(), "its folder may be cut already");
}

#[test]
fn a_confirmation_ends_when_the_place_says_later_that_its_log_is_shorter() {
    let first = frame(1, End::default(), 1);
    let mut bench = writer_with_a_copy(&first);
    let second = frame(2, first.end(), 2);
    let (end, before) = (second.end(), first.end());
    bench.does(Input::Propose { frame: second });
    bench.mine(2, end, Some(2));
    // It starts again, and its disk has lost the frame.
    bench.wait(100);
    bench.mine(2, before, Some(1));
    let out = bench.does(Input::Synced { end });
    assert!(!out.contains(&Output::Accepted { position: 2 }));
    let out = bench.mine(2, end, Some(2));
    assert!(out.contains(&Output::Accepted { position: 2 }));

    // An older message that arrives late changes nothing.
    let third = frame(2, end, 3);
    bench.does(Input::Propose {
        frame: third.clone(),
    });
    bench.wait(100);
    let sent_at = bench.now;
    bench.wait(100);
    bench.mine(2, third.end(), Some(3));
    let late = Message::Mine {
        epoch: 2,
        at: Some(sent_at),
        end,
        before: None,
        accepted: 1,
        state: None,
        ground: Ground::default(),
        holds: LIMIT,
        refused: false,
    };
    bench.from(2, late);
    let out = bench.does(Input::Synced { end: third.end() });
    assert!(out.contains(&Output::Accepted { position: 3 }));
}

#[test]
fn a_bucket_that_was_closed_before_this_process_stood_still_is_asked_again() {
    let first = frame(1, End::default(), 1);
    let mut bench = Bench::new(settings(1, PlaceKind::Keeper), facts(1, 1), Some(&first));
    bench.does(Input::Tick);
    assert!(has_write(&bench.read(1, bucket_record(1, 1))));
    bench.wrote(2);
    // Somebody else may have closed the bucket after it, and served.
    bench.now += 60_000;
    let end = first.end();
    let out = bench.does(Input::BucketClosed {
        place: id(200),
        end,
        last: Some(first),
    });
    assert!(!out.iter().any(|o| matches!(o, Output::Lead { .. })));
    let out = [out, bench.wait(LIMIT / 2)].concat();
    let asks = |o: &Output| {
        matches!(o, Output::Send { to, message: Message::Accepted { at: Some(_), .. } }
            if *to == id(200))
    };
    assert!(out.iter().any(asks), "{out:?}");
    let out = bench.mine(200, end, None);
    assert!(out.contains(&Output::Lead {
        epoch: 2,
        after: end
    }));
    assert!(out.contains(&Output::HoldDoor(false)));
}

#[test]
fn a_writer_alone_does_not_trust_an_answer_of_the_referee_that_it_gets_late() {
    // It becomes the writer.
    let first = frame(1, End::default(), 1);
    let mut start = Bench::new(settings(1, PlaceKind::Disk), facts(1, 1), Some(&first));
    start.does(Input::Tick);
    assert!(has_write(&start.read(1, record(1, 1, &[1]))));
    // It is the writer already.
    let mut format = alone(PlaceKind::Disk);
    format.node.settings.format = 2;
    assert!(has_write(&format.does(Input::RaiseFormat(2))));

    for mut bench in [start, format] {
        // The answer was right when it was given, before the process stood still.
        bench.now += 60_000;
        let out = bench.wrote(2);
        assert!(!out.iter().any(|o| matches!(o, Output::Lead { .. })));
        assert_eq!(bench.node.answers_until(), 0);
        assert!(!out.contains(&Output::HoldDoor(false)), "{out:?}");
        assert!(out.contains(&Output::ReadReferee));
        let same = bench.node.record.clone();
        bench.does(Input::RefereeRead(Ok(same)));
        assert!(bench.node.answers_until() > bench.now);
    }
}

#[test]
fn a_late_request_for_a_full_copy_is_not_obeyed_by_a_log_that_fits_by_now() {
    let (mut bench, first) = copy();
    // It is off the list, was far behind, and has caught up.
    bench.read(2, record(1, 1, &[1, 3]));
    let end = End::default();
    let out = bench.from(
        1,
        Message::CopyAll {
            epoch: 1,
            end,
            life: 1,
        },
    );
    assert!(!bench.node.is_over(), "{out:?}");
    let end = first.end();
    let out = bench.from(
        1,
        Message::CopyAll {
            epoch: 1,
            end,
            life: 1,
        },
    );
    assert!(out.iter().any(|o| matches!(o, Output::CopyFrom { .. })));
}

#[test]
fn a_keeper_that_was_pushed_out_starts_from_the_bucket_later_each_time() {
    // It hears no writer and nobody answers it, but the listed writer lives, and
    // comes back each time.
    let mut bench = Bench::new(settings(4, PlaceKind::Keeper), Facts::default(), None);
    bench.does(Input::Tick);
    let mut waits = Vec::new();
    for round in 0..3 {
        let begin = bench.now;
        let theirs = bucket_record(1 + 2 * round, 1);
        while !has_write(&bench.read(1, theirs.clone())) {
            bench.wait(100);
            assert!(bench.now < begin + 100_000);
        }
        waits.push(bench.now - begin);
        // Its write wins, and then the other one takes over again.
        bench.wrote(1);
        bench.does(Input::BucketClosed {
            place: id(200),
            end: End::default(),
            last: None,
        });
        bench.read(1, bucket_record(3 + 2 * round, 1));
    }
    assert!(
        waits[1] >= waits[0] * 3 / 2 && waits[2] >= waits[1],
        "{waits:?}"
    );
}

#[test]
fn a_start_from_the_bucket_is_tried_again_soon_after_the_referee_was_away() {
    let mut bench = Bench::new(settings(4, PlaceKind::Keeper), Facts::default(), None);
    bench.does(Input::Tick);
    let away = || Input::RefereeWrote(Err(RefereeError::Away("not there".to_owned())));
    let mut last = None;
    for _ in 0..6 {
        while !has_write(&bench.read(1, bucket_record(1, 1))) {
            bench.wait(100);
            assert!(bench.now < last.unwrap_or(bench.now) + 2 * LIMIT);
        }
        bench.does(away());
        last = Some(bench.now);
    }
}

#[test]
fn a_keeper_that_starts_from_a_bucket_knows_when_the_bucket_lost_frames() {
    let first = frame(1, End::default(), 1);
    let second = frame(1, first.end(), 2);
    let mut bench = Bench::new(settings(4, PlaceKind::Keeper), facts(1, 2), Some(&second));
    bench.does(Input::Tick);
    bench.read(1, bucket_record(1, 1));
    bench.wait(4_100);
    assert!(has_write(&bench.read(1, bucket_record(1, 1))));
    bench.wrote(2);
    let out = bench.does(Input::BucketClosed {
        place: id(200),
        end: first.end(),
        last: Some(first),
    });
    assert!(says_stop(&out, "accept-loss"), "{out:?}");
}

#[test]
fn large_frames_that_wait_for_their_check_are_bounded_by_bytes() {
    let (mut bench, first) = copy();
    let large = vec![7; 4 << 20];
    let (mut end, mut kept) = (first.end(), 0);
    for _ in 0..40 {
        let mut head = frame(1, end, 1).head;
        head.prev = end.hash;
        let next = Frame::new(head, &large, &[]);
        end = next.end();
        let bytes = next.bytes().clone();
        bench.from(1, Message::Frame { epoch: 1, bytes });
        kept = bench.node.incoming.len();
    }
    assert!((2..=20).contains(&kept), "{kept} frames of 4 MiB wait");
}

/// What the referee knows of keeper `number`.
fn marks(record: &mut Record, number: u8, ground: Ground) {
    for place in &mut record.list {
        if place.id == id(number) {
            place.ground = ground;
        }
    }
}

fn on_memory(life: u64, turn: u64) -> Ground {
    Ground {
        life,
        turn,
        memory: true,
        lost: false,
    }
}

/// Keeper `number` answers, and its word stands on this.
fn word_on(bench: &mut Bench, number: u8, end: End, ground: Ground) -> Vec<Output> {
    let message = Message::Mine {
        epoch: bench.node.facts.epoch,
        at: Some(bench.now),
        end,
        before: None,
        accepted: 0,
        state: None,
        ground,
        holds: LIMIT,
        refused: false,
    };
    bench.from(number, message)
}

#[test]
fn a_word_on_memory_counts_when_the_referee_has_it() {
    let first = frame(1, End::default(), 1);
    let mut bench = writer_with_a_copy(&first);
    let end = bench.node.log.written();
    let next = frame(2, end, 9);
    bench.does(Input::Propose {
        frame: next.clone(),
    });
    bench.does(Input::Synced { end: next.end() });
    let ground = on_memory(7, 1);
    let mut out = word_on(&mut bench, 2, next.end(), ground);
    out.extend(bench.wait(50));
    let position = next.end().position;
    assert!(!out.contains(&Output::Accepted { position }));
    let marked = Bench::written(&out).list.clone();
    let of_two = marked.iter().find(|place| place.id == id(2)).unwrap();
    assert_eq!(of_two.ground, ground);
    let out = bench.wrote(9);
    assert!(out.contains(&Output::Accepted { position }), "{out:?}");
}

#[test]
fn a_late_word_of_an_earlier_process_counts_for_nothing() {
    let first = frame(1, End::default(), 1);
    let mut bench = writer_with_a_copy(&first);
    let next = frame(2, bench.node.log.written(), 9);
    bench.does(Input::Propose {
        frame: next.clone(),
    });
    bench.does(Input::Synced { end: next.end() });
    let lost = Ground {
        life: 8,
        turn: 1,
        memory: false,
        lost: true,
    };
    word_on(&mut bench, 2, End::default(), lost);
    let out = word_on(
        &mut bench,
        2,
        next.end(),
        Ground {
            life: 7,
            ..Ground::default()
        },
    );
    let position = next.end().position;
    assert!(!out.contains(&Output::Accepted { position }), "{out:?}");
}

#[test]
fn who_lost_its_memory_does_not_take_over() {
    let first = frame(1, End::default(), 1);
    let mut known = facts(1, 1);
    known.grounds = vec![Ground::default()];
    for (memory, lost) in [(false, false), (true, true)] {
        let mut bench = Bench::new(settings(2, PlaceKind::Keeper), known.clone(), Some(&first));
        let mut record = record(1, 1, &[1, 2]);
        if memory {
            marks(&mut record, 2, on_memory(0, 3));
        }
        bench.does(Input::Tick);
        bench.read(1, record);
        assert_eq!(bench.node.ground().lost, lost);
        let out = bench.wait_with_referee(10_000);
        let takes = out
            .iter()
            .any(|output| matches!(output, Output::WriteReferee { .. }));
        assert_eq!(takes, !lost, "{out:?}");
    }
}

#[test]
fn files_that_name_the_marked_ground_lost_nothing() {
    let first = frame(1, End::default(), 1);
    let mark = on_memory(3, 1);
    let mut known = facts(1, 1);
    known.grounds = vec![Ground::default(), mark];
    let mut bench = Bench::new(settings(2, PlaceKind::Keeper), known, Some(&first));
    let mut record = record(1, 1, &[1, 2]);
    marks(&mut record, 2, mark);
    bench.does(Input::Tick);
    bench.read(1, record);
    assert!(!bench.node.ground().lost);
}

#[test]
fn only_a_word_to_this_process_makes_it_whole() {
    let first = frame(1, End::default(), 1);
    let mut known = facts(1, 1);
    known.grounds = vec![Ground::default()];
    let mut bench = Bench::new(settings(2, PlaceKind::Keeper), known, Some(&first));
    let mut record = record(1, 1, &[1, 2]);
    marks(&mut record, 2, on_memory(0, 3));
    bench.does(Input::Tick);
    bench.read(1, record);
    let life = bench.node.ground().life;
    let word = |life| Message::Accepted {
        epoch: 1,
        at: Some(5),
        end: first.end(),
        life,
        heard: true,
    };
    bench.from(1, word(life + 1));
    assert!(bench.node.ground().lost);
    bench.from(1, word(life));
    assert!(!bench.node.ground().lost);
}

#[test]
fn a_writer_hands_over_to_a_copy_that_has_everything_on_its_disk() {
    let first = frame(1, End::default(), 1);
    let gone = |out: &[Output]| {
        sent(out).iter().any(
            |message| matches!(message, Message::Gone { next, leaves: false, .. } if *next == Some(id(2))),
        )
    };
    let mut bench = writer_with_a_copy(&first);
    let out = bench.does(Input::HandOver { to: id(2) });
    assert!(gone(&out), "{out:?}");

    // One that stands on memory gets nothing, and the wish is forgotten.
    let mut bench = writer_with_a_copy(&first);
    word_on(&mut bench, 2, first.end(), on_memory(7, 1));
    let mut out = bench.does(Input::HandOver { to: id(2) });
    for _ in 0..40 {
        out.extend(bench.wait(50));
        out.extend(word_on(&mut bench, 2, first.end(), on_memory(7, 1)));
    }
    assert!(!gone(&out));
    out = word_on(
        &mut bench,
        2,
        first.end(),
        Ground {
            life: 8,
            ..Ground::default()
        },
    );
    out.extend(bench.wait(50));
    assert!(!gone(&out));
}
