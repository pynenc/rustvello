//! The state thread of a keeper in a group, told things in an exact order.

use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rustvello_celler_log::frame::Head;
use rustvello_celler_log::sim::SimDisk;
use rustvello_celler_log::{End, Folder, Frame, Options};
use rustvello_core::error::RustvelloResult;
use tokio::sync::oneshot;

use super::{folder, id, link, on, settings, write, Keep, Look};
use crate::call::{to_wire, Entry, Job, Local, Reply};
use crate::keeper::chores::Chores;
use crate::keeper::clock::{machine_clocks, steady};
use crate::keeper::copy::Direct;
use crate::keeper::decider::{AtWork, Back, Begin, Decider, Mode, Shared, ToState};
use crate::keeper::files::StoreFiles;
use crate::keeper::gate::{is_ask_again, Gate};
use crate::keeper::load::Loaded;
use crate::keeper::Line;
use crate::rows::{Carry, FORMAT};

/// A state thread that has not begun: what it is told now waits in this order.
struct Bench {
    decider: Decider,
    to: Sender<ToState>,
    gate: Arc<Gate>,
    shared: Arc<Shared>,
    /// The end of its log, and the last frame.
    end: End,
    last: Frame,
    _chores: Receiver<Box<dyn FnOnce() + Send>>,
}

impl Bench {
    /// On a folder with a few frames.
    async fn new() -> Self {
        let sim = SimDisk::new(31);
        {
            let store = on(sim.boot(), settings()).unwrap();
            write(&link(&store), 1, "old").await.unwrap();
            store.close().unwrap();
        }
        let disk = sim.boot();
        let options = Options {
            log_file_bytes: settings().log_file_bytes,
        };
        let (folder_, _) = Folder::open(Arc::clone(&disk), &folder(), options).unwrap();
        let (facts, end, reader) = (folder_.facts().clone(), folder_.end(), folder_.reader());
        let last = reader.frame(end.position).unwrap().unwrap();
        let gate = Arc::new(Gate::new(Box::new(steady)));
        let (to, from) = channel();
        let (to_chores, chores) = channel();
        let back: Arc<dyn Back> = Arc::new(Direct(Mutex::new(folder_)));
        let begin = Begin {
            loaded: Loaded::default(),
            store: facts.store.unwrap(),
            epoch: 1,
            mode: Mode::Copy,
            settings: settings(),
        };
        let shared = Arc::new(Shared::new());
        let decider = Decider::new(
            begin,
            Arc::new(StoreFiles::new(reader, 0)),
            Arc::clone(&gate),
            back,
            Arc::clone(&shared),
            from,
            machine_clocks(),
            AtWork::open(&*disk, &folder()),
            Chores::new(to_chores, to.clone(), None, 0, Vec::new()),
        );
        Self {
            decider,
            to,
            gate,
            shared,
            end,
            last,
            _chores: chores,
        }
    }

    fn tell(&self, work: impl FnOnce(&mut Decider) + Send + 'static) {
        let _ = self.to.send(ToState::Do(Box::new(work)));
    }

    fn follow(&self) {
        let accepted = self.end.position;
        let generation = self.gate.next_generation(accepted);
        self.tell(move |decider| {
            decider.follow(generation, accepted);
        });
    }

    fn lead(&self) {
        let (after, store) = (self.end, self.last.head.store);
        let generation = self.gate.next_generation(after.position);
        self.tell(move |decider| {
            decider.lead(generation, 2, after, store);
        });
    }

    fn look(&self, near: bool) -> oneshot::Receiver<RustvelloResult<Reply<Vec<u8>>>> {
        let call = to_wire(&Look { key: 1 }).unwrap();
        let (job, answer) = Entry::of::<Look>()
            .start(Some("app".into()), None, None, None, &call)
            .unwrap();
        self.send(job, near);
        answer
    }

    fn send(&self, job: Box<dyn Job>, near: bool) {
        let since = steady();
        let _ = self.to.send(ToState::Job { job, near, since });
    }
}

#[tokio::test]
async fn a_read_for_the_writer_is_not_answered_by_a_keeper_that_lost_its_place_meanwhile() {
    let bench = Bench::new().await;
    bench.follow();
    bench.lead();
    let (for_the_writer, for_any) = (bench.look(false), bench.look(true));
    // Another keeper writes from here on: this one knows only what was before.
    bench.follow();
    let (to, _stays) = (bench.to.clone(), bench._chores);
    let thread = std::thread::spawn(move || bench.decider.run());
    let error = for_the_writer.await.unwrap().err().expect("no old answer");
    assert!(is_ask_again(&error), "{error}");
    assert!(
        for_any.await.unwrap().is_ok(),
        "a copy answers those who take an old answer"
    );
    let _ = to.send(ToState::Stop);
    thread.join().unwrap();
}

#[tokio::test]
async fn a_keeper_that_cannot_look_at_a_frame_does_not_say_that_it_is_wrong() {
    let mut bench = Bench::new().await;
    let accepted = bench.end.position;
    let generation = bench.gate.next_generation(accepted);
    bench.decider.follow(generation, accepted).unwrap();
    let head = Head {
        position: accepted + 1,
        prev: bench.end.hash,
        ..bench.last.head
    };
    let wrong = Frame::new(head, &[], &[]);
    assert_eq!(
        bench.decider.check(&wrong),
        Some(true),
        "nothing changes in it"
    );
    let newer = Head {
        format: FORMAT + 1,
        ..head
    };
    // A version that is too old for it is no reason for the writer to go.
    assert_eq!(bench.decider.check(&Frame::new(newer, &[], &[])), None);
    assert!(bench.gate.stopped().is_some());

    let mut bench = Bench::new().await;
    bench.decider.stop(Line::Damage {
        what: "a bad file".into(),
    });
    assert_eq!(bench.decider.check(&wrong), None);
}

/// Two logs that are different can be equally long.
#[tokio::test]
async fn a_keeper_does_not_write_on_when_its_log_ends_with_another_frame() {
    let mut bench = Bench::new().await;
    let accepted = bench.end.position;
    let generation = bench.gate.next_generation(accepted);
    bench.decider.follow(generation, accepted).unwrap();
    let (store, mut after) = (bench.last.head.store, bench.end);
    after.hash = bench.last.head.prev;
    assert_eq!(bench.decider.lead(generation, 2, after, store), None);
    let lines = Chores::status(&bench.decider).lines;
    assert!(
        matches!(lines[..], [Line::HashDifference { .. }]),
        "{lines:?}"
    );
    assert!(bench.gate.stopped().is_some());
}

/// A slow store must not work for those who have gone and ask again somewhere else.
#[tokio::test]
async fn calls_that_nobody_waits_for_are_not_decided_but_a_change_is_made() {
    let bench = Bench::new().await;
    bench.follow();
    bench.lead();
    let app: Option<Arc<str>> = Some("app".into());
    let keep = |key| Keep {
        key,
        text: "new".into(),
    };
    let (read, _) = Local::new(app.clone(), Look { key: 1 });
    bench.send(read, false);
    let (change, _) = Local::new(app.clone(), keep(2));
    bench.send(change, false);
    // Its caller hears that it never ran, and asks again.
    let call = to_wire(&keep(3)).unwrap();
    let (late, answer) = Entry::of::<Keep>()
        .start(app, None, Some(Duration::ZERO), None, &call)
        .unwrap();
    bench.send(late, false);

    let (to, shared) = (bench.to.clone(), Arc::clone(&bench.shared));
    let (gate, _stays) = (Arc::clone(&bench.gate), bench._chores);
    let thread = std::thread::spawn(move || bench.decider.run());
    let error = answer.await.unwrap().err().expect("it is too late");
    assert!(is_ask_again(&error), "{error}");
    let (tell, seen) = oneshot::channel();
    let _ = to.send(ToState::Do(Box::new(move |decider| {
        let app = decider.engine.state.app(1).unwrap();
        let _ = tell.send([1, 2, 3].map(|key| app.has::<Carry>(&id(key))));
    })));
    assert_eq!(seen.await.unwrap(), [true, true, false]);
    let flow = shared.flow.status(&gate.accept, Vec::new());
    assert_eq!(flow.dropped, 2);
    // Nobody writes its frames here.
    let _ = to.send(ToState::Accepted(u64::MAX));
    let _ = to.send(ToState::Stop);
    thread.join().unwrap();
}

/// The nightly check of the indexes: the rows are the truth.
#[tokio::test]
async fn an_index_that_does_not_follow_from_its_rows_is_made_again_and_told() {
    let mut bench = Bench::new().await;
    let accepted = bench.end.position;
    let generation = bench.gate.next_generation(accepted);
    bench.decider.follow(generation, accepted).unwrap();
    let decider = &mut bench.decider;
    let (no, app) = decider.engine.state.apps.iter_mut().next_back().unwrap();
    let no = *no;
    app.index.store.payload_bytes += 1;
    Chores::audit(decider, no);
    let app = &decider.engine.state.apps[&no];
    assert!(app.index == app.rebuilt_index());
    let told = Chores::status(decider).lines;
    let is_told = |line: &Line| matches!(line, Line::Damage { what } if what.contains("index"));
    assert!(told.iter().any(is_told), "{told:?}");
}
