//! A call with a fault in it cannot write what the store must never hold.

use std::sync::Arc;

use crate::common::layouts::{faults, small, Machine};
use crate::common::work::{submission, QUEUE};
use rustvello_celler::call::{Call, Kind, Local, Reply};
use rustvello_celler::link::Door;
use rustvello_celler::rows::queue::{Entry, InLine, Shown};
use rustvello_celler::state::App;
use rustvello_celler::tx::Tx;
use rustvello_core::error::RustvelloResult;
use rustvello_proto::identifiers::TaskLanguage;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
enum Fault {
    /// Nobody would ever deliver it.
    HiddenWithoutALine,
    InTheLineOfNoLimit,
    CalledButWaiting,
}

/// Changes a queued run, first as it may, then as it may not.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Faulty {
    fault: Fault,
}

impl Call for Faulty {
    const NAME: &'static str = "FaultyForATest";
    const KIND: Kind = Kind::Write;
    type Answer = ();

    fn run(&self, tx: &mut Tx<'_>) -> RustvelloResult<Reply<()>> {
        let entry = tx.app().all::<Entry>().next().expect("a run is queued");
        let mut entry = Entry {
            delivered: entry.delivered + 1,
            ..entry
        };
        tx.put(entry.clone())?;
        let line = |called| {
            Some(Box::new(InLine {
                rate: 1_000,
                since: 0,
                called,
            }))
        };
        match self.fault {
            Fault::HiddenWithoutALine => entry.shown = Shown::Waiting,
            Fault::InTheLineOfNoLimit => entry.line = line(Some(0)),
            Fault::CalledButWaiting => entry.line = line(None),
        }
        tx.put(entry)?;
        Ok(().into())
    }
}

#[tokio::test]
async fn a_change_that_breaks_a_row_is_refused_with_all_of_its_call() {
    let machine = Machine::new(1, small());
    machine.start().unwrap();
    let on = machine.backends();
    let run = submission();
    let id = run.invocation.invocation_id.clone();
    on.publication.submit(run).await.unwrap();
    let store = machine.store();
    let entries = || {
        let all = store
            .look(|state| -> Vec<Entry> { state.apps().flat_map(App::all::<Entry>).collect() });
        all.unwrap()
    };
    let before = entries();
    assert_eq!(before.len(), 1);

    for fault in [
        Fault::HiddenWithoutALine,
        Fault::InTheLineOfNoLimit,
        Fault::CalledButWaiting,
    ] {
        let (job, answer) = Local::new(Some(Arc::from("shop")), Faulty { fault });
        store.submit(job);
        assert!(answer.await.unwrap().is_err(), "{fault:?} is written");
        assert_eq!(entries(), before, "{fault:?}");
        assert_eq!(store.look(faults).unwrap(), None, "{fault:?}");
    }

    let delivery = on
        .broker
        .deliver_for_language_from_queue(TaskLanguage::Rust, QUEUE)
        .await;
    assert_eq!(delivery.unwrap().unwrap().invocation_id, id);
}
