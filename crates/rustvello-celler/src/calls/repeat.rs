//! The first answer for a repeated request (rule 17).
//!
//! A call that only asks for something to do, and finds nothing, is not kept
//! ([`crate::call::Call::asks`]): it did nothing that a repeat could do twice.

use std::sync::Arc;

use rustvello_core::error::{RustvelloError, RustvelloResult};

use crate::body::Body;
use crate::call::RequestId;
use crate::engine::Engine;
use crate::rows::store::{Answer, Caller};
use crate::state::{App, State, STORE_APP};
use crate::tx::{Times, Tx};

/// A client that asked nothing for this long, in microseconds of wall time, is
/// gone: an hour. It repeats a request for half an hour at most.
const KEPT: i64 = 3_600_000_000;

/// The time of a caller's last request is kept in steps of a minute.
const STEP: i64 = 60_000_000;

/// From this size on an answer lies beside the rows, not in memory.
const LARGE: usize = 64 * 1024;

/// Answers dropped per request at most, and per frame (rule 27).
const DROPS: (usize, usize) = (100, 1_000);

/// The stored answer of this request, when it was done before. An answer that
/// cannot be read is an error, and so is a copy that comes when its client is
/// done with it: doing the request again would do it twice.
pub(crate) fn first_answer(tx: &Tx<'_>, request: &RequestId) -> RustvelloResult<Option<Vec<u8>>> {
    if let Some(row) = tx.get::<Answer>(&(request.client, request.no)) {
        return Ok(Some(tx.read_body(&row.answer)?.to_vec()));
    }
    match tx.get::<Caller>(&request.client) {
        Some(caller) if request.no < caller.open => Err(RustvelloError::connection_err(
            "a late copy of a request that is settled",
        )),
        _ => Ok(None),
    }
}

/// Whether this request was done before and its answer is still stored.
pub(crate) fn is_known(state: &State, app: Option<&str>, request: &RequestId) -> bool {
    let no = app.map_or(Some(STORE_APP), |app| state.app_no(app));
    let app = no.and_then(|no| state.app(no));
    app.is_some_and(|app| app.has::<Answer>(&(request.client, request.no)))
}

/// Store the answer in the same change set as its effect, and drop those that
/// the client has.
pub(crate) fn remember(tx: &mut Tx<'_>, request: RequestId, answer: &[u8]) -> RustvelloResult<()> {
    let RequestId { client, no, open } = request;
    let caller = tx.get::<Caller>(&client);
    let open = caller.map_or(open, |caller| caller.open.max(open));
    let at = tx.now() - tx.now().rem_euclid(STEP);
    tx.put(Caller { client, open, at })?;
    drop_answers(tx, client, open, DROPS.0)?;
    let answer = if answer.len() < LARGE {
        Body::Here(Arc::from(answer))
    } else {
        tx.put_body(answer)?
    };
    tx.put(Answer { client, no, answer })
}

/// Drop stored answers with a smaller number than `below`; how many.
fn drop_answers(tx: &mut Tx<'_>, client: u64, below: u64, most: usize) -> RustvelloResult<usize> {
    let old: Vec<u64> = tx
        .app()
        .range::<Answer>((client, 0)..(client, below))
        .take(most)
        .map(|row| row.no)
        .collect();
    for no in &old {
        tx.delete::<Answer>(&(client, *no))?;
    }
    Ok(old.len())
}

/// Clients seen for the last time before this are gone.
fn end(times: Times) -> (i64, u64) {
    (times.wall.saturating_sub(KEPT), 0)
}

/// Whether a client is gone.
pub(crate) fn has_old(app: &App, times: Times) -> bool {
    app.index()
        .store
        .callers
        .first()
        .is_some_and(|at| *at < end(times))
}

/// Forget the clients that are gone, with the answers they left.
pub(crate) fn drop_old(engine: &mut Engine) -> RustvelloResult<()> {
    let times = engine.times();
    let end = end(times);
    let due: Vec<u32> = engine
        .state
        .busy_apps()
        .filter(|app| has_old(app, times))
        .map(|app| app.no)
        .collect();
    let mut room = DROPS.1;
    // One change per app: a fault in one of them holds up no other.
    let done: Vec<RustvelloResult<()>> = due
        .into_iter()
        .map(|app| engine.upkeep(|tx| drop_callers(tx, app, end, &mut room)))
        .collect();
    done.into_iter().collect()
}

fn drop_callers(
    tx: &mut Tx<'_>,
    app: u32,
    end: (i64, u64),
    room: &mut usize,
) -> RustvelloResult<()> {
    tx.enter_no(app);
    let callers = &tx.app().index().store.callers;
    let gone: Vec<u64> = callers
        .range(..end)
        .take(*room)
        .map(|(_, client)| *client)
        .collect();
    for client in gone {
        *room -= drop_answers(tx, client, u64::MAX, *room)?;
        if *room == 0 {
            return Ok(());
        }
        tx.delete::<Caller>(&client)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::body::There;
    use crate::call::{from_wire, to_wire, Entry};
    use crate::tx::Times;

    struct NoFiles;
    impl crate::body::Files for NoFiles {
        fn there(&self, _: &There) -> RustvelloResult<bytes::Bytes> {
            Err(RustvelloError::payload_corrupt("no files"))
        }
        fn blob(&self, _: &str) -> RustvelloResult<Option<bytes::Bytes>> {
            Ok(None)
        }
        fn has_blob(&self, _: &str) -> bool {
            false
        }
    }

    crate::call! {
        /// Counts, so that doing it twice shows.
        Write Bump { long: bool } -> (u64, String) = bump
    }
    crate::call! {
        Write StartRun {} -> u64 = start, starts = always
    }
    crate::call! {
        /// Takes a number when there is something to do.
        Write Look { there: bool } -> Option<u64> = look, asks = true
    }
    fn look(call: &Look, tx: &mut Tx<'_>) -> RustvelloResult<Option<u64>> {
        call.there.then(|| tx.next_seq()).transpose()
    }
    fn bump(call: &Bump, tx: &mut Tx<'_>) -> RustvelloResult<(u64, String)> {
        let text = if call.long {
            "x".repeat(LARGE)
        } else {
            String::new()
        };
        Ok((tx.next_seq()?, text))
    }
    fn start(_: &StartRun, tx: &mut Tx<'_>) -> RustvelloResult<u64> {
        tx.next_seq()
    }
    fn always(_: &StartRun) -> bool {
        true
    }

    fn engine() -> Engine {
        Engine::new(State::default(), Arc::new(NoFiles))
    }

    fn try_ask<C: crate::call::Call>(
        engine: &mut Engine,
        request: RequestId,
        call: &C,
    ) -> RustvelloResult<C::Answer> {
        let (mut job, answer) = Entry::of::<C>()
            .start(
                Some(Arc::from("app")),
                Some(request),
                None,
                None,
                &to_wire(call).unwrap(),
            )
            .unwrap();
        engine.run(&mut *job).unwrap();
        job.finish();
        let answer = answer.blocking_recv().unwrap()?;
        from_wire(&answer.resolve(&NoFiles).unwrap())
    }

    fn request(no: u64, open: u64) -> RequestId {
        RequestId {
            client: 7,
            no,
            open,
        }
    }

    fn ask<C: crate::call::Call>(engine: &mut Engine, no: u64, call: &C) -> C::Answer {
        try_ask(engine, request(no, 0), call).unwrap()
    }

    fn answers(engine: &Engine) -> usize {
        engine.state.app(1).unwrap().len::<Answer>()
    }

    fn begin(engine: &mut Engine, position: u64, wall: i64) {
        let _ = engine.end();
        engine.begin(Some(position), Times { wall, store: wall });
        drop_old(engine).unwrap();
    }

    #[test]
    fn a_repeat_gets_the_first_answer() {
        let mut engine = engine();
        begin(&mut engine, 1, 0);
        for long in [false, true] {
            let first = ask(&mut engine, u64::from(long), &Bump { long });
            assert_eq!(ask(&mut engine, u64::from(long), &Bump { long }), first);
            let other = ask(&mut engine, 10 + u64::from(long), &Bump { long });
            assert!(other.0 > first.0);
        }
        engine.state.audit().unwrap();
    }

    #[test]
    fn a_call_that_finds_nothing_to_do_changes_nothing() {
        let mut engine = engine();
        begin(&mut engine, 1, 0);
        // The app gets its number.
        ask(&mut engine, 0, &Bump { long: false });
        begin(&mut engine, 2, 0);
        for no in 1..4 {
            assert_eq!(ask(&mut engine, no, &Look { there: false }), None);
        }
        assert!(!engine.changed());
        // Now it finds something: nobody else gets that, so a repeat has to.
        let found = ask(&mut engine, 4, &Look { there: true });
        assert_eq!(ask(&mut engine, 4, &Look { there: true }), found);
        assert_eq!(answers(&engine), 2);
        engine.state.audit().unwrap();
    }

    #[test]
    fn a_repeat_of_i_start_is_not_answered_from_the_stored_answer() {
        let mut engine = engine();
        begin(&mut engine, 1, 0);
        assert_eq!(ask(&mut engine, 1, &StartRun {}), 1);
        assert_eq!(ask(&mut engine, 1, &StartRun {}), 2);
        assert_eq!(answers(&engine), 0);
    }

    #[test]
    fn a_late_copy_of_i_start_is_refused_when_its_client_is_done_with_it() {
        let mut engine = engine();
        begin(&mut engine, 1, 0);
        assert_eq!(
            try_ask(&mut engine, request(5, 5), &StartRun {}).unwrap(),
            1
        );
        // Its number is still open: it is decided again.
        assert_eq!(
            try_ask(&mut engine, request(5, 5), &StartRun {}).unwrap(),
            2
        );
        let bump = Bump { long: false };
        try_ask(&mut engine, request(6, 5), &bump).unwrap();
        try_ask(&mut engine, request(5, 5), &StartRun {}).unwrap();
        // The client went on without the answer, and said so with this one.
        try_ask(&mut engine, request(7, 6), &bump).unwrap();
        try_ask(&mut engine, request(5, 5), &StartRun {}).unwrap_err();
        assert!(try_ask(&mut engine, request(8, 6), &StartRun {}).is_ok());
    }

    #[test]
    fn a_request_that_was_done_is_known_until_its_client_has_the_answer() {
        let mut engine = engine();
        begin(&mut engine, 1, 0);
        let bump = Bump { long: false };
        let known = |engine: &Engine, app, no| is_known(&engine.state, app, &request(no, 0));
        assert!(!known(&engine, Some("app"), 0));
        try_ask(&mut engine, request(0, 0), &bump).unwrap();
        assert!(known(&engine, Some("app"), 0));
        assert!(!known(&engine, Some("app"), 1));
        assert!(!known(&engine, Some("other"), 0) && !known(&engine, None, 0));
        try_ask(&mut engine, request(1, 1), &bump).unwrap();
        assert!(!known(&engine, Some("app"), 0));
    }

    #[test]
    fn an_answer_goes_when_its_client_has_it_and_a_late_copy_is_refused() {
        let mut engine = engine();
        begin(&mut engine, 1, 0);
        let bump = Bump { long: false };
        // Five requests at once, of which the first two are settled when the sixth comes.
        for no in 0..5 {
            try_ask(&mut engine, request(no, 0), &bump).unwrap();
        }
        assert_eq!(answers(&engine), 5);
        let sixth = try_ask(&mut engine, request(5, 2), &bump).unwrap();
        assert_eq!(answers(&engine), 4);
        assert!(try_ask(&mut engine, request(1, 0), &bump).is_err(), "late");
        assert_eq!(try_ask(&mut engine, request(5, 2), &bump).unwrap(), sixth);
        assert_eq!(
            try_ask(&mut engine, request(6, 2), &bump).unwrap().0,
            sixth.0 + 1
        );
        // A request sent earlier that comes later does not open what is settled.
        try_ask(&mut engine, request(4, 0), &bump).unwrap();
        assert!(try_ask(&mut engine, request(0, 0), &bump).is_err());
        engine.state.audit().unwrap();
    }

    #[test]
    fn the_answers_of_a_client_that_is_gone_go_in_slices() {
        let mut engine = engine();
        begin(&mut engine, 1, 1);
        engine
            .upkeep(|tx| {
                tx.enter("app")?;
                (0..=DROPS.1 as u64).try_for_each(|no| remember(tx, request(no, 0), b"yes"))
            })
            .unwrap();
        begin(&mut engine, 2, KEPT);
        assert_eq!(answers(&engine), DROPS.1 + 1, "still in time");
        begin(&mut engine, 3, KEPT + 2);
        assert_eq!(answers(&engine), 1, "one slice per frame");
        begin(&mut engine, 4, KEPT + 2);
        assert_eq!(answers(&engine), 0);
        assert_eq!(engine.state.app(1).unwrap().len::<Caller>(), 0);
        engine.state.audit().unwrap();
        assert_eq!(engine.state.recount(), engine.state.hash());
    }
}
