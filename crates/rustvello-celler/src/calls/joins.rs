//! Stored joins (`then` and `when_all`).
//!
//! A join is what stays as it was made, and a small row with what changes. So a
//! join over thousands of runs does not write them all again for each one that
//! ends. A large one is made, read and removed in parts (rule 27). How many have not
//! ended is a number in the small row: the one who brings it to 0 completes the join
//! and reads it, and nobody else does.

// Every call has a function of the same shape, also one that cannot fail.
#![allow(clippy::unnecessary_wraps)]

use std::collections::HashSet;

use async_trait::async_trait;
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::join::{JoinProgress, StateBackendJoin};
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::join::{JoinId, JoinRecord, JoinState};
use serde::{Deserialize, Serialize};

use super::cold::is_over;
use super::runs::CellerStateBackend;
use super::shared::ids;
use crate::call::{Entry, Reply};
use crate::id::{micros, time, Id};
use crate::rows::state::{JoinEnds, JoinHead, JoinPart, JoinPhase, JoinPlan, PART, STEPS};
use crate::rows::{Run, Stat};
use crate::state::App;
use crate::tx::Tx;

pub(crate) const CALLS: &[Entry] = &[
    Entry::of::<CreateJoin>(),
    Entry::of::<AddJoinMembers>(),
    Entry::of::<OpenJoin>(),
    Entry::of::<GetJoin>(),
    Entry::of::<JoinsOf>(),
    Entry::of::<CancelJoinStep>(),
    Entry::of::<EndJoinMember>(),
    Entry::of::<ClaimJoin>(),
    Entry::of::<FinishJoin>(),
    Entry::of::<OpenJoins>(),
    Entry::of::<ReadyJoins>(),
    Entry::of::<RemoveEndedJoins>(),
];

/// Joins that one call answers or removes at most (rule 27).
const JOINS: usize = 1_000;
/// Parts of a join that one call reads at most.
const PARTS: u32 = 10;
/// Members whose rows one call removes, more or less.
const REMOVED: usize = 5_000;
/// Members that one call looks at, more or less, to find out whether they have ended.
const LOOKS: usize = 5_000;
/// A look at the files of finished runs costs as much as so many at a live one.
const FILE_LOOK: usize = 10;
/// Closed joins that one look passes over at most, to find the oldest that may go.
const PASSED: usize = 100;
/// A change answers a join with up to so many members. The answer of a change is
/// written into the log for a repeat, so a larger one is read by a call of its own.
const FEW: usize = 16;

impl From<JoinState> for JoinPhase {
    fn from(state: JoinState) -> Self {
        match state {
            JoinState::Waiting => Self::Waiting,
            JoinState::Claimed => Self::Claimed,
            JoinState::Completed => Self::Completed,
            JoinState::Failed => Self::Failed,
        }
    }
}

/// `None`: the join is not there for anybody.
fn state_of(phase: JoinPhase) -> Option<JoinState> {
    Some(match phase {
        JoinPhase::Waiting => JoinState::Waiting,
        JoinPhase::Claimed => JoinState::Claimed,
        JoinPhase::Completed => JoinState::Completed,
        JoinPhase::Failed => JoinState::Failed,
        JoinPhase::Making | JoinPhase::Leaving => return None,
    })
}

fn join_id(id: &Id) -> JoinId {
    JoinId::from_string(id.to_string())
}

/// One bit per member: it is in `finished`. Both are in the order of the members.
fn ended(join: &JoinRecord) -> Vec<u8> {
    let mut bits = vec![0_u8; join.members.len().div_ceil(8)];
    let mut finished = join.finished.iter().peekable();
    let mut last = None;
    for (n, member) in join.members.iter().enumerate() {
        if finished.peek() == Some(&member) {
            last = finished.next();
        }
        if last == Some(member) {
            bits[n / 8] |= 1 << (n % 8);
        }
    }
    bits
}

/// A join without its members.
fn read(tx: &Tx<'_>, id: &Id) -> RustvelloResult<Option<JoinRecord>> {
    let (Some(plan), Some(head)) = (tx.get::<JoinPlan>(id), tx.get::<JoinHead>(id)) else {
        return Ok(None);
    };
    let Some(state) = state_of(head.phase) else {
        return Ok(None);
    };
    let mut join: JoinRecord = serde_json::from_str(&plan.json)
        .map_err(|error| RustvelloError::state_backend(format!("join {id}: {error}")))?;
    join.cancelled_steps = ids(&head.cancelled);
    join.state = state;
    join.claimed_at = head.claimed.map(time);
    join.failed_member = head.failed.as_ref().map(Id::run);
    Ok(Some(join))
}

/// A part of the members, and a bit for each that has ended.
fn part(tx: &Tx<'_>, id: &Id, no: u32) -> Option<(Vec<Id>, Box<[u8]>)> {
    if no == 0 {
        let members = tx.get::<JoinPlan>(id)?.members;
        return Some((members, tx.get::<JoinHead>(id)?.ended));
    }
    let key = (id.clone(), no);
    let members = tx.get::<JoinPart>(&key)?.members;
    let ends = tx.get::<JoinEnds>(&key);
    Some((members, ends.map(|ends| ends.ended).unwrap_or_default()))
}

/// Whether member `n` of a part has ended.
fn is_set(ended: &[u8], n: usize) -> bool {
    ended
        .get(n / 8)
        .is_some_and(|bits| bits & (1 << (n % 8)) != 0)
}

/// How many bits are set.
fn ones(ended: &[u8]) -> u32 {
    ended.iter().map(|bits| bits.count_ones()).sum()
}

/// Add a part of the members to a join.
fn fill(join: &mut JoinRecord, members: &[Id], ended: &[u8]) {
    for (n, member) in members.iter().enumerate() {
        if is_set(ended, n) {
            join.finished.push(member.run());
        }
        join.members.push(member.run());
    }
}

/// A member that stands in the join several times is finished once.
fn once(finished: &mut Vec<InvocationId>) {
    let mut seen = HashSet::new();
    finished.retain(|member| seen.insert(member.clone()));
}

/// Change what a join says of itself. `change` says whether it changed anything.
fn update(
    tx: &mut Tx<'_>,
    id: &Id,
    change: impl FnOnce(&mut JoinRecord) -> bool,
) -> RustvelloResult<bool> {
    let (Some(mut join), Some(head)) = (read(tx, id)?, tx.get::<JoinHead>(id)) else {
        return Ok(false);
    };
    if !change(&mut join) {
        return Ok(false);
    }
    let phase = JoinPhase::from(join.state);
    tx.put(JoinHead {
        phase,
        since: if phase == head.phase {
            head.since
        } else {
            tx.now()
        },
        claimed: join.claimed_at.map(micros),
        failed: join.failed_member.as_ref().map(Id::from),
        cancelled: join.cancelled_steps.iter().map(Id::from).collect(),
        ..head
    })?;
    Ok(true)
}

/// Whether a change was made, and the join after it unless it is a large one.
type Done = (bool, Option<JoinRecord>);

fn done(tx: &Tx<'_>, id: &Id) -> RustvelloResult<Done> {
    let first = part(tx, id, 0).filter(|(members, _)| members.len() <= FEW);
    let Some((members, ended)) = first else {
        return Ok((true, None));
    };
    let mut join = read(tx, id)?;
    if let Some(join) = &mut join {
        fill(join, &members, &ended);
        once(&mut join.finished);
    }
    Ok((true, join))
}

/// What [`CreateJoin`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Made {
    /// A join with this id was there before, and nothing changed.
    Before,
    Now,
    /// It waits for its other members.
    Part,
}

crate::call! {
    /// Store a join with its first members. `ended`: a bit for each of them;
    /// `more`: others follow.
    Write CreateJoin { join: JoinRecord, ended: Vec<u8>, more: bool } -> Made = create
}

fn create(call: &CreateJoin, tx: &mut Tx<'_>) -> RustvelloResult<Made> {
    let join = &call.join;
    let id = Id::new(join.join_id.as_str());
    match tx.get::<JoinHead>(&id) {
        // Whoever began it may have died: an id always names the same join.
        Some(head) if call.more && head.phase == JoinPhase::Making => return Ok(Made::Part),
        Some(_) => return Ok(Made::Before),
        None => {}
    }
    let created = micros(join.created_at);
    let rest = JoinRecord {
        members: Vec::new(),
        finished: Vec::new(),
        cancelled_steps: Vec::new(),
        state: JoinState::Waiting,
        claimed_at: None,
        failed_member: None,
        ..join.clone()
    };
    let json = serde_json::to_string(&rest).map_err(|error| RustvelloError::Serialization {
        message: error.to_string(),
    })?;
    let steps = join.steps();
    let steps = steps
        .iter()
        .map(|(step, _)| Id::from(&JoinRecord::step_key(step)));
    tx.put(JoinPlan {
        id: id.clone(),
        created,
        members: join.members.iter().map(Id::from).collect(),
        steps: steps.collect(),
        json: json.into_boxed_str(),
    })?;
    tx.put(JoinHead {
        id,
        created,
        phase: if call.more {
            JoinPhase::Making
        } else {
            join.state.into()
        },
        ended: call.ended.as_slice().into(),
        // Of a large one: counted when all of it is there.
        left: (join.members.len() as u32).saturating_sub(ones(&call.ended)),
        claimed: join.claimed_at.map(micros),
        failed: join.failed_member.as_ref().map(Id::from),
        cancelled: join.cancelled_steps.iter().map(Id::from).collect(),
        since: tx.now(),
    })?;
    Ok(if call.more { Made::Part } else { Made::Now })
}

/// The head of a join that waits for its other members.
fn making(tx: &Tx<'_>, id: &Id) -> Option<JoinHead> {
    tx.get::<JoinHead>(id)
        .filter(|head| head.phase == JoinPhase::Making)
}

crate::call! {
    /// Part `no` of the members of a join that is being made. `false`: nobody
    /// makes it any more.
    Write AddJoinMembers {
        join: Id,
        no: u32,
        members: Vec<InvocationId>,
        ended: Vec<u8>,
    } -> bool = add_members
}

fn add_members(call: &AddJoinMembers, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    let Some(head) = making(tx, &call.join) else {
        return Ok(false);
    };
    let (join, no) = (call.join.clone(), call.no);
    tx.put(JoinPart {
        join: join.clone(),
        no,
        created: head.created,
        members: call.members.iter().map(Id::from).collect(),
    })?;
    // Always written: a join of this id may have been removed only in part.
    let ended = call.ended.as_slice().into();
    tx.put(JoinEnds { join, no, ended })?;
    Ok(true)
}

crate::call! {
    /// All members of a large join are there, so many: now everybody sees it. `false`:
    /// somebody else did this, or it was removed.
    Write OpenJoin { join: Id, state: JoinState, members: usize } -> bool = open
}

fn open(call: &OpenJoin, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    let Some(head) = making(tx, &call.join) else {
        return Ok(false);
    };
    // From the rows: two who made it at once may have known of different ends.
    let mut ended = ones(&head.ended);
    for no in 1..call.members.div_ceil(PART) as u32 {
        let ends = tx.get::<JoinEnds>(&(call.join.clone(), no));
        ended += ends.map_or(0, |ends| ones(&ends.ended));
    }
    tx.put(JoinHead {
        phase: call.state.into(),
        since: tx.now(),
        left: (call.members as u32).saturating_sub(ended),
        ..head
    })?;
    Ok(true)
}

/// A join with some of its members, and the part to go on with when there may be
/// more.
type Slice = Option<(JoinRecord, Option<u32>)>;

crate::call! {
    /// A join with its members from part `from` on.
    Read GetJoin { join: Id, from: u32 } -> Slice = get
}

fn get(call: &GetJoin, tx: &mut Tx<'_>) -> RustvelloResult<Reply<Slice>> {
    let Some(mut join) = read(tx, &call.join)? else {
        return Ok(Reply::Now(None));
    };
    let end = call.from.saturating_add(PARTS);
    let parts: Vec<_> = (call.from..end)
        .map_while(|no| part(tx, &call.join, no))
        .collect();
    let more = (parts.len() == PARTS as usize).then_some(end);
    Ok(Reply::later(move |_| {
        for (members, ended) in &parts {
            fill(&mut join, members, ended);
        }
        Ok(Some((join, more)))
    }))
}

crate::call! {
    /// Joins that wait for this run or will start this step, oldest first. Asked for
    /// each run that ends, and nearly always there is none.
    Read JoinsOf { key: Id, after: Option<(i64, Id)> } -> Vec<(i64, Id)> = joins_of
}

fn joins_of(call: &JoinsOf, tx: &mut Tx<'_>) -> RustvelloResult<Vec<(i64, Id)>> {
    let (at, id) = call.after.clone().unwrap_or((i64::MIN, Id::first()));
    // The keys come from these two tables alone: it waits for no other change.
    tx.table::<JoinPlan>();
    let entries = &tx.table::<JoinPart>().index().state.joins_by_key;
    let mut joins: Vec<(i64, Id)> = Vec::new();
    for (key, at, id, _) in entries.range((call.key.clone(), at, id, 0)..) {
        if *key != call.key || joins.len() == JOINS {
            break;
        }
        // A run can stand in several parts of a join.
        let last = joins.last().or(call.after.as_ref());
        if last.is_none_or(|last| (last.0, &last.1) != (*at, id)) {
            joins.push((*at, id.clone()));
        }
    }
    Ok(joins)
}

crate::call! {
    /// Whether the join was still waiting, so that the step will not start.
    Write CancelJoinStep { join: Id, step: InvocationId } -> bool = cancel_step
}

fn cancel_step(call: &CancelJoinStep, tx: &mut Tx<'_>) -> RustvelloResult<bool> {
    update(tx, &call.join, |join| join.cancel_step(&call.step))
}

crate::call! {
    /// A member has ended. How the join stands now, `None`: there is no such join.
    Write EndJoinMember { join: Id, member: InvocationId } -> Option<JoinProgress> = end_member
}

fn end_member(call: &EndJoinMember, tx: &mut Tx<'_>) -> RustvelloResult<Option<JoinProgress>> {
    let id = &call.join;
    let head = tx.get::<JoinHead>(id).filter(|head| head.phase.is_whole());
    let Some(mut head) = head else {
        return Ok(None);
    };
    let member = Id::from(&call.member);
    let key = |no| (member.clone(), head.created, id.clone(), no);
    // The members of a join that is whole never change.
    let entries = &tx.peek().index().state.joins_by_key;
    let parts: Vec<u32> = entries
        .range(key(0)..key(STEPS))
        .map(|entry| entry.3)
        .collect();
    for no in parts {
        let Some((members, ended)) = part(tx, id, no) else {
            continue;
        };
        let mut ended = ended.into_vec();
        ended.resize(members.len().div_ceil(8), 0);
        let before = ones(&ended);
        for (n, one) in members.iter().enumerate() {
            if *one == member {
                ended[n / 8] |= 1 << (n % 8);
            }
        }
        head.left = head.left.saturating_sub(ones(&ended) - before);
        let ended = ended.into_boxed_slice();
        if no == 0 {
            head.ended = ended;
        } else {
            let join = id.clone();
            tx.put(JoinEnds { join, no, ended })?;
        }
    }
    let progress = JoinProgress {
        open: head.phase.is_open(),
        all_finished: head.left == 0,
    };
    tx.put(head)?;
    Ok(Some(progress))
}

crate::call! {
    /// Take the completion of a join. `false`: somebody else has it, or it is over.
    Write ClaimJoin { join: Id, stale_after_seconds: u64 } -> Done = claim
}

fn claim(call: &ClaimJoin, tx: &mut Tx<'_>) -> RustvelloResult<Done> {
    let now = tx.now_utc();
    let claimed = update(tx, &call.join, |join| {
        let free = join.is_claimable(now, call.stale_after_seconds);
        if free {
            join.claim(now);
        }
        free
    })?;
    if claimed {
        return done(tx, &call.join);
    }
    Ok((false, None))
}

crate::call! {
    Write FinishJoin { join: Id, state: JoinState, failed: Option<InvocationId> } -> () = finish
}

fn finish(call: &FinishJoin, tx: &mut Tx<'_>) -> RustvelloResult<()> {
    update(tx, &call.join, |join| {
        join.finish(call.state, call.failed.clone())
    })?;
    Ok(())
}

crate::call! {
    Read OpenJoins { limit: usize } -> Vec<Id> = open_joins
}

fn open_joins(call: &OpenJoins, tx: &mut Tx<'_>) -> RustvelloResult<Vec<Id>> {
    let open = &tx.app().index().state.open_joins;
    Ok(open
        .iter()
        .take(call.limit.min(10 * JOINS))
        .map(|entry| entry.1.clone())
        .collect())
}

/// When a join was made, the join, and the part of it to go on with.
type JoinPlace = (i64, Id, u32);

crate::call! {
    /// Open joins that somebody has to complete, the oldest first, and where to go on:
    /// those whose members have all ended, and those that somebody claimed.
    Read ReadyJoins { from: Option<JoinPlace>, limit: usize } -> (Vec<Id>, Option<JoinPlace>) = ready
}

fn ready(call: &ReadyJoins, tx: &mut Tx<'_>) -> RustvelloResult<(Vec<Id>, Option<JoinPlace>)> {
    let (at, id, from) = call.from.clone().unwrap_or((i64::MIN, Id::first(), 0));
    let first = (at, id);
    let mut joins = Vec::new();
    let mut room = LOOKS;
    for join in tx.app().index().state.open_joins.range(first.clone()..) {
        if room == 0 || joins.len() == call.limit.min(JOINS) {
            return Ok((joins, Some((join.0, join.1.clone(), 0))));
        }
        let from = if *join == first { from } else { 0 };
        match look(tx, &join.1, from, &mut room)? {
            Look::Ready => joins.push(join.1.clone()),
            Look::Waits => {}
            Look::More(part) => return Ok((joins, Some((join.0, join.1.clone(), part)))),
        }
    }
    Ok((joins, None))
}

enum Look {
    Ready,
    /// For a member that has not ended.
    Waits,
    /// There was no room for its members from this part on.
    More(u32),
}

/// Whether somebody has to complete a join. The members before part `no` have ended.
fn look(tx: &Tx<'_>, id: &Id, mut no: u32, room: &mut usize) -> RustvelloResult<Look> {
    *room = room.saturating_sub(1);
    let Some(head) = tx.get::<JoinHead>(id) else {
        return Ok(Look::Waits);
    };
    if head.phase == JoinPhase::Claimed || head.left == 0 {
        return Ok(Look::Ready);
    }
    // Whoever saw them end may have died before it said so here.
    while *room > 0 {
        let Some((members, ended)) = part(tx, id, no) else {
            return Ok(Look::Ready);
        };
        *room = room.saturating_sub(members.len() / 8);
        for (n, member) in members.iter().enumerate() {
            if !is_set(&ended, n) && !has_ended(tx, member, room)? {
                return Ok(Look::Waits);
            }
        }
        no += 1;
    }
    Ok(Look::More(no))
}

/// Whether the stored run says that it is over.
fn has_ended(tx: &Tx<'_>, run: &Id, room: &mut usize) -> RustvelloResult<bool> {
    *room = room.saturating_sub(1);
    if let Some(stat) = tx.see::<Stat>(run) {
        return Ok(stat.status.is_final());
    }
    // The statuses may be in another store.
    if let Some(run) = tx.get::<Run>(run) {
        return Ok(run.status.is_final());
    }
    *room = room.saturating_sub(FILE_LOOK);
    is_over(tx, run)
}

crate::call! {
    /// Remove the joins of a member that are over: how many, and whether to ask again.
    Write RemoveEndedJoins { member: Id } -> (usize, bool) = remove_ended
}

fn remove_ended(call: &RemoveEndedJoins, tx: &mut Tx<'_>) -> RustvelloResult<(usize, bool)> {
    let mut joins: Vec<(Id, u32)> = tx
        .app()
        .index()
        .state
        .joins_by_key
        .range((call.member.clone(), i64::MIN, Id::first(), 0)..)
        .take_while(|entry| entry.0 == call.member)
        .filter(|entry| {
            tx.get::<JoinHead>(&entry.2)
                .is_some_and(|head| !head.phase.is_open())
        })
        .take(JOINS)
        .map(|entry| (entry.2.clone(), entry.3))
        .collect();
    let full = joins.len() == JOINS;
    joins.dedup_by(|one, before| one.0 == before.0);
    let mut room = REMOVED;
    for (n, (id, no)) in joins.iter().enumerate() {
        if room == 0 || !remove(tx, id, *no, &mut room)? {
            return Ok((n, true));
        }
    }
    Ok((joins.len(), full))
}

/// Remove a join, as long as there is room. `false`: some of it is left. The part
/// `last` holds the member that was asked for: with it the next call finds the
/// join again.
fn remove(tx: &mut Tx<'_>, id: &Id, last: u32, room: &mut usize) -> RustvelloResult<bool> {
    let key = |no| (id.clone(), no);
    let others: Vec<u32> = (tx.app().range::<JoinPart>(key(0)..=key(u32::MAX)).rev())
        .map(|part| part.no)
        .filter(|no| *no != last)
        .take(room.div_ceil(PART))
        .collect();
    for no in others {
        tx.delete::<JoinPart>(&key(no))?;
        tx.delete::<JoinEnds>(&key(no))?;
        *room = room.saturating_sub(PART);
    }
    if *room == 0 {
        if let Some(head) = tx.get::<JoinHead>(id) {
            let phase = JoinPhase::Leaving;
            tx.put(JoinHead { phase, ..head })?;
        }
        return Ok(false);
    }
    tx.delete::<JoinPart>(&key(last))?;
    tx.delete::<JoinEnds>(&key(last))?;
    let first = tx.get::<JoinPlan>(id).map_or(0, |plan| plan.members.len());
    *room = room.saturating_sub(first.max(1));
    tx.delete::<JoinPlan>(id)?;
    tx.delete::<JoinHead>(id)?;
    Ok(true)
}

// --- Joins that are over leave (shares.rs) ---

/// A join that is over stays for a day: people look at it, and whoever reads its state
/// late gets it. Microseconds of wall time.
pub(super) const KEPT: i64 = 86_400 * 1_000_000;

/// What all joins take, open ones too.
pub(super) fn memory(app: &App) -> u64 {
    app.memory_of::<JoinHead>()
        + app.memory_of::<JoinPlan>()
        + app.memory_of::<JoinPart>()
        + app.memory_of::<JoinEnds>()
}

/// When the oldest join that is not open was over.
pub(super) fn oldest(app: &App) -> Option<i64> {
    let closed = app.index().state.closed_joins.first();
    closed.map(|(at, _)| *at)
}

/// Remove the oldest join that was over before `before`; of a very large one a part, and
/// the rest the next time. How many members went, and 0: there is none that may go.
pub(super) fn forget_oldest(tx: &mut Tx<'_>, before: i64) -> RustvelloResult<usize> {
    let app = tx.app();
    let old = tx.now().saturating_sub(KEPT);
    let may_go = |(at, id): &&(i64, Id)| {
        // Somebody may still add members to it. After a day nobody does.
        let is_made = || {
            let head = app.get::<JoinHead>(id);
            head.is_some_and(|head| head.phase == JoinPhase::Making)
        };
        (*at < old || !is_made()) && !follows_open(app, id)
    };
    let closed = &app.index().state.closed_joins;
    let mut first = closed.range(..(before, Id::first())).take(PASSED);
    let Some((_, id)) = first.find(may_go).cloned() else {
        return Ok(0);
    };
    let mut room = REMOVED;
    remove(tx, &id, 0, &mut room)?;
    Ok(REMOVED - room)
}

/// Whether the join before it in its chain is still open. Whoever completes that one may
/// have died after it made this one, and the next one makes it again: it has to be there,
/// or the rest of the chain begins once more.
fn follows_open(app: &App, id: &Id) -> bool {
    let Some(plan) = app.get::<JoinPlan>(id) else {
        return false;
    };
    // The next join of a chain waits for the one run that the join before it started.
    let [member] = plan.members.as_slice() else {
        return false;
    };
    let step = Id::from(&JoinRecord::step_key(&member.run()));
    let starts = (step.clone(), i64::MIN, Id::first(), 0);
    let joins = app.index().state.joins_by_key.range(starts..);
    joins
        .take_while(|entry| entry.0 == step)
        .take(PASSED)
        .filter_map(|entry| app.get::<JoinHead>(&entry.2))
        .any(|head| head.phase.is_open())
}

impl CellerStateBackend {
    /// All of a join, some parts at a time.
    async fn whole_join(&self, id: &Id) -> RustvelloResult<Option<JoinRecord>> {
        let (mut members, mut finished) = (Vec::new(), Vec::new());
        let mut from = 0;
        loop {
            let join = id.clone();
            let slice = self.link.call(GetJoin { join, from }).await?;
            let Some((mut join, more)) = slice else {
                return Ok(None);
            };
            members.append(&mut join.members);
            finished.append(&mut join.finished);
            if let Some(next) = more {
                from = next;
                continue;
            }
            once(&mut finished);
            join.members = members;
            join.finished = finished;
            return Ok(Some(join));
        }
    }
}

#[async_trait]
impl StateBackendJoin for CellerStateBackend {
    async fn create_join(&self, join: &JoinRecord) -> RustvelloResult<bool> {
        let id = Id::new(join.join_id.as_str());
        let ended = ended(join);
        let mut parts = join.members.chunks(PART).zip(ended.chunks(PART / 8));
        let (members, ended) = parts.next().unwrap_or_default();
        let first = CreateJoin {
            join: JoinRecord {
                members: members.to_vec(),
                finished: Vec::new(),
                ..join.clone()
            },
            ended: ended.to_vec(),
            more: join.members.len() > PART,
        };
        match self.link.call(first).await? {
            Made::Before => return Ok(false),
            Made::Now => return Ok(true),
            Made::Part => {}
        }
        for (no, (members, ended)) in (1..).zip(parts) {
            let add = AddJoinMembers {
                join: id.clone(),
                no,
                members: members.to_vec(),
                ended: ended.to_vec(),
            };
            if !self.link.call(add).await? {
                return Ok(false);
            }
        }
        let state = join.state;
        let members = join.members.len();
        let open = OpenJoin {
            join: id,
            state,
            members,
        };
        self.link.call(open).await
    }

    async fn get_join(&self, join_id: &JoinId) -> RustvelloResult<Option<JoinRecord>> {
        self.whole_join(&Id::new(join_id.as_str())).await
    }

    async fn get_member_joins(&self, member: &InvocationId) -> RustvelloResult<Vec<JoinId>> {
        self.first_member_joins(member, usize::MAX).await
    }

    async fn first_member_joins(
        &self,
        member: &InvocationId,
        limit: usize,
    ) -> RustvelloResult<Vec<JoinId>> {
        let mut joins: Vec<(i64, Id)> = Vec::new();
        while joins.len() < limit {
            let call = JoinsOf {
                key: member.into(),
                after: joins.last().cloned(),
            };
            let part = self.link.call(call).await?;
            let more = part.len() == JOINS;
            joins.extend(part);
            if !more {
                break;
            }
        }
        joins.truncate(limit);
        Ok(joins.iter().map(|(_, id)| join_id(id)).collect())
    }

    async fn cancel_join_step(
        &self,
        join_id: &JoinId,
        step: &InvocationId,
    ) -> RustvelloResult<bool> {
        self.link
            .call(CancelJoinStep {
                join: Id::new(join_id.as_str()),
                step: step.clone(),
            })
            .await
    }

    async fn record_join_member_final(
        &self,
        join_id: &JoinId,
        member: &InvocationId,
    ) -> RustvelloResult<Option<JoinProgress>> {
        self.link
            .call(EndJoinMember {
                join: Id::new(join_id.as_str()),
                member: member.clone(),
            })
            .await
    }

    async fn claim_join(
        &self,
        join_id: &JoinId,
        stale_after_seconds: u64,
    ) -> RustvelloResult<Option<JoinRecord>> {
        let id = Id::new(join_id.as_str());
        let claim = ClaimJoin {
            join: id.clone(),
            stale_after_seconds,
        };
        let (claimed, join) = self.link.call(claim).await?;
        if claimed && join.is_none() {
            return self.whole_join(&id).await;
        }
        Ok(join)
    }

    async fn finish_join(
        &self,
        join_id: &JoinId,
        state: JoinState,
        failed_member: Option<&InvocationId>,
    ) -> RustvelloResult<()> {
        self.link
            .call(FinishJoin {
                join: Id::new(join_id.as_str()),
                state,
                failed: failed_member.cloned(),
            })
            .await
    }

    async fn get_open_joins(&self, limit: usize) -> RustvelloResult<Vec<JoinId>> {
        let joins = self.link.call(OpenJoins { limit }).await?;
        Ok(joins.iter().map(join_id).collect())
    }

    async fn ready_joins(&self, limit: usize) -> RustvelloResult<Vec<JoinId>> {
        let (mut joins, mut from) = (Vec::new(), None);
        while joins.len() < limit {
            let limit = limit - joins.len();
            let (more, next) = self.link.call(ReadyJoins { from, limit }).await?;
            joins.extend(more.iter().map(join_id));
            from = next;
            if from.is_none() {
                break;
            }
        }
        Ok(joins)
    }

    async fn remove_finished_joins_of(&self, member: &InvocationId) -> RustvelloResult<usize> {
        let mut removed = 0;
        loop {
            let (n, more) = self
                .link
                .call(RemoveEndedJoins {
                    member: member.into(),
                })
                .await?;
            removed += n;
            if !more {
                return Ok(removed);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rustvello_proto::identifiers::TaskId;
    use rustvello_proto::join::{JoinFailurePolicy, JoinStep};
    use rustvello_proto::status::InvocationStatus;

    use super::*;
    use crate::call::Call as _;
    use crate::id::Sym;
    use crate::link::{Door, Link};
    use crate::memory::MemoryStore;

    fn store() -> (Arc<MemoryStore>, CellerStateBackend) {
        let store = Arc::new(MemoryStore::new());
        let door: Arc<dyn Door> = Arc::<MemoryStore>::clone(&store);
        (store, CellerStateBackend::new(Link::here(door, "app")))
    }

    fn sound(store: &MemoryStore) {
        let engine = store.engine();
        engine.state.audit().unwrap();
        assert_eq!(engine.state.recount(), engine.state.hash());
    }

    fn member(n: usize) -> InvocationId {
        InvocationId::from_string(format!("member-{n:05}"))
    }

    fn join_of(members: impl IntoIterator<Item = usize>) -> JoinRecord {
        let step = JoinStep {
            task_id: TaskId::new("shop", "total"),
            kwargs: std::collections::BTreeMap::new(),
            arg_name: "results".into(),
            queue: "default".into(),
            priority: 0.5,
            workflow_root: false,
            single_result: false,
        };
        let members = members.into_iter().map(member).collect();
        JoinRecord::new(
            JoinId::new(),
            members,
            step,
            JoinFailurePolicy::Fail,
            Vec::new(),
        )
    }

    /// Rule 27: however many members a join has, one that ends writes little.
    #[tokio::test]
    async fn an_end_costs_the_same_in_a_join_over_thousands_of_runs() {
        let (store, backend) = store();
        let join = join_of(0..5_000);
        assert!(backend.create_join(&join).await.unwrap());
        assert!(!backend.create_join(&join).await.unwrap());
        let size = {
            let mut engine = store.engine();
            let id = Id::new(join.join_id.as_str());
            let end = EndJoinMember {
                join: id,
                member: member(4_321),
            };
            engine
                .upkeep(|tx| {
                    tx.enter("app")?;
                    end.run(tx)
                })
                .unwrap();
            let size = engine.size();
            let _ = engine.end();
            size
        };
        assert!(size < 400, "{size} bytes for one member that ended");
        let read = backend.get_join(&join.join_id).await.unwrap().unwrap();
        assert_eq!(read.members, join.members);
        assert_eq!(read.finished, [member(4_321)]);
        sound(&store);
    }

    /// Everything about a join that has several parts, with runs that stand in it
    /// more than once.
    #[tokio::test]
    async fn a_join_in_parts_answers_like_one_in_one_piece() {
        let (store, backend) = store();
        let most = 2 * PART + 7;
        let mut join = join_of((0..most).chain([3, 3, 3]));
        join.finished = vec![member(1), member(PART + 1)];
        assert!(backend.create_join(&join).await.unwrap());
        assert_eq!(
            backend.get_join(&join.join_id).await.unwrap(),
            Some(join.clone())
        );
        for n in [3, most - 1, PART, 3, 9_999] {
            join.mark_finished(&member(n));
            let answer = backend
                .record_join_member_final(&join.join_id, &member(n))
                .await;
            let progress = JoinProgress::from(&join);
            assert_eq!(answer.unwrap(), Some(progress), "{n}");
            let read = backend.get_join(&join.join_id).await.unwrap();
            assert_eq!(read.as_ref(), Some(&join), "{n}");
        }
        for n in [3, PART + 2] {
            let joins = backend.get_member_joins(&member(n)).await.unwrap();
            assert_eq!(joins, std::slice::from_ref(&join.join_id));
        }
        // Only the last one hears that all are there: members that stand in it several
        // times and those that are reported again count once.
        for n in 0..most {
            let join = &join.join_id;
            let progress = backend.record_join_member_final(join, &member(n)).await;
            // The very last one ended above.
            let all_finished = n >= most - 2;
            let open = true;
            let expected = JoinProgress { open, all_finished };
            assert_eq!(progress.unwrap(), Some(expected), "{n}");
        }
        let claimed = backend
            .claim_join(&join.join_id, 60)
            .await
            .unwrap()
            .unwrap();
        assert!(claimed.all_finished() && claimed.state == JoinState::Claimed);
        assert!(backend
            .claim_join(&join.join_id, 60)
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            backend.remove_finished_joins_of(&member(3)).await.unwrap(),
            0
        );
        let state = JoinState::Completed;
        backend
            .finish_join(&join.join_id, state, None)
            .await
            .unwrap();
        assert_eq!(
            backend.remove_finished_joins_of(&member(3)).await.unwrap(),
            1
        );
        let engine = store.engine();
        assert_eq!(
            engine
                .state
                .app(1)
                .unwrap()
                .sizes()
                .iter()
                .map(|size| size.1)
                .sum::<usize>(),
            0
        );
        drop(engine);
        sound(&store);
    }

    /// The status rows of runs, as if they had been submitted here.
    fn put_statuses(
        store: &MemoryStore,
        runs: impl IntoIterator<Item = usize>,
        status: InvocationStatus,
    ) {
        let mut engine = store.engine();
        engine
            .upkeep(|tx| {
                tx.enter("app")?;
                for n in runs {
                    tx.put(Stat {
                        id: Id::from(&member(n)),
                        status: status.into(),
                        since: 0,
                        runner: None,
                        task: Sym(1),
                        call: 0,
                        retries: 0,
                        purge_at: None,
                        held: 0,
                        start: 0,
                        created: 0,
                        args: None,
                    })?;
                }
                Ok(())
            })
            .unwrap();
        engine.end_without_log();
    }

    /// The sweep gets only joins that somebody has to complete, also when the process
    /// that saw the members end died before it said so.
    #[tokio::test]
    async fn only_joins_that_can_be_completed_are_ready() {
        let (store, backend) = store();
        put_statuses(&store, 0..6_000, InvocationStatus::Success);
        put_statuses(&store, 7_000..7_010, InvocationStatus::Running);
        // Larger than what one call looks at, and a member of the last part runs.
        let large = join_of(0..6_000);
        let large_waits = join_of((0..6_000).chain([7_000]));
        let reported = join_of([8_000, 8_001]);
        let waits = join_of([1, 7_001]);
        let unknown = join_of([1, 9_000]);
        let claimed = join_of([7_002]);
        let over = join_of([1]);
        let all = [
            &large,
            &large_waits,
            &reported,
            &waits,
            &unknown,
            &claimed,
            &over,
        ];
        for (n, join) in all.into_iter().enumerate() {
            let created_at = time(n as i64);
            let join = JoinRecord {
                created_at,
                ..join.clone()
            };
            assert!(backend.create_join(&join).await.unwrap());
        }
        for n in [8_000, 8_001] {
            let reported = &reported.join_id;
            let member = member(n);
            let end = backend.record_join_member_final(reported, &member);
            end.await.unwrap();
        }
        let claim = backend.claim_join(&claimed.join_id, 60).await;
        assert!(claim.unwrap().is_some());
        let state = JoinState::Completed;
        let finish = backend.finish_join(&over.join_id, state, None);
        finish.await.unwrap();

        let ready = [&large, &reported, &claimed].map(|join| join.join_id.clone());
        assert_eq!(backend.ready_joins(100).await.unwrap(), ready);
        assert_eq!(backend.ready_joins(3).await.unwrap(), ready);
        assert_eq!(backend.ready_joins(2).await.unwrap(), ready[..2]);
        assert!(backend.ready_joins(0).await.unwrap().is_empty());
    }

    /// Two who make the same large join at once may know of different ends; what is
    /// left counts the ends that were stored.
    #[tokio::test]
    async fn what_is_left_counts_the_ends_that_were_stored() {
        let (_, backend) = store();
        let join = join_of(0..PART + 2);
        let id = Id::new(join.join_id.as_str());
        let bits = |n: usize| {
            let mut bits = vec![0_u8; PART / 8];
            bits[0] = (1 << n) - 1;
            bits
        };
        let first = CreateJoin {
            join: JoinRecord {
                members: join.members[..PART].to_vec(),
                ..join.clone()
            },
            ended: bits(3),
            more: true,
        };
        assert_eq!(backend.link.call(first).await.unwrap(), Made::Part);
        for ended in [vec![0b11], vec![0b01]] {
            let part = AddJoinMembers {
                join: id.clone(),
                no: 1,
                members: join.members[PART..].to_vec(),
                ended,
            };
            assert!(backend.link.call(part).await.unwrap());
        }
        let open = OpenJoin {
            join: id,
            state: JoinState::Waiting,
            members: PART + 2,
        };
        assert!(backend.link.call(open).await.unwrap());
        for n in (3..PART).chain([PART + 1]) {
            let progress = backend
                .record_join_member_final(&join.join_id, &member(n))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(progress.all_finished, n == PART + 1, "{n}");
        }
    }

    /// Rule 27: it is made and removed in slices, and while one of them runs
    /// nobody sees half a join.
    #[tokio::test]
    async fn half_a_join_is_no_join() {
        let (store, backend) = store();
        let join = join_of(0..REMOVED + 2 * PART);
        let id = Id::new(join.join_id.as_str());
        let part = |no: usize| AddJoinMembers {
            join: id.clone(),
            no: no as u32,
            members: join.members.chunks(PART).nth(no).unwrap().to_vec(),
            ended: Vec::new(),
        };
        let first = CreateJoin {
            join: JoinRecord {
                members: join.members[..PART].to_vec(),
                ..join.clone()
            },
            ended: Vec::new(),
            more: true,
        };
        assert_eq!(backend.link.call(first).await.unwrap(), Made::Part);
        assert!(backend.link.call(part(1)).await.unwrap());
        let is_there = || async {
            let one = member(1);
            let end = backend.record_join_member_final(&join.join_id, &one).await;
            let there = end.unwrap().is_some();
            assert_eq!(
                backend.get_join(&join.join_id).await.unwrap().is_some(),
                there
            );
            assert_eq!(
                backend
                    .claim_join(&join.join_id, 0)
                    .await
                    .unwrap()
                    .is_some(),
                there
            );
            assert_eq!(
                backend.get_open_joins(9).await.unwrap().len(),
                usize::from(there)
            );
            there
        };
        assert!(!is_there().await);
        // Whoever made it died; the next one makes all of it.
        assert!(backend.create_join(&join).await.unwrap());
        assert!(!backend.link.call(part(1)).await.unwrap());
        assert!(is_there().await);
        let read = backend.get_join(&join.join_id).await.unwrap().unwrap();
        assert_eq!(read.members, join.members);

        let state = JoinState::Failed;
        backend
            .finish_join(&join.join_id, state, None)
            .await
            .unwrap();
        let asked = member(PART + 1);
        let remove = RemoveEndedJoins {
            member: Id::from(&asked),
        };
        assert_eq!(backend.link.call(remove.clone()).await.unwrap(), (0, true));
        assert!(!is_there().await);
        assert_eq!(backend.link.call(remove).await.unwrap(), (1, false));
        let engine = store.engine();
        assert_eq!(
            engine
                .state
                .app(1)
                .unwrap()
                .sizes()
                .iter()
                .map(|size| size.1)
                .sum::<usize>(),
            0
        );
        drop(engine);
        sound(&store);
    }
}
