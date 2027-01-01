//! One keeper's decisions (rules 1 to 7, 9, 11 to 13 and 19), without input,
//! output, threads or clocks of its own.
//!
//! The driver passes what happened, one [`Input`] at a time, with the time of a
//! steady clock that also counts while the process or the machine sleeps. It
//! carries out the [`Output`]s in their order. [`Output::Facts`] and
//! [`Output::SetAside`] are on the disk before the driver does anything after
//! them; [`Output::Append`] is not waited for, its sync is told by
//! [`Input::Synced`].
//!
//! # What the driver does around a node
//!
//! - It makes a node for an open folder and sends [`Input::Tick`] at least every
//!   `limit_ms / 10`. The node reads the referee by itself. The engine loads
//!   nothing before the first [`Output::Follow`].
//! - `from` is the id in the sender's folder, told by both sides when they
//!   connect, never an address. A message for a keeper the driver has no
//!   connection to is dropped; the node repeats what matters.
//! - Every [`Output::ReadReferee`], [`Output::WriteReferee`], [`Output::Find`] and
//!   [`Output::Check`] gets exactly one answer. A referee call that takes too long
//!   is answered with `Unclear` (a write) or `Away` (a read).
//! - Before an answer leaves, the driver looks at [`Node::answers_until`]: a
//!   process that was frozen has not heard [`Output::HoldDoor`] yet.
//! - After [`Output::CopyFrom`] and [`Output::NewFolder`] this node is finished:
//!   it answers nothing more, and the driver makes a new one.
//! - A node that [`Node::is_over`] without one of these, or without
//!   [`Output::MayLeave`] or [`Output::Stop`], lost its place while the driver
//!   closed a bucket for it. Its folder may have changed meanwhile: when that
//!   work has ended, the driver makes a new node for the same folder.
//! - It tells the node what only it can know: [`Input::NobodyThere`], and
//!   [`Node::others_copy`] and [`Node::others_live`] before a [`Input::Tick`].
//! - Frames for a keeper that does not take them fast enough may be dropped, so
//!   what waits for a connection can be bounded: the node sends them again.
//! - One keeper on a persistent disk without any referee needs no node.
//!
//! # On memory
//!
//! While a disk is slow or away, the driver keeps the end of the log in the memory
//! of the machine and says so with [`Input::OnMemory`], before the
//! [`Input::Synced`] of what is only there. Every word of a place tells what it
//! stands on ([`Ground`]). The writer counts one that stands on memory only after
//! the referee record marks the place. So a keeper that comes back without its
//! memory learns from the record that its log may lack accepted frames: it does
//! not take over, until a writer has given it what it missed. It knows by its
//! [`Facts`]: they name the ground too, in memory or on the disk like all the
//! rest, so files that lack something name an older one than the record.
//!
//! A newer epoch in [`Output::Facts`] has no writer that waits for a mark. The
//! driver looks at [`Node::epoch_may_be_in_memory`]: when it may not, its folder
//! is finished.
//!
//! # A bucket on the list
//!
//! A bucket cannot speak, so the driver of the writer speaks for it, under the id
//! that the list gives it:
//!
//! - A [`Message::Frame`] to the bucket: create the object; when it is there,
//!   pass in `Mine` from the bucket with that end. The node does not send it
//!   again: the driver tries until it is there. A name that is taken by a closing
//!   marker: pass in `Refused` with the marker's epoch.
//! - A [`Message::Accepted`] with `at`: look whether the next name is free (no
//!   marker), then pass in `Mine` with the same `at` and the bucket's end. This
//!   comes from a new writer too, when it took long to close the bucket.
//! - A new writer gets [`Output::CloseBucket`] before it asks anybody. The driver
//!   writes the marker at the first free name, reads the bucket's log up to it,
//!   sets aside what the own folder has beyond it, appends and syncs what the
//!   folder lacks, and answers [`Input::BucketClosed`] with the end that both now
//!   have. That may take long: the node goes on telling the places that it lives.
//!   Should the bucket's log miss frames that are known to be accepted, the node
//!   stops and says so.
//! - A silent bucket is never taken off the list: answers wait for it.
//! - To add a bucket to a running store, the driver copies the log into it and
//!   then passes in `Join` and `Mine` as if the bucket were a keeper.

use std::collections::{BTreeMap, VecDeque};

use rustvello_celler_log::folder::Facts;
use rustvello_celler_log::{End, Frame};

use crate::message::Message;
use crate::referee::{Ground, KeeperId, Place, PlaceKind, Record, RefereeError, Version};

/// Times in milliseconds of a steady clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    pub me: KeeperId,
    pub address: String,
    pub kind: PlaceKind,
    /// The time limit of the writer (rule 6): a place that confirmed follows no
    /// other writer for this long, and the writer answers only for a little less
    /// than this after the oldest last confirmation.
    pub limit_ms: u64,
    /// A place that is silent, or slower than this, leaves the list (rule 5).
    /// More than `limit_ms`.
    pub silent_ms: u64,
    /// A copy that needs longer than this for a frame, and several times as long as
    /// the others, leaves the list as well, if enough others are on it.
    pub slow_ms: u64,
    /// A new writer that does not serve this long after its referee write may
    /// be replaced (rule 3). More than `silent_ms` twice.
    pub start_ms: u64,
    /// Places the list must have (rule 4); a disk or a bucket on it is enough.
    pub floor: usize,
    /// The newest record format this program reads. A store founded here gets
    /// it; a store with a newer one is not taken over (rule 26).
    pub format: u32,
    /// Other places of a store that this keeper founds: its bucket.
    pub with: Vec<Place>,
    /// Another number for each start of the process, always a higher one.
    pub life: u64,
}

impl Settings {
    /// The usual times: a dead writer is replaced after about 10 seconds.
    pub fn new(me: KeeperId, address: String, kind: PlaceKind) -> Self {
        Self {
            me,
            address,
            kind,
            limit_ms: 5_000,
            silent_ms: 8_000,
            slow_ms: 100,
            start_ms: 20_000,
            floor: 2,
            format: 1,
            with: Vec::new(),
            life: 1,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Input {
    /// Time went on. Send it at least every `limit_ms / 10`.
    Tick,
    From {
        from: KeeperId,
        message: Message,
    },
    /// Everything up to here is on this keeper's disk.
    Synced {
        end: End,
    },
    /// A write or a sync failed: this folder is finished (rule 19).
    DiskFailed,
    /// From now on what is synced is only in the memory of the machine (`true`),
    /// or everything is on the disk again.
    OnMemory(bool),
    /// Answer to [`Output::ReadReferee`].
    RefereeRead(Result<Option<(Version, Record)>, RefereeError>),
    /// Answer to [`Output::WriteReferee`].
    RefereeWrote(Result<Version, RefereeError>),
    /// Answer to [`Output::Check`] for the frame with this end: it gives the
    /// state hash it states.
    Checked {
        end: End,
        good: bool,
    },
    /// The engine loaded or applied everything up to here; `state` is its hash,
    /// worked out from the records. Send it after every [`Output::Follow`] and
    /// for the last of a run of [`Output::Apply`].
    Applied {
        position: u64,
        state: [u8; 16],
    },
    /// Answer to [`Output::Find`]: the first of the ends that the own log has.
    /// `None` also when the frames after it are deleted here, or so many that a
    /// full copy is quicker.
    Found {
        of: KeeperId,
        end: Option<End>,
    },
    /// Answer to [`Output::CloseBucket`]: the bucket's log is closed, and the own
    /// folder now ends here too. `last` is the frame there, when the bucket still
    /// has it.
    BucketClosed {
        place: KeeperId,
        end: End,
        last: Option<Frame>,
    },
    /// The engine's next frame. Only after [`Output::Lead`], one at a time, the
    /// next one after [`Output::Accepted`]; `head.accepted` is the position
    /// before it.
    Propose {
        frame: Frame,
    },
    /// This keeper's wall clock is off, or right again (rule 16). While it is off, a
    /// copy lets the others take over first.
    ClockOff(bool),
    /// The format of the store goes up (rule 26). Only the writer does it.
    RaiseFormat(u32),
    /// The machine of this keeper answers, and says that no program listens at the
    /// address. A hint: a program may have started there since.
    NobodyThere {
        keeper: KeeperId,
    },
    /// Leave: hand the role over, or leave the list (rule 3, last sentence).
    /// Wait for [`Output::MayLeave`]. It comes late when nobody else has
    /// everything yet; how long to wait is the driver's decision.
    Retire,
    /// Only for the writer: let this listed copy write from now on, as soon as it
    /// has everything and stands on its disk. Forgotten after a while.
    HandOver {
        to: KeeperId,
    },
    /// A person's `takeover --force`, `start --from` or `accept-loss`: this
    /// keeper becomes the writer with the log it has; the text is recorded.
    ///
    /// An old writer that still runs hears of it from the places, from the bucket,
    /// or from the referee, where it looks from time to time: the new one waits
    /// for that. One that reaches none of them cannot know. The person has to make
    /// sure that it does not run.
    Force {
        note: String,
    },
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Output {
    Send {
        to: KeeperId,
        message: Message,
    },
    /// Note this on the disk, synced, before going on.
    Facts(Facts),
    /// Write and sync the frame, then answer [`Input::Synced`]. Go on meanwhile;
    /// several may be written before one sync.
    Append(Frame),
    /// End the own log here; later frames are set aside. Done before going on.
    SetAside {
        after: End,
    },
    ReadReferee,
    WriteReferee {
        expect: Option<Version>,
        record: Record,
    },
    /// Would the frame give the state hash it states? Not applied yet; the
    /// frames before it are.
    Check(Frame),
    /// The frames up to here are accepted: the engine applies them.
    Apply {
        up_to: u64,
    },
    /// This keeper is the writer: the engine applies its log to the end, and
    /// decides from there on. All answers wait until [`Output::HoldDoor`] and
    /// [`Output::HoldSubmits`] say otherwise; both follow at once.
    Lead {
        epoch: u64,
        after: End,
    },
    /// The frame at this position is accepted: its answers may leave.
    Accepted {
        position: u64,
    },
    /// All answers must wait (`true`) or may leave again: a place has not
    /// confirmed a moment ago, or the list is being changed.
    HoldDoor(bool),
    /// Answers to submits must wait (`true`) or may leave again, also those that
    /// say "already known": the list is below the floor (rule 4). All other
    /// answers go on. An answer to a submit needs both holds to be `false`.
    HoldSubmits(bool),
    /// Not the writer: the engine drops its memory and loads the log up to
    /// `accepted`; every waiting answer is an error "ask again". Also the first
    /// thing a new node says.
    Follow {
        accepted: u64,
    },
    /// Which is the first of these ends that the own log has? Answer
    /// [`Input::Found`].
    Find {
        of: KeeperId,
        ends: Vec<End>,
    },
    /// Send the frames after `after` up to the end of the own log to this keeper,
    /// in order, as [`Message::Frame`] with this epoch. What is sent to it later
    /// goes after them. A second one replaces the first.
    SendLog {
        to: KeeperId,
        epoch: u64,
        after: End,
    },
    /// This keeper needs a full copy (files and frames) from the writer, into a
    /// new folder with a new id. Keep the old folder until the new one is listed.
    CopyFrom {
        writer: KeeperId,
        address: String,
    },
    /// A new writer needs the bucket's log closed (see the top of this file).
    CloseBucket {
        epoch: u64,
        place: Place,
    },
    /// The disk failed: go on with a new, empty folder (rule 19).
    NewFolder,
    /// The answer to [`Input::Retire`]: nobody needs this keeper any more.
    MayLeave,
    /// The state line for people changed.
    Say(Role),
    /// Nothing can go on without a person; the text says what and which command.
    /// [`Node::is_over`] tells whether this node still does its part as a place.
    Stop(String),
}

/// What a keeper is, in the words of the status page.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Role {
    Starting,
    /// Writer with all listed places confirming.
    Writer {
        epoch: u64,
        places: usize,
    },
    /// Writer below the floor: answers to submits wait (rule 4).
    OneCopy {
        epoch: u64,
    },
    /// Writer, or keeper that wants to be, that waits for places by address.
    WaitingFor(Vec<String>),
    RefereeAway,
    Copy {
        writer: KeeperId,
        position: u64,
        behind: u64,
    },
    /// A copy that has not heard from the writer for the time limit.
    Unsure,
    /// A copy whose wall clock is off: it takes over only when no other one does
    /// (rule 16).
    ClockOff,
    Stopped(String),
}

/// How many frames wait to be checked before a copy drops further ones; it asks
/// for them again.
const MAX_WAITING: usize = 1024;
/// The same in bytes: a frame may have some megabytes.
const MAX_WAITING_BYTES: usize = 64 << 20;
/// Time limits between two looks of a writer at the referee record, where only a
/// person can have named another one. A forced writer waits longer than that.
const LOOKS_EVERY: u64 = 2;
const FORCED_WAITS: u64 = 4;
/// So many times `silent_ms` a writer below the floor goes slowly for a newcomer.
/// After that it goes on freely for as long.
const PACED: u64 = 30;
/// A copy that needs so many times as long for a frame as the ones that suffice is
/// slow (see [`Settings::slow_ms`]). That is measured over so many time limits, and
/// over at least so many frames.
const SLOWER: u64 = 5;
const SLOW_LIMITS: u64 = 4;
const SLOW_FRAMES: u64 = 3;
/// A keeper that nobody answers leaves the role for so many time limits to the one
/// that took it.
const DEAF_LIMITS: u64 = 4;
/// A writer that knows that its messages go in one direction only gives the role away
/// so often before it goes on alone.
const MAX_GIVEN: u32 = 4;
/// One that takes the role while it is to leave listens for so many beats from when
/// it serves, for only then it hears who comes. It tries to serve for so many time
/// limits after a dead one on the list was silent for too long.
const LISTENS: u64 = 3;
const LISTENS_LIMITS: u64 = 2;
/// It waits before a start from the bucket as if it had tried so often already.
const DEAF_STARTS: u32 = 4;
/// How much of its history the referee record keeps.
const MAX_HISTORY: usize = 100;

/// Rules that a test can switch off, to prove that the simulator's checker sees
/// it. Outside of tests every rule is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Broken {
    /// Rule 19: a place confirms what it has not synced.
    ConfirmsBeforeSync,
    /// Rules 1 and 2: a confirmation counts by address, not by folder id.
    CountsByAddress,
    /// Rules 3 and 6: a copy takes over early and shortens the list at once.
    ShortensAtOnce,
    /// Rule 3: a new writer serves before the places end like its log.
    ServesUnequal,
    /// Rule 3: a new writer cuts the end it was never told is accepted.
    CutsUnknownEnd,
    /// Rule 3: a keeper that is not on the list takes over.
    AnyoneTakesOver,
    /// Rule 4: frames are accepted while a newcomer is being listed.
    OpensDoorEarly,
    /// Rules 1 and 4: after an unclear answer the writer goes on with its old list.
    GoesOnAfterUnclear,
    /// Rule 4: answers to submits leave below the floor.
    AnswersBelowFloor,
    /// Rule 2: the newest epoch seen is forgotten at a stop.
    ForgetsEpoch,
    /// Below the floor the writer goes on faster than a newcomer can.
    OutrunsNewcomers,
    /// Rule 6: answers leave without a look at the time limit.
    IgnoresTimeLimit,
    /// Rule 12: a start replays frames that may not be accepted.
    ReplaysAll,
    /// Rule 13: a frame is confirmed without a look at its state hash.
    SkipsCheck,
    /// Rule 19: a failed sync is taken for a good one.
    TrustsFailedSync,
    /// A word that stands on memory counts before the record says so.
    CountsUnmarked,
    /// A keeper that lost its memory takes over.
    TakesOverAfterLoss,
    /// A request to set frames aside is obeyed whatever the log ends with.
    CutsBlindly,
    /// Rule 6: the writer takes its own time limit for the promise of a place.
    CountsOwnLimit,
    /// Rule 3: the last full copy leaves while others still copy from it.
    LeavesCopiers,
}

/// A frame of the own log, as far as the node remembers it.
#[derive(Debug, Clone, Copy)]
struct Link {
    end: End,
    /// The state hash the frame states.
    state: Option<[u8; 16]>,
    /// The epoch the frame was made in.
    epoch: u64,
}

/// The end of the own log.
struct Log {
    /// The frame before `synced`, `synced`, and all that is written after it.
    tail: VecDeque<Link>,
    synced: End,
    /// The epoch in which the last frame was given to the disk.
    written_in: u64,
}

impl Log {
    fn new(end: End, last: Option<&Frame>) -> Self {
        let mut tail = VecDeque::new();
        if let Some(frame) = last {
            tail.push_back(Link {
                end: End {
                    position: frame.head.position.saturating_sub(1),
                    hash: frame.head.prev,
                },
                state: None,
                epoch: 0,
            });
        }
        tail.push_back(Link {
            end,
            state: last.map(|frame| frame.head.state),
            epoch: last.map_or(0, |frame| frame.head.epoch),
        });
        Self {
            tail,
            synced: end,
            written_in: 0,
        }
    }

    fn written(&self) -> End {
        self.tail.back().map_or(self.synced, |link| link.end)
    }

    /// Everything written is synced: the log cannot get longer by itself.
    fn settled(&self) -> bool {
        self.written() == self.synced
    }

    fn link(&self, end: End) -> Option<&Link> {
        self.tail.iter().find(|link| link.end == end)
    }

    fn at(&mut self, position: u64) -> Option<&mut Link> {
        self.tail
            .iter_mut()
            .find(|link| link.end.position == position)
    }

    fn state(&self, end: End) -> Option<[u8; 16]> {
        self.link(end).and_then(|link| link.state)
    }

    fn before_synced(&self) -> Option<End> {
        self.tail
            .iter()
            .map(|link| link.end)
            .find(|end| end.position.checked_add(1) == Some(self.synced.position))
    }

    fn push(&mut self, frame: &Frame, epoch: u64) {
        self.tail.push_back(Link {
            end: frame.end(),
            state: Some(frame.head.state),
            epoch: frame.head.epoch,
        });
        self.written_in = epoch;
    }

    /// All that comes after `end` was made in this epoch.
    fn is_of(&self, epoch: u64, end: End) -> bool {
        let mut after = self
            .tail
            .iter()
            .filter(|link| link.end.position > end.position);
        after.all(|link| link.epoch == epoch)
    }

    fn set_synced(&mut self, end: End) {
        self.synced = end;
        while self.tail.len() > 1 && self.tail[1].end.position < end.position {
            self.tail.pop_front();
        }
    }

    fn cut(&mut self, after: End) {
        self.tail.retain(|link| link.end.position <= after.position);
        self.synced = after;
    }
}

/// What this keeper wants from the referee record.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Change {
    /// Become the writer. `wait`: an older writer may still answer, because its
    /// time limit does not depend on this keeper.
    Lead {
        wait: bool,
    },
    Shorten,
    Add(KeeperId),
    /// This newcomer went away before it was clear whether the referee has it: write
    /// the list without it.
    Withdraw(Place),
    Format,
    /// A place stands on other ground.
    Mark,
}

/// A write to the referee whose outcome is not known yet.
#[derive(Debug, Clone)]
struct Pending {
    change: Change,
    expect: Option<Version>,
    record: Record,
    /// When it was sent last.
    sent_at: u64,
    /// The answer to a write was unclear: it may have happened, or may still
    /// happen.
    unclear: bool,
    /// The write has its answer; the record has to be read back.
    read_back: bool,
    /// This keeper lost its place meanwhile: the outcome matters no more.
    wanted: bool,
}

/// What a writer knows of another place, listed or not.
#[derive(Debug, Clone)]
struct Other {
    place: Place,
    /// As it said last.
    ground: Ground,
    listed: bool,
    end: Option<End>,
    /// When it said so.
    end_at: u64,
    before: Option<End>,
    state: Option<[u8; 16]>,
    heard_at: u64,
    /// When something of it arrived, and not only its place on a list.
    spoke_at: Option<u64>,
    /// When it answered something that this writer sent.
    answered_at: Option<u64>,
    /// The first message since its last good answer, in the writer's time.
    asked_since: Option<u64>,
    /// When the writer sent the newest message that this place confirmed.
    confirmed_at: Option<u64>,
    /// So long after that it follows no other writer, as it says itself.
    holds: u64,
    /// See [`Input::NobodyThere`]. Until it is heard again.
    nobody_there: bool,
    speed: Speed,
    /// Gets every new frame.
    following: bool,
    in_step_since: Option<u64>,
    /// The ends the driver looks up for it now.
    finding: Option<Vec<End>>,
    chased_at: Option<u64>,
    moved_at: u64,
    /// When it last asked to be taken off the list. It repeats that until it is
    /// done, so an old one says nothing about a process that came back.
    left_at: Option<u64>,
}

impl Other {
    fn new(place: Place, now: u64) -> Self {
        Self {
            ground: place.ground,
            place,
            listed: false,
            end: None,
            end_at: now,
            before: None,
            state: None,
            heard_at: now,
            spoke_at: None,
            answered_at: None,
            asked_since: None,
            confirmed_at: None,
            holds: u64::MAX,
            nobody_there: false,
            speed: Speed::default(),
            following: false,
            in_step_since: None,
            finding: None,
            chased_at: None,
            moved_at: now,
            left_at: None,
        }
    }

    /// Something of it arrived here a moment ago.
    fn is_heard(&self, now: u64, silent_ms: u64) -> bool {
        self.spoke_at.is_some_and(|at| now < at + silent_ms)
    }

    fn leaves(&self, now: u64, beat: u64) -> bool {
        self.left_at.is_some_and(|at| now < at + 3 * beat)
    }

    fn is_bucket(&self) -> bool {
        self.place.kind == PlaceKind::Bucket
    }

    /// It is on the list and there, and does not ask to be taken off.
    fn stays(&self, now: u64, beat: u64) -> bool {
        self.listed && !self.is_bucket() && !self.leaves(now, beat) && !self.nobody_there
    }

    /// Until then it follows no other writer, as one with this time limit counts.
    fn held_until(&self, limit_ms: u64) -> u64 {
        let lease = lease_of(limit_ms.min(self.holds));
        self.confirmed_at.map_or(0, |at| at + lease)
    }

    /// Its time limit is near this one. With a much shorter one it would take the
    /// role again and again; with a much longer one it could not keep it. A bucket
    /// has none, and one that said nothing yet is not asked.
    fn fits(&self, limit_ms: u64) -> bool {
        self.holds == u64::MAX
            || (self.holds <= 2 * limit_ms && limit_ms <= self.holds.saturating_mul(2))
    }

    /// What it says it stands on. `false`: this is older than what is known.
    fn stands_on(&mut self, ground: Ground) -> bool {
        if self.ground.is_newer_than(&ground) {
            return false;
        }
        if ground.life != self.ground.life {
            // What an earlier process had counts no more: it may have lost it.
            self.end = None;
            self.state = None;
        }
        self.ground = ground;
        true
    }

    /// Its word counts: it stands on its disk, or the record tells everybody that
    /// it does not. `place` is as the record has it.
    fn is_marked(&self) -> bool {
        self.is_marked_as(&self.place.ground)
    }

    fn is_marked_as(&self, mark: &Ground) -> bool {
        !self.ground.memory || self.ground == *mark
    }

    /// The record should say something else.
    fn wants_mark(&self) -> bool {
        differs(&self.ground, &self.place.ground)
    }
}

/// Whether the record has to be changed for this ground.
fn differs(now: &Ground, marked: &Ground) -> bool {
    now.is_newer_than(marked) && (now.memory || now.lost || marked.memory || marked.lost)
}

/// The writer counts a tenth less than the places, so clocks that run at slightly
/// different speeds do no harm.
fn lease_of(limit_ms: u64) -> u64 {
    limit_ms - limit_ms / 10
}

/// Rule 4: too few places for an answer to a submit.
fn is_low(list: &[Place], floor: usize) -> bool {
    list.len() < floor && list.iter().all(|place| place.kind == PlaceKind::Keeper)
}

/// How long a place needs for a frame, from the moment it was made until its disk
/// has it, as the writer sees it. Counted for a while, then judged and begun anew.
#[derive(Debug, Clone, Default)]
struct Speed {
    /// The position of a frame that it has not confirmed yet, and when it was made.
    open: Option<(u64, u64)>,
    frames: u64,
    sum: u64,
    most: u64,
    /// It is much slower than the others.
    slow: bool,
    /// The last judgement: what it needed, and what the others did.
    was: (u64, u64),
}

impl Speed {
    fn made(&mut self, position: u64, now: u64) {
        self.open.get_or_insert((position, now));
    }

    fn has(&mut self, position: u64, now: u64) {
        if let Some((_, since)) = self.open.take_if(|(open, _)| *open <= position) {
            let took = now.saturating_sub(since);
            self.frames += 1;
            self.sum += took;
            self.most = self.most.max(took);
        }
    }

    /// The mean without the longest one: every disk stops for a moment now and then.
    fn takes(&self) -> Option<u64> {
        match self.frames {
            0 => None,
            1 | 2 => Some(self.most),
            frames => Some((self.sum - self.most) / (frames - 1)),
        }
    }

    /// `true`: it became slow, or fast again. Twice as fast as it has to be, so
    /// that one at the border does not come and go.
    fn judge(&mut self, others: u64, least: u64) -> bool {
        let Some(takes) = self.takes() else {
            return false;
        };
        let bound = least.max(others.saturating_mul(SLOWER));
        let slow = if self.slow {
            takes.saturating_mul(2) > bound
        } else {
            takes > bound && self.frames >= SLOW_FRAMES
        };
        self.was = (takes, others);
        std::mem::replace(&mut self.slow, slow) != slow
    }

    /// Count anew.
    fn anew(&mut self) {
        (self.open, self.frames, self.sum, self.most) = (None, 0, 0, 0);
    }
}

/// A copy that is much slower than the others. It is off the list while enough
/// others are on it, so that it does not set the speed of the store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlowPlace {
    pub address: String,
    /// Milliseconds it needs for a frame, and what the others need.
    pub takes_ms: u64,
    pub others_ms: u64,
    /// It is on the list all the same, because there are too few others.
    pub listed: bool,
}

/// So often a writer offers its role to a place with a longer log, and each time it
/// waits twice as long before it takes the role again. Then it goes on without what
/// that place has more: it may be unable to take over.
const MAX_OFFERS: u32 = 8;
/// So many grounds are noted at most while the referee does not confirm one.
const MAX_GROUNDS: usize = 16;

/// What a place says of its log: the parts of [`Message::Mine`] that this node works with.
struct Word {
    at: Option<u64>,
    end: End,
    before: Option<End>,
    accepted: u64,
    state: Option<[u8; 16]>,
    /// The place did not refuse the last frame.
    counts: bool,
}

/// The frame that is not accepted yet.
#[derive(Debug, Clone)]
struct Flight {
    frame: Frame,
    since: u64,
}

/// Below the floor the writer goes at most half as fast as the newcomer that is
/// nearest, so that this one reaches it however slow its disk is. Before that no
/// submit gets an answer.
#[derive(Debug, Clone)]
struct Pace {
    of: KeeperId,
    /// Where its log ended at first, and how many frames it was behind. It may be
    /// one less behind for every two that it takes.
    from: u64,
    behind: u64,
    until: u64,
}

/// Whether this keeper gets answers. Messages may arrive in one direction only, and
/// one that nobody answers must not be the only place for good.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reach {
    Somebody,
    /// As the writer it had no answer from anybody and gave the role away, so often
    /// in a row. When nobody takes it they are gone, and it goes on alone.
    Nobody(u32),
    /// Nobody answered it, and yet another keeper took the role: the referee says
    /// so. That one gets time to take this one off the list.
    /// The time is that of the first one that did.
    NobodyThoughTheyLive(u64),
}

/// Everything a writer has and a copy has not.
struct Reign {
    /// These were taken off the list for their silence, and when. Nothing of them
    /// arrived since.
    struck: BTreeMap<KeeperId, u64>,
    /// Some other keeper answered this writer.
    answered: bool,
    /// When anything of another keeper arrived.
    heard_at: Option<u64>,
    /// When one that is not on the list answered it: both hear each other, so it is
    /// not this writer that is cut off.
    outsider_at: Option<u64>,
    /// This one was there and gave the role away, to nobody by name: this keeper
    /// hears it. If it never answers, then it does not hear this one.
    given_by: Option<KeeperId>,
    epoch: u64,
    /// When the referee named it.
    since: u64,
    /// It answers. Before that it makes the places end like its log.
    serving: bool,
    /// Since when it does.
    served_at: u64,
    /// Until then an older writer may still answer: do not serve, do not shorten
    /// the list.
    wait_until: u64,
    /// Nobody else can have become the writer while this process stood still:
    /// alone on the list, only the referee can tell.
    looked: bool,
    /// A look counts when it was asked for after this time.
    look_after: u64,
    /// A person or the bucket made this keeper the writer.
    forced: bool,
    /// It is allowed to go on without accepted frames.
    by_person: bool,
    /// It had to leave already when it took the role.
    goes_last: bool,
    /// The time limit that an older writer may count with.
    old_limit: u64,
    others: BTreeMap<KeeperId, Other>,
    /// Of this keeper's own disk.
    speed: Speed,
    next_judgement: u64,
    /// Buckets whose log is not closed yet.
    closing: Vec<KeeperId>,
    accepted: End,
    flight: Option<Flight>,
    next_beat: u64,
    next_change: u64,
    /// A newcomer that the next frame waits for, and how long at most.
    wait_for: Option<(KeeperId, u64)>,
    next_wait: u64,
    pace: Option<Pace>,
    next_pace: u64,
    /// What the driver was told last.
    door: Option<bool>,
    submits: Option<bool>,
}

pub struct Node {
    settings: Settings,
    now: u64,
    started: bool,
    /// Finished: the driver has to make another node.
    over: bool,
    out: Vec<Output>,

    facts: Facts,
    epoch_at_start: u64,
    log: Log,
    accepted: u64,
    /// Up to here the own records gave the state hash that the log states.
    proved: Option<u64>,
    /// The position whose state hash was wrong before the last reload.
    reloaded_for: Option<u64>,

    record: Option<(Version, Record)>,
    pending: Option<Pending>,
    reading: bool,
    read_wanted: bool,
    next_read: u64,
    /// When the record was asked for last.
    asked_at: u64,
    referee_away: bool,
    old_records: u32,

    /// The writer of the epoch in `facts`, when known.
    writer: Option<KeeperId>,
    /// It said that it serves.
    served: bool,
    writer_accepted: u64,
    heard_at: u64,
    epoch_since: u64,
    reads_until: u64,
    /// Since when it answers nobody any more, as it said, and nobody else but this
    /// keeper is meant to go first.
    gone_at: Option<u64>,
    /// The writer of the epoch in `facts` said that it answers nobody any more.
    /// What still arrives of it was sent before: a promise to it would only make
    /// this keeper wait before it takes over.
    writer_left: bool,
    /// Who is to write after it.
    named: Option<KeeperId>,
    /// Those of this epoch that said they go away: the next writer takes them off
    /// the list.
    leavers: Vec<KeeperId>,
    /// The epoch of the last writer that this keeper confirmed to, and until
    /// when it follows no other one.
    promise: (u64, u64),
    /// When the process began. `None`: what an earlier one may have confirmed with
    /// other settings is in `promise` already.
    began_at: Option<u64>,
    /// The last writer, when it has not served yet, and since when it might have.
    unserved: Option<(KeeperId, u64)>,
    /// Confirmed anything since the start.
    answered: bool,
    next_join: u64,

    incoming: VecDeque<Frame>,
    checking: Option<End>,
    doubted: Option<End>,
    refused: Option<End>,

    /// No takeover while the log ends at or before this position: its state hash
    /// was this keeper's, and another place got a different one (rule 13).
    differs_at: Option<u64>,
    /// Frames up to here are accepted, but this log does not have them.
    short_until: u64,
    /// The longer log of another place, for which this keeper gave up the role,
    /// and how often.
    left_to: Option<(End, u32)>,
    reach: Reach,
    /// So often it became the writer from the bucket without having heard from
    /// any other writer since.
    bucket_starts: u32,

    clock_off: bool,
    ground: Ground,
    /// See [`Self::has_files`].
    has_files: bool,
    /// What the files said at the start.
    files_had: Vec<Ground>,
    /// The last mark of an earlier process that this one has drawn its
    /// conclusion from.
    old_mark: Option<Ground>,
    /// Since when it is to leave.
    retired_at: Option<u64>,
    /// See [`Self::others_live`].
    linked: Vec<KeeperId>,
    /// See [`Self::others_copy`].
    copied: bool,
    /// Who is to write instead of this keeper, and until when that is wanted.
    successor: Option<(KeeperId, u64)>,
    force: Option<String>,
    new_format: Option<u32>,
    trouble: Option<String>,
    /// The last reason to call a person.
    stop_said: Option<String>,
    reign: Option<Reign>,
    said: Option<Role>,
    #[cfg(test)]
    pub(crate) broken: Vec<Broken>,
}

impl Node {
    /// `facts`, `end` and `last` (the last frame, when the log has one) are what
    /// the folder holds. A keeper that starts is a copy, also when the referee
    /// still names it (rule 3).
    pub fn new(mut settings: Settings, facts: Facts, end: End, last: Option<&Frame>) -> Self {
        // Also when the clock that the number comes from was set back.
        settings.life = settings.life.max(facts.ground().life.saturating_add(1));
        let known = facts
            .accepted
            .max(last.map_or(0, |frame| frame.head.accepted));
        Self {
            now: 0,
            started: false,
            over: false,
            out: Vec::new(),
            epoch_at_start: facts.epoch,
            log: Log::new(end, last),
            accepted: known.min(end.position),
            proved: None,
            reloaded_for: None,
            record: None,
            pending: None,
            reading: false,
            read_wanted: true,
            next_read: 0,
            asked_at: 0,
            referee_away: false,
            old_records: 0,
            writer: None,
            served: false,
            writer_accepted: 0,
            heard_at: 0,
            epoch_since: 0,
            reads_until: 0,
            gone_at: None,
            writer_left: false,
            named: None,
            leavers: Vec::new(),
            promise: (facts.epoch, 0),
            began_at: None,
            unserved: None,
            answered: false,
            next_join: 0,
            incoming: VecDeque::new(),
            checking: None,
            doubted: None,
            refused: None,
            differs_at: None,
            short_until: known,
            left_to: None,
            reach: Reach::Somebody,
            bucket_starts: 0,
            linked: Vec::new(),
            clock_off: false,
            ground: Ground {
                life: settings.life,
                turn: 0,
                memory: false,
                lost: facts.ground().lost,
            },
            has_files: true,
            files_had: facts.grounds.clone(),
            old_mark: None,
            retired_at: None,
            copied: false,
            successor: None,
            force: None,
            new_format: None,
            trouble: None,
            stop_said: None,
            reign: None,
            said: None,
            #[cfg(test)]
            broken: Vec::new(),
            settings,
            facts,
        }
    }

    #[cfg(test)]
    fn breaks(&self, rule: Broken) -> bool {
        self.broken.contains(&rule)
    }

    #[cfg(not(test))]
    const fn breaks(&self, _rule: Broken) -> bool {
        false
    }

    pub fn handle(&mut self, now_ms: u64, input: Input) -> Vec<Output> {
        if self.over {
            return Vec::new();
        }
        let before = self.now;
        self.now = now_ms.max(before);
        if !self.started {
            self.start();
        } else if self.now - before > self.settings.limit_ms / 2 {
            self.slept();
        }
        match input {
            Input::Tick => {}
            Input::From { from, message } => {
                if from != self.settings.me {
                    if let Some(reign) = &mut self.reign {
                        reign.struck.remove(&from);
                        if !reign.others.get(&from).is_some_and(Other::is_bucket) {
                            reign.heard_at = Some(self.now);
                        }
                    }
                    self.message(from, message);
                }
            }
            Input::Synced { end } => self.synced(end),
            Input::DiskFailed => self.disk_failed(),
            Input::OnMemory(memory) => self.on_memory(memory),
            Input::RefereeRead(result) => self.referee_read(result),
            Input::RefereeWrote(result) => self.referee_wrote(result),
            Input::Checked { end, good } => self.checked(end, good),
            Input::Applied { position, state } => self.applied(position, state),
            Input::Found { of, end } => self.found(of, end),
            Input::BucketClosed { place, end, last } => {
                self.bucket_closed(place, end, last.as_ref());
            }
            Input::Propose { frame } => self.propose(frame),
            Input::ClockOff(off) => self.clock_off = off,
            Input::RaiseFormat(format) => self.new_format = Some(format),
            Input::NobodyThere { keeper } => {
                let others = self.reign.as_mut().map(|reign| &mut reign.others);
                if let Some(other) = others.and_then(|others| others.get_mut(&keeper)) {
                    other.nobody_there = true;
                }
            }
            Input::Retire => {
                self.retired_at.get_or_insert(self.now);
                self.read_wanted = true;
                self.next_read = self.now;
                // A writer asks at once who stays, a copy asks to be taken off.
                self.next_join = self.now;
                if let Some(reign) = &mut self.reign {
                    reign.next_beat = self.now;
                }
            }
            Input::HandOver { to } => {
                let until = self.now + self.settings.silent_ms;
                self.successor = self.serving().then_some((to, until));
            }
            Input::Force { note } => {
                self.force = Some(note);
                self.next_read = self.now;
            }
        }
        if !self.over {
            self.go_on();
        }
        self.say();
        std::mem::take(&mut self.out)
    }

    /// Answers may leave before this time of the steady clock (0: none may): all
    /// answers of a writer, reads of a copy. Look at it right before they leave.
    pub fn answers_until(&self) -> u64 {
        if self.over {
            return 0;
        }
        match &self.reign {
            None => self.reads_until,
            Some(reign) if !reign.serving => 0,
            Some(_) if self.breaks(Broken::IgnoresTimeLimit) => u64::MAX,
            Some(reign) => self.lease(reign),
        }
    }

    /// This node answers nothing more: the driver makes another one, or exits.
    pub fn is_over(&self) -> bool {
        self.over
    }

    /// The referee record as this keeper last read it.
    pub fn record(&self) -> Option<&Record> {
        self.record.as_ref().map(|(_, record)| record)
    }

    /// Whether the files beside the log are here as well: lost memory may have
    /// held some, and the log does not bring them back. `true` until the driver
    /// says otherwise.
    pub fn has_files(&mut self, all: bool) {
        self.has_files = all;
    }

    /// The keepers that this writer has asked, and that owe the answer for a while.
    pub fn unanswered(&self) -> Vec<KeeperId> {
        let (now, late) = (self.now, 2 * self.beat_ms());
        let others = self.reign.iter().flat_map(|reign| &reign.others);
        others
            .filter(|(_, other)| !other.is_bucket())
            .filter(|(_, other)| other.asked_since.is_some_and(|at| now >= at + late))
            .map(|(id, _)| *id)
            .collect()
    }

    /// Those of [`Self::unanswered`] that a connection of this keeper reaches all the
    /// same: something came back on it a moment ago. Then this keeper is the one that
    /// is cut off.
    pub fn others_live(&mut self, linked: Vec<KeeperId>) {
        self.linked = linked;
    }

    /// Whether somebody copies the files of this keeper now, and is no place that
    /// this node knows yet. The last full copy does not leave before it is done.
    pub fn others_copy(&mut self, some: bool) {
        self.copied = some;
    }

    /// The copies that are much slower than the others, as their writer sees it.
    pub fn slow_places(&self) -> Vec<SlowPlace> {
        let others = self.reign.iter().flat_map(|reign| reign.others.values());
        others
            .filter(|other| other.speed.slow)
            .map(|other| SlowPlace {
                address: other.place.address.clone(),
                takes_ms: other.speed.was.0,
                others_ms: other.speed.was.1,
                listed: other.listed,
            })
            .collect()
    }

    /// What this keeper's own word stands on.
    pub fn ground(&self) -> Ground {
        self.ground
    }

    /// Whether a newer epoch in [`Output::Facts`] may be noted in memory only: the
    /// record tells a process that comes back without it that it was there.
    pub fn epoch_may_be_in_memory(&self) -> bool {
        // Off the list nobody counts on it, and a new process starts as a copy.
        self.record.is_some() && self.mark().is_none_or(|mark| mark == self.ground)
    }

    pub fn role(&self) -> Role {
        if let Some(text) = &self.trouble {
            return Role::Stopped(text.clone());
        }
        let Some(reign) = &self.reign else {
            return self.role_of_copy();
        };
        let late: Vec<String> = reign
            .others
            .values()
            .filter(|other| other.listed)
            .filter(|other| {
                let silent = other.held_until(self.settings.limit_ms) <= self.now;
                silent || (!reign.serving && other.end != Some(self.log.written()))
            })
            .map(|other| other.place.address.clone())
            .collect();
        if self.referee_away && (self.pending.is_some() || !reign.looked) {
            Role::RefereeAway
        } else if !late.is_empty() {
            Role::WaitingFor(late)
        } else if !reign.serving {
            Role::Starting
        } else if self.below_floor() {
            Role::OneCopy { epoch: reign.epoch }
        } else {
            Role::Writer {
                epoch: reign.epoch,
                places: self.record().map_or(1, |record| record.list.len()),
            }
        }
    }

    fn role_of_copy(&self) -> Role {
        if let Some(text) = self.stuck() {
            return Role::Stopped(text);
        }
        if self.clock_off {
            return Role::ClockOff;
        }
        if let (Some(writer), true) = (self.writer, self.now < self.reads_until) {
            return Role::Copy {
                writer,
                position: self.accepted,
                behind: self.writer_accepted.saturating_sub(self.accepted),
            };
        }
        if self.referee_away {
            return Role::RefereeAway;
        }
        let Some(record) = self.record() else {
            return Role::Starting;
        };
        if !self.listed() && self.silent() {
            Role::WaitingFor(record.list.iter().map(|p| p.address.clone()).collect())
        } else {
            Role::Unsure
        }
    }

    fn say(&mut self) {
        if self.over && self.trouble.is_none() {
            return;
        }
        let mut role = self.role();
        if let Role::Copy {
            position, behind, ..
        } = &mut role
        {
            // The numbers change with every frame: people ask `role` for them.
            (*position, *behind) = (0, 0);
        }
        if self.said.as_ref() != Some(&role) {
            self.said = Some(role);
            let role = self.role();
            self.out.push(Output::Say(role));
        }
    }

    // ---- small questions ----

    fn serving(&self) -> bool {
        self.reign.as_ref().is_some_and(|reign| reign.serving)
    }

    fn beat_ms(&self) -> u64 {
        (self.settings.limit_ms / 5).max(1)
    }

    fn lease_ms(&self) -> u64 {
        lease_of(self.settings.limit_ms)
    }

    /// The time limit that an older writer may count with: it wrote its own into
    /// the record.
    fn old_limit(&self) -> u64 {
        let limit = self.record().map_or(0, |record| record.limit_ms);
        limit.max(self.settings.limit_ms)
    }

    fn lease(&self, reign: &Reign) -> u64 {
        let coming = self.adding().map(|place| place.id);
        if coming.is_some_and(|id| !reign.others.contains_key(&id)) {
            return 0;
        }
        reign
            .others
            .iter()
            .filter(|(id, other)| other.listed || coming == Some(**id))
            .map(|(_, other)| other.held_until(self.settings.limit_ms))
            .min()
            // Alone: nobody refuses it, so a process that stood still must not
            // go on by itself.
            .unwrap_or(if reign.looked {
                self.now + self.lease_ms()
            } else {
                0
            })
    }

    fn listed(&self) -> bool {
        let me = self.settings.me;
        self.record()
            .is_some_and(|record| record.list.iter().any(|place| place.id == me))
    }

    /// Rule 4. While the list is being changed, the shorter one counts: the
    /// referee may have it already.
    fn below_floor(&self) -> bool {
        let low = |record: &Record| is_low(&record.list, self.settings.floor);
        self.record().is_none_or(low) || self.pending.as_ref().is_some_and(|p| low(&p.record))
    }

    /// The newcomer that is being written onto the list. The referee may have it
    /// already, however long its answer takes. So it counts like a listed one from
    /// the last look at its log until the outcome is known: no frame is accepted and
    /// no answer leaves without it (rule 4).
    fn adding(&self) -> Option<&Place> {
        let pending = self.pending.as_ref().filter(|pending| pending.wanted)?;
        match &pending.change {
            _ if self.breaks(Broken::OpensDoorEarly) => None,
            Change::Add(id) => pending.record.list.iter().find(|place| place.id == *id),
            Change::Withdraw(place) => Some(place),
            _ => None,
        }
    }

    fn wants_to_lead(&self) -> bool {
        self.pending
            .as_ref()
            .is_some_and(|pending| pending.wanted && matches!(pending.change, Change::Lead { .. }))
    }

    /// Confirmed to an older writer a moment ago: answers no other one yet.
    fn bound(&self) -> bool {
        self.promise.0 < self.facts.epoch && self.now < self.promise.1
    }

    /// The writer may be replaced: silent for the time limit, or it never began
    /// to serve (rule 3).
    fn silent(&self) -> bool {
        self.early() || self.silent_since().is_some()
    }

    /// Since when the writer may be replaced.
    fn silent_since(&self) -> Option<u64> {
        let quiet = self.heard_at + self.settings.limit_ms;
        let late = self.epoch_since + self.settings.start_ms;
        let late = (!self.served).then_some(late);
        let since = [self.gone_at, Some(quiet), late];
        let first = since.into_iter().flatten().min();
        first.filter(|since| self.now >= *since)
    }

    fn early(&self) -> bool {
        self.breaks(Broken::ShortensAtOnce)
            && self.now >= self.heard_at + self.settings.limit_ms / 3
    }

    fn differs(&self) -> bool {
        self.differs_at
            .is_some_and(|position| self.log.written().position <= position)
    }

    /// The writer of this epoch is known, and has not begun to serve in time.
    fn never_served(&self) -> bool {
        !self.served
            && self.writer.is_some()
            && self.now >= self.epoch_since + self.settings.start_ms
    }

    /// Why this keeper must not take over without a person's word.
    fn hindrance(&self) -> Option<String> {
        if self.differs() {
            return Some(self.difference());
        }
        let end = self.log.written().position;
        let in_bucket = self
            .record()
            .is_some_and(|record| record.list.iter().any(|p| p.kind == PlaceKind::Bucket));
        let others = self.record().is_some_and(|record| {
            let me = self.settings.me;
            record.list.iter().any(|place| place.id != me)
        });
        if self.ground.lost && others && !in_bucket && !self.breaks(Broken::TakesOverAfterLoss) {
            return Some(format!(
                "this keeper lost what only the memory of its machine had: its log ends at \
                 position {end}, and frames after it may have been accepted. Start the other \
                 keepers of the list. If all of them lost their memory, run `accept-loss` on \
                 the one with the longest log"
            ));
        }
        // From a bucket on the list a new writer gets what it lacks.
        if end < self.short_until && !in_bucket {
            return Some(format!(
                "the log of this keeper ends at position {end}, but frames up to {} were \
                 accepted: its disk lost some. Start the other keepers of the list. One that \
                 has the frames and is off the list needs `takeover --force`. If none has \
                 them, run `accept-loss` to go on without them",
                self.short_until
            ));
        }
        self.too_old()
    }

    fn too_old(&self) -> Option<String> {
        let (format, own) = (self.record()?.format, self.settings.format);
        (format > own).then(|| {
            format!(
                "the store has record format {format}, and this program reads up to format \
                 {own}: start a newer program"
            )
        })
    }

    /// This keeper may not take over, and nobody else did.
    fn stuck(&self) -> Option<String> {
        if !self.listed() || self.now < self.heard_at + self.settings.start_ms {
            return None;
        }
        self.hindrance()
    }

    fn difference(&self) -> String {
        format!(
            "HASH DIFFERENCE at position {}: two keepers work out different states from the \
             same log. Run `verify` on the folder of each keeper, then `bisect` on the one \
             that is wrong",
            self.differs_at.unwrap_or(self.accepted.saturating_add(1))
        )
    }

    fn send(&mut self, to: KeeperId, message: Message) {
        self.out.push(Output::Send { to, message });
    }

    // ---- life of the keeper ----

    fn start(&mut self) {
        self.started = true;
        if self.breaks(Broken::ForgetsEpoch) {
            self.facts.epoch = 0;
            self.epoch_at_start = 0;
        }
        if self.breaks(Broken::ReplaysAll) {
            self.accepted = self.log.synced.position;
        }
        // Whom it confirmed to before the stop is forgotten: it counts as a moment
        // ago.
        self.promise = (self.facts.epoch, self.now + self.settings.limit_ms);
        self.began_at = Some(self.now);
        self.heard_at = self.now;
        self.epoch_since = self.now;
        self.next_read = self.now;
        self.out.push(Output::Follow {
            accepted: self.accepted,
        });
    }

    /// The process stood still. Nobody is silent because this keeper did not
    /// listen.
    fn slept(&mut self) {
        let now = self.now;
        self.heard_at = now;
        self.epoch_since = now;
        self.unserved = None;
        if let Some(reign) = &mut self.reign {
            if !reign.others.values().any(|other| other.listed) {
                (reign.looked, reign.look_after) = (false, now);
                self.next_read = now;
            }
            reign.speed.anew();
            for other in reign.others.values_mut() {
                other.asked_since = other.asked_since.map(|_| now);
                other.heard_at = now;
                other.speed.anew();
            }
            if let Some(flight) = &mut reign.flight {
                flight.since = now;
            }
        }
    }

    fn finish(&mut self) {
        self.over = true;
        self.reign = None;
        self.pending = None;
    }

    fn stop(&mut self, text: String) {
        tracing::error!("{text}");
        self.trouble = Some(text.clone());
        self.out.push(Output::Stop(text));
        self.finish();
    }

    /// Note a newer epoch on the disk, before anything is answered to it.
    fn see_epoch(&mut self, epoch: u64) {
        self.facts.epoch = epoch;
        self.note_facts();
        self.writer = None;
        self.served = false;
        self.gone_at = None;
        self.writer_left = false;
        self.named = None;
        self.leavers.clear();
        self.heard_at = self.now;
        self.epoch_since = self.now;
        self.drop_incoming();
    }

    /// The writer of the epoch in `facts` is known.
    fn writes(&mut self, writer: KeeperId) {
        if self.writer == Some(writer) {
            return;
        }
        self.writer = Some(writer);
        match self.unserved {
            // One that starts again and again, each time in a new epoch, gets no more
            // time than one that stays.
            Some((same, since)) if same == writer => self.epoch_since = since,
            _ => self.unserved = Some((writer, self.epoch_since)),
        }
    }

    fn note_facts(&mut self) {
        self.facts.accepted = self.facts.accepted.max(self.accepted);
        self.out.push(Output::Facts(self.facts.clone()));
    }

    fn drop_incoming(&mut self) {
        self.incoming.clear();
        self.checking = None;
        self.doubted = None;
        self.refused = None;
    }

    /// No longer the writer: nothing more is answered in this epoch.
    fn step_down(&mut self) {
        let Some(reign) = self.reign.take() else {
            return;
        };
        if let Some(pending) = &mut self.pending {
            pending.wanted = false;
        }
        self.promise = (reign.epoch, self.now);
        self.writer = None;
        self.served = false;
        self.gone_at = None;
        self.heard_at = self.now;
        self.epoch_since = self.now;
        self.reads_until = 0;
        self.proved = None;
        self.out.push(Output::Follow {
            accepted: self.accepted,
        });
        if !reign.closing.is_empty() {
            // The driver may have cut or filled the folder: this node does not
            // know any more how the own log ends, and must not say it.
            self.finish();
        }
    }

    /// Step down and tell the places, so that nobody waits out a time limit.
    fn hand_over(&mut self, next: Option<KeeperId>, leaves: bool) {
        let Some(reign) = &self.reign else {
            return;
        };
        let epoch = reign.epoch;
        let places: Vec<KeeperId> = reign
            .others
            .iter()
            .filter(|(_, other)| other.listed && !other.is_bucket())
            .map(|(id, _)| *id)
            .collect();
        self.step_down();
        for id in places {
            let message = Message::Gone {
                epoch,
                next,
                leaves,
            };
            self.send(id, message);
        }
    }

    /// The listed keeper that is most sure to take over at once, of those that
    /// confirmed something that was sent at this time or later.
    fn fittest(&self, since: u64) -> Option<KeeperId> {
        let reign = self.reign.as_ref()?;
        let (now, beat) = (self.now, self.beat_ms());
        reign
            .others
            .iter()
            .filter(|(_, other)| other.stays(now, beat))
            .filter(|(_, other)| other.confirmed_at.is_some_and(|at| at >= since))
            .max_by_key(|(_, other)| {
                let on_disk = !other.ground.memory && !other.ground.lost;
                (
                    on_disk,
                    other.end.map(|end| end.position),
                    other.confirmed_at,
                )
            })
            .map(|(id, _)| *id)
    }

    /// The place that could go on best as the writer, if it stands on its disk.
    pub fn another_disk(&self) -> Option<KeeperId> {
        let others = &self.reign.as_ref()?.others;
        self.fittest(0).filter(|to| {
            others
                .get(to)
                .is_some_and(|o| !o.ground.memory && !o.ground.lost)
        })
    }

    /// Somebody has seen a newer epoch than this keeper.
    fn superseded(&mut self, epoch: u64) {
        if epoch <= self.facts.epoch {
            return;
        }
        self.is_pushed_out();
        self.step_down();
        self.see_epoch(epoch);
        self.read_wanted = true;
        self.next_read = self.now;
    }

    fn go_on(&mut self) {
        let read_back = self
            .pending
            .as_ref()
            .is_some_and(|pending| pending.read_back);
        if read_back && !self.reading && self.now >= self.next_read {
            self.read_referee();
        }
        if self.reign.is_some() {
            self.writer_goes_on();
        } else {
            self.copy_goes_on();
        }
    }

    // ---- messages ----

    fn message(&mut self, from: KeeperId, message: Message) {
        let epoch = message.epoch();
        match message {
            Message::Frame { bytes, .. } => {
                if self.hears_writer(from, epoch) {
                    self.frame(from, &bytes);
                }
            }
            Message::Accepted {
                at,
                end,
                life,
                heard,
                ..
            } => {
                if self.hears_writer(from, epoch) {
                    self.word(at, end, life, heard);
                }
            }
            Message::Ask { at, .. } => {
                if self.hears_writer(from, epoch) {
                    self.say_end(Some(at));
                }
            }
            Message::SetAside { after, end, .. } => {
                if self.hears_writer(from, epoch) {
                    self.set_aside(after, end);
                }
            }
            Message::CopyAll { end, life, .. } => {
                let meant = end == self.log.written() && life == self.settings.life;
                if self.hears_writer(from, epoch) && meant {
                    self.copy_all(from);
                }
            }
            Message::Gone { next, leaves, .. } => {
                if epoch == self.facts.epoch && self.reign.is_none() {
                    self.writer_gone(from, next, leaves);
                }
            }
            Message::Mine {
                at,
                end,
                before,
                accepted,
                state,
                ground,
                holds,
                refused,
                ..
            } => {
                self.superseded(epoch);
                if epoch == self.facts.epoch {
                    let limit = self.settings.limit_ms;
                    let own_limit = self.breaks(Broken::CountsOwnLimit);
                    let other = self
                        .reign
                        .as_mut()
                        .and_then(|reign| reign.others.get_mut(&from));
                    if let Some(other) = other {
                        if !other.stands_on(ground) {
                            // From before it started again, or stood on something
                            // else.
                            return;
                        }
                        let holds = if own_limit { u64::MAX } else { holds };
                        let new = std::mem::replace(&mut other.holds, holds) != holds;
                        if new && !other.fits(limit) {
                            tracing::warn!(
                                "{} has a time limit of {holds} ms, this writer one of {limit} \
                                 ms: it is no place of this store until all keepers have the \
                                 same settings",
                                other.place.address
                            );
                        }
                    }
                    let word = Word {
                        at,
                        end,
                        before,
                        accepted,
                        state,
                        counts: !refused,
                    };
                    self.place_says(from, word);
                }
            }
            Message::Refused { .. } => self.superseded(epoch),
            Message::Join { place, .. } => {
                self.superseded(epoch);
                self.joins(from, place);
            }
            Message::Leave { .. } => {
                let other = self
                    .reign
                    .as_mut()
                    .and_then(|reign| reign.others.get_mut(&from));
                if let Some(other) = other {
                    other.left_at = Some(self.now);
                }
            }
            Message::WrongState { position, .. } => {
                if epoch == self.facts.epoch {
                    self.wrong_state(from, position);
                }
            }
        }
    }

    /// A message of a writer: refuse it, wait with it, or (`true`) obey it.
    fn hears_writer(&mut self, from: KeeperId, epoch: u64) -> bool {
        if epoch < self.facts.epoch {
            let epoch = self.facts.epoch;
            self.send(from, Message::Refused { epoch });
            return false;
        }
        if self.wants_to_lead() {
            // The own write to the referee may have happened: confirm nothing to
            // anybody before that is known.
            return false;
        }
        if epoch > self.facts.epoch {
            if self.writer == Some(from) && self.promise.0 == self.facts.epoch {
                // The same folder in a new process (rule 8): the one that this
                // keeper confirmed to is dead, and there is no other to wait for.
                self.promise.1 = self.now;
            }
            self.is_pushed_out();
            self.step_down();
            self.see_epoch(epoch);
            if self.over {
                return false;
            }
        }
        if self.reign.is_some() || self.writer.is_some_and(|writer| writer != from) {
            tracing::error!(epoch, "two keepers write in one epoch");
            return false;
        }
        if self.writer_left {
            return false;
        }
        self.writes(from);
        self.heard_at = self.now;
        !self.bound()
    }

    /// Say how the own log ends. This is a confirmation.
    fn say_end(&mut self, at: Option<u64>) {
        let Some(writer) = self.writer else {
            return;
        };
        let epoch = self.facts.epoch;
        if self.wants_to_lead() || (!self.log.settled() && self.log.written_in != epoch) {
            // A frame of an older writer is on its way to the disk: the end is not
            // known yet. The writer asks again.
            return;
        }
        if self.never_served() {
            // The promise to it has to run out.
            return;
        }
        let end = if self.breaks(Broken::ConfirmsBeforeSync) {
            self.log.written()
        } else {
            self.log.synced
        };
        let state = if self.proved.is_some_and(|proved| proved >= end.position) {
            self.log.state(end)
        } else {
            None
        };
        self.answered = true;
        // An earlier process may have promised more, with other settings.
        let holds = self.settings.limit_ms;
        self.promise = (epoch, self.promise.1.max(self.now + holds));
        let message = Message::Mine {
            epoch,
            at,
            end,
            before: self.log.before_synced(),
            accepted: self.accepted,
            state,
            ground: self.ground,
            holds,
            refused: self.differs(),
        };
        self.send(writer, message);
    }

    fn frame(&mut self, from: KeeperId, bytes: &bytes::Bytes) {
        let frame = match Frame::read(bytes) {
            Ok(Some(frame)) => frame,
            Ok(None) => {
                tracing::warn!("a frame came cut short");
                return;
            }
            Err(error) => {
                tracing::warn!("a frame came damaged: {error}");
                return;
            }
        };
        let foreign = self
            .facts
            .store
            .is_some_and(|store| store != frame.head.store);
        if foreign || frame.head.epoch > self.facts.epoch {
            tracing::warn!(
                position = frame.head.position,
                "a frame of another store or epoch"
            );
            return;
        }
        if self.refused == Some(frame.end()) {
            let epoch = self.facts.epoch;
            let position = frame.head.position;
            self.send(from, Message::WrongState { epoch, position });
            return;
        }
        let tail = self
            .incoming
            .back()
            .map_or_else(|| self.log.written(), Frame::end);
        let follows = Some(frame.head.position) == tail.position.checked_add(1)
            && frame.head.prev == tail.hash
            && frame.head.accepted == tail.position;
        if follows {
            let bytes: usize = self.incoming.iter().map(|f| f.bytes().len()).sum();
            if self.incoming.len() < MAX_WAITING && bytes < MAX_WAITING_BYTES {
                self.incoming.push_back(frame);
            }
        } else if self.incoming.is_empty() && self.log.settled() {
            // It has the frame already, or lacks some before it, or holds another
            // one: the writer sees which from the end of the log.
            self.say_end(None);
        }
    }

    /// The writer serves, and its log is accepted up to `end`.
    fn word(&mut self, at: Option<u64>, end: End, life: u64, heard: bool) {
        self.served = true;
        self.unserved = None;
        self.left_to = None;
        self.gone_at = None;
        if heard {
            self.bucket_starts = 0;
            self.reach = Reach::Somebody;
        }
        self.writer_accepted = end.position;
        self.reads_until = self.now + self.settings.limit_ms;
        if self.log.link(end).is_some() {
            self.learn_accepted(end.position);
            // The word is to this process, and no frame that was set aside in the
            // lost memory is back at the end of the log.
            let whole = life == self.settings.life
                && self.log.synced.position >= end.position
                && self.log.is_of(self.facts.epoch, end);
            if self.ground.lost && whole && self.has_files {
                self.whole_again();
            }
        }
        if at.is_some() {
            self.say_end(at);
        }
    }

    fn learn_accepted(&mut self, position: u64) {
        let position = position.min(self.log.written().position);
        if position > self.accepted {
            self.accepted = position;
            self.out.push(Output::Apply { up_to: position });
        }
    }

    fn set_aside(&mut self, after: End, end: End) {
        let busy = !self.log.settled() || !self.incoming.is_empty();
        let blind = self.breaks(Broken::CutsBlindly);
        if busy || (end != self.log.synced && !blind) {
            return;
        }
        if after.position < self.accepted || self.log.before_synced() != Some(after) {
            tracing::error!(
                after = after.position,
                accepted = self.accepted,
                "asked to set aside more than the last frame, or an accepted one"
            );
            // A person made a keeper the writer that lacks them. This folder never
            // cuts what was accepted: it is kept, and a new one takes its place.
            if let (Some(writer), true) = (self.writer, after.position < self.accepted) {
                self.copy_all(writer);
            }
            return;
        }
        self.out.push(Output::SetAside { after });
        self.log.cut(after);
        self.proved = self.proved.filter(|proved| *proved <= after.position);
        self.say_end(None);
    }

    fn copy_all(&mut self, writer: KeeperId) {
        // An older record may be from before this place was listed.
        let known = self.record().filter(|r| r.epoch >= self.facts.epoch);
        let address = known.and_then(|record| {
            record
                .list
                .iter()
                .find(|place| place.id == writer)
                .map(|place| place.address.clone())
        });
        match address {
            Some(address) if !self.listed() => {
                self.out.push(Output::CopyFrom { writer, address });
                self.finish();
            }
            _ => {
                // The writer repeats it when the record is read.
                self.read_wanted = true;
                self.next_read = self.next_read.min(self.now);
            }
        }
    }

    fn writer_gone(&mut self, from: KeeperId, next: Option<KeeperId>, leaves: bool) {
        if leaves && !self.leavers.contains(&from) {
            self.leavers.push(from);
        }
        // The one that the writer named may go away as well.
        if self.writer.is_some_and(|writer| writer != from) && self.named != Some(from) {
            return;
        }
        if self.promise.0 == self.facts.epoch {
            self.promise.1 = self.now;
            self.began_at = None;
        }
        self.served = false;
        self.writer_left = true;
        self.heard_at = self.now;
        self.named = next;
        let pushed_out = matches!(self.reach, Reach::NobodyThoughTheyLive(_));
        if next == Some(self.settings.me) || (next.is_none() && !leaves && pushed_out) {
            // Only one whose answer arrived is named. And one that nobody answers
            // either is no better than this keeper.
            self.reach = Reach::Somebody;
        }
        if next.is_none_or(|next| next == self.settings.me) {
            self.gone_at.get_or_insert(self.now);
            // This keeper has its turn now. When it does not use it and the same one
            // comes back, then that one starts anew, or this keeper would answer nobody
            // and not lead either.
            self.unserved = None;
            self.next_read = self.now;
            self.next_join = self.now;
        }
    }

    // ---- frames on a copy ----

    fn check_next(&mut self) {
        if self.checking.is_some() {
            return;
        }
        let Some(frame) = self.incoming.front().cloned() else {
            return;
        };
        // The frame says that all frames before it are accepted.
        self.learn_accepted(frame.head.accepted);
        self.checking = Some(frame.end());
        self.out.push(Output::Check(frame));
    }

    fn checked(&mut self, end: End, good: bool) {
        if self.checking != Some(end) {
            return;
        }
        self.checking = None;
        let good = good || self.breaks(Broken::SkipsCheck);
        if good {
            self.doubted = None;
            if let Some(frame) = self.incoming.pop_front() {
                self.log.push(&frame, self.facts.epoch);
                self.proved = Some(frame.head.position);
                self.out.push(Output::Append(frame));
            }
        } else if self.doubted == Some(end) {
            tracing::error!(
                position = end.position,
                "HASH DIFFERENCE, also after a reload"
            );
            self.incoming.clear();
            self.doubted = None;
            self.refused = Some(end);
            if let Some(writer) = self.writer {
                let message = Message::WrongState {
                    epoch: self.facts.epoch,
                    position: end.position,
                };
                self.send(writer, message);
            }
        } else {
            // The own memory may be wrong: load the log again, then look again.
            self.doubted = Some(end);
            self.proved = None;
            self.out.push(Output::Follow {
                accepted: self.accepted,
            });
        }
    }

    fn synced(&mut self, end: End) {
        if self.log.link(end).is_none() || end.position <= self.log.synced.position {
            return;
        }
        self.log.set_synced(end);
        if let Some(reign) = &mut self.reign {
            reign.speed.has(end.position, self.now);
        } else if !self.bound() && !self.writer_left {
            self.say_end(None);
        }
    }

    fn applied(&mut self, position: u64, state: [u8; 16]) {
        let Some(link) = self.log.at(position) else {
            return;
        };
        let stated = *link.state.get_or_insert(state);
        if stated == state {
            self.proved = self.proved.max(Some(position));
            self.reloaded_for = None;
            return;
        }
        if self.reloaded_for == Some(position) {
            self.differs_at = Some(position);
            self.stop(self.difference());
            return;
        }
        // The own memory is wrong, or the log: load it again to see which.
        self.reloaded_for = Some(position);
        self.proved = None;
        if self.reign.is_some() {
            self.hand_over(None, false);
        } else {
            self.out.push(Output::Follow {
                accepted: self.accepted,
            });
        }
    }

    fn disk_failed(&mut self) {
        if self.breaks(Broken::TrustsFailedSync) {
            self.synced(self.log.written());
            return;
        }
        let me = self.settings.me;
        let only = |record: &Record| record.list.iter().all(|place| place.id == me);
        let alone = self.record().is_none_or(only)
            || self
                .pending
                .as_ref()
                .is_some_and(|pending| only(&pending.record));
        if alone {
            self.stop(format!(
                "the disk of the only place failed after position {}. Start the keeper again: \
                 it reads what is really on the disk",
                self.log.synced.position
            ));
            return;
        }
        if self.reign.is_some() {
            self.hand_over(self.fittest(0), true);
        } else if let Some(writer) = self.writer {
            let epoch = self.facts.epoch;
            self.send(writer, Message::Leave { epoch });
        }
        self.out.push(Output::NewFolder);
        self.finish();
    }

    // ---- a copy decides ----

    fn copy_goes_on(&mut self) {
        self.check_next();
        let now = self.now;
        let silent = self.silent();
        if let Some(text) = self.stuck() {
            self.call_a_person(text);
        }
        if self.pending.is_some() {
            return;
        }
        if let (Some(told), Some(gone)) = (self.retired_at, self.gone_at) {
            // Whoever stays has taken over by now, or this keeper has, to look whether
            // somebody needs its copy. If neither could, there is nothing to wait for.
            let long = 2 * self.beat_ms() + 2 * self.settings.limit_ms;
            if now >= told.max(gone) + long {
                self.out.push(Output::MayLeave);
                self.finish();
                return;
            }
        }
        let read = self.read_wanted
            || self.record.is_none()
            || self.writer.is_none()
            || self.force.is_some()
            || self.retired_at.is_some()
            || silent;
        if read && !self.reading && now >= self.next_read {
            self.read_referee();
        }
        let Some(writer) = self.writer else {
            return;
        };
        if now < self.next_join {
            return;
        }
        let epoch = self.facts.epoch;
        if self.retired_at.is_some() {
            self.next_join = now + self.beat_ms();
            if self.gone_at.is_some() {
                self.pass_on();
            } else {
                self.send(writer, Message::Leave { epoch });
            }
        } else if !self.listed() && self.record.is_some() && now >= self.quiet_at() {
            self.next_join = now + self.beat_ms();
            let place = self.place();
            self.send(writer, Message::Join { epoch, place });
        }
    }

    /// The writer went away, and this keeper goes away too: the others need not wait
    /// for it.
    fn pass_on(&mut self) {
        let me = self.settings.me;
        let list = self.record().map(|record| record.list.clone());
        for place in list.unwrap_or_default() {
            if place.id != me && place.kind != PlaceKind::Bucket {
                let message = Message::Gone {
                    epoch: self.facts.epoch,
                    next: None,
                    leaves: true,
                };
                self.send(place.id, message);
            }
        }
    }

    /// Say it once; this node goes on as a place.
    fn call_a_person(&mut self, text: String) {
        if self.stop_said.as_ref() != Some(&text) {
            self.stop_said = Some(text.clone());
            self.out.push(Output::Stop(text));
        }
    }

    /// From when on an unlisted copy thinks that the writer does not know it.
    fn quiet_at(&self) -> u64 {
        if self.served {
            self.heard_at + 2 * self.beat_ms()
        } else {
            0
        }
    }

    fn read_referee(&mut self) {
        self.reading = true;
        self.asked_at = self.now;
        self.next_read = self.now + self.beat_ms();
        self.out.push(Output::ReadReferee);
    }

    fn referee_read(&mut self, result: Result<Option<(Version, Record)>, RefereeError>) {
        self.reading = false;
        let read = match result {
            Ok(read) => read,
            Err(error) => {
                tracing::warn!("{error}");
                self.referee_away = true;
                return;
            }
        };
        self.referee_away = false;
        self.read_wanted = false;
        if let Some(pending) = self.pending.take() {
            if pending.wanted {
                self.resolve(pending, read);
                return;
            }
        }
        match read {
            None => self.no_record(),
            Some((version, record)) => {
                let set_back = record.epoch < self.facts.epoch;
                let forced = self.force.is_some() && self.facts.store == Some(record.store);
                let known = self.learn(version.clone(), record.clone());
                if set_back && forced && self.reign.is_none() {
                    // A person has seen it. Should this only be an answer from
                    // before the last change, then the write is refused.
                    self.record = Some((version, record));
                    self.decide();
                } else if known && self.reign.is_none() && !self.over {
                    self.decide();
                }
            }
        }
        if let Some(reign) = &mut self.reign {
            reign.looked |= self.asked_at >= reign.look_after;
        }
    }

    /// Take in the record. `false`: it is older than what this keeper knows.
    fn learn(&mut self, version: Version, record: Record) -> bool {
        if record.epoch < self.facts.epoch {
            // Read before the newer writer wrote, or the referee was set back.
            self.old_records += 1;
            self.read_wanted = true;
            if self.old_records == 20 {
                self.trouble = Some(format!(
                    "the referee record has epoch {}, but this keeper has seen epoch {}: the \
                     record was set back. Compare the keepers with `verify`, then run \
                     `takeover --force` on the best one",
                    record.epoch, self.facts.epoch
                ));
            }
            return false;
        }
        self.old_records = 0;
        self.trouble = None;
        match self.facts.store {
            Some(store) if store != record.store => {
                self.stop(
                    "this folder belongs to another store than the referee record. Give the \
                     keeper an empty folder"
                        .to_owned(),
                );
                return false;
            }
            Some(_) => {}
            None => {
                self.facts.store = Some(record.store);
                self.facts.format = record.format;
                self.note_facts();
            }
        }
        if record.epoch > self.facts.epoch {
            self.is_pushed_out();
            self.step_down();
            self.see_epoch(record.epoch);
        } else if self.reign.is_some() && record.writer != self.settings.me {
            // The record was set back, and another keeper got the same number.
            tracing::error!(record.epoch, "two keepers became the writer of one epoch");
            self.step_down();
        }
        if self.reign.is_none() && record.writer != self.settings.me {
            self.writes(record.writer);
        }
        if let Some(at) = self.began_at.take() {
            // What the process before this one promised counts as long as the writer
            // may take it for.
            self.promise.1 = self.promise.1.max(at + record.limit_ms);
        }
        self.set_record(version, record);
        true
    }

    fn set_record(&mut self, version: Version, record: Record) {
        let (me, now) = (self.settings.me, self.now);
        if let Some(reign) = &mut self.reign {
            for other in reign.others.values_mut() {
                other.listed = false;
            }
            for place in record.list.iter().filter(|place| place.id != me) {
                let other = reign
                    .others
                    .entry(place.id)
                    .or_insert_with(|| Other::new(place.clone(), now));
                other.listed = true;
                other.following = true;
                other.place = place.clone();
            }
        }
        self.record = Some((version, record));
        self.look_at_mark();
    }

    /// There is no record at all: found the store, but only with an empty folder.
    fn no_record(&mut self) {
        let empty = self.facts.epoch == 0 && self.log.written() == End::default();
        let note = self.force.clone();
        let retiring = self.retired_at.is_some();
        if note.is_none() && (!empty || retiring) {
            if retiring {
                self.out.push(Output::MayLeave);
                self.finish();
                return;
            }
            self.trouble = Some(format!(
                "the referee has no record of this store, but this folder has a log up to \
                 position {}. If this is the best copy, run `start --from` with this folder",
                self.log.written().position
            ));
            self.read_wanted = true;
            return;
        }
        let Some(epoch) = self.next_epoch(self.facts.epoch) else {
            return;
        };
        let mut list = vec![self.place()];
        list.extend(self.settings.with.iter().cloned());
        let record = Record {
            store: self.facts.store.unwrap_or(self.settings.me),
            format: if empty {
                self.settings.format
            } else {
                self.facts.format
            },
            epoch,
            writer: self.settings.me,
            limit_ms: self.settings.limit_ms,
            list,
            epochs: vec![(epoch, self.log.written().position.saturating_add(1))],
            notes: note.into_iter().collect(),
        };
        self.begin(Change::Lead { wait: false }, None, record);
    }

    /// `None`: there is none, and this keeper has stopped.
    fn next_epoch(&mut self, seen: u64) -> Option<u64> {
        let next = seen.checked_add(1);
        if next.is_none() {
            self.stop(format!(
                "there is no epoch after {seen}: the referee record or this folder is damaged. \
                 Compare the keepers with `verify`"
            ));
        }
        next
    }

    fn place(&self) -> Place {
        Place {
            id: self.settings.me,
            kind: self.settings.kind,
            address: self.settings.address.clone(),
            ground: self.ground,
        }
    }

    // ---- on what this keeper stands ----

    fn on_memory(&mut self, memory: bool) {
        if memory != self.ground.memory {
            // While something is lost this stays so: only a writer can end it.
            self.new_ground(memory, self.ground.lost);
        }
    }

    /// The mark of this keeper in the record.
    fn mark(&self) -> Option<Ground> {
        let me = self.settings.me;
        let mut list = self.record()?.list.iter();
        list.find(|place| place.id == me).map(|place| place.ground)
    }

    fn new_ground(&mut self, memory: bool, lost: bool) {
        self.ground = Ground {
            life: self.settings.life,
            turn: self.ground.turn.saturating_add(1),
            memory,
            lost,
        };
        // Before the record is read nobody knows whether these files lack
        // something, so they must not say yet that they go on from there.
        if self.record.is_some() {
            self.note_ground();
        }
    }

    /// In the files before anybody hears it.
    fn note_ground(&mut self) {
        let grounds = &mut self.facts.grounds;
        if grounds.is_empty() {
            grounds.push(Ground::default());
        }
        if grounds.len() >= MAX_GROUNDS {
            // Who comes back and finds this one marked asks for everything again.
            grounds.remove(1);
        }
        grounds.push(self.ground);
        self.note_facts();
    }

    /// It has everything that was accepted.
    fn whole_again(&mut self) {
        self.new_ground(self.ground.memory, false);
    }

    /// Compare the own ground with the mark in the record, which was just read.
    fn look_at_mark(&mut self) {
        let special = |ground: &Ground| ground.memory || ground.lost;
        let mark = self.mark().unwrap_or_default();
        if mark.life > self.settings.life {
            // The clock that the number comes from was set back.
            self.settings.life = mark.life.saturating_add(1);
            self.ground.life = self.settings.life;
        }
        // One of an earlier process may also be written after this one began.
        if mark.life < self.settings.life && special(&mark) && self.old_mark != Some(mark) {
            self.old_mark = Some(mark);
            let sure = self.files_had.first().copied().unwrap_or_default();
            let had = !mark.is_newer_than(&sure) || self.files_had.contains(&mark);
            if !had && !self.ground.lost {
                tracing::error!(
                    "the memory of this machine had the end of the log, and it is gone: this \
                     keeper does not write before another one has given it what it lacks"
                );
                self.new_ground(self.ground.memory, true);
                return;
            }
        }
        if mark == self.ground {
            // No older one can be written any more.
            if self.facts.grounds.len() > 1 {
                self.facts.grounds = vec![mark];
                self.note_facts();
            }
        } else if self.facts.ground() != self.ground
            && (special(&self.ground) || special(&self.facts.ground()))
        {
            self.note_ground();
        }
    }

    /// The own word counts.
    fn is_marked(&self) -> bool {
        self.breaks(Broken::CountsUnmarked) || !self.ground.memory || {
            self.mark() == Some(self.ground)
        }
    }

    /// A copy has just read the record: does it take over, or may it leave?
    fn decide(&mut self) {
        let (me, now) = (self.settings.me, self.now);
        let Some(record) = self.record() else {
            return;
        };
        let listed = self.listed() || self.breaks(Broken::AnyoneTakesOver);
        let others = record
            .list
            .iter()
            .any(|place| place.id != me && place.kind != PlaceKind::Bucket);
        let bucket = record
            .list
            .iter()
            .find(|place| place.kind == PlaceKind::Bucket)
            .map(|place| place.address.clone());
        let was_writer =
            !self.answered && record.writer == me && record.epoch == self.epoch_at_start;
        if self.retired_at.is_some() {
            if !self.listed() {
                self.out.push(Output::MayLeave);
                self.finish();
                return;
            }
            if !self.goes_last() {
                return;
            }
        }
        if !self.log.settled() {
            return;
        }
        if let Some(note) = self.force.clone() {
            // The word of a person holds until this keeper is the writer, or
            // another one is.
            if let Some(text) = self.too_old() {
                self.force = None;
                self.call_a_person(text);
            } else {
                self.take_over(Some(note), true);
            }
            return;
        }
        if self.hindrance().is_some() {
            return;
        }
        // A copy with a wrong clock leaves the others the time to take over and serve.
        // When none does, a store with a wrong time is better than no store.
        let waits = if self.clock_off && others {
            self.settings.start_ms
        } else {
            0
        };
        // The time limit of every older writer that has this keeper on its list is
        // over with this keeper's own promise: it cannot answer without a fresh
        // confirmation from here. So the limit is waited out before the write.
        let deaf = match self.reach {
            Reach::NobodyThoughTheyLive(since) => {
                now < since + DEAF_LIMITS * self.settings.limit_ms
            }
            _ => false,
        };
        // What the other one has more may have been accepted.
        let offered = self.left_to.map_or(0, |(_, offers)| {
            let long = self.settings.limit_ms << offers.min(6);
            self.heard_at + long.min(self.settings.start_ms)
        });
        let silent = self.silent_since().is_some_and(|at| now >= at + waits);
        let free = silent && now >= self.promise.1.max(offered) && !deaf;
        if listed && ((was_writer && waits == 0) || free || self.early()) {
            self.take_over(None, false);
        } else if let (false, Some(bucket)) = (listed, bucket) {
            // Rule 7: the bucket has everything that was accepted. Listed keepers
            // go first. A writer that this keeper cannot hear may live all the
            // same: whoever pushed it out again gets more time each time.
            // One that nobody answered leaves them the most time.
            let deaf = matches!(self.reach, Reach::NobodyThoughTheyLive(_));
            let starts = self.bucket_starts.max(if deaf { DEAF_STARTS } else { 0 });
            let long = self.settings.start_ms << starts.min(6);
            if free && now >= self.heard_at + long {
                let note = format!(
                    "started from the bucket {bucket} by {}: no listed keeper took over",
                    self.settings.address
                );
                self.take_over(Some(note), true);
            }
        }
    }

    /// This keeper is to leave, the writer has left, and nobody else took the role. One
    /// that is not on the list yet may still need the copy that is here, and only a
    /// writer hears of it.
    fn goes_last(&self) -> bool {
        let (Some(told), Some(gone)) = (self.retired_at, self.gone_at) else {
            return false;
        };
        let me = self.settings.me;
        let list = self.record().map_or(&[][..], |record| &record.list);
        let in_bucket = list.iter().any(|place| place.kind == PlaceKind::Bucket);
        let leaves = |place: &Place| place.id == me || self.leavers.contains(&place.id);
        let all_leave = list.iter().all(leaves);
        !in_bucket && (all_leave || self.now >= told.max(gone) + 2 * self.beat_ms())
    }

    fn take_over(&mut self, note: Option<String>, wait: bool) {
        let Some((version, mut record)) = self.record.clone() else {
            return;
        };
        let (me, old) = (self.settings.me, record.writer);
        if record.epoch == self.facts.epoch {
            let leavers = &self.leavers;
            record
                .list
                .retain(|place| place.id == me || !leavers.contains(&place.id));
            // One that had the role and never served hears nobody, or dies again and
            // again. On the list it could take the role once more.
            if self.never_served() && old != me && note.is_none() {
                let mut rest = record.list.clone();
                rest.retain(|place| place.id != old);
                if !is_low(&rest, self.settings.floor) {
                    record.list = rest;
                }
            }
        }
        if self.breaks(Broken::ShortensAtOnce) {
            record.list.retain(|place| place.id != old);
        }
        let Some(epoch) = self.next_epoch(record.epoch.max(self.facts.epoch)) else {
            return;
        };
        record.epoch = epoch;
        record.writer = me;
        record.limit_ms = self.settings.limit_ms;
        let place = self.place();
        match record.list.iter_mut().find(|listed| listed.id == me) {
            Some(listed) => *listed = place,
            None => record.list.push(place),
        }
        record
            .epochs
            .push((epoch, self.log.written().position.saturating_add(1)));
        record.notes.extend(note);
        let old_epochs = record.epochs.len().saturating_sub(MAX_HISTORY);
        record.epochs.drain(..old_epochs);
        let old_notes = record.notes.len().saturating_sub(MAX_HISTORY);
        record.notes.drain(..old_notes);
        self.drop_incoming();
        self.begin(Change::Lead { wait }, Some(version), record);
    }

    // ---- writes to the referee ----

    fn begin(&mut self, change: Change, expect: Option<Version>, record: Record) {
        self.pending = Some(Pending {
            change,
            expect: expect.clone(),
            record: record.clone(),
            sent_at: self.now,
            unclear: false,
            read_back: false,
            wanted: true,
        });
        // Answers wait for what the write may change before it leaves.
        self.update_holds();
        self.out.push(Output::WriteReferee { expect, record });
    }

    fn referee_wrote(&mut self, result: Result<Version, RefereeError>) {
        let now = self.now;
        let retry = now + self.beat_ms();
        let forgets = self.breaks(Broken::GoesOnAfterUnclear);
        let Some(pending) = &mut self.pending else {
            return;
        };
        if pending.read_back {
            return;
        }
        self.referee_away = matches!(result, Err(RefereeError::Away(_)));
        if !pending.wanted {
            self.pending = None;
            return;
        }
        match result {
            Ok(version) => {
                if let Some(pending) = self.pending.take() {
                    self.commit(version, pending.sent_at, pending);
                }
            }
            Err(RefereeError::Changed) => {
                // By somebody else, or by an earlier try of this same write.
                pending.read_back = true;
                self.next_read = now;
            }
            Err(RefereeError::Away(_)) if !pending.unclear => {
                self.pending = None;
                self.next_read = retry;
                if let Some(reign) = &mut self.reign {
                    reign.next_change = retry;
                }
            }
            Err(error) => {
                tracing::warn!("{error}");
                if forgets {
                    self.pending = None;
                    return;
                }
                pending.read_back = true;
                if matches!(error, RefereeError::Away(_)) {
                    self.next_read = retry;
                } else {
                    pending.unclear = true;
                    self.next_read = now;
                }
            }
        }
    }

    /// The record was read back after a write that did not clearly succeed.
    fn resolve(&mut self, mut pending: Pending, read: Option<(Version, Record)>) {
        let unchanged = read.as_ref().map(|(version, _)| version) == pending.expect.as_ref();
        match read {
            // The list without one that went away is the old one: only another version
            // says that it was written.
            Some((version, record)) if record == pending.record && !unchanged => {
                self.commit(version, self.asked_at, pending);
            }
            _ if unchanged => {
                // Not written so far. A slow write may still arrive, so to read is
                // not enough: only a write that has a clear answer ends the doubt.
                if pending.unclear {
                    if let Some(place) = self.went_away(&pending) {
                        pending.record.list.retain(|listed| listed.id != place.id);
                        pending.change = Change::Withdraw(place);
                    }
                    pending.read_back = false;
                    pending.sent_at = self.now;
                    self.out.push(Output::WriteReferee {
                        expect: pending.expect.clone(),
                        record: pending.record.clone(),
                    });
                    self.pending = Some(pending);
                }
            }
            Some((version, record)) => {
                let lead = matches!(pending.change, Change::Lead { .. });
                if lead && record.epoch >= pending.record.epoch {
                    self.drop_force();
                }
                self.learn(version, record);
                self.heard_at = self.now;
            }
            None => self.no_record(),
        }
    }

    /// The newcomer of this change, if it is not there any more. On the list it would
    /// be one place that nobody can count on.
    fn went_away(&self, pending: &Pending) -> Option<Place> {
        let Change::Add(id) = pending.change else {
            return None;
        };
        let other = self.reign.as_ref()?.others.get(&id)?;
        let gone = other.nobody_there || other.left_at.is_some();
        gone.then(|| other.place.clone())
    }

    /// Another keeper became the writer after a person's word: whether that one
    /// is to be replaced as well is another question to the person.
    fn drop_force(&mut self) {
        if self.force.take().is_some() {
            tracing::warn!("another keeper became the writer: this one is not forced any more");
        }
    }

    /// The referee has this record, and had it at `known_at` or later.
    fn commit(&mut self, version: Version, known_at: u64, pending: Pending) {
        match pending.change {
            Change::Lead { wait } => {
                if pending.record.epoch > self.facts.epoch {
                    self.become_writer(version, pending.record, wait);
                } else {
                    // Heard of a newer writer meanwhile.
                    self.drop_force();
                    self.read_wanted = true;
                }
            }
            Change::Shorten
            | Change::Add(_)
            | Change::Withdraw(_)
            | Change::Format
            | Change::Mark => {
                self.set_record(version, pending.record);
            }
        }
        // The referee took it from this keeper, so there was no other writer. When
        // that is long ago, there may be one now.
        let fresh = self.now < known_at + self.lease_ms();
        if let Some(reign) = &mut self.reign {
            (reign.looked, reign.look_after) = (fresh, self.now);
            if !fresh {
                self.next_read = self.now;
            }
        }
    }

    // ---- a writer ----

    fn become_writer(&mut self, version: Version, record: Record, wait: bool) {
        let now = self.now;
        let old = self
            .record()
            .map(|record| record.writer)
            .map(|writer| (writer, self.heard_at));
        let given_by = self
            .gone_at
            .filter(|_| self.named.is_none())
            .and(self.writer)
            .filter(|writer| !self.leavers.contains(writer));
        let old_limit = self.old_limit();
        if self.facts.store.is_none() {
            self.facts.store = Some(record.store);
            self.facts.format = record.format;
        }
        self.see_epoch(record.epoch);
        // Two that could not serve in time would take the role from each other for
        // ever, each at once, if the other one did not get its full time again.
        self.unserved = None;
        self.trouble = None;
        self.reads_until = 0;
        if self.breaks(Broken::CutsUnknownEnd) {
            if let Some(before) = self.log.before_synced() {
                if self.accepted == before.position {
                    self.out.push(Output::SetAside { after: before });
                    self.log.cut(before);
                }
            }
        }
        let closing: Vec<Place> = record
            .list
            .iter()
            .filter(|place| place.kind == PlaceKind::Bucket)
            .cloned()
            .collect();
        // The closing marker stops an old writer; without a bucket it has to look
        // at the referee by itself.
        if wait && self.force.is_none() {
            self.bucket_starts += 1;
        }
        let limits = match (wait, closing.is_empty()) {
            (false, _) => 0,
            (true, false) => 1,
            (true, true) => FORCED_WAITS,
        };
        self.reign = Some(Reign {
            epoch: record.epoch,
            since: now,
            serving: false,
            served_at: 0,
            wait_until: now + limits * old_limit,
            looked: true,
            look_after: now,
            forced: wait,
            by_person: self.force.is_some(),
            goes_last: self.retired_at.is_some(),
            old_limit,
            others: BTreeMap::new(),
            speed: Speed::default(),
            struck: BTreeMap::new(),
            heard_at: None,
            outsider_at: None,
            given_by,
            answered: false,
            next_judgement: now + SLOW_LIMITS * self.settings.limit_ms,
            closing: closing.iter().map(|place| place.id).collect(),
            accepted: End::default(),
            flight: None,
            next_beat: now,
            next_change: now,
            wait_for: None,
            next_wait: 0,
            pace: None,
            next_pace: 0,
            door: None,
            submits: None,
        });
        let epoch = record.epoch;
        self.set_record(version, record);
        if let Some(reign) = &mut self.reign {
            for (id, other) in &mut reign.others {
                // The old writer is silent since it was heard last.
                let since = old.filter(|(writer, _)| writer == id);
                other.asked_since = Some(since.map_or(now, |(_, heard_at)| heard_at));
            }
        }
        for place in closing {
            self.out.push(Output::CloseBucket { epoch, place });
        }
    }

    fn bucket_closed(&mut self, bucket: KeeperId, end: End, last: Option<&Frame>) {
        let now = self.now;
        let Some(reign) = &mut self.reign else {
            return;
        };
        if !reign.closing.contains(&bucket) {
            return;
        }
        let known = self.short_until.max(self.accepted);
        if end.position < known && !reign.by_person {
            self.stop(format!(
                "the log in the bucket ends at position {}, but frames up to {known} were \
                 accepted: it lost some. If no keeper of the list has them, run `accept-loss` \
                 to go on without them",
                end.position
            ));
            return;
        }
        reign.closing.retain(|id| *id != bucket);
        if reign.forced {
            // The old writer's last look at the bucket was before the marker.
            reign.wait_until = now + reign.old_limit;
        }
        if let Some(other) = reign.others.get_mut(&bucket) {
            other.end = Some(end);
            // Its marker went in after that. How long ago, nobody says: another
            // keeper may have closed the bucket since.
            other.confirmed_at = Some(reign.since);
        }
        // Now the ends of the places can be compared.
        reign.next_beat = now;
        // The driver made the folder end like the bucket.
        self.log = Log::new(end, last.filter(|last| last.end() == end));
        self.proved = self.proved.filter(|proved| *proved <= end.position);
    }

    fn writer_goes_on(&mut self) {
        self.force = None;
        self.try_to_serve();
        self.beat();
        self.judge_speed();
        self.change_list();
        self.update_holds();
        self.accept();
        let Some(reign) = &self.reign else {
            return;
        };
        let look_at = if reign.looked {
            self.next_read + LOOKS_EVERY * self.settings.limit_ms
        } else {
            self.next_read
        };
        let written = self.log.written();
        let own_disk_slow = reign.flight.as_ref().is_some_and(|flight| {
            self.now >= flight.since + self.settings.silent_ms
                && self.log.synced != written
                && reign.others.values().any(|o| o.listed && !o.is_bucket())
                && reign
                    .others
                    .values()
                    .all(|other| !other.listed || other.end == Some(written))
        });
        if own_disk_slow {
            // Rule 5 for the writer itself: the others do better without it.
            self.hand_over(self.fittest(0), false);
        } else if let Some(next) = self.leaves_now() {
            self.hand_over(next, true);
            self.out.push(Output::MayLeave);
            self.finish();
        } else if self.can_hand_over() {
            let to = self.successor.take().map(|(to, _)| to);
            self.hand_over(to, false);
        } else if self.pending.is_none() && !self.reading && self.now >= look_at {
            // Only a person can have replaced a writer that is not silent.
            self.read_referee();
        }
    }

    /// Rule 3: a writer that is to leave does it after its last frame is accepted.
    /// `Some`: now, and this keeper writes next.
    fn leaves_now(&self) -> Option<Option<KeeperId>> {
        let (now, beat) = (self.now, self.beat_ms());
        let told = self.retired_at?;
        let reign = self.reign.as_ref()?;
        if reign.flight.is_some() {
            return None;
        }
        let settled = self.pending.is_none();
        // Others may have been told to stop at the same moment. Only one that
        // answers what was sent later is known to stay, or it passes the role on.
        if let Some(next) = self.fittest(told) {
            return settled.then_some(Some(next));
        }
        if self.is_last_copy() && !self.breaks(Broken::LeavesCopiers) {
            return None;
        }
        let listens = if reign.serving {
            reign.served_at + LISTENS * beat
        } else {
            reign.since + self.settings.silent_ms + LISTENS_LIMITS * self.settings.limit_ms
        };
        if reign.goes_last && now < listens {
            // It has the role to hear who needs its copy: they have to find it first.
            return None;
        }
        let stays = reign.others.values().any(|other| other.stays(now, beat));
        (!stays || (settled && now >= told + beat)).then_some(None)
    }

    /// Nobody on the list is known to go on with what this writer has, and somebody
    /// who is not on it yet needs it: without this keeper it would have nothing to
    /// copy from.
    pub fn is_last_copy(&self) -> bool {
        let Some(reign) = &self.reign else {
            return false;
        };
        if reign.others.values().any(|o| o.listed && o.is_bucket()) {
            // The bucket has everything.
            return false;
        }
        let comes = |other: &Other| {
            !other.listed
                && !other.is_bucket()
                && !other.nobody_there
                && other.left_at.is_none()
                && self.now < other.heard_at + self.settings.silent_ms
        };
        let known = self.fittest(self.retired_at.unwrap_or(0)).is_some();
        !known && (self.copied || reign.others.values().any(comes))
    }

    /// Whether the wanted successor can take over without a wait.
    fn can_hand_over(&mut self) -> bool {
        let Some((to, until)) = self.successor else {
            return false;
        };
        let (now, limit, end) = (self.now, self.settings.limit_ms, self.log.written());
        let reign = self.reign.as_ref().filter(|reign| reign.serving);
        let other = reign.and_then(|reign| reign.others.get(&to));
        let known = other.is_some_and(|other| other.listed && !other.is_bucket());
        if !known || now >= until {
            self.successor = None;
            return false;
        }
        let at_rest = self.pending.is_none()
            && !self.reading
            && reign.is_some_and(|reign| reign.flight.is_none());
        at_rest
            && other.is_some_and(|other| {
                other.end == Some(end)
                    && !(other.ground.memory || other.ground.lost)
                    && !other.leaves(now, self.beat_ms())
                    && now < other.held_until(limit)
            })
    }

    /// Rule 3: serve when every place on the list ends like the own log.
    fn try_to_serve(&mut self) {
        let (now, limit) = (self.now, self.settings.limit_ms);
        let unequal = self.breaks(Broken::ServesUnequal);
        let end = self.log.written();
        let settled = self.log.settled() && self.is_marked();
        let unmarked = self.breaks(Broken::CountsUnmarked);
        let Some(reign) = &mut self.reign else {
            return;
        };
        if reign.serving || !settled || !reign.closing.is_empty() || now < reign.wait_until {
            return;
        }
        let equal = reign
            .others
            .values()
            .filter(|other| other.listed)
            .all(|other| {
                (other.end == Some(end) || unequal)
                    && (other.is_marked() || unmarked)
                    && now < other.held_until(limit)
            });
        let alone = !reign.others.values().any(|other| other.listed);
        if !equal || (alone && !reign.looked) {
            return;
        }
        reign.serving = true;
        reign.served_at = now;
        reign.accepted = end;
        reign.next_beat = now;
        let epoch = reign.epoch;
        self.accepted = end.position;
        self.differs_at = None;
        self.left_to = None;
        self.short_until = 0;
        if self.facts.accepted > end.position {
            // A person decided to go on without the frames after it.
            self.facts.accepted = end.position;
            self.note_facts();
        }
        self.out.push(Output::Lead { epoch, after: end });
        if self.ground.lost {
            // Alone, with a bucket, or by a person's word: its log is the truth now.
            self.whole_again();
        }
    }

    /// Ask, or show a sign of life, and send again what got lost.
    fn beat(&mut self) {
        let (now, beat) = (self.now, self.beat_ms());
        let silent_ms = self.settings.silent_ms;
        let forget = 2 * silent_ms;
        let coming = self.adding().map(|place| place.id);
        let Some(reign) = &mut self.reign else {
            return;
        };
        if now < reign.next_beat {
            return;
        }
        reign.next_beat = now + beat;
        // One that is being listed may be on the list already.
        reign.others.retain(|id, other| {
            other.listed || coming == Some(*id) || now < other.heard_at + forget
        });
        let epoch = reign.epoch;
        for (to, other) in &mut reign.others {
            if reign.serving {
                self.out.push(Output::Send {
                    to: *to,
                    message: Message::Accepted {
                        epoch,
                        at: Some(now),
                        end: reign.accepted,
                        life: other.ground.life,
                        heard: other.is_heard(now, silent_ms),
                    },
                });
                other.asked_since.get_or_insert(now);
                let again = reign.flight.as_ref().filter(|flight| {
                    now >= flight.since + beat
                        && !other.is_bucket()
                        && other.end != Some(flight.frame.end())
                        && (other.listed || other.end == Some(reign.accepted))
                });
                if let Some(flight) = again {
                    self.out.push(Output::Send {
                        to: *to,
                        message: Message::Frame {
                            epoch,
                            bytes: flight.frame.bytes().clone(),
                        },
                    });
                }
            } else if other.listed && other.is_bucket() {
                if reign.closing.is_empty() {
                    let (at, end) = (Some(now), self.log.written());
                    let life = other.ground.life;
                    let message = Message::Accepted {
                        epoch,
                        at,
                        end,
                        life,
                        heard: true,
                    };
                    self.out.push(Output::Send { to: *to, message });
                }
            } else if other.listed {
                self.out.push(Output::Send {
                    to: *to,
                    message: Message::Ask { epoch, at: now },
                });
                other.asked_since.get_or_insert(now);
            }
        }
    }

    /// Rule 5, for a copy that is not silent but much slower than the others: every
    /// frame would wait for it.
    fn judge_speed(&mut self) {
        let (now, limit, slow_ms) = (self.now, self.settings.limit_ms, self.settings.slow_ms);
        let enough = self.settings.floor.max(1);
        let Some(reign) = &mut self.reign else {
            return;
        };
        if now < reign.next_judgement {
            return;
        }
        reign.next_judgement = now + SLOW_LIMITS * limit;
        let listed = || reign.others.values().filter(|other| other.listed);
        let mut times: Vec<u64> = listed()
            .filter(|other| !other.is_bucket())
            .filter_map(|other| other.speed.takes())
            .chain(reign.speed.takes())
            .collect();
        times.sort_unstable();
        // With only the fastest that suffice the store would be this fast. But a
        // bucket on the list it waits for in any case.
        let bucket = listed()
            .filter(|other| other.is_bucket())
            .filter_map(|other| other.speed.takes())
            .max();
        let others = times.get(enough - 1).copied().max(bucket);
        for other in reign.others.values_mut() {
            let judged = others.filter(|_| !other.is_bucket());
            if judged.is_some_and(|others| other.speed.judge(others, slow_ms)) {
                let (takes, others) = other.speed.was;
                let address = &other.place.address;
                if other.speed.slow {
                    tracing::warn!(
                        "SLOW COPY: {address} needs {takes} ms for a frame, the others {others} \
                         ms. While enough others are on the list it is off it, so that nobody \
                         waits for it. Look at its disk and at the network to it"
                    );
                } else {
                    tracing::info!("{address} is fast enough again: {takes} ms for a frame");
                }
            }
            other.speed.anew();
        }
        reign.speed.anew();
    }

    /// Rules 4 and 5: take silent places off the list, put equal newcomers on it.
    fn change_list(&mut self) {
        let (now, limit) = (self.now, self.settings.limit_ms);
        let (floor, retiring) = (self.settings.floor, self.retired_at.is_some());
        let (silent_ms, beat) = (self.settings.silent_ms, self.beat_ms());
        let hurry = self.breaks(Broken::ShortensAtOnce);
        let start_ms = self.settings.start_ms;
        let newest = self.log.written();
        let stated = self.log.state(newest);
        let (me, own) = (self.settings.me, self.ground);
        if self.pending.is_some() || self.reading {
            return;
        }
        let (Some(reign), Some((version, record))) = (&mut self.reign, &self.record) else {
            return;
        };
        if now < reign.next_change
            || (now < reign.wait_until && !hurry)
            || !reign.closing.is_empty()
        {
            return;
        }
        let late = reign
            .flight
            .as_ref()
            .is_some_and(|flight| now >= flight.since + silent_ms);
        let gone: Vec<KeeperId> = reign
            .others
            .iter()
            .filter(|(_, other)| other.listed && !other.is_bucket())
            .filter(|(_, other)| {
                other.leaves(now, beat)
                    || other.asked_since.is_some_and(|at| now >= at + silent_ms)
                    || (late && other.end != Some(newest))
            })
            .map(|(id, _)| *id)
            .collect();
        let all_silent = reign
            .others
            .values()
            .filter(|other| other.listed && !other.is_bucket())
            .all(|other| {
                let known = other.nobody_there || other.leaves(now, beat);
                gone.contains(&other.place.id) && !known && now >= other.held_until(limit)
            });
        let mut struck = reign.struck.clone();
        struck.retain(|_, at| now < *at + start_ms);
        let silent = |id: &&KeeperId| {
            let other = reign.others.get(*id);
            other.is_some_and(|other| !other.nobody_there && !other.leaves(now, beat))
        };
        for id in gone.iter().filter(silent) {
            struck.insert(*id, now);
        }
        let linked = |id: &KeeperId| self.linked.contains(id);
        // Of a single one that is silent nobody can say which of the two is cut off,
        // unless something works in one direction only.
        let lately = |at: Option<u64>| at.is_some_and(|at| now < at + silent_ms);
        let deaf = reign.given_by.is_some_and(|id| {
            let silent = |other: &Other| other.answered_at.is_none() && !other.nobody_there;
            gone.contains(&id) && reign.others.get(&id).is_some_and(silent)
        });
        let heard = lately(reign.heard_at) && self.linked.is_empty();
        let one_way = if lately(reign.heard_at) {
            heard
        } else {
            deaf || gone.iter().any(linked)
        };
        let answered = |other: &Other| {
            !other.is_bucket() && !gone.contains(&other.place.id) && lately(other.answered_at)
        };
        let heard_by = reign.others.values().any(answered) || lately(reign.outsider_at);
        let cut_off = (struck.len() > 1 || one_way) && !heard_by;
        let (before, most) = match self.reach {
            Reach::Nobody(times) => (times, if heard { MAX_GIVEN } else { 1 }),
            _ => (0, 1),
        };
        // The word of a person holds.
        let asked = cut_off && !reign.by_person;
        if !gone.is_empty() && asked && all_silent && before < most {
            if now < reign.since + silent_ms {
                // Others may have had no time to answer yet.
                return;
            }
            // Several others, or one that is there, and no answer: more likely it is this keeper
            // that nobody reaches, or that reaches nobody. If they hear it, one of them
            // goes on now. If not, it has the role again after the time limit, and then
            // goes on alone. One that did so at once would be the only place of the
            // store for good, with the others alive beside it.
            self.hand_over(None, false);
            self.reach = Reach::Nobody(before + 1);
            return;
        }
        let mut record = record.clone();
        let version = version.clone();
        let places = record.list.len();
        record.list.retain(|place| !gone.contains(&place.id));
        // Without these the store does better, if enough others are left.
        let unwanted = reign.others.iter().filter(|(_, other)| {
            let useless = other.nobody_there || other.speed.slow || !other.fits(limit);
            other.listed && !other.is_bucket() && useless
        });
        for (id, _) in unwanted {
            let mut rest = record.list.clone();
            rest.retain(|place| place.id != *id);
            if !is_low(&rest, floor) {
                record.list = rest;
            }
        }
        if record.list.len() < places {
            reign.struck = struck;
            self.begin(Change::Shorten, Some(version), record);
            return;
        }
        // Before anything that stands on memory counts, everybody can know it.
        let mut marks = false;
        for place in &mut record.list {
            let ground = match reign.others.get(&place.id) {
                _ if place.id == me => own,
                Some(other) if other.wants_mark() => {
                    // The mark tells an earlier process of the place what it lost.
                    // It stays until this one says so itself, or has everything.
                    let whole = other.end == Some(newest)
                        || (reign.serving && other.end == Some(reign.accepted));
                    let tells = place.ground.memory || place.ground.lost;
                    if tells
                        && other.ground.life != place.ground.life
                        && !(other.ground.lost || whole)
                    {
                        continue;
                    }
                    other.ground
                }
                _ => continue,
            };
            if differs(&ground, &place.ground) {
                place.ground = ground;
                marks = true;
            }
        }
        if marks {
            self.begin(Change::Mark, Some(version), record);
            return;
        }
        // One that leaves lists nobody, unless it is the last that has everything.
        let stays = reign.others.values().any(|other| other.stays(now, beat));
        if !reign.serving || (retiring && stays) {
            return;
        }
        if let Some(format) = self.new_format.take() {
            if format > record.format && format <= self.settings.format {
                record.format = format;
                self.begin(Change::Format, Some(version), record);
                return;
            }
        }
        let low = is_low(&record.list, floor);
        let moved = |other: &Other| {
            !record.list.iter().any(|place| place.is(&other.place))
                && !other.leaves(now, beat)
                && now < other.held_until(limit)
                && !other.nobody_there
                && other.fits(limit)
                && (low || !other.speed.slow)
        };
        // Rule 4: its log ends like this one, and its replay gave the stated hash.
        let ready = reign.others.iter().find(|(_, other)| {
            moved(other)
                && other.end == Some(newest)
                && (other.is_bucket() || (other.state.is_some() && other.state == stated))
        });
        if let Some((id, other)) = ready {
            let (id, mut place) = (*id, other.place.clone());
            place.ground = other.ground;
            reign.wait_for = None;
            record.list.retain(|listed| listed.id != id);
            record.list.push(place);
            self.begin(Change::Add(id), Some(version), record);
            return;
        }
        let lease = lease_of(limit);
        // A newcomer that is always one frame behind a busy writer: let the next
        // frame wait for it a moment.
        if reign.wait_for.is_none() && reign.flight.is_some() && now >= reign.next_wait {
            let close = reign.others.iter().find(|(_, other)| {
                moved(other)
                    && other.state.is_some()
                    && other
                        .in_step_since
                        .is_some_and(|at| now >= at + 2 * (lease / 5))
            });
            if let Some((id, _)) = close {
                reign.wait_for = Some((*id, now + lease / 10));
                reign.next_wait = now + silent_ms;
            }
        }
    }

    /// Tell the driver which answers wait.
    fn update_holds(&mut self) {
        let low = self.below_floor() && !self.breaks(Broken::AnswersBelowFloor);
        let shut = self.now >= self.answers_until();
        let Some(reign) = &mut self.reign else {
            return;
        };
        if !reign.serving {
            return;
        }
        // What closes goes first: between the two an answer could slip out.
        let submits = (reign.submits.replace(low) != Some(low)).then_some(Output::HoldSubmits(low));
        let door = (reign.door.replace(shut) != Some(shut)).then_some(Output::HoldDoor(shut));
        let both = if shut {
            [door, submits]
        } else {
            [submits, door]
        };
        self.out.extend(both.into_iter().flatten());
    }

    /// Whether the frame in flight waits for a newcomer (see [`Pace`]).
    fn goes_slowly(&mut self) -> bool {
        let (now, beat, silent_ms) = (self.now, self.beat_ms(), self.settings.silent_ms);
        let low = self.below_floor() && !self.breaks(Broken::OutrunsNewcomers);
        let newest = self.log.written().position;
        let Some(reign) = &mut self.reign else {
            return false;
        };
        if !low {
            reign.pace = None;
            return false;
        }
        let comes = |other: &Other| {
            let moves = now < other.moved_at + silent_ms && !other.leaves(now, beat);
            let end = other
                .end
                .filter(|_| moves && !other.listed && !other.is_bucket());
            end.map(|end| end.position)
        };
        if reign.pace.is_none() && now >= reign.next_pace {
            let coming = reign
                .others
                .iter()
                .filter_map(|(id, o)| Some((comes(o)?, *id)));
            reign.pace = coming.max().map(|(from, of)| Pace {
                of,
                from,
                behind: newest.saturating_sub(from),
                until: now + PACED * silent_ms,
            });
        }
        let Some(pace) = &reign.pace else {
            return false;
        };
        let other = reign.others.get(&pace.of);
        let Some((other, end)) = other.and_then(|other| Some((other, comes(other)?))) else {
            reign.pace = None;
            return false;
        };
        if now >= pace.until {
            reign.pace = None;
            reign.next_pace = now + PACED * silent_ms;
            return false;
        }
        let took = end.saturating_sub(pace.from);
        let may_be = pace.behind.saturating_sub(took.div_ceil(2));
        // One that has every frame is listed as soon as its state is known too.
        newest.saturating_sub(end) > may_be || (may_be == 0 && other.state.is_none())
    }

    fn accept(&mut self) {
        if self.goes_slowly() {
            return;
        }
        let (now, silent_ms) = (self.now, self.settings.silent_ms);
        let synced = self.log.synced;
        let marked = self.is_marked();
        let unmarked = self.breaks(Broken::CountsUnmarked);
        let coming = self.adding().cloned();
        let Some(reign) = &mut self.reign else {
            return;
        };
        let Some(flight) = &reign.flight else {
            return;
        };
        let end = flight.frame.end();
        if synced != end || reign.door != Some(false) || !marked {
            return;
        }
        let has_it = |(id, other): (&KeeperId, &Other)| {
            let coming = coming.as_ref().filter(|place| place.id == *id);
            if !other.listed && coming.is_none() {
                return true;
            }
            // The referee has the old record or the new one: it counts by both.
            other.end == Some(end)
                && (unmarked || !other.listed || other.is_marked())
                && (unmarked || coming.is_none_or(|place| other.is_marked_as(&place.ground)))
        };
        let known = coming
            .as_ref()
            .is_none_or(|place| reign.others.contains_key(&place.id));
        if !known || !reign.others.iter().all(has_it) {
            return;
        }
        if let Some((id, until)) = reign.wait_for {
            let behind = reign
                .others
                .get(&id)
                .is_some_and(|other| other.end != Some(end));
            if behind && now < until {
                return;
            }
            reign.wait_for = None;
        }
        reign.accepted = end;
        reign.flight = None;
        self.accepted = end.position;
        self.out.push(Output::Accepted {
            position: end.position,
        });
        for (to, other) in &reign.others {
            if other.listed || other.following {
                self.out.push(Output::Send {
                    to: *to,
                    message: Message::Accepted {
                        epoch: reign.epoch,
                        at: None,
                        end,
                        life: other.ground.life,
                        heard: other.is_heard(now, silent_ms),
                    },
                });
            }
        }
    }

    fn propose(&mut self, frame: Frame) {
        let written = self.log.written();
        let store = self.facts.store;
        let Some(reign) = &mut self.reign else {
            // Made before the engine heard that it is not the writer any more.
            return;
        };
        let head = &frame.head;
        let follows = reign.serving
            && reign.flight.is_none()
            && head.epoch == reign.epoch
            && Some(head.store) == store
            && Some(head.position) == written.position.checked_add(1)
            && head.prev == written.hash
            && head.accepted == written.position;
        if !follows {
            if head.epoch == reign.epoch {
                self.stop(format!(
                    "the engine made frame {} of epoch {}, but the log ends at {}. This is a \
                     fault in the program: start the keeper again",
                    head.position, head.epoch, written.position
                ));
            }
            return;
        }
        let (position, now) = (frame.head.position, self.now);
        // One that is further behind is catching up: that says nothing of its speed.
        let near = written.position.saturating_sub(1);
        for (to, other) in &mut reign.others {
            if other.listed || other.following {
                if other.listed || other.end.is_some_and(|end| end.position >= near) {
                    other.speed.made(position, now);
                }
                self.out.push(Output::Send {
                    to: *to,
                    message: Message::Frame {
                        epoch: reign.epoch,
                        bytes: frame.bytes().clone(),
                    },
                });
            }
        }
        reign.speed.made(position, now);
        self.log.push(&frame, reign.epoch);
        reign.flight = Some(Flight {
            frame: frame.clone(),
            since: self.now,
        });
        self.out.push(Output::Append(frame));
    }

    /// Another keeper took the role, though this one may not have given it away.
    fn is_pushed_out(&mut self) {
        let answered = self.reign.as_ref().is_none_or(|reign| reign.answered);
        let known = matches!(self.reach, Reach::NobodyThoughTheyLive(_));
        if !known && (self.reach != Reach::Somebody || !answered) {
            self.reach = Reach::NobodyThoughTheyLive(self.now);
        }
    }

    // ---- what places say to a writer ----

    fn place_says(&mut self, from: KeeperId, word: Word) {
        let Word {
            at,
            end,
            before,
            accepted,
            state,
            counts,
        } = word;
        let now = self.now;
        let newest = self.log.written();
        let by_address = self.breaks(Broken::CountsByAddress);
        let unequal = self.breaks(Broken::ServesUnequal) && !self.serving();
        let Some(reign) = &mut self.reign else {
            return;
        };
        if by_address {
            let address = reign.others.get(&from).map(|o| o.place.address.clone());
            for other in reign.others.values_mut() {
                if other.listed && Some(&other.place.address) == address.as_ref() {
                    other.end = Some(end);
                    other.asked_since = None;
                    other.confirmed_at = other.confirmed_at.max(at);
                }
            }
        }
        let bucket = reign.others.values().any(|o| o.listed && o.is_bucket());
        let Some(other) = reign.others.get_mut(&from) else {
            if at.is_some() {
                reign.answered = true;
                reign.outsider_at = Some(now);
                self.reach = Reach::Somebody;
            }
            return;
        };
        if at.is_some() && !other.is_bucket() {
            other.answered_at = Some(now);
            reign.answered = true;
            self.reach = Reach::Somebody;
        }
        other.heard_at = now;
        other.spoke_at = Some(now);
        other.nobody_there = false;
        other.speed.has(end.position, now);
        if !reign.closing.is_empty() {
            // It lives. How its log ends says nothing before the own end is known.
            other.asked_since = None;
            return;
        }
        let at = at.filter(|at| *at <= now);
        let good = end == newest || (reign.serving && end == reign.accepted) || unequal;
        if other.listed {
            // Its log goes on after this one. The frame may be accepted, when a
            // disk forgot it here; so the longer log goes first. A few times only:
            // that keeper may be unable to take over. A bucket has said already what
            // counts.
            let before = self.left_to.filter(|(at, _)| *at == end);
            let offers = before.map_or(0, |(_, offers)| offers);
            let longer = end.position > newest.position
                && counts
                && !bucket
                && !other.ground.lost
                && offers < MAX_OFFERS;
            if !reign.serving && !reign.by_person && (longer || accepted > newest.position) {
                if accepted > newest.position {
                    tracing::error!(
                        accepted,
                        "a place knows more accepted frames than this keeper"
                    );
                    self.short_until = self.short_until.max(accepted);
                }
                self.left_to = Some((end, offers + 1));
                self.hand_over(Some(from), false);
                return;
            }
            if good {
                other.asked_since = None;
                other.confirmed_at = other.confirmed_at.max(at);
            }
            if reign.serving {
                // It only gets longer. Another end is an old message, or a place
                // that will be taken off for its silence (rule 9).
                let longer = other.end.is_none_or(|old| old.position <= end.position);
                // An answer to a message that was sent after it confirmed more: its
                // disk lost the end, and the confirmation counts no more.
                let lost = !longer && at.is_some_and(|at| at > other.end_at);
                if (good && longer) || lost {
                    other.end = Some(end);
                    other.end_at = now;
                    other.state = state;
                }
                return;
            }
        } else {
            other.asked_since = None;
            if good {
                other.following = true;
                other.confirmed_at = other.confirmed_at.max(at);
                other.in_step_since.get_or_insert(now);
            } else {
                other.in_step_since = None;
            }
        }
        if other.end != Some(end) {
            other.moved_at = now;
        }
        other.end = Some(end);
        other.end_at = now;
        other.before = before;
        other.state = state;
        if !good {
            self.chase(from);
        }
    }

    /// Make a place end like this log: first look where the two part.
    fn chase(&mut self, id: KeeperId) {
        let (now, pause) = (self.now, 2 * self.beat_ms());
        let other = self
            .reign
            .as_mut()
            .and_then(|reign| reign.others.get_mut(&id));
        let Some(other) = other else {
            return;
        };
        let busy = other
            .chased_at
            .is_some_and(|at| now < at.max(other.moved_at) + pause);
        if busy || other.finding.is_some() {
            return;
        }
        let ends: Vec<End> = other.end.into_iter().chain(other.before).collect();
        other.chased_at = Some(now);
        other.finding = Some(ends.clone());
        self.out.push(Output::Find { of: id, ends });
    }

    fn found(&mut self, id: KeeperId, found: Option<End>) {
        let newest = self.log.written();
        let Some(reign) = &mut self.reign else {
            return;
        };
        let epoch = reign.epoch;
        let Some(other) = reign.others.get_mut(&id) else {
            return;
        };
        let Some(end) = other.finding.take().and_then(|ends| ends.first().copied()) else {
            return;
        };
        match found {
            Some(after) if after == end => {
                if after != newest {
                    other.following = true;
                    self.out.push(Output::SendLog {
                        to: id,
                        epoch,
                        after,
                    });
                }
            }
            Some(after) => {
                // Its next answer goes on from there.
                other.chased_at = None;
                self.send(id, Message::SetAside { epoch, after, end });
            }
            // A listed place whose log fits nowhere is as good as silent.
            None if other.listed => {}
            // It is being listed: then it must keep its folder.
            None if self
                .pending
                .as_ref()
                .is_some_and(|pending| pending.record.list.iter().any(|place| place.id == id)) => {}
            None => {
                let life = other.ground.life;
                self.send(id, Message::CopyAll { epoch, end, life });
            }
        }
    }

    fn joins(&mut self, from: KeeperId, place: Place) {
        let now = self.now;
        let Some(reign) = self.reign.as_mut() else {
            return;
        };
        if place.id != from {
            return;
        }
        if !reign.serving {
            // Its turn comes later. Its answer shows that this writer is heard.
            let epoch = reign.epoch;
            self.send(from, Message::Ask { epoch, at: now });
            return;
        }
        let other = reign
            .others
            .entry(from)
            .or_insert_with(|| Other::new(place.clone(), now));
        other.stands_on(place.ground);
        // The mark is what the record says, for one that is listed.
        let ground = if other.listed {
            other.place.ground
        } else {
            place.ground
        };
        other.place = Place { ground, ..place };
        other.heard_at = now;
        other.spoke_at = Some(now);
        other.nobody_there = false;
        other.left_at = None;
        let message = Message::Accepted {
            epoch: reign.epoch,
            at: Some(now),
            end: reign.accepted,
            life: other.ground.life,
            heard: true,
        };
        self.send(from, message);
    }

    /// Rule 13: a place gets another state hash from the frame in flight.
    fn wrong_state(&mut self, from: KeeperId, position: u64) {
        let listed = self
            .reign
            .as_ref()
            .and_then(|reign| reign.others.get(&from))
            .is_some_and(|other| other.listed);
        if !listed {
            return;
        }
        tracing::error!(
            position,
            "HASH DIFFERENCE: another keeper works out another state"
        );
        // The other one goes on without the frame, which nobody can have accepted.
        // This keeper does not write again before the log is past that position.
        self.differs_at = Some(position);
        self.hand_over(Some(from), false);
    }
}

#[cfg(test)]
mod tests;
