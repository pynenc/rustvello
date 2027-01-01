//! A referee that lives in the keepers, for machines without Kubernetes or a
//! bucket: the record lies at 1, 3 or 5 **seats**, and what more than half of
//! them have on their disks counts (one register with compare-and-set, CASPaxos).
//!
//! A change has two rounds. *Prepare* takes a new number (a **ballot**) to the
//! seats: each promises to take nothing with a lower one, and says what it voted
//! for last. *Accept* asks them to vote for the value that comes out of the
//! highest vote. Once more than half have voted for one ballot, every later
//! ballot meets that vote and builds on it.
//!
//! Before that each question is a *look* that changes nothing. More than half
//! with the same vote: that value counts, and a read is done without a write to
//! any disk. Otherwise a read goes through both rounds and settles what it saw.
//!
//! **What the answers mean.** A write is `Changed` only after more than half have
//! settled another record at a ballot above all that this write used: a slow vote
//! for it can then never count. It is `Unclear` from the moment its value was sent
//! until that is known, and `Away` only before.
//!
//! **A new seat, or one that lost its file?** It cannot know, but the others do.
//! A seat without a file makes a random token, writes it down, and says that it is
//! new. The seats begin only when all of them have answered: each is asked to
//! note the tokens of all, and nobody asks for a vote before every seat has noted
//! them. So a seat that is new while another one was asked for votes has lost its
//! file, and its promises with it. It does not vote, and says what to do.
//!
//! The store goes on without the first seat that fails, and stands still with the
//! next one. So somebody has to hear of the first: [`Referee::check`] looks at every
//! seat now and then, [`Referee::trouble`] says what is wrong.

use std::fmt::{self, Write as _};
use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use rustvello_celler_log::disk::{Disk, DiskLock};
use rustvello_celler_log::{LogError, LogResult};
use serde::{Deserialize, Serialize};
use xxhash_rust::xxh3::{xxh3_128, xxh3_64};

use crate::referee::{Record, Referee, RefereeError, Version};

/// The file of a seat in its folder.
const FILE: &str = "votes";
const NEW_FILE: &str = "votes.new";
const FIRST_LINE: &str = "celler seat 1";
/// A file above this is not one of a seat.
const LARGEST: u64 = 64 << 20;
/// A read that sees different votes looks so often before it settles them.
const LOOKS: u32 = 3;

/// The random name of one file of a seat.
pub type Token = [u8; 16];
/// The names and tokens of all seats at the time they began.
pub type Group = [u8; 16];

/// Rules that a test can switch off, to see that its checker notices.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Broken {
    /// A seat says that it voted before the vote is on the disk.
    AnswersBeforeDisk,
    /// Two keepers can use the same ballot.
    #[cfg_attr(not(test), allow(dead_code))]
    ReusesBallots,
    /// A seat that lost its file votes as if it had never voted.
    LostSeatVotes,
    /// A write that got no answers is called one that was never sent.
    HidesSlowWrite,
}

// --- The fixed set of seats ---

/// The addresses of all seats, sorted: the order in the settings does not matter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Seats(Vec<String>);

impl Seats {
    /// `host:port,host:port,host:port`
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut names = Vec::new();
        for name in text.split(',') {
            let name = name.trim().to_ascii_lowercase();
            if name.contains('@') {
                return Err("a seat is host:port: the secret has a setting of its own".into());
            }
            check_name(&name)?;
            if names.contains(&name) {
                return Err(format!("the seat {name} is named twice"));
            }
            names.push(name);
        }
        if !matches!(names.len(), 1 | 3 | 5) {
            return Err(format!(
                "there are 1, 3 or 5 seats, not {}: more than half of them have to answer, so \
                 an even number is no safer than one less",
                names.len()
            ));
        }
        names.sort();
        Ok(Self(names))
    }

    pub fn names(&self) -> &[String] {
        &self.0
    }

    /// The number of the seat at this address.
    pub fn position(&self, address: &str) -> Option<usize> {
        let address = address.trim();
        self.0
            .iter()
            .position(|name| name.eq_ignore_ascii_case(address))
    }

    fn majority(&self) -> usize {
        self.0.len() / 2 + 1
    }
}

impl fmt::Display for Seats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.join(","))
    }
}

fn check_name(name: &str) -> Result<(), String> {
    let wrong = || format!("a seat is host:port, and {name:?} is not");
    let (host, port) = name.rsplit_once(':').ok_or_else(wrong)?;
    let bare = host.strip_prefix('[').and_then(|h| h.strip_suffix(']'));
    if host.is_empty()
        || (bare.is_none() && host.contains(':'))
        || host.contains(|c: char| c.is_whitespace() || "/?#".contains(c))
        || !port.parse::<u16>().is_ok_and(|port| port > 0)
    {
        return Err(wrong());
    }
    let ip = bare.unwrap_or(host).parse::<IpAddr>();
    if host == "*" || ip.is_ok_and(|ip| ip.is_unspecified()) {
        return Err(format!(
            "nobody can reach a seat at {name}: name each machine as the others reach it"
        ));
    }
    Ok(())
}

// --- What seats and keepers say to each other ---

/// The number of one try. No two tries of any process have the same one.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct Ballot {
    pub count: u64,
    /// The random id of the process that made it.
    pub by: [u8; 16],
}

impl fmt::Display for Ballot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.", self.count)?;
        self.by.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

/// A record on its way or settled.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Value {
    /// One more than that of the record before it.
    pub number: u64,
    /// The first ballot that carried it: no other value has the same.
    pub made: Ballot,
    /// The encoded [`Record`].
    pub record: Vec<u8>,
}

impl Value {
    pub fn version(&self) -> Version {
        Version(format!("{}-{}", self.number, self.made))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Vote {
    pub ballot: Ballot,
    pub value: Value,
}

/// How far a seat is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Stage {
    New,
    /// It knows the tokens of all seats, and was not asked for a promise yet.
    Noted {
        group: Group,
        tokens: Vec<Token>,
    },
    /// Somebody who knew that all seats have noted each other asked it.
    Open {
        group: Group,
        promised: Ballot,
        vote: Option<Vote>,
    },
}

impl Stage {
    fn group(&self) -> Option<Group> {
        match self {
            Self::New => None,
            Self::Noted { group, .. } | Self::Open { group, .. } => Some(*group),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SeatAsk {
    Look,
    /// Only when all seats answered and none was asked for a promise yet.
    Note {
        group: Group,
        tokens: Vec<Token>,
    },
    Prepare {
        group: Group,
        ballot: Ballot,
    },
    Accept {
        group: Group,
        ballot: Ballot,
        value: Value,
    },
}

/// One question to one seat. The seat checks that it is the one that is meant:
/// two names of one machine must not count twice.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Letter {
    pub seats: Seats,
    pub to: usize,
    pub ask: SeatAsk,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SeatAnswer {
    /// To a look and a note.
    Here {
        token: Token,
        stage: Stage,
    },
    Promised {
        ballot: Ballot,
        vote: Option<Vote>,
    },
    Accepted {
        ballot: Ballot,
    },
    /// It has promised this higher ballot to somebody.
    Refused {
        promised: Ballot,
    },
}

// --- A seat ---

/// What a seat has on its disk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Paper {
    seats: Seats,
    token: Token,
    stage: Stage,
}

impl Paper {
    /// For a person who compares the files of several seats.
    fn first_line(&self, body: &[u8]) -> String {
        let vote = match &self.stage {
            Stage::Open {
                vote: Some(vote), ..
            } => vote.ballot.to_string(),
            _ => "none".to_owned(),
        };
        format!("{FIRST_LINE}, vote {vote}, sum {:016x}\n", xxh3_64(body))
    }

    /// The next stage, if this changes anything, and the answer. The answer may
    /// leave only when the stage is on the disk.
    fn answer(&self, ask: &SeatAsk, number: usize) -> Result<(Option<Stage>, SeatAnswer), Refusal> {
        let here = |stage: &Stage| SeatAnswer::Here {
            token: self.token,
            stage: stage.clone(),
        };
        match ask {
            SeatAsk::Look => Ok((None, here(&self.stage))),
            SeatAsk::Note { group, tokens } => match &self.stage {
                // By the token: the note may be one for the file that it lost.
                Stage::New if tokens.get(number) == Some(&self.token) => {
                    let stage = Stage::Noted {
                        group: *group,
                        tokens: tokens.clone(),
                    };
                    let answer = here(&stage);
                    Ok((Some(stage), answer))
                }
                stage if stage.group() == Some(*group) => Ok((None, here(stage))),
                _ => Err(Refusal::OldNote),
            },
            SeatAsk::Prepare { group, ballot } => {
                let (promised, vote) = self.promises(*group)?;
                if *ballot < promised {
                    return Ok((None, SeatAnswer::Refused { promised }));
                }
                // The same one again is the same message again.
                let next = (*ballot > promised).then(|| Stage::Open {
                    group: *group,
                    promised: *ballot,
                    vote: vote.cloned(),
                });
                let answer = SeatAnswer::Promised {
                    ballot: *ballot,
                    vote: vote.cloned(),
                };
                Ok((next, answer))
            }
            SeatAsk::Accept {
                group,
                ballot,
                value,
            } => {
                let (promised, vote) = self.promises(*group)?;
                if *ballot < promised {
                    return Ok((None, SeatAnswer::Refused { promised }));
                }
                let again = vote.is_some_and(|vote| vote.ballot == *ballot);
                let next = (!again).then(|| Stage::Open {
                    group: *group,
                    promised: *ballot,
                    vote: Some(Vote {
                        ballot: *ballot,
                        value: value.clone(),
                    }),
                });
                Ok((next, SeatAnswer::Accepted { ballot: *ballot }))
            }
        }
    }

    fn promises(&self, asked: Group) -> Result<(Ballot, Option<&Vote>), Refusal> {
        match &self.stage {
            Stage::New => Err(Refusal::LostFile),
            Stage::Noted { group, .. } if *group == asked => Ok((Ballot::default(), None)),
            Stage::Open {
                group,
                promised,
                vote,
            } if *group == asked => Ok((*promised, vote.as_ref())),
            _ => Err(Refusal::OtherGroup),
        }
    }
}

/// Why a seat with a readable file does not vote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Refusal {
    LostFile,
    OtherGroup,
    OldNote,
}

const REPAIR: &str = "The other seats go on without it. To bring it back: stop all keepers, look \
                      at the first line of this file at every other seat, copy the one with the \
                      highest vote here, and start the keepers again. Do this only if more than \
                      half of the seats still have their own file";

/// One vote. It answers only what is on its disk; while that fails it is silent.
/// Blocking: give it a thread of its own.
pub struct Seat {
    disk: Arc<dyn Disk>,
    folder: PathBuf,
    seats: Seats,
    number: usize,
    /// The token of a new file, should there be none.
    fresh: Token,
    /// Another process with the same folder would be the same vote twice.
    lock: Option<Box<dyn DiskLock>>,
    /// As it was read, or written without an error.
    paper: Option<Paper>,
    /// This process has brought `paper` to the disk itself. What was only read may
    /// be in the system's cache alone, and after a failed write nobody knows what
    /// the disk has: then it is written again before anything is answered.
    settled: bool,
    /// The last trouble in the log.
    told: Option<String>,
    mistake: Option<Broken>,
}

impl Seat {
    /// `folder` is for this seat alone, on the real disk of the machine: a vote
    /// that is only in memory is none. `number` is the place in `seats`.
    pub fn new(disk: Arc<dyn Disk>, folder: PathBuf, seats: Seats, number: usize) -> Self {
        Self {
            disk,
            folder,
            seats,
            number,
            fresh: uuid::Uuid::new_v4().into_bytes(),
            lock: None,
            paper: None,
            settled: false,
            told: None,
            mistake: None,
        }
    }

    /// The answer, or why this seat is silent.
    pub fn answer(&mut self, letter: &Letter) -> Result<SeatAnswer, String> {
        let answer = self.answer_or_why(letter);
        match &answer {
            Err(why) if self.told.as_ref() != Some(why) => {
                tracing::error!(seat = %self.name(), "{why}");
                self.told = Some(why.clone());
            }
            // A look is no proof: a seat that lost its file can be looked at.
            Ok(SeatAnswer::Promised { .. } | SeatAnswer::Accepted { .. }) => self.told = None,
            _ => {}
        }
        answer
    }

    /// Look at the own file: what is wrong with it is in the log at once.
    pub fn look(&mut self) -> Result<SeatAnswer, String> {
        self.answer(&Letter {
            seats: self.seats.clone(),
            to: self.number,
            ask: SeatAsk::Look,
        })
    }

    fn name(&self) -> &str {
        self.seats.0.get(self.number).map_or("?", String::as_str)
    }

    fn answer_or_why(&mut self, letter: &Letter) -> Result<SeatAnswer, String> {
        if letter.seats != self.seats {
            return Err(format!(
                "a keeper names the seats {}, and this seat the seats {}: all keepers need the \
                 same ones",
                letter.seats, self.seats
            ));
        }
        if letter.to != self.number {
            return Err(format!(
                "this is the seat {}, and a question for another one came here: two names lead \
                 to one machine",
                self.name()
            ));
        }
        let paper = self.load()?;
        let answered = match paper.answer(&letter.ask, self.number) {
            Err(Refusal::LostFile) if self.mistake == Some(Broken::LostSeatVotes) => {
                votes_anew(&letter.ask).ok_or(Refusal::LostFile)
            }
            answered => answered,
        };
        let (next, answer) = answered.map_err(|refusal| {
            let file = self.folder.join(FILE);
            match refusal {
                Refusal::LostFile => format!(
                    "this seat has lost its file {}: the others have voted and it knows \
                     nothing of it, so it does not vote. {REPAIR}",
                    file.display()
                ),
                Refusal::OtherGroup => format!(
                    "the file {} is from other seats than those that vote, so this seat does \
                     not vote. {REPAIR}",
                    file.display()
                ),
                Refusal::OldNote => format!(
                    "a note came that does not fit the file {} of this seat",
                    file.display()
                ),
            }
        })?;
        if self.mistake == Some(Broken::AnswersBeforeDisk)
            && matches!(letter.ask, SeatAsk::Accept { .. })
        {
            let stage = next.unwrap_or_else(|| paper.stage.clone());
            self.paper = Some(Paper { stage, ..paper });
            return Ok(answer);
        }
        self.keep(paper, next)?;
        Ok(answer)
    }

    /// Returns when the disk has it.
    fn keep(&mut self, now: Paper, next: Option<Stage>) -> Result<(), String> {
        let paper = match next {
            Some(stage) => Paper { stage, ..now },
            None if self.settled => return Ok(()),
            None => now,
        };
        let goes_on = std::mem::replace(&mut self.settled, false);
        self.write(&paper, goes_on).map_err(|error| {
            format!("the disk of this seat fails, and it does not vote until it works: {error}")
        })?;
        self.paper = Some(paper);
        self.settled = true;
        Ok(())
    }

    /// `goes_on`: the last write of this process came to its end.
    fn write(&self, paper: &Paper, goes_on: bool) -> Result<(), String> {
        let body = postcard::to_allocvec(paper).map_err(|error| error.to_string())?;
        let mut bytes = paper.first_line(&body).into_bytes();
        bytes.extend_from_slice(&body);
        let (new, file) = (self.folder.join(NEW_FILE), self.folder.join(FILE));
        let write = || {
            if !goes_on {
                // A write before may not have come to its end. The disk must not know its file
                // any more, also when nobody sees it: else that one could become the votes.
                if !self.disk.exists(&new)? {
                    drop(self.disk.create(&new, 0)?);
                }
                self.disk.remove(&new)?;
                self.disk.sync_dir(&self.folder)?;
            }
            let to = self.disk.create(&new, 0)?;
            to.write_at(0, &bytes)?;
            to.sync()?;
            self.disk.rename(&new, &file)?;
            self.disk.sync_dir(&self.folder)
        };
        write().map_err(|error: LogError| error.to_string())
    }

    fn load(&mut self) -> Result<Paper, String> {
        if let Some(paper) = &self.paper {
            return Ok(paper.clone());
        }
        let away =
            |error: LogError| format!("this seat cannot use its folder and does not vote: {error}");
        if self.lock.is_none() {
            self.disk.create_dir_all(&self.folder).map_err(away)?;
            self.lock = Some(self.disk.lock(&self.folder).map_err(away)?);
        }
        let paper = match self.read().map_err(away)? {
            None => Paper {
                seats: self.seats.clone(),
                token: self.fresh,
                stage: Stage::New,
            },
            Some(bytes) => {
                let file = self.folder.join(FILE);
                let paper = parse(&bytes).ok_or_else(|| {
                    format!(
                        "DAMAGE in {}: this seat does not know what it voted for, so it does \
                         not vote. {REPAIR}",
                        file.display()
                    )
                })?;
                if paper.seats != self.seats && paper.stage != Stage::New {
                    return Err(format!(
                        "this seat began as one of {}, and the settings name {}: the seats of a \
                         store stay the same. Name the old ones again",
                        paper.seats, self.seats
                    ));
                }
                Paper {
                    seats: self.seats.clone(),
                    ..paper
                }
            }
        };
        self.paper = Some(paper.clone());
        self.settled = false;
        Ok(paper)
    }

    fn read(&self) -> LogResult<Option<Vec<u8>>> {
        let path = self.folder.join(FILE);
        if !self.disk.exists(&path)? {
            return Ok(None);
        }
        let file = self.disk.open(&path)?;
        let size = file.len()?;
        if size > LARGEST {
            // Empty bytes are damage too.
            return Ok(Some(Vec::new()));
        }
        let mut bytes = vec![0; size as usize];
        file.read_at(0, &mut bytes)?;
        Ok(Some(bytes))
    }
}

/// `None`: damage.
fn parse(bytes: &[u8]) -> Option<Paper> {
    let split = bytes.iter().position(|byte| *byte == b'\n')? + 1;
    let (line, body) = bytes.split_at(split);
    let paper: Paper = postcard::from_bytes(body).ok()?;
    (paper.first_line(body).as_bytes() == line).then_some(paper)
}

/// Only for [`Broken::LostSeatVotes`].
fn votes_anew(ask: &SeatAsk) -> Option<(Option<Stage>, SeatAnswer)> {
    let SeatAsk::Prepare { group, ballot } = ask else {
        return None;
    };
    let stage = Stage::Open {
        group: *group,
        promised: *ballot,
        vote: None,
    };
    let answer = SeatAnswer::Promised {
        ballot: *ballot,
        vote: None,
    };
    Some((Some(stage), answer))
}

fn group_of(seats: &Seats, tokens: &[Token]) -> Group {
    let mut bytes = seats.to_string().into_bytes();
    bytes.push(0);
    bytes.extend(tokens.iter().flatten());
    xxh3_128(&bytes).to_le_bytes()
}

// --- One question to the referee ---

/// The ballots of one process.
#[derive(Debug)]
struct Ballots {
    by: [u8; 16],
    last: AtomicU64,
}

impl Ballots {
    /// `by` is new for each process: it does not know which ballots it used before.
    fn new(by: [u8; 16]) -> Self {
        Self {
            by,
            last: AtomicU64::new(0),
        }
    }

    /// Above this count and above all that this process has used, on any thread.
    fn next(&self, above: u64) -> Ballot {
        self.last.fetch_max(above, Ordering::AcqRel);
        Ballot {
            count: self.last.fetch_add(1, Ordering::AcqRel) + 1,
            by: self.by,
        }
    }
}

#[derive(Debug, Clone)]
enum Want {
    Read,
    Write {
        expect: Option<Version>,
        record: Vec<u8>,
    },
}

/// Whose value an accept carries, and so what its success means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Then {
    /// A read settles what it saw.
    Read,
    /// The own record is written.
    Own,
    /// Another record is there than the write expects.
    Other,
}

#[derive(Debug, Clone)]
enum Phase {
    Look,
    Note { tokens: Vec<Token> },
    Prepare(Ballot),
    Accept(Ballot, Value, Then),
}

type Outcome = Result<Option<Value>, RefereeError>;

#[derive(Debug)]
enum Step {
    /// For more answers.
    Wait,
    /// Ask all seats what [`Attempt::ask`] says now.
    Ask,
    /// The same after a random time: somebody else is at work. The number of tries.
    Pause(u32),
    Done(Outcome),
}

/// One read or write, without input or output of its own.
struct Attempt {
    seats: Seats,
    ballots: Arc<Ballots>,
    want: Want,
    phase: Phase,
    group: Group,
    /// To the question of this phase, by seat.
    answers: Vec<Option<Result<SeatAnswer, String>>>,
    looks: u32,
    tries: u32,
    /// The highest count that any seat has promised, as far as it was heard.
    highest: u64,
    /// The own value, from the moment a seat may have it.
    mine: Option<Value>,
    mistake: Option<Broken>,
}

impl Attempt {
    fn new(seats: Seats, ballots: Arc<Ballots>, want: Want) -> Self {
        Self {
            answers: vec![None; seats.0.len()],
            seats,
            ballots,
            want,
            phase: Phase::Look,
            group: Group::default(),
            looks: 0,
            tries: 0,
            highest: 0,
            mine: None,
            mistake: None,
        }
    }

    /// The question to all seats now.
    fn ask(&self) -> SeatAsk {
        let group = self.group;
        match &self.phase {
            Phase::Look => SeatAsk::Look,
            Phase::Note { tokens } => SeatAsk::Note {
                group,
                tokens: tokens.clone(),
            },
            Phase::Prepare(ballot) => SeatAsk::Prepare {
                group,
                ballot: *ballot,
            },
            Phase::Accept(ballot, value, _) => SeatAsk::Accept {
                group,
                ballot: *ballot,
                value: value.clone(),
            },
        }
    }

    /// A seat has answered the question of this phase.
    fn heard(&mut self, seat: usize, answer: Result<SeatAnswer, String>) -> Step {
        if let Some(slot) = self.answers.get_mut(seat) {
            if slot.is_none() {
                *slot = Some(answer);
            }
        }
        self.judge(false)
    }

    /// The other seats will not answer this one any more.
    fn no_more(&mut self) -> Step {
        self.judge(true)
    }

    fn judge(&mut self, over: bool) -> Step {
        let over = over || self.answers.iter().all(Option::is_some);
        match self.phase.clone() {
            Phase::Look => self.after_look(over),
            Phase::Note { .. } => self.after_note(over),
            Phase::Prepare(ballot) => self.after_prepare(over, ballot),
            Phase::Accept(ballot, value, then) => self.after_accept(over, ballot, value, then),
        }
    }

    fn good(&self) -> impl Iterator<Item = &SeatAnswer> {
        self.answers.iter().flatten().flatten()
    }

    fn here(&self) -> impl Iterator<Item = (&Token, &Stage)> {
        self.good().filter_map(|answer| match answer {
            SeatAnswer::Here { token, stage } => Some((token, stage)),
            _ => None,
        })
    }

    fn after_look(&mut self, over: bool) -> Step {
        let members = |group: Group| {
            let stages = self.here().map(|(_, stage)| stage);
            stages.filter(move |stage| stage.group() == Some(group))
        };
        let open = self.here().filter_map(|(_, stage)| match stage {
            Stage::Open { group, .. } => Some(*group),
            _ => None,
        });
        let Some(group) = open.max_by_key(|group| members(*group).count()) else {
            // Nobody was asked for a promise, as far as these seats know.
            return if over { self.begin() } else { Step::Wait };
        };
        if members(group).count() < self.seats.majority() {
            return if over { self.end() } else { Step::Wait };
        }
        let mut highest = 0;
        let votes: Vec<Option<Vote>> = members(group)
            .map(|stage| match stage {
                Stage::Open { promised, vote, .. } => {
                    highest = highest.max(promised.count);
                    vote.clone()
                }
                _ => None,
            })
            .collect();
        self.group = group;
        self.highest = self.highest.max(highest);
        if matches!(self.want, Want::Read) {
            if let Some(vote) = self.agreed(&votes) {
                return Step::Done(Ok(vote.map(|vote| vote.value)));
            }
            // Most often a write is under way: do not disturb it.
            self.looks += 1;
            if self.looks < LOOKS {
                return self.pause(Phase::Look);
            }
        }
        self.prepare()
    }

    /// The vote that more than half have. Then every later ballot meets it, and
    /// nothing newer was settled before these answers.
    fn agreed(&self, votes: &[Option<Vote>]) -> Option<Option<Vote>> {
        let ballot = |vote: &Option<Vote>| vote.as_ref().map(|vote| vote.ballot);
        let same = |one: &Option<Vote>| votes.iter().filter(|v| ballot(v) == ballot(one)).count();
        let found = votes.iter().find(|one| same(one) >= self.seats.majority());
        found.cloned()
    }

    /// The seats have not begun yet, as far as those say that answered.
    fn begin(&mut self) -> Step {
        let here: Vec<(Token, Option<Group>)> = self
            .here()
            .map(|(token, stage)| (*token, stage.group()))
            .collect();
        if here.len() < self.seats.0.len() {
            return self.end_with("the seats begin only when all of them have answered once");
        }
        let tokens: Vec<Token> = here.iter().map(|(token, _)| *token).collect();
        let group = group_of(&self.seats, &tokens);
        let noted = here.iter().filter_map(|(_, noted)| *noted);
        if noted.clone().any(|noted| noted != group) {
            return self.end_with(
                "a seat lost its file while the seats began, and nothing was settled yet: stop \
                 all keepers, remove the folder `seat` of each one, and start them again",
            );
        }
        self.group = group;
        if noted.count() == here.len() {
            return self.prepare();
        }
        self.next(Phase::Note { tokens })
    }

    fn after_note(&mut self, over: bool) -> Step {
        let noted = self.here().filter(|(_, s)| s.group() == Some(self.group));
        if noted.count() == self.seats.0.len() {
            return self.prepare();
        }
        if over {
            return self.end_with("the seats begin only when all of them have answered once");
        }
        Step::Wait
    }

    fn after_prepare(&mut self, over: bool, ballot: Ballot) -> Step {
        let promised = self.good().filter_map(|answer| match answer {
            SeatAnswer::Promised { ballot: to, vote } if *to == ballot => Some(vote.clone()),
            _ => None,
        });
        let votes: Vec<Option<Vote>> = promised.collect();
        if votes.len() < self.seats.majority() {
            return self.too_few(over, votes.len());
        }
        let newest = votes.iter().flatten().max_by_key(|vote| vote.ballot);
        let seen = newest.map(|vote| vote.value.clone());
        let (value, then) = match &self.want {
            Want::Read => (seen.clone(), Then::Read),
            Want::Write { expect, record } => match &self.mine {
                // Carried on by somebody else, perhaps.
                Some(mine) if seen.as_ref().is_some_and(|seen| seen.made == mine.made) => {
                    (seen.clone(), Then::Own)
                }
                mine if seen.as_ref().map(Value::version) == *expect => {
                    let value = mine.clone().unwrap_or_else(|| Value {
                        number: seen.as_ref().map_or(0, |seen| seen.number) + 1,
                        made: ballot,
                        record: record.clone(),
                    });
                    (Some(value), Then::Own)
                }
                // The own one may be among those that came before this one.
                Some(mine) if seen.as_ref().is_none_or(|seen| seen.number != mine.number) => {
                    return self.end_with("others changed the record meanwhile");
                }
                _ => (seen.clone(), Then::Other),
            },
        };
        if then == Then::Own {
            self.mine.clone_from(&value);
        }
        let settled = self
            .agreed(&votes)
            .is_some_and(|vote| vote.as_ref() == newest);
        // Nothing is left to do for a value that more than half have voted for.
        let counts_already =
            settled && value.as_ref().map(|v| v.made) == seen.as_ref().map(|v| v.made);
        match value {
            Some(value) if !counts_already => self.next(Phase::Accept(ballot, value, then)),
            value => done(value, then),
        }
    }

    fn after_accept(&mut self, over: bool, ballot: Ballot, value: Value, then: Then) -> Step {
        let voted = self
            .good()
            .filter(|answer| matches!(answer, SeatAnswer::Accepted { ballot: by } if *by == ballot))
            .count();
        if voted < self.seats.majority() {
            return self.too_few(over, voted);
        }
        done(Some(value), then)
    }

    /// Fewer than half have said yes so far.
    fn too_few(&mut self, over: bool, good: usize) -> Step {
        let open = self
            .answers
            .iter()
            .filter(|answer| answer.is_none())
            .count();
        if !over && good + open >= self.seats.majority() {
            return Step::Wait;
        }
        let refused = self.good().filter_map(|answer| match answer {
            SeatAnswer::Refused { promised } => Some(promised.count),
            _ => None,
        });
        let Some(highest) = refused.max() else {
            return self.end();
        };
        self.highest = self.highest.max(highest);
        let ballot = self.ballots.next(self.highest);
        self.pause(Phase::Prepare(ballot))
    }

    fn prepare(&mut self) -> Step {
        let ballot = self.ballots.next(self.highest);
        self.next(Phase::Prepare(ballot))
    }

    fn next(&mut self, phase: Phase) -> Step {
        self.phase = phase;
        self.answers = vec![None; self.seats.0.len()];
        Step::Ask
    }

    fn pause(&mut self, phase: Phase) -> Step {
        self.tries += 1;
        self.next(phase);
        Step::Pause(self.tries)
    }

    fn end(&self) -> Step {
        self.end_with("fewer than half of the seats answer")
    }

    fn end_with(&self, why: &str) -> Step {
        Step::Done(Err(self.given_up(why)))
    }

    /// What is true when nothing more is done for this question.
    fn given_up(&self, why: &str) -> RefereeError {
        let mut text = why.to_owned();
        for (name, answer) in self.seats.0.iter().zip(&self.answers) {
            let _ = match answer {
                None => write!(text, "; {name} does not answer"),
                Some(Err(why)) => write!(text, "; {name}: {why}"),
                Some(Ok(_)) => Ok(()),
            };
        }
        self.no_answer(text)
    }

    fn no_answer(&self, text: String) -> RefereeError {
        if self.mine.is_some() && self.mistake != Some(Broken::HidesSlowWrite) {
            RefereeError::Unclear(text)
        } else {
            RefereeError::Away(text)
        }
    }
}

fn done(value: Option<Value>, then: Then) -> Step {
    Step::Done(match then {
        Then::Read | Then::Own => Ok(value),
        Then::Other => Err(RefereeError::Changed),
    })
}

// --- The referee ---

/// The way to the seats.
pub trait SeatTransport: Send + Sync {
    /// Ask all seats at the same time. `each` gets the number of a seat and its
    /// answer, or why there is none, as they come, and says whether it wants more.
    /// Returns when it does not, when all have answered, or after `at_most`. A
    /// seat that is slow may get the question later still.
    fn ask_all(
        &self,
        ask: &SeatAsk,
        at_most: Duration,
        each: &mut dyn FnMut(usize, Result<SeatAnswer, String>) -> bool,
    );
}

/// How long the seats are waited for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SeatTimes {
    /// For the answers to one question.
    pub answer: Duration,
    /// For a read or a write as a whole.
    pub call: Duration,
}

impl SeatTimes {
    /// Well below the time limit of a writer. A keeper waits 2 s for its referee
    /// also when its own limit is shorter.
    pub fn below(limit_ms: u64) -> Self {
        let limit = Duration::from_millis(limit_ms.max(2_000));
        Self {
            answer: limit / 5,
            call: limit / 2,
        }
    }
}

/// A seat that did not answer so many looks in a row is a trouble: a keeper that
/// only starts again is none.
const SILENT_LOOKS: u32 = 2;

/// What the last looks at all seats found.
#[derive(Debug, Default)]
struct Health {
    /// How many looks in a row each seat did not answer.
    silent: Vec<u32>,
    trouble: Option<String>,
}

impl Health {
    fn found(&mut self, seats: &Seats, answers: &[Option<Result<SeatAnswer, String>>]) {
        let count = seats.0.len();
        self.silent.resize(count, 0);
        let stage = |answer: &Option<Result<SeatAnswer, String>>| match answer {
            Some(Ok(SeatAnswer::Here { stage, .. })) => Some(stage.clone()),
            _ => None,
        };
        let stages: Vec<Option<Stage>> = answers.iter().map(stage).collect();
        let open = stages.iter().flatten().filter_map(|stage| match stage {
            Stage::Open { group, .. } => Some(*group),
            _ => None,
        });
        let members = |group: Group| {
            let all = stages.iter().flatten();
            all.filter(|stage| stage.group() == Some(group)).count()
        };
        let begun = open.max_by_key(|group| members(*group));
        let mut bad = Vec::new();
        let mut lost = false;
        for (n, name) in seats.0.iter().enumerate() {
            let why = match (&stages[n], &answers[n]) {
                (Some(stage), _) => {
                    self.silent[n] = 0;
                    match stage {
                        _ if begun.is_none() || stage.group() == begun => continue,
                        Stage::New => "has lost its file".to_owned(),
                        _ => "has the file of other seats".to_owned(),
                    }
                }
                (None, answer) => {
                    self.silent[n] += 1;
                    if self.silent[n] < SILENT_LOOKS {
                        continue;
                    }
                    match answer {
                        Some(Err(why)) => format!("says nothing ({why})"),
                        _ => "does not answer".to_owned(),
                    }
                }
            };
            lost |= stages[n].is_some();
            bad.push(format!("{name} {why}"));
        }
        self.trouble = (!bad.is_empty()).then(|| {
            let votes = count - bad.len();
            let next = match votes.checked_sub(seats.majority()) {
                None => "Fewer than half vote: nobody can take over from the writer, and no \
                         keeper can come or go"
                    .to_owned(),
                Some(0) => "With one more lost, nobody can take over from the writer, and no \
                            keeper can come or go"
                    .to_owned(),
                Some(more) => format!("The store can do without {more} more"),
            };
            let repair = if lost {
                format!(
                    " One that lost its file does not vote again by itself: stop all keepers, look \
                     at the first line of the file `seat/{FILE}` in the folder of each one, copy \
                     the one with the highest vote to the same place at the seat that lost its \
                     own, and start the keepers again. Do this only if more than half of the seats \
                     still have their own file: else the highest vote may be an old one."
                )
            } else {
                String::new()
            };
            format!(
                "{votes} of {count} seats of the referee vote: {}. {next}. Start the keeper of each \
                 seat at its old address and with its old folder.{repair}",
                bad.join("; ")
            )
        });
    }
}

/// The referee record at the seats.
pub struct SeatsReferee<T> {
    transport: T,
    seats: Seats,
    ballots: Arc<Ballots>,
    times: SeatTimes,
    health: Mutex<Health>,
}

impl<T: SeatTransport> SeatsReferee<T> {
    pub fn new(seats: Seats, transport: T, times: SeatTimes) -> Self {
        Self {
            transport,
            seats,
            ballots: Arc::new(Ballots::new(uuid::Uuid::new_v4().into_bytes())),
            times,
            health: Mutex::default(),
        }
    }

    fn health(&self) -> MutexGuard<'_, Health> {
        self.health.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn run(&self, want: Want) -> Outcome {
        let end = Instant::now() + self.times.call;
        let mut attempt = Attempt::new(self.seats.clone(), Arc::clone(&self.ballots), want);
        loop {
            let left = end.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(attempt.no_answer("the seats did not agree in time".to_owned()));
            }
            let mut step = Step::Wait;
            let at_most = left.min(self.times.answer);
            self.transport
                .ask_all(&attempt.ask(), at_most, &mut |seat, answer| {
                    step = attempt.heard(seat, answer);
                    matches!(step, Step::Wait)
                });
            if matches!(step, Step::Wait) {
                step = attempt.no_more();
            }
            match step {
                Step::Done(outcome) => return outcome,
                Step::Pause(tries) => std::thread::sleep(random_wait(tries)),
                Step::Ask | Step::Wait => {}
            }
        }
    }
}

/// Two that disturb each other wait for different times, and longer each time.
fn random_wait(tries: u32) -> Duration {
    let most = 20_u64 << tries.min(4);
    let random = uuid::Uuid::new_v4().as_u128() as u64;
    Duration::from_millis(1 + random % most)
}

impl<T: SeatTransport> Referee for SeatsReferee<T> {
    fn check(&self) {
        let mut answers = vec![None; self.seats.0.len()];
        self.transport
            .ask_all(&SeatAsk::Look, self.times.answer, &mut |seat, answer| {
                if let Some(slot) = answers.get_mut(seat) {
                    *slot = Some(answer);
                }
                true
            });
        let mut health = self.health();
        let before = health.trouble.take();
        health.found(&self.seats, &answers);
        if health.trouble != before {
            match &health.trouble {
                Some(trouble) => tracing::warn!("SEAT LOST: {trouble}"),
                None => tracing::info!("all seats of the referee vote again"),
            }
        }
    }

    fn trouble(&self) -> Option<String> {
        self.health().trouble.clone()
    }

    fn read(&self) -> Result<Option<(Version, Record)>, RefereeError> {
        let Some(value) = self.run(Want::Read)? else {
            return Ok(None);
        };
        let record = postcard::from_bytes(&value.record).map_err(|error| {
            RefereeError::Away(format!("the record at the seats is not readable: {error}"))
        })?;
        Ok(Some((value.version(), record)))
    }

    fn write(&self, expect: Option<&Version>, record: &Record) -> Result<Version, RefereeError> {
        let record = postcard::to_allocvec(record)
            .map_err(|error| RefereeError::Away(format!("cannot write the record: {error}")))?;
        let want = Want::Write {
            expect: expect.cloned(),
            record,
        };
        let written = self.run(want)?.map(|value| value.version());
        written.ok_or_else(|| RefereeError::Unclear("the seats settled no record".to_owned()))
    }

    fn describe(&self) -> String {
        format!("the seats {}", self.seats)
    }
}

#[cfg(test)]
#[path = "seats_tests.rs"]
mod tests;
