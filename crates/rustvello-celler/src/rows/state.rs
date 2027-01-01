//! Rows of joins and app infos.

use std::collections::BTreeSet;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::id::Id;
use crate::reindex;
use crate::row::{Packed, Row};
use crate::state::Index;

/// Indexes of the rows in this file.
#[derive(Debug, Default, PartialEq)]
pub struct StateIndex {
    /// A run that a join waits for, or a step that it will start; when the join
    /// was made; the join; the part of it with the run, or [`STEPS`].
    pub joins_by_key: BTreeSet<(Id, i64, Id, u32)>,
    /// When it was made, join: those that still have to end.
    pub open_joins: BTreeSet<(i64, Id)>,
    /// [`JoinHead::since`], join: all others. Those that are over, and those that do not
    /// have all their members yet.
    pub closed_joins: BTreeSet<(i64, Id)>,
}

/// Members in one row. A join over more runs has a [`JoinPart`] for each further
/// so many. Eight of them share a byte of [`JoinHead::ended`].
pub const PART: usize = 496;
/// Stands for the steps of a join in [`StateIndex::joins_by_key`].
pub const STEPS: u32 = u32::MAX;

/// The part of a stored join that changes. Small, because every member that
/// ends writes it again.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JoinHead {
    pub id: Id,
    pub created: i64,
    pub phase: JoinPhase,
    /// One bit per member, in the order of [`JoinPlan::members`]: it has ended.
    pub ended: Box<[u8]>,
    /// Members that have not been reported as ended; one that stands in the join
    /// twice counts twice. The one who brings it to 0 completes the join, so nobody
    /// reads the members to find out.
    pub left: u32,
    pub claimed: Option<i64>,
    pub failed: Option<Id>,
    pub cancelled: Vec<Id>,
    /// Since when it is in its phase, by the wall clock of the store: the times above can
    /// come from the clock of a client.
    pub since: i64,
}

/// The states of a join by numbers of our own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum JoinPhase {
    Waiting,
    Claimed,
    Completed,
    Failed,
    /// A large one that has not all its members yet: nobody sees it.
    Making,
    /// A large one of which a part is removed already: nobody sees it.
    Leaving,
}

impl JoinPhase {
    pub fn is_open(self) -> bool {
        matches!(self, Self::Waiting | Self::Claimed)
    }

    pub fn is_whole(self) -> bool {
        !matches!(self, Self::Making | Self::Leaving)
    }
}

impl Row for JoinHead {
    type Key = Id;
    type Kept = Packed;
    fn key(&self) -> Id {
        self.id.clone()
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let open = |join: &Self| {
            join.phase
                .is_open()
                .then(|| (join.created, join.id.clone()))
        };
        reindex!(
            index.state.open_joins,
            old.and_then(open),
            new.and_then(open)
        );
        let closed = |join: &Self| {
            let is_closed = !join.phase.is_open();
            is_closed.then(|| (join.since, join.id.clone()))
        };
        reindex!(
            index.state.closed_joins,
            old.and_then(closed),
            new.and_then(closed)
        );
    }
}

/// The part of a stored join that stays as it was made.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JoinPlan {
    pub id: Id,
    pub created: i64,
    /// The first [`PART`] members.
    pub members: Vec<Id>,
    /// Other keys that find it: the steps it will start.
    pub steps: Vec<Id>,
    /// The `JoinRecord` as JSON, without what the other fields and
    /// [`JoinHead`] hold.
    pub json: Box<str>,
}

impl JoinPlan {
    fn keys(&self) -> impl Iterator<Item = (Id, i64, Id, u32)> + '_ {
        let members = self.members.iter().map(|key| (key, 0));
        members
            .chain(self.steps.iter().map(|key| (key, STEPS)))
            .map(|(key, no)| (key.clone(), self.created, self.id.clone(), no))
    }
}

impl Row for JoinPlan {
    type Key = Id;
    type Kept = Packed;
    fn key(&self) -> Id {
        self.id.clone()
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let keys = &mut index.state.joins_by_key;
        for key in old.into_iter().flat_map(Self::keys) {
            keys.remove(&key);
        }
        keys.extend(new.into_iter().flat_map(Self::keys));
    }
    fn weight(&self) -> usize {
        self.members.len()
    }
}

/// More members of a large join; as they were when it was made.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JoinPart {
    pub join: Id,
    /// From 1: the first members are in the [`JoinPlan`].
    pub no: u32,
    pub created: i64,
    pub members: Vec<Id>,
}

impl JoinPart {
    fn keys(&self) -> impl Iterator<Item = (Id, i64, Id, u32)> + '_ {
        let key = |key: &Id| (key.clone(), self.created, self.join.clone(), self.no);
        self.members.iter().map(key)
    }
}

impl Row for JoinPart {
    type Key = (Id, u32);
    type Kept = Packed;
    fn key(&self) -> (Id, u32) {
        (self.join.clone(), self.no)
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let keys = &mut index.state.joins_by_key;
        for key in old.into_iter().flat_map(Self::keys) {
            keys.remove(&key);
        }
        keys.extend(new.into_iter().flat_map(Self::keys));
    }
    fn weight(&self) -> usize {
        self.members.len()
    }
}

/// Which members of a [`JoinPart`] have ended, as in [`JoinHead::ended`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JoinEnds {
    pub join: Id,
    pub no: u32,
    pub ended: Box<[u8]>,
}

impl Row for JoinEnds {
    type Key = (Id, u32);
    type Kept = Packed;
    fn key(&self) -> (Id, u32) {
        (self.join.clone(), self.no)
    }
}

/// What an application says about itself, as JSON.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AppInfo {
    pub app: Arc<str>,
    pub json: Box<str>,
}

impl Row for AppInfo {
    type Key = Arc<str>;
    type Kept = Packed;
    fn key(&self) -> Arc<str> {
        Arc::clone(&self.app)
    }
}
