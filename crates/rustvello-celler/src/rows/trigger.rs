//! Rows of triggers, events and their runs.

use std::collections::BTreeSet;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::store::Mark;
use crate::body::Body;
use crate::id::{Id, Sym};
use crate::reindex;
use crate::row::{Packed, Row};
use crate::state::Index;

/// Indexes of the rows in this file.
#[derive(Debug, Default, PartialEq)]
pub struct TriggerIndex {
    /// A task that a condition watches, condition. Asked at every change of status.
    pub conditions_by_task: BTreeSet<(Sym, Arc<str>)>,
    /// Event code, condition.
    pub conditions_by_code: BTreeSet<(Arc<str>, Arc<str>)>,
    pub cron_conditions: BTreeSet<Arc<str>>,
    /// Condition, trigger.
    pub triggers_by_condition: BTreeSet<(Arc<str>, Arc<str>)>,
    /// Task that it starts, trigger.
    pub triggers_by_task: BTreeSet<(Sym, Arc<str>)>,
    /// Condition, the time it came true ([`Valid`]).
    pub valid: BTreeSet<(Arc<str>, Arc<str>)>,
    /// When it was used, which one ([`Consumed`]).
    pub consumed: BTreeSet<(i64, Mark)>,
    pub notes: BTreeSet<(i64, Arc<str>)>,
    /// By what a query asks for, then time.
    pub events: BTreeSet<(EventKey, i64, Id)>,
    pub firings: BTreeSet<(FiringKey, i64, Mark)>,
}

/// A condition that triggers watch.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Condition {
    pub id: Arc<str>,
    /// The `TriggerCondition` as JSON.
    pub json: Arc<str>,
    pub tasks: Vec<Sym>,
    /// Of an event condition.
    pub code: Option<Arc<str>>,
    pub cron: bool,
}

impl Row for Condition {
    type Key = Arc<str>;
    type Kept = Self;
    fn key(&self) -> Arc<str> {
        Arc::clone(&self.id)
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let index = &mut index.trigger;
        if let Some(old) = old {
            for task in &old.tasks {
                index
                    .conditions_by_task
                    .remove(&(*task, Arc::clone(&old.id)));
            }
        }
        if let Some(new) = new {
            for task in &new.tasks {
                index
                    .conditions_by_task
                    .insert((*task, Arc::clone(&new.id)));
            }
        }
        let code = |row: &Self| Some((Arc::clone(row.code.as_ref()?), Arc::clone(&row.id)));
        reindex!(
            index.conditions_by_code,
            old.and_then(code),
            new.and_then(code)
        );
        let cron = |row: &Self| row.cron.then(|| Arc::clone(&row.id));
        reindex!(
            index.cron_conditions,
            old.and_then(cron),
            new.and_then(cron)
        );
    }
}

/// What starts a task, and when.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Trigger {
    pub id: Arc<str>,
    /// The `TriggerDefinitionDTO` as JSON.
    pub json: Arc<str>,
    pub task: Sym,
    /// Each condition once.
    pub conditions: Vec<Arc<str>>,
}

impl Row for Trigger {
    type Key = Arc<str>;
    type Kept = Self;
    fn key(&self) -> Arc<str> {
        Arc::clone(&self.id)
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let index = &mut index.trigger;
        if let Some(old) = old {
            for condition in &old.conditions {
                index
                    .triggers_by_condition
                    .remove(&(Arc::clone(condition), Arc::clone(&old.id)));
            }
        }
        if let Some(new) = new {
            for condition in &new.conditions {
                index
                    .triggers_by_condition
                    .insert((Arc::clone(condition), Arc::clone(&new.id)));
            }
        }
        let task = |row: &Self| (row.task, Arc::clone(&row.id));
        reindex!(index.triggers_by_task, old.map(task), new.map(task));
    }
}

/// A condition that came true and waits for the next evaluation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Valid {
    pub id: Arc<str>,
    pub condition: Arc<str>,
    /// The `ConditionContext` as JSON.
    pub context: Body,
}

impl Row for Valid {
    type Key = Arc<str>;
    type Kept = Self;
    fn key(&self) -> Arc<str> {
        Arc::clone(&self.id)
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let condition = |row: &Self| (Arc::clone(&row.condition), Arc::clone(&row.id));
        reindex!(index.trigger.valid, old.map(condition), new.map(condition));
    }
    fn each_body(&mut self, with: &mut dyn FnMut(&mut Body)) {
        with(&mut self.context);
    }
}

/// A [`Valid`] that was used. Only its hash: there can be many, for days.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Consumed {
    pub mark: Mark,
    pub at: i64,
}

impl Row for Consumed {
    type Key = Mark;
    type Kept = Self;
    fn key(&self) -> Mark {
        self.mark
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let time = |row: &Self| (row.at, row.mark);
        reindex!(index.trigger.consumed, old.map(time), new.map(time));
    }
}

/// What a change of status has to report to the triggers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Note {
    pub id: Arc<str>,
    pub at: i64,
    /// The `ReportNote` as JSON.
    pub json: Body,
}

impl Row for Note {
    type Key = Arc<str>;
    type Kept = Packed;
    fn key(&self) -> Arc<str> {
        Arc::clone(&self.id)
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let time = |row: &Self| (row.at, Arc::clone(&row.id));
        reindex!(index.trigger.notes, old.map(time), new.map(time));
    }
    fn each_body(&mut self, with: &mut dyn FnMut(&mut Body)) {
        with(&mut self.json);
    }
}

/// When a cron condition came true for the last time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CronLast {
    pub condition: Arc<str>,
    pub at: i64,
}

impl Row for CronLast {
    type Key = Arc<str>;
    type Kept = Self;
    fn key(&self) -> Arc<str> {
        Arc::clone(&self.condition)
    }
}

/// What the index of events is asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum EventKey {
    /// [`Event::class`]
    Any(u8),
    Code(Sym, u8),
    /// [`Id::short`] of the run that emitted it.
    Emitter(u64),
}

/// An event that was emitted.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub id: Id,
    pub code: Sym,
    pub at: i64,
    pub matched: bool,
    pub triggered: bool,
    pub emitter: Option<Id>,
    /// The `EventRecord` as JSON.
    pub record: Body,
}

impl Event {
    /// Part of the index keys: "only those that started something" is what the
    /// monitor asks by default.
    pub fn class(&self) -> u8 {
        class(self.matched, self.triggered)
    }

    fn keys(&self) -> impl Iterator<Item = (EventKey, i64, Id)> + '_ {
        let class = self.class();
        [
            Some(EventKey::Any(class)),
            Some(EventKey::Code(self.code, class)),
            self.emitter
                .as_ref()
                .map(|run| EventKey::Emitter(run.short())),
        ]
        .into_iter()
        .flatten()
        .map(move |key| (key, self.at, self.id.clone()))
    }
}

pub fn class(matched: bool, triggered: bool) -> u8 {
    u8::from(matched) | u8::from(triggered) << 1
}

impl Row for Event {
    type Key = Id;
    type Kept = Packed;
    fn key(&self) -> Id {
        self.id.clone()
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let events = &mut index.trigger.events;
        for key in old.into_iter().flat_map(Self::keys) {
            events.remove(&key);
        }
        events.extend(new.into_iter().flat_map(Self::keys));
    }
    fn each_body(&mut self, with: &mut dyn FnMut(&mut Body)) {
        with(&mut self.record);
    }
}

/// What the index of firings is asked for. The numbers are [`Id::short`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum FiringKey {
    /// `true`: those that are pending. A claim without a record is here too, so that it
    /// goes when it is old.
    Any(bool),
    Event(u64),
    /// A run whose end or change of status fired it.
    Source(u64),
    /// The run that it started.
    Started(u64),
}

/// One firing of a trigger.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Firing {
    /// Hash of its id, which holds the ids of its conditions and can be long.
    pub mark: Mark,
    pub claimed: bool,
    /// Time of the claim in the record.
    pub at: i64,
    /// Its run has an id but is not queued yet.
    pub pending: bool,
    pub started: Option<Id>,
    pub events: Vec<Id>,
    pub sources: Vec<Id>,
    /// The `TriggerRunRecord` as JSON; `None` as long as there is only a claim.
    pub record: Option<Body>,
}

impl Firing {
    fn keys(&self) -> impl Iterator<Item = (FiringKey, i64, Mark)> + '_ {
        let started = self.started.iter().map(|id| FiringKey::Started(id.short()));
        let events = self.events.iter().map(|id| FiringKey::Event(id.short()));
        let sources = self.sources.iter().map(|id| FiringKey::Source(id.short()));
        let named = started.chain(events).chain(sources);
        std::iter::once(FiringKey::Any(self.pending))
            .chain(named.filter(move |_| self.record.is_some()))
            .map(move |key| (key, self.at, self.mark))
    }
}

impl Row for Firing {
    type Key = Mark;
    type Kept = Packed;
    fn key(&self) -> Mark {
        self.mark
    }
    fn index(old: Option<&Self>, new: Option<&Self>, index: &mut Index) {
        let index = &mut index.trigger;
        for key in old.into_iter().flat_map(Self::keys) {
            index.firings.remove(&key);
        }
        index.firings.extend(new.into_iter().flat_map(Self::keys));
    }
    fn each_body(&mut self, with: &mut dyn FnMut(&mut Body)) {
        if let Some(record) = &mut self.record {
            with(record);
        }
    }
}
