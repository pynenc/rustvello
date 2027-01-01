//! Choosing the runs that leave memory: ended a while ago, and nobody needs them.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};
use std::ops::Bound;
use std::sync::Arc;
use std::time::Duration;

use rustvello_celler_log::folder::NewFile;
use rustvello_celler_log::table::TableWriter;
use rustvello_core::error::RustvelloResult;

use super::compact::{candidates, compact};
use super::seal::{leaving, Shipment};
use super::write::{write, Taken};
use super::Seen;
use crate::body::Files;
use crate::id::Id;
use crate::state::{App, State};

/// When finished runs leave memory for a file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColdSettings {
    /// How long a run has to be over.
    pub after: Duration,
    /// A file is made when this many runs are ready ..
    pub min_runs: usize,
    /// .. or runs with this many bytes of rows.
    pub min_bytes: usize,
    /// One file takes at most about so much.
    pub max_runs: usize,
    pub max_bytes: usize,
    /// So many files of about the same size become one.
    pub together: usize,
}

impl Default for ColdSettings {
    fn default() -> Self {
        Self {
            after: Duration::from_secs(600),
            min_runs: 20_000,
            min_bytes: 64 << 20,
            max_runs: 100_000,
            max_bytes: 128 << 20,
            together: 6,
        }
    }
}

/// Work of one step: a run that is looked at costs 1, one whose rows are read
/// [`READ`]. Together about two milliseconds.
const WORK: usize = 2_000;
const READ: usize = 10;
/// Pause after nothing was found, microseconds.
const REST: i64 = 1_000_000;

/// What the keeper does next.
pub(crate) enum Step {
    /// Nothing to do for about a second.
    Idle,
    /// It looked at some runs and wants to go on.
    More,
    /// Build this file, put it on every place, then [`super::seal::shipped`],
    /// then [`Planner::done`].
    Ready(Plan),
    /// A stopped process left a file half taken over:
    /// [`super::seal::close_unfinished`].
    Close,
}

/// The runs of one app that could leave, as far as it was looked through.
struct Look {
    began: i64,
    after: Option<(i64, Id)>,
    ids: Vec<Id>,
    bytes: usize,
}

struct Taking {
    app: u32,
    ids: std::vec::IntoIter<Id>,
    runs: Vec<Taken>,
}

/// Picks finished runs, the oldest first. Only the keeper that decides has one;
/// it keeps nothing that a new one could not find again.
pub(crate) struct Planner {
    settings: ColdSettings,
    /// Where the files are read that are put together; `None`: that never happens.
    files: Option<Arc<dyn Files>>,
    /// The app whose turn it is.
    app: u32,
    looks: BTreeMap<u32, Look>,
    taking: Option<Taking>,
    shipping: bool,
    rest_until: i64,
}

/// Runs on their way into a file.
pub(crate) struct Plan {
    app: u32,
    /// The format of the store when it was made.
    format: u32,
    name: String,
    from: Load,
}

enum Load {
    Live(Vec<Taken>),
    Files(Vec<Seen>, Arc<dyn Files>),
}

impl Plan {
    fn new(state: &State, app: u32, from: Load) -> Self {
        Self {
            app,
            format: state.format(),
            name: uuid::Uuid::new_v4().simple().to_string(),
            from,
        }
    }

    /// The name of the file, never used before.
    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    /// Write the file. For a thread of its own: it takes a second or two.
    pub(crate) fn build(self, table: TableWriter) -> RustvelloResult<(NewFile, Shipment)> {
        match self.from {
            Load::Live(runs) => {
                let new = write(&self.name, self.format, runs, table)?;
                Ok((new.file, Shipment::new(self.app, new.row, new.runs)))
            }
            Load::Files(sources, files) => {
                let new = compact(&self.name, self.format, sources, &*files, table)?;
                let shipment = Shipment::of_files(self.app, new.row, new.gone, new.origins);
                Ok((new.file, shipment))
            }
        }
    }
}

enum Looked {
    More,
    End,
    Enough,
}

impl Planner {
    pub(crate) fn new(settings: ColdSettings) -> Self {
        Self {
            settings,
            files: None,
            app: 0,
            looks: BTreeMap::new(),
            taking: None,
            shipping: false,
            rest_until: i64::MIN,
        }
    }

    /// One that also puts files together when there are many.
    pub(crate) fn with_files(settings: ColdSettings, files: Arc<dyn Files>) -> Self {
        Self {
            files: Some(files),
            ..Self::new(settings)
        }
    }

    /// The last [`Step::Ready`] is over, whether its file is in use or not.
    pub(crate) fn done(&mut self) {
        self.shipping = false;
    }

    /// `now`: wall time. Takes about two milliseconds at most.
    pub(crate) fn step(&mut self, state: &State, now: i64) -> Step {
        if self.shipping {
            return Step::Idle;
        }
        if state.apps().any(|app| app.index().cold.open > 0) {
            return Step::Close;
        }
        if self.taking.is_some() {
            return self.take(state);
        }
        if now < self.rest_until {
            return Step::Idle;
        }
        let next = state.apps().find(|app| app.no >= self.app);
        let Some(app) = next else {
            self.app = 0;
            self.rest_until = now.saturating_add(REST);
            return self.put_together(state).map_or(Step::Idle, Step::Ready);
        };
        self.app = app.no;
        match self.look(app, now) {
            Looked::More => {}
            Looked::End => self.app = app.no.saturating_add(1),
            Looked::Enough => {
                self.taking = self.looks.remove(&app.no).map(|look| Taking {
                    app: app.no,
                    runs: Vec::with_capacity(look.ids.len()),
                    ids: look.ids.into_iter(),
                });
                self.app = app.no.saturating_add(1);
            }
        }
        Step::More
    }

    fn look(&mut self, app: &App, now: i64) -> Looked {
        let settings = &self.settings;
        let pause = i64::try_from(settings.after.as_micros()).unwrap_or(i64::MAX);
        let look = self.looks.entry(app.no).or_insert_with(|| Look {
            began: now,
            after: None,
            ids: Vec::new(),
            bytes: 0,
        });
        let mut left = WORK;
        let mut enough = false;
        let from = look.after.clone();
        for (since, id) in oldest(app, from.as_ref(), now.saturating_sub(pause)) {
            if left == 0 {
                return Looked::More;
            }
            left -= 1;
            look.after = Some((since, id.clone()));
            if let Some(rows) = leaving(app, &id) {
                left = left.saturating_sub(READ);
                look.bytes += rows.bytes.len();
                look.ids.push(id);
                enough = look.ids.len() >= settings.max_runs || look.bytes >= settings.max_bytes;
                if enough {
                    break;
                }
            }
        }
        if enough || look.ids.len() >= settings.min_runs || look.bytes >= settings.min_bytes {
            return Looked::Enough;
        }
        // Runs that somebody needed are looked at again after a while.
        if now.saturating_sub(look.began) > pause.max(REST) {
            self.looks.remove(&app.no);
        }
        Looked::End
    }

    /// Files of one app that are worth to become one.
    fn put_together(&mut self, state: &State) -> Option<Plan> {
        let files = self.files.as_ref()?;
        let (app, sources) = state.apps().find_map(|app| {
            let sources = candidates(app, &self.settings)?;
            Some((app.no, sources))
        })?;
        self.shipping = true;
        let load = Load::Files(sources, Arc::clone(files));
        Some(Plan::new(state, app, load))
    }

    /// Copy the rows of the chosen runs.
    fn take(&mut self, state: &State) -> Step {
        let Some(mut taking) = self.taking.take() else {
            return Step::More;
        };
        let Some(app) = state.app(taking.app) else {
            return Step::More;
        };
        for _ in 0..WORK / READ {
            let Some(id) = taking.ids.next() else {
                if taking.runs.is_empty() {
                    return Step::More;
                }
                self.shipping = true;
                let load = Load::Live(taking.runs);
                return Step::Ready(Plan::new(state, taking.app, load));
            };
            if let Some(rows) = leaving(app, &id) {
                let rows = rows.bytes;
                taking.runs.push(Taken { id, rows });
            }
        }
        self.taking = Some(taking);
        Step::More
    }
}

/// Runs that ended up to `until`, over all tasks, the oldest first.
fn oldest<'a>(
    app: &'a App,
    after: Option<&(i64, Id)>,
    until: i64,
) -> impl Iterator<Item = (i64, Id)> + 'a {
    let base = &app.index().base;
    let mut lists = Vec::new();
    let mut heads = BinaryHeap::new();
    for &(task, status) in base.task_status.keys() {
        if !status.is_final() {
            continue;
        }
        let from = after.map_or_else(
            || Bound::Included((task, status, i64::MIN, Id::first())),
            |(since, id)| Bound::Excluded((task, status, *since, id.clone())),
        );
        let mut list = base
            .by_task
            .range((from, Bound::Unbounded))
            .take_while(move |key| (key.0, key.1) == (task, status) && key.2 <= until);
        if let Some(first) = list.next() {
            heads.push(Reverse((first.2, &first.3, lists.len())));
            lists.push(list);
        }
    }
    std::iter::from_fn(move || {
        let Reverse((since, id, n)) = heads.pop()?;
        if let Some(next) = lists[n].next() {
            heads.push(Reverse((next.2, &next.3, n)));
        }
        Some((since, id.clone()))
    })
}
