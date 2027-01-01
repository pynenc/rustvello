//! What a refuge knows of its folder: the names and files as its callers see
//! them, and which of that the disk does not surely have.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;

use super::extents::Extents;
use super::helpers::Ticket;
use super::journal::{encode, Item, Journal, Line, Record, LAYOUT};
use super::{Ground, STAGE};
use crate::disk::{DiskFile, DiskLock};
use crate::error::{LogError, LogResult};

/// Work for one file. It is done in order.
pub(super) enum Work {
    Write {
        at: u64,
        bytes: Bytes,
        /// The bytes come right behind the end of the file.
        append: bool,
    },
    Sync,
}

pub(super) struct Op {
    pub era: u64,
    /// The change it belongs to; a sync covers all up to it.
    pub seq: u64,
    pub work: Work,
    /// Who waits for it. It is answered while the state is locked.
    pub ticket: Option<Arc<Ticket<LogResult<()>>>>,
}

/// A file, with or without a name.
#[derive(Default)]
pub(super) struct Node {
    pub name: Option<String>,
    /// The names it may have on the disk; the first that is there is the one.
    pub real: Vec<String>,
    pub handle: Option<Arc<dyn DiskFile>>,
    /// How many hold it open.
    pub users: usize,
    /// The disk may have no such file: it is so many zeros and what is in
    /// `extents`. Until its bytes are flushed, and the folder after it was made.
    pub fresh: Option<u64>,
    /// Its bytes up to this change are flushed, and its name is not yet.
    pub flushed: Option<u64>,
    /// It was made or got another name with this change, and the folder was not
    /// flushed since. Until then the disk can go back to the name before. The
    /// highest number while the disk is at it.
    pub unsettled: Option<u64>,
    /// As its users see it; `None` until it is opened.
    pub len: Option<u64>,
    /// How long it is on the disk at least.
    pub real_len: u64,
    /// What the disk does not surely have.
    pub extents: Extents,
    /// The journal knows its number.
    pub told: bool,
    /// It was written longer: one of the files that are written in bulk.
    pub grows: bool,
    pub lane: VecDeque<Op>,
    /// A helper works on the lane.
    pub running: bool,
}

pub(super) struct Root {
    pub path: PathBuf,
    /// From a file in the folder: another folder at the same place has another.
    pub id: [u8; 16],
    pub journal: Option<PathBuf>,
    /// Its files are known. Before, there is nothing to take to memory.
    pub ready: bool,
}

pub(super) struct Held {
    pub _lock: Box<dyn DiskLock>,
    /// Somebody outside holds it.
    pub handed: bool,
}

/// What one round of catching up brings to the disk.
#[derive(Debug, Default, Clone)]
pub(super) struct Plan {
    /// All changes up to this one.
    pub seq: u64,
    pub items: Vec<Item>,
    /// Names that have to go.
    pub gone: Vec<String>,
}

impl Plan {
    pub fn moves_names(&self) -> bool {
        !self.gone.is_empty() || self.items.iter().any(|item| item.stage.is_some())
    }

    /// From the records beside the store. `None`: they are not whole.
    pub fn read(lines: Vec<Line>) -> Option<Self> {
        let mut plan = Self::default();
        for Line { seq, record } in lines {
            plan.seq = seq;
            match record {
                Record::Item(item) => plan.items.push(item),
                Record::Write { node, at, bytes } => {
                    let item = plan.items.last_mut().filter(|item| item.node == node)?;
                    item.writes.push((at, bytes));
                }
                Record::Remove { name } => plan.gone.push(name),
                Record::End => return Some(plan),
                _ => {}
            }
        }
        None
    }
}

pub(super) struct State {
    pub ground: Ground,
    pub why: String,
    pub since: Option<Instant>,
    pub times: u64,
    pub last_flush: Duration,
    pub worst_flush: Duration,
    pub found: bool,
    pub folder: Option<Root>,
    /// The number of the last change.
    pub seq: u64,
    pub next_node: u64,
    /// Goes up when the ground changes: work of an earlier era is not begun, and
    /// its end changes nothing.
    pub era: u64,
    /// Goes up when files get other names on the disk.
    pub moves: u64,
    pub nodes: BTreeMap<u64, Node>,
    pub names: BTreeMap<String, u64>,
    /// Names that changed since the folder was flushed, and the change.
    pub touched: BTreeMap<String, u64>,
    /// Bytes of the extents of files with a name.
    pub live: u64,
    pub journal: Option<Journal>,
    pub max_bytes: u64,
    pub locks: BTreeMap<PathBuf, Held>,
    /// Work in the lanes.
    pub queued: usize,
    /// Calls that change something and are at the disk now.
    pub running: usize,
    /// Changes wait for the last round of catching up.
    pub paused: bool,
    /// After a pause in vain: not again before this, so that work goes on.
    pub next_pause: Option<Instant>,
    /// A round that has begun to change files, and whether it is at the names.
    /// It has to be done to its end before anything else.
    pub unfinished: Option<(Arc<Plan>, bool)>,
    /// The records of a finished round are still beside the store.
    pub leftover: bool,
    /// The last round that is done, 0 for none. The journal begins after it and has
    /// the names that files got there; its records may still be on the disk.
    pub behind: u64,
    /// A flush of the folder failed. The system may show names that never come
    /// to the disk, whatever a later flush says.
    pub names_in_doubt: bool,
    /// The disk was full in a call of the way back.
    pub no_room: bool,
    pub attempting: bool,
    pub prober: bool,
    pub closing: bool,
    /// Nobody waits longer than until then for the disk or for a journal.
    pub ends: Option<Instant>,
}

impl State {
    pub fn new(max_bytes: u64) -> Self {
        Self {
            ground: Ground::Disk,
            why: String::new(),
            since: None,
            times: 0,
            last_flush: Duration::ZERO,
            worst_flush: Duration::ZERO,
            found: false,
            folder: None,
            seq: 0,
            next_node: 1,
            era: 1,
            moves: 0,
            nodes: BTreeMap::new(),
            names: BTreeMap::new(),
            touched: BTreeMap::new(),
            live: 0,
            journal: None,
            max_bytes,
            locks: BTreeMap::new(),
            queued: 0,
            running: 0,
            paused: false,
            next_pause: None,
            unfinished: None,
            leftover: false,
            behind: 0,
            names_in_doubt: false,
            no_room: false,
            attempting: false,
            prober: false,
            closing: false,
            ends: None,
        }
    }

    /// Forgets the folder. Files that somebody still reads stay without a name.
    pub fn reset(&mut self) {
        self.era += 1;
        self.folder = None;
        self.names.clear();
        self.touched.clear();
        self.live = 0;
        self.journal = None;
        self.unfinished = None;
        self.leftover = false;
        self.behind = 0;
        self.names_in_doubt = false;
        self.paused = false;
        self.next_pause = None;
        self.nodes.retain(|_, node| node.users > 0);
        for node in self.nodes.values_mut() {
            node.name = None;
        }
    }

    pub fn tick(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    pub fn new_node(&mut self) -> u64 {
        self.next_node += 1;
        self.next_node - 1
    }

    /// What only the memory has.
    pub fn bytes(&self) -> u64 {
        match (&self.journal, self.ground) {
            (_, Ground::Disk) => 0,
            (Some(journal), _) => journal.size(),
            (None, _) => self.live,
        }
    }

    /// The disk has everything.
    pub fn is_clean(&self) -> bool {
        self.touched.is_empty()
            && self.unfinished.is_none()
            && self.names.values().all(|id| {
                let node = self.nodes.get(id);
                node.is_none_or(|node| node.fresh.is_none() && node.extents.is_empty())
            })
    }

    /// Locks that nobody holds any more go when no call can still change a file.
    pub fn release(&mut self) {
        if self.queued > 0 || self.running > 0 || self.attempting {
            return;
        }
        if self.closing {
            self.locks.clear();
        } else if self.ground == Ground::Disk {
            self.locks.retain(|_, held| held.handed);
        }
    }

    // ---- files and names ----

    pub fn put(&mut self, id: u64, at: u64, bytes: Bytes, seq: u64) {
        let Some(node) = self.nodes.get_mut(&id) else {
            return;
        };
        let before = node.extents.cost();
        let end = at + bytes.len() as u64;
        node.extents.put(at, bytes, seq);
        node.len = Some(node.len.unwrap_or_default().max(end));
        if node.name.is_some() {
            self.live = self.live + node.extents.cost() - before;
        }
    }

    pub fn forget(&mut self, id: u64, which: impl FnOnce(&mut Extents)) {
        if let Some(node) = self.nodes.get_mut(&id) {
            let before = node.extents.cost();
            which(&mut node.extents);
            if node.name.is_some() {
                self.live -= before - node.extents.cost();
            }
        }
    }

    /// The bytes of a file up to this change are flushed. They can be forgotten
    /// when the disk has a name for them too.
    pub fn bytes_flushed(&mut self, id: u64, seq: u64) {
        let Some(node) = self.nodes.get_mut(&id) else {
            return;
        };
        if node.fresh.is_some() && node.unsettled.is_some() {
            node.flushed = Some(seq);
            return;
        }
        node.fresh = None;
        self.forget(id, |extents| extents.forget_to(seq));
    }

    /// The folder was flushed after this change.
    pub fn names_flushed(&mut self, seq: u64) {
        self.touched.retain(|_, change| *change > seq);
        let mut whole = Vec::new();
        for (&id, node) in &mut self.nodes {
            if node.unsettled.is_none_or(|change| change > seq) {
                continue;
            }
            node.unsettled = None;
            node.real = node.name.iter().cloned().collect();
            whole.extend(node.flushed.take().map(|flushed| (id, flushed)));
        }
        for (id, flushed) in whole {
            self.bytes_flushed(id, flushed);
            self.tidy(id);
        }
    }

    /// Whether the disk can still show another file of ours under this name. Who
    /// takes the name before the folder is flushed could take that file away.
    pub fn may_come_back(&self, name: &str) -> bool {
        self.ground == Ground::Disk
            && self.nodes.values().any(|node| {
                node.unsettled.is_some()
                    && node.fresh.is_none()
                    && node.name.as_deref() != Some(name)
                    && node.real.iter().any(|real| real == name)
            })
    }

    pub fn touch(&mut self, name: &str) {
        let seq = self.tick();
        self.touched.insert(name.to_owned(), seq);
    }

    pub fn set_name(&mut self, id: u64, name: &str) {
        self.touch(name);
        // Its name before goes with it: else who gets that name takes this one away.
        let before = self.nodes.get(&id).and_then(|node| node.name.clone());
        if let Some(before) = before.filter(|before| self.names.get(before) == Some(&id)) {
            self.names.remove(&before);
        }
        let before = self.names.insert(name.to_owned(), id);
        if let Some(old) = before.filter(|old| *old != id) {
            self.unname(old);
        }
        if let Some(node) = self.nodes.get_mut(&id) {
            if node.name.is_none() {
                self.live += node.extents.cost();
            }
            node.name = Some(name.to_owned());
        }
    }

    fn unname(&mut self, id: u64) {
        if let Some(node) = self.nodes.get_mut(&id) {
            if node.name.take().is_some() {
                self.live -= node.extents.cost();
            }
        }
        self.tidy(id);
    }

    pub fn rename(&mut self, id: u64, from: &str, to: &str) {
        self.names.remove(from);
        self.touch(from);
        self.set_name(id, to);
    }

    pub fn remove(&mut self, name: &str) {
        self.touch(name);
        if let Some(id) = self.names.remove(name) {
            self.unname(id);
        }
    }

    /// Closes a file that nobody uses, and forgets it when it has no name.
    pub fn tidy(&mut self, id: u64) {
        let Some(node) = self.nodes.get_mut(&id) else {
            return;
        };
        if node.users > 0 || node.running || !node.lane.is_empty() {
            return;
        }
        if node.name.is_none() {
            self.nodes.remove(&id);
        } else if self.ground != Ground::Disk || (node.fresh.is_none() && node.extents.is_empty()) {
            node.handle = None;
        }
    }

    // ---- the journal ----

    /// Writes the records into the journal. [`LogError::Full`]: nothing was
    /// written. `need`: the bytes for which there must be room; `None`: a part
    /// of something larger that had room when it began.
    pub fn note(&mut self, lines: &[Line], need: Option<u64>) -> LogResult<()> {
        let mut records = Vec::new();
        if self.journal.is_some() {
            for line in lines {
                encode(line, &mut records)?;
            }
        }
        if let Some(need) = need {
            let need = need.max(records.len() as u64);
            if self.bytes() + need > self.max_bytes && self.live < self.bytes() / 2 {
                // Most of it was written over since.
                self.renew_journal();
            }
            if self.bytes() + need > self.max_bytes {
                return Err(self.full());
            }
        }
        let Some(journal) = &mut self.journal else {
            // No flush says yes before there is one again.
            return Ok(());
        };
        let done = journal.append(&records);
        // The journal stays as it was: it has what was confirmed.
        done.map_err(|error| {
            tracing::warn!(%error, "the journal in shared memory takes no more");
            self.full()
        })
    }

    fn full(&self) -> LogError {
        let folder = self.folder.as_ref().map(|f| f.path.display().to_string());
        LogError::Full(format!(
            "{}: its disk is away and the memory for it is used up",
            folder.unwrap_or_default()
        ))
    }

    pub fn renew_journal(&mut self) {
        // While a round is under way the journal has to match its records.
        if self.attempting || self.unfinished.is_some() {
            return;
        }
        let Some(at) = self.folder.as_ref().and_then(|f| f.journal.clone()) else {
            return;
        };
        let (lines, told) = self.dump(None);
        if let Ok(journal) = Journal::make(&at, &lines) {
            self.use_journal(journal, &told);
        }
    }

    pub fn use_journal(&mut self, journal: Journal, told: &HashSet<u64>) {
        self.journal = Some(journal);
        for (id, node) in &mut self.nodes {
            node.told = told.contains(id);
        }
    }

    /// The records of a journal that says all the disk does not have, or will
    /// not have after `done`; and the files it names.
    pub fn dump(&mut self, done: Option<&Plan>) -> (Vec<Line>, HashSet<u64>) {
        // Later than every round so far.
        let seq = self.tick();
        let after = done.map_or(0, |plan| plan.seq);
        let done: HashMap<u64, &Item> = done
            .into_iter()
            .flat_map(|plan| plan.items.iter().map(|item| (item.node, item)))
            .collect();
        let touched = |name: &str| self.touched.get(name).is_some_and(|seq| *seq > after);
        let (mut files, mut named, mut writes) = (Vec::new(), Vec::new(), Vec::new());
        let mut told = HashSet::new();
        for (&id, node) in &self.nodes {
            let Some(name) = &node.name else { continue };
            let item = done.get(&id);
            let zeros = node.fresh.filter(|_| item.is_none());
            let has_name = zeros.is_some() || touched(name);
            let before = writes.len();
            writes.extend(node.extents.after(after).map(|(at, bytes, seq)| Line {
                seq,
                record: Record::Write {
                    node: id,
                    at,
                    bytes,
                },
            }));
            if !has_name && writes.len() == before {
                continue;
            }
            let real = match item {
                Some(item) => vec![item.name.clone()],
                None if zeros.is_some() => Vec::new(),
                None => node.real.clone(),
            };
            files.push((
                std::cmp::Reverse(real.len()),
                Record::File {
                    node: id,
                    real,
                    zeros,
                    len: node.len,
                },
            ));
            if has_name {
                named.push(Record::Name {
                    name: name.clone(),
                    node: id,
                });
            }
            told.insert(id);
        }
        // A file that may already have a new name claims it before the file that
        // had this name.
        files.sort_by_key(|(names, _)| *names);
        let head = Record::Head {
            layout: LAYOUT,
            folder: self
                .folder
                .as_ref()
                .map(|f| f.path.display().to_string())
                .unwrap_or_default(),
            id: self.folder.as_ref().map(|f| f.id).unwrap_or_default(),
            behind: self.behind,
        };
        let gone = self
            .touched
            .keys()
            .filter(|name| touched(name) && !self.names.contains_key(*name))
            .map(|name| Record::Remove { name: name.clone() });
        let mut lines: Vec<Line> = std::iter::once(head)
            .chain(files.into_iter().map(|(_, file)| file))
            .chain(gone)
            .chain(named)
            .map(|record| Line { seq, record })
            .collect();
        lines.append(&mut writes);
        (lines, told)
    }

    /// The files of the folder as the disk lists them, and on top of that the
    /// records of a journal. Those that `done` brought to the disk already are
    /// left out: their names cannot be done twice.
    pub fn load(&mut self, listing: &[String], done: Option<&Plan>, lines: Vec<Line>) {
        // Records with the old numbers can stay beside new ones for a while.
        let in_round = done.into_iter().flat_map(|plan| &plan.items);
        let in_round = in_round.map(|item| item.node).max();
        let in_journal = lines.iter().filter_map(|line| match &line.record {
            Record::File { node, .. } => Some(*node),
            _ => None,
        });
        let last = in_journal.max().max(in_round).unwrap_or_default();
        self.next_node = self.next_node.max(last + 1);
        // This round was done already when the journal began: it knows the files by
        // the names that they got there, and has numbers of its own for them.
        let round = done.map_or(0, |plan| plan.seq);
        let behind = match lines.first().map(|line| &line.record) {
            Some(Record::Head { behind, .. }) => *behind,
            _ => 0,
        };
        let knows = behind == round;
        // Records that are not there now can come back: nobody flushed their removal.
        self.behind = if done.is_some() { round } else { behind };
        let done = done.filter(|_| !knows);
        let mut listed = HashMap::new();
        for name in listing {
            let id = self.new_node();
            let node = Node {
                name: Some(name.clone()),
                real: vec![name.clone()],
                // Nothing is forgotten before the end.
                users: 1,
                ..Node::default()
            };
            self.nodes.insert(id, node);
            self.names.insert(name.clone(), id);
            listed.insert(name.clone(), id);
        }
        let mut made: Vec<u64> = listed.values().copied().collect();
        // The numbers in the journal and those here.
        let mut known: HashMap<u64, u64> = HashMap::new();
        let mut claimed = HashSet::new();
        for item in done.into_iter().flat_map(|plan| &plan.items) {
            if let Some(&id) = listed.get(&item.name) {
                known.insert(item.node, id);
                claimed.insert(id);
                // A later write into its middle does not say how long it is.
                if let Some(node) = self.nodes.get_mut(&id) {
                    node.len = Some(item.len);
                }
            }
        }
        let after = done.map_or(0, |plan| plan.seq);
        self.seq = self.seq.max(round);
        for Line { seq, record } in lines {
            if seq <= after {
                continue;
            }
            self.seq = self.seq.max(seq);
            match record {
                Record::File {
                    node,
                    real,
                    zeros,
                    len,
                } => {
                    let id = if let Some(&id) = known.get(&node) {
                        id
                    } else if zeros.is_some() {
                        let id = self.new_node();
                        let new = Node {
                            users: 1,
                            fresh: zeros,
                            ..Node::default()
                        };
                        self.nodes.insert(id, new);
                        made.push(id);
                        id
                    } else {
                        let mut there = real.iter().filter_map(|name| listed.get(name).copied());
                        let Some(id) = there.find(|id| !claimed.contains(id)) else {
                            tracing::error!(?real,
                                "a file is not on the disk any more; its last changes have no place");
                            continue;
                        };
                        claimed.insert(id);
                        if let Some(node) = self.nodes.get_mut(&id) {
                            // The system shows it under one of them, and the disk can
                            // still go back to an earlier one.
                            node.real = real;
                        }
                        id
                    };
                    known.insert(node, id);
                    if let Some(node) = self.nodes.get_mut(&id) {
                        node.len = len.or(node.len);
                    }
                }
                Record::Name { name, node } => match known.get(&node) {
                    Some(&id) => self.set_name(id, &name),
                    None => self.remove(&name),
                },
                Record::Rename { from, to } => {
                    if let Some(&id) = self.names.get(&from) {
                        self.rename(id, &from, &to);
                    }
                }
                Record::Remove { name } => self.remove(&name),
                Record::Write { node, at, bytes } => {
                    if let Some(&id) = known.get(&node) {
                        self.put(id, at, bytes, seq);
                    }
                }
                Record::Head { .. } | Record::Item(_) | Record::End => {}
            }
        }
        for id in made {
            if let Some(node) = self.nodes.get_mut(&id) {
                node.users -= 1;
            }
            self.tidy(id);
        }
    }

    // ---- catching up ----

    /// Everything that the disk does not surely have now.
    pub fn plan(&mut self) -> Plan {
        let mut items = Vec::new();
        let mut next = self.next_node;
        for (&id, node) in &self.nodes {
            let Some(name) = &node.name else { continue };
            let staged = node.fresh.is_some() || self.touched.contains_key(name);
            if !staged && node.extents.is_empty() {
                continue;
            }
            items.push(Item {
                node: id,
                name: name.clone(),
                from: match node.fresh {
                    Some(_) => Vec::new(),
                    None => node.real.clone(),
                },
                zeros: node.fresh,
                stage: staged.then(|| {
                    next += 1;
                    format!("{STAGE}{}", next - 1)
                }),
                len: node.len.unwrap_or_default(),
                writes: node
                    .extents
                    .after(0)
                    .map(|(at, bytes, _)| (at, bytes))
                    .collect(),
            });
        }
        self.next_node = next;
        Plan {
            seq: self.seq,
            items,
            gone: self
                .touched
                .keys()
                .filter(|name| !self.names.contains_key(*name))
                .cloned()
                .collect(),
        }
    }

    /// The same round once more, by way of other names: what it did to names so
    /// far may not be on the disk.
    pub fn renewed(&mut self, plan: &Plan, at_names: bool) -> Plan {
        let mut plan = plan.clone();
        for item in &mut plan.items {
            let Some(stage) = &mut item.stage else {
                continue;
            };
            self.next_node += 1;
            let new = format!("{STAGE}{}", self.next_node - 1);
            let old = std::mem::replace(stage, new);
            if item.zeros.is_none() {
                if at_names {
                    item.from = vec![old.clone(), item.name.clone()];
                } else {
                    // Another file can have one of the other names by now.
                    item.from.insert(0, old.clone());
                }
            }
            plan.gone.push(old);
        }
        plan
    }

    /// Renames that are at the disk now count as done, whatever becomes of them: who
    /// waits for one has no answer yet. Else a late end could take the file away that
    /// had the new name.
    pub fn end_renames(&mut self) {
        let begun = |node: &Node| node.unsettled == Some(u64::MAX);
        let nodes = self.nodes.iter().filter(|(_, node)| begun(node));
        let nodes = nodes
            .filter_map(|(&id, node)| Some((id, node.name.clone()?, node.real.last()?.clone())));
        for (id, from, to) in nodes.collect::<Vec<_>>() {
            self.rename(id, &from, &to);
            self.moves += 1;
            let seq = self.tick();
            if let Some(node) = self.nodes.get_mut(&id) {
                node.unsettled = Some(seq);
            }
        }
    }

    /// The disk has what `plan` says, under these open files.
    pub fn done(&mut self, plan: &Plan, mut files: HashMap<u64, Arc<dyn DiskFile>>) {
        for item in &plan.items {
            self.forget(item.node, |extents| extents.forget_to(plan.seq));
            if let Some(node) = self.nodes.get_mut(&item.node) {
                node.fresh = None;
                node.flushed = None;
                node.unsettled = None;
                node.real = vec![item.name.clone()];
                node.real_len = item.len;
                node.handle = files.remove(&item.node);
            }
            self.tidy(item.node);
        }
        self.touched.retain(|_, seq| *seq > plan.seq);
        self.moves += 1;
        self.unfinished = None;
        self.leftover = true;
    }

    /// The name of this path, when it is a file of the folder.
    pub fn ours(&self, path: &Path) -> Option<String> {
        let folder = self.folder.as_ref().filter(|folder| folder.ready)?;
        if path.parent() != Some(&folder.path) {
            return None;
        }
        path.file_name()?.to_str().map(str::to_owned)
    }

    pub fn is_folder(&self, path: &Path) -> bool {
        let folder = self.folder.as_ref().filter(|folder| folder.ready);
        folder.is_some_and(|folder| folder.path == path)
    }
}
