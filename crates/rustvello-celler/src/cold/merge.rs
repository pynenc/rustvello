//! Lists that go over live rows and files at once.
//!
//! The state thread takes the live part of a slice and the [`ColdView`]; the
//! files are read afterwards. Both are of one position, so a run is in one of
//! them. A slice ends at a key and the next one goes on behind it: a run that
//! leaves memory between two slices is not seen twice.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::iter::Peekable;

use bytes::Bytes;
use rustvello_core::error::RustvelloResult;

use super::keys::{self, section};
use super::{from_log, ColdView, Part, Seen};
use crate::body::Files;
use crate::id::{Id, Sym};
use crate::row::{read_row, Row};
use crate::rows::cold::ColdFile;
use crate::rows::{Hist, St};
use crate::state::Unreadable;

/// When a run was submitted, and its id: the order of the lists of runs. The newest
/// comes first, so they are read downwards.
pub(crate) type Submit = (i64, Id);

pub(crate) type Items<'a, K, V> = Box<dyn Iterator<Item = RustvelloResult<(K, V)>> + 'a>;
type Open<'a, K, V> = Box<dyn FnOnce() -> RustvelloResult<Option<Items<'a, K, V>>> + 'a>;

/// A sorted part of a list, opened when the list gets to it.
pub(crate) struct Source<'a, K, V> {
    /// No key of it is smaller. `None`: not known.
    pub(crate) floor: Option<K>,
    pub(crate) open: Open<'a, K, V>,
}

enum Stream<'a, K, V> {
    Closed(Open<'a, K, V>),
    /// The value of its first key, and what comes after.
    Open(V, Items<'a, K, V>),
    Ended,
}

/// The entries of all parts in the order of their keys.
pub(crate) struct Merge<'a, K, V> {
    live: Peekable<std::vec::IntoIter<(K, V)>>,
    heads: BinaryHeap<Reverse<(Option<K>, usize)>>,
    streams: Vec<Stream<'a, K, V>>,
}

impl<'a, K: Ord + Clone, V> Merge<'a, K, V> {
    /// `live` is sorted and holds as many entries as anybody will ask for.
    pub(crate) fn new(live: Vec<(K, V)>, sources: Vec<Source<'a, K, V>>) -> Self {
        let mut heads = BinaryHeap::with_capacity(sources.len());
        let mut streams = Vec::with_capacity(sources.len());
        for source in sources {
            heads.push(Reverse((source.floor, streams.len())));
            streams.push(Stream::Closed(source.open));
        }
        Self {
            live: live.into_iter().peekable(),
            heads,
            streams,
        }
    }

    fn step(&mut self) -> RustvelloResult<Option<(K, V)>> {
        loop {
            let Some(Reverse((head, _))) = self.heads.peek() else {
                return Ok(self.live.next());
            };
            if let (Some((key, _)), Some(head)) = (self.live.peek(), head) {
                if key <= head {
                    return Ok(self.live.next());
                }
            }
            let Some(Reverse((head, n))) = self.heads.pop() else {
                continue;
            };
            match std::mem::replace(&mut self.streams[n], Stream::Ended) {
                Stream::Closed(open) => {
                    if let Some(items) = open()? {
                        self.advance(n, items)?;
                    }
                }
                Stream::Open(value, items) => {
                    self.advance(n, items)?;
                    if let Some(key) = head {
                        return Ok(Some((key, value)));
                    }
                }
                Stream::Ended => {}
            }
        }
    }

    fn advance(&mut self, n: usize, mut items: Items<'a, K, V>) -> RustvelloResult<()> {
        if let Some(item) = items.next() {
            let (key, value) = item?;
            self.heads.push(Reverse((Some(key), n)));
            self.streams[n] = Stream::Open(value, items);
        }
        Ok(())
    }
}

impl<K: Ord + Clone, V> Iterator for Merge<'_, K, V> {
    type Item = RustvelloResult<(K, V)>;
    fn next(&mut self) -> Option<Self::Item> {
        let step = self.step();
        if step.is_err() {
            self.heads.clear();
            self.live = Vec::new().into_iter().peekable();
        }
        step.transpose()
    }
}

/// A slice of a list.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Page<K, V> {
    pub(crate) items: Vec<(K, V)>,
    /// Entries passed over before the first item.
    pub(crate) skipped: usize,
    /// There is more after this key.
    pub(crate) more_after: Option<K>,
}

/// Cut a slice out of a list: pass over `skip` entries, then take up to entry
/// number `want`.
pub(crate) fn page<K: Clone, V>(
    list: impl Iterator<Item = RustvelloResult<(K, V)>>,
    skip: usize,
    want: usize,
) -> RustvelloResult<Page<K, V>> {
    let mut page = Page {
        items: Vec::new(),
        skipped: 0,
        more_after: None,
    };
    let mut last = None;
    for (n, entry) in list.enumerate() {
        let (key, value) = entry?;
        if n == want {
            page.more_after = last;
            break;
        }
        last = Some(key.clone());
        if n < skip {
            page.skipped += 1;
        } else {
            page.items.push((key, value));
        }
    }
    Ok(page)
}

/// A list of runs, the newest first: one prefix of one section.
#[derive(Debug, Clone)]
pub(crate) struct List {
    section: u8,
    /// The part of a run that puts it in the list.
    part: Part,
    prefix: Vec<u8>,
}

/// Place in the list, number of the run in its file, what the file keeps with it
/// ([`row_in`]).
type Entries<K> = Box<dyn Iterator<Item = RustvelloResult<(K, u32, Bytes)>>>;

impl List {
    /// Runs whose status names a call ([`crate::rows::CallKey::short`]).
    pub(crate) fn call(call: u64) -> Self {
        Self {
            part: Part::Control,
            ..Self::new(section::CALLS, &call.to_be_bytes())
        }
    }

    /// Two lists with all runs that have the rows of a call, among others.
    pub(crate) fn with_call(call: u64) -> [Self; 2] {
        [section::CALLS, section::USES].map(|section| Self::new(section, &call.to_be_bytes()))
    }

    pub(crate) fn flow(flow: &Id) -> Self {
        Self::new(section::FLOWS, &flow.short().to_be_bytes())
    }

    pub(crate) fn parent(parent: &Id) -> Self {
        Self::new(section::PARENTS, &keys::short_text(parent))
    }

    pub(crate) fn worker(worker: &Id) -> Self {
        Self::new(section::WORKERS, &keys::short_text(worker))
    }

    /// Workflow runs of a type by [`crate::rows::FlowRun::started`], with their rows.
    pub(crate) fn kind(kind: Sym) -> Self {
        Self::new(section::TYPES, &kind.0.to_be_bytes())
    }

    fn new(section: u8, prefix: &[u8]) -> Self {
        Self {
            section,
            part: Part::State,
            prefix: prefix.to_vec(),
        }
    }

    /// The runs of one file that count, before `before`; `None` when it has none for
    /// sure.
    pub(crate) fn entries(
        &self,
        seen: &Seen,
        files: &dyn Files,
        before: Option<&Submit>,
    ) -> RustvelloResult<Option<Entries<Submit>>> {
        let has = keys::has(self.section, &self.prefix);
        if !seen.filters(files)?.may_have(section::HAS, &has) {
            return Ok(None);
        }
        let table = seen.table(files)?;
        let to = end_before(seen.file.uuids, &self.prefix, before);
        let pairs = table.range_back(self.section, &self.prefix, &to);
        Ok(Some(visible(
            seen,
            self.part,
            pairs,
            submit_of(self.prefix.len(), seen.file.uuids),
        )))
    }

    /// The parts of this list before `before`, downwards.
    pub(crate) fn sources_down<'a>(
        &'a self,
        view: &'a ColdView,
        files: &'a dyn Files,
        before: Option<&'a Submit>,
    ) -> Vec<Source<'a, Reverse<Submit>, Bytes>> {
        view.seen()
            .filter(|seen| reaches(&seen.file, before))
            .map(|seen| Source {
                floor: newest(&seen.file, before),
                open: Box::new(move || {
                    let entries = self.entries(&seen, files, before)?;
                    Ok(entries.map(|entries| -> Items<'a, _, _> {
                        let rest = |(at, _, rest)| (Reverse(at), rest);
                        Box::new(entries.map(move |entry| entry.map(rest)))
                    }))
                }),
            })
            .collect()
    }

    /// How many runs of the files are in the list.
    pub(crate) fn count(&self, view: &ColdView, files: &dyn Files) -> RustvelloResult<usize> {
        let mut total = 0;
        for seen in view.seen() {
            if seen.is_whole(self.part) {
                let n = seen
                    .table(files)?
                    .count(self.section, &self.prefix, &keys::end_of(&self.prefix))
                    .map_err(|error| from_log(&seen.file.name, error))?;
                total += n as usize;
            } else if let Some(entries) = self.entries(&seen, files, None)? {
                for entry in entries {
                    entry?;
                    total += 1;
                }
            }
        }
        Ok(total)
    }

    /// Whether any run of the files is in the list.
    pub(crate) fn any(&self, view: &ColdView, files: &dyn Files) -> RustvelloResult<bool> {
        for seen in view.seen() {
            if let Some(mut entries) = self.entries(&seen, files, None)? {
                if let Some(entry) = entries.next() {
                    entry?;
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}

/// The row in a value of a list. The number of its shape stands before it.
pub(crate) fn row_in<R: Row>(value: &[u8]) -> Result<R, Unreadable> {
    let (number, row) = value.split_first().ok_or(Unreadable::Cut)?;
    read_row(*number, row)
}

/// Where a walk downwards from `before` begins: the first key that it does not get.
fn end_before(uuids: bool, prefix: &[u8], before: Option<&Submit>) -> Vec<u8> {
    before.map_or_else(
        || keys::end_of(prefix),
        |(at, id)| keys::from(uuids, &[prefix, &keys::time(*at)].concat(), id),
    )
}

/// Reads the end of a key behind a prefix of this length.
fn submit_of(prefix: usize, uuids: bool) -> impl Fn(&[u8]) -> Option<Submit> {
    move |key| {
        let (at, id) = keys::take_time(key.get(prefix..)?)?;
        Some((at, keys::take_id(uuids, id)?))
    }
}

/// Whether a file can have a run before `before`.
fn reaches(file: &ColdFile, before: Option<&Submit>) -> bool {
    before.is_none_or(|before| file.created.0 <= before.0)
}

/// No run of the file comes before this one in a list that begins at `before`.
fn newest(file: &ColdFile, before: Option<&Submit>) -> Option<Reverse<Submit>> {
    let behind = (file.created.1.checked_add(1)?, Id::first());
    Some(Reverse(match before {
        Some(before) => behind.min(before.clone()),
        None => behind,
    }))
}

/// The pairs of a list whose run still counts: what `key_of` reads from the key,
/// the number of the run, and the rest of the value.
fn visible<K: 'static>(
    seen: &Seen,
    part: Part,
    pairs: rustvello_celler_log::table::Pairs,
    key_of: impl Fn(&[u8]) -> Option<K> + 'static,
) -> Entries<K> {
    let seen = seen.clone();
    Box::new(pairs.filter_map(move |pair| {
        let (key, value) = match pair {
            Ok(pair) => pair,
            Err(error) => return Some(Err(from_log(&seen.file.name, error))),
        };
        let Some(n) = keys::number(&value) else {
            return Some(Err(seen.damaged("a number is cut")));
        };
        if !seen.shows(part, n) {
            return None;
        }
        Some(
            key_of(&key)
                .map(|key| (key, n, value.slice(4..)))
                .ok_or_else(|| seen.damaged("the key of a list is cut")),
        )
    }))
}

/// The parts of the list of runs with a task and a status, the newest first, before
/// `before`. `pairs`: only these. All of them are one list, so a page of it opens only
/// the files that have a run in it.
pub(crate) fn by_submit<'a>(
    view: &'a ColdView,
    files: &'a dyn Files,
    pairs: Option<&[(Sym, St)]>,
    before: Option<&'a Submit>,
) -> Vec<Source<'a, Reverse<Submit>, (Sym, St)>> {
    let mut sources = Vec::new();
    for seen in view.seen().filter(|seen| reaches(&seen.file, before)) {
        for &(task, status, _) in &seen.file.counts {
            if pairs.is_some_and(|pairs| !pairs.contains(&(task, status))) {
                continue;
            }
            let seen = seen.clone();
            sources.push(Source {
                floor: newest(&seen.file, before),
                open: Box::new(move || {
                    let uuids = seen.file.uuids;
                    let mut prefix = task.0.to_be_bytes().to_vec();
                    prefix.push(status.0);
                    let to = end_before(uuids, &prefix, before);
                    let pairs = seen.table(files)?.range_back(section::TASKS, &prefix, &to);
                    let key_of = submit_of(prefix.len(), uuids);
                    let entries = visible(&seen, Part::Control, pairs, key_of);
                    let of = move |(at, _, _)| (Reverse(at), (task, status));
                    let items: Items<'a, _, _> = Box::new(entries.map(move |entry| entry.map(of)));
                    Ok(Some(items))
                }),
            });
        }
    }
    sources
}

/// The parts of the list of runs by the begin of their retention, up to and with
/// `until`.
pub(crate) fn by_purge<'a>(
    view: &'a ColdView,
    files: &'a dyn Files,
    until: i64,
) -> Vec<Source<'a, (i64, Id), ()>> {
    view.seen()
        .filter_map(|seen| {
            let first = seen.file.purge_from.filter(|first| *first <= until)?;
            let open: Open<'a, _, _> = Box::new(move || {
                let uuids = seen.file.uuids;
                let mut to = Vec::with_capacity(9);
                keys::put_time(&mut to, until);
                let to = keys::end_of(&to);
                let pairs = seen.table(files)?.range(section::PURGES, &[], &to);
                let entries = visible(&seen, Part::Control, pairs, move |key| {
                    let (at, id) = keys::take_time(key)?;
                    Some((at, keys::take_id(uuids, id)?))
                });
                let items: Items<'a, _, _> =
                    Box::new(entries.map(|entry| entry.map(|(key, _, _)| (key, ()))));
                Ok(Some(items))
            });
            Some(Source {
                floor: Some((first, Id::first())),
                open,
            })
        })
        .collect()
}

/// Time of a history entry, its number, its run.
pub(crate) type Moment = (i64, u64, Id);

/// The key of a moment without its run.
fn moment(prefix: &[u8], (at, seq, _): &Moment) -> Vec<u8> {
    [prefix, &keys::time(*at), &seq.to_be_bytes()].concat()
}

/// History entries of one file that count, between two keys.
fn moments(
    seen: &Seen,
    pairs: rustvello_celler_log::table::Pairs,
    prefix: usize,
) -> impl Iterator<Item = RustvelloResult<(Moment, Option<Hist>)>> {
    let uuids = seen.file.uuids;
    let entries = visible(seen, Part::State, pairs, move |key| {
        let (at, rest) = keys::take_time(key.get(prefix..)?)?;
        let (seq, id) = rest.split_first_chunk()?;
        Some((at, u64::from_be_bytes(*seq), keys::take_id(uuids, id)?))
    });
    let seen = seen.clone();
    entries.map(move |entry| {
        let (key, _, row) = entry?;
        let row = row_in(&row).map_err(|error| seen.damaged(error))?;
        Ok((key, Some(row)))
    })
}

/// The files with history entries from `start` to `end`, and the range of each.
fn with_history(
    view: &ColdView,
    start: i64,
    end: i64,
) -> impl Iterator<Item = (Seen, (i64, i64))> + '_ {
    view.seen().filter_map(move |seen| {
        let range = seen.file.history?;
        (range.1 >= start && range.0 <= end).then_some((seen, range))
    })
}

/// The parts of the history of all runs from `start` to `end`, both included,
/// behind `after`.
pub(crate) fn by_time<'a>(
    view: &'a ColdView,
    files: &'a dyn Files,
    (start, end): (i64, i64),
    after: Option<&'a Moment>,
) -> Vec<Source<'a, Moment, Option<Hist>>> {
    let start = after.map_or(start, |after| after.0.max(start));
    with_history(view, start, end)
        .map(|(seen, (first, _))| Source {
            floor: Some((first.max(start), 0, Id::first())),
            open: Box::new(move || {
                let from = after.map_or_else(
                    || keys::time(start).to_vec(),
                    |after| keys::after(seen.file.uuids, &moment(&[], after), &after.2),
                );
                let to = keys::end_of(&keys::time(end));
                let pairs = seen.table(files)?.range(section::HISTORY, &from, &to);
                let items: Items<'a, _, _> = Box::new(moments(&seen, pairs, 0));
                Ok(Some(items))
            }),
        })
        .collect()
}

/// The same downwards, before `before`.
pub(crate) fn by_time_down<'a>(
    view: &'a ColdView,
    files: &'a dyn Files,
    (start, end): (i64, i64),
    before: Option<&'a Moment>,
) -> Vec<Source<'a, Reverse<Moment>, Option<Hist>>> {
    let end = before.map_or(end, |before| before.0.min(end));
    let before = before.filter(|before| before.0 <= end);
    with_history(view, start, end)
        .map(|(seen, (_, last))| Source {
            floor: last_moment(last.min(end), before),
            open: Box::new(move || {
                let from = keys::time(start);
                let to = before.map_or_else(
                    || keys::end_of(&keys::time(end)),
                    |before| keys::from(seen.file.uuids, &moment(&[], before), &before.2),
                );
                let pairs = seen.table(files)?.range_back(section::HISTORY, &from, &to);
                Ok(Some(down(moments(&seen, pairs, 0))))
            }),
        })
        .collect()
}

/// When a worker began to run what: the parts before `before`, downwards.
pub(crate) fn by_attempt<'a>(
    view: &'a ColdView,
    files: &'a dyn Files,
    worker: &Id,
    before: Option<&'a Moment>,
) -> Vec<Source<'a, Reverse<Moment>, Option<Hist>>> {
    let prefix = keys::short_text(worker);
    let end = before.map_or(i64::MAX, |before| before.0);
    with_history(view, i64::MIN, end)
        .map(|(seen, (_, last))| Source {
            floor: last_moment(last.min(end), before),
            open: Box::new(move || {
                let has = keys::has(section::ATTEMPTS, &prefix);
                if !seen.filters(files)?.may_have(section::HAS, &has) {
                    return Ok(None);
                }
                let table = seen.table(files)?;
                let to = before.map_or_else(
                    || keys::end_of(&prefix),
                    |before| keys::from(seen.file.uuids, &moment(&prefix, before), &before.2),
                );
                let pairs = table.range_back(section::ATTEMPTS, &prefix, &to);
                Ok(Some(down(moments(&seen, pairs, prefix.len()))))
            }),
        })
        .collect()
}

/// No entry up to this time comes before this one in a walk down from `before`.
fn last_moment(last: i64, before: Option<&Moment>) -> Option<Reverse<Moment>> {
    let behind = (last.checked_add(1)?, 0, Id::first());
    Some(Reverse(match before {
        Some(before) => behind.min(before.clone()),
        None => behind,
    }))
}

fn down<'a>(
    entries: impl Iterator<Item = RustvelloResult<(Moment, Option<Hist>)>> + 'a,
) -> Items<'a, Reverse<Moment>, Option<Hist>> {
    Box::new(entries.map(|entry| entry.map(|(key, row)| (Reverse(key), row))))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source(floor: Option<u32>, keys: &'static [u32]) -> Source<'static, u32, u32> {
        Source {
            floor,
            open: Box::new(move || {
                let items: Items<'static, _, _> = Box::new(keys.iter().map(|key| Ok((*key, 1))));
                Ok(Some(items))
            }),
        }
    }

    #[test]
    fn parts_come_in_the_order_of_their_keys() {
        let live = vec![(1, 0), (5, 0), (9, 0)];
        let sources = vec![
            source(None, &[4, 6]),
            source(Some(2), &[7, 8]),
            source(Some(5), &[]),
            source(Some(10), &[10, 12]),
        ];
        let all: Vec<u32> = Merge::new(live, sources)
            .map(|entry| entry.unwrap().0)
            .collect();
        assert_eq!(all, [1, 4, 5, 6, 7, 8, 9, 10, 12]);
    }

    #[test]
    fn a_part_behind_the_slice_is_not_opened() {
        let never = Source {
            floor: Some(50),
            open: Box::new(|| panic!("nobody asked for it")),
        };
        let page = page(Merge::new(vec![(1, 0), (2, 0), (3, 0)], vec![never]), 1, 2).unwrap();
        assert_eq!(page.items, [(2, 0)]);
        assert_eq!((page.skipped, page.more_after), (1, Some(2)));
    }

    #[test]
    fn an_error_ends_the_list() {
        let failing: Source<'_, u32, u32> = Source {
            floor: None,
            open: Box::new(|| Err(super::super::damaged("x", "cut"))),
        };
        let mut merge = Merge::new(vec![(1, 0)], vec![failing]);
        assert!(merge.next().unwrap().is_err());
        assert!(merge.next().is_none());
    }
}
