//! What stays of the past on a disk: the snapshots and the log that a restore begins
//! with. How far back that goes is a wish, `keep_hours`. The room is a limit.

use rustvello_celler_log::folder::{Kind, SnapshotNote};
use rustvello_celler_log::Reader;
use rustvello_core::error::RustvelloResult;

use crate::keeper::decider::{folder_answer, on_folder, Back};
use crate::keeper::files::StoreFiles;
use crate::keeper::load::snapshots;

/// The time that is kept is cut into so many parts, with one snapshot in each. More of
/// them take room, fewer make a restore slow and keep the log longer than asked.
const PARTS: i64 = 4;

/// How long the past is kept.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Keep {
    /// Nobody wants to go back to before this wall time.
    pub since: i64,
    /// From then to now, microseconds.
    pub micros: i64,
    /// The disk is nearly full: the oldest part goes before its time.
    pub is_tight: bool,
}

/// What goes, and what has to stay for what is left.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Past {
    /// Snapshots that go.
    pub gone: Vec<String>,
    /// The log from here on stays, whatever the newest snapshot says.
    pub log_from: u64,
    /// The oldest position that a restore can begin with, and its wall time. A file
    /// that no row has named since then is not needed. 0: the empty store.
    pub oldest: (u64, Option<i64>),
    /// So many of these moments are there beside the newest snapshot.
    pub older: usize,
}

impl Past {
    /// Up to the snapshot `newest`, which is proven.
    pub fn of(reader: &Reader, newest: &SnapshotNote, keep: Keep) -> Self {
        let mut past = Self {
            log_from: u64::MAX,
            ..Self::default()
        };
        // An empty store with the whole log is as good as a snapshot of it.
        let mut starts: Vec<(i64, Option<(String, SnapshotNote)>)> = Vec::new();
        if reader.first() <= 1 {
            starts.push((i64::MIN, None));
        }
        for (named, note) in snapshots(reader) {
            if note.end.position > newest.end.position {
                break;
            }
            if named.proven {
                starts.push((note.wall_time, Some((named.name, note))));
            } else {
                past.gone.push(named.name);
            }
        }
        let times: Vec<i64> = starts.iter().map(|(at, _)| *at).collect();
        let mut stays = stay(&times, keep.since, keep.micros / PARTS);
        let last = starts.len().saturating_sub(1);
        if keep.is_tight {
            let needs = starts.iter().map(|(_, start)| log_of(start.as_ref()));
            drop_oldest(&mut stays, &needs.collect::<Vec<u64>>(), reader.first());
        }
        let mut oldest = None;
        for (n, ((_, start), stays)) in starts.into_iter().zip(stays).enumerate() {
            if !stays {
                past.gone.extend(start.map(|(name, _)| name));
                continue;
            }
            let needs = log_of(start.as_ref());
            let note = start.map(|(_, note)| note);
            oldest.get_or_insert_with(|| {
                note.map_or((0, None), |note| (note.end.position, Some(note.wall_time)))
            });
            if n < last {
                past.older += 1;
                past.log_from = past.log_from.min(needs);
            }
        }
        past.oldest = oldest.unwrap_or_default();
        past
    }
}

/// The first log position that a restore from here reads.
fn log_of(start: Option<&(String, SnapshotNote)>) -> u64 {
    start.map_or(0, |(_, note)| note.texts.position + 1)
}

/// The oldest of the moments goes, and with it each next one that needs the same log:
/// without them no log could go. The newest always stays. `needs`: the first log position
/// that each of them reads; `first`: the first one that is there.
fn drop_oldest(stays: &mut [bool], needs: &[u64], first: u64) {
    let Some((_, older)) = stays.split_last_mut() else {
        return;
    };
    let mut gone = false;
    for (stays, needs) in older.iter_mut().zip(needs) {
        if *stays && gone && *needs > first {
            return;
        }
        gone |= std::mem::take(stays);
    }
}

/// Which of the moments with these wall times stay, oldest first: the last one from
/// before `since`, to go back to that time; after it one in each `step`; and the newest.
fn stay(times: &[i64], since: i64, step: i64) -> Vec<bool> {
    let base = times.iter().rposition(|at| *at <= since).unwrap_or(0);
    let mut last: Option<i64> = None;
    let stays = times.iter().enumerate().map(|(n, at)| {
        let is_far = last.is_none_or(|last| at.saturating_sub(last) >= step);
        let stays = n >= base && (is_far || n + 1 == times.len());
        if stays {
            last = Some(*at);
        }
        stays
    });
    stays.collect()
}

/// The last positions of the closed log files that lie before `before`, oldest first.
fn closed(reader: &Reader, before: u64) -> impl Iterator<Item = u64> {
    let files = reader.log_files().into_iter();
    files
        .map_while(move |file| Some((file.first, file.last.filter(|last| *last < before)?)))
        .filter(|(first, last)| last >= first)
        .map(|(_, last)| last)
}

/// Where the closed log files before `before` end; 0: there are none.
fn end_before(reader: &Reader, before: u64) -> u64 {
    closed(reader, before).last().unwrap_or(0)
}

/// The same, of those with nothing from after the wall time `since`.
fn end_of_old(reader: &Reader, before: u64, since: i64) -> u64 {
    let is_old = |last: &u64| {
        let frame = reader.frame(*last);
        matches!(frame, Ok(Some(frame)) if frame.head.wall_time <= since)
    };
    let old = closed(reader, before).take_while(is_old);
    old.last().unwrap_or(0)
}

/// The same, of the oldest quarter of them.
fn end_of_quarter(reader: &Reader, before: u64) -> u64 {
    let all: Vec<u64> = closed(reader, before).collect();
    let last = all.len().div_ceil(4).checked_sub(1);
    last.map_or(0, |last| all[last])
}

/// What became of old files.
pub(crate) struct Removed {
    /// Files of finished runs that went.
    pub cold: Vec<String>,
    pub past: Past,
    /// Rows still name texts in log files that should go, up to here.
    pub held_to: Option<u64>,
}

/// Remove what is too old; not on the state thread. No live row needs the log before the
/// first position, and the snapshot covers what is before the second one.
pub(crate) fn remove_old(
    back: &dyn Back,
    files: &StoreFiles,
    note: &SnapshotNote,
    (needed, covered): (u64, u64),
    cold: Vec<(u64, String)>,
    keep: Keep,
) -> RustvelloResult<Removed> {
    let reader = files.reader();
    let mut past = Past::of(reader, note, keep);
    let since = past.oldest.0;
    let cold = cold.into_iter().filter(|(position, _)| *position <= since);
    let cold: Vec<String> = cold.map(|(_, name)| name).collect();
    for name in &cold {
        files.drop_table(name);
    }
    let snapshots = std::mem::take(&mut past.gone).into_iter();
    let mut names: Vec<(Kind, String)> = snapshots.map(|name| (Kind::Snapshot, name)).collect();
    names.extend(cold.iter().map(|name| (Kind::Cold, name.clone())));
    // Log files that should go. When the disk is nearly full those are all, but only a
    // part of the texts in them is written again at once.
    let wanted = if keep.is_tight && past.older == 0 {
        end_of_quarter(reader, covered)
    } else {
        end_of_old(reader, covered, keep.since)
    };
    let up_to = end_before(reader, needed.min(past.log_from));
    if up_to > 0 || !names.is_empty() {
        let removed = on_folder(back, move |folder| {
            folder.remove_files(&names)?;
            if up_to > 0 {
                folder.remove_log_before(up_to + 1)?;
            }
            Ok(())
        });
        folder_answer(removed.blocking_recv())?;
    }
    Ok(Removed {
        cold,
        past,
        held_to: (wanted > 0 && needed <= wanted).then_some(wanted),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::made::{times, Made};

    #[test]
    fn a_restore_can_go_back_to_the_time_that_is_asked_for() {
        const HOUR: i64 = 3_600;
        // One snapshot each six hours, and what is left after each of them.
        let (keep, step) = (168 * HOUR, 42 * HOUR);
        let mut left: Vec<i64> = vec![i64::MIN];
        let mut most = 0;
        for now in (0..2_000).map(|n| n * 6 * HOUR) {
            left.push(now);
            let mut stays = stay(&left, now - keep, step).into_iter();
            left.retain(|_| stays.next().unwrap_or(true));
            assert!(left[0] <= now - keep, "nothing leads to {}", now - keep);
            assert_eq!(left.last(), Some(&now), "the newest one always stays");
            most = most.max(left.len());
            if now > 2 * keep {
                assert!(left[0] >= now - keep - 2 * step, "{left:?} at {now}");
            }
        }
        assert!(most <= 7, "{most} snapshots at once");
        let only_the_newest = [false, false, true];
        assert_eq!(stay(&[1, 2, 3], 3, 0), only_the_newest, "no time is kept");
    }

    /// Fails if a moment that needs the same log as the one before it keeps that log on
    /// a full disk for ever.
    #[test]
    fn what_goes_on_a_full_disk_lets_log_go() {
        let left = |stays: &[bool], needs: &[u64], first| {
            let mut stays = stays.to_vec();
            drop_oldest(&mut stays, needs, first);
            stays
        };
        // The empty store, and the first snapshot with a text from the first frame.
        assert_eq!(
            left(&[true, true, true, true], &[0, 1, 40, 90], 1),
            [false, false, true, true]
        );
        // One of them is enough when the next one needs less.
        assert_eq!(
            left(&[true, true, true], &[7, 40, 90], 7),
            [false, true, true]
        );
        assert_eq!(
            left(&[false, true, true], &[7, 40, 90], 7),
            [false, false, true]
        );
        // One old text that is still in use: all but the newest.
        assert_eq!(
            left(&[true, true, true], &[1, 1, 1], 1),
            [false, false, true]
        );
        assert_eq!(left(&[true], &[1], 1), [true]);
    }

    #[test]
    fn the_oldest_part_goes_first_when_the_disk_is_nearly_full() {
        let mut made = Made::with_runs(10);
        let first = made.snapshot();
        (11..=20).for_each(|n| made.run(n));
        let second = made.snapshot();
        (21..=30).for_each(|n| made.run(n));
        made.snapshot();
        let reader = made.folder.reader();
        let newest = snapshots(&reader).pop().unwrap().1;
        let past = |since: u64, is_tight| {
            let since = times(since).wall;
            let keep = Keep {
                since,
                micros: times(30).wall - since,
                is_tight,
            };
            Past::of(&reader, &newest, keep)
        };
        // Position 5 is only reached from the beginning of the log.
        let all = past(5, false);
        assert_eq!((all.gone.len(), all.older, all.oldest.0), (0, 3, 0));
        assert_eq!(all.log_from, 0);
        // The first run is still open, so each snapshot needs the log from its beginning:
        // one of them alone would let no log go.
        let tight = past(5, true);
        assert_eq!((tight.older, tight.oldest.0), (0, 30));
        assert_eq!(tight.gone, [first.clone(), second.clone()]);
        let since_15 = past(15, false);
        assert_eq!(since_15.oldest, (10, Some(times(10).wall)));
        assert_eq!(past(15, true).gone, tight.gone);
        // The newest one never goes.
        let last = past(30, true);
        assert_eq!((last.older, last.oldest.0), (0, 30));
        assert_eq!((last.gone, last.log_from), (vec![first, second], u64::MAX));
    }

    #[test]
    fn closed_log_files_are_counted_up_to_a_position_a_time_and_a_quarter() {
        let made = Made::with_runs(60);
        let reader = made.folder.reader();
        let files = made.folder.log_files();
        let ends: Vec<u64> = files.iter().filter_map(|file| file.last).collect();
        assert!(ends.len() >= 4, "{ends:?}");
        assert_eq!(end_before(&reader, u64::MAX), ends[ends.len() - 1]);
        assert_eq!(end_before(&reader, ends[1]), ends[0]);
        assert_eq!(end_before(&reader, 1), 0);
        let since = times(ends[1]).wall;
        assert_eq!(end_of_old(&reader, u64::MAX, since), ends[1]);
        assert_eq!(end_of_quarter(&reader, ends[3] + 1), ends[0]);
        assert_eq!(end_of_quarter(&reader, 0), 0);
    }
}
