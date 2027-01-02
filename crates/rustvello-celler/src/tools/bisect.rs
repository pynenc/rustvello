//! Find the first frame where something went wrong.

use std::collections::BTreeMap;

use rustvello_celler_log::{End, Frame};
use rustvello_core::error::RustvelloResult;
use serde::Serialize;
use serde_json::Value;

use super::refused;
use super::rows::{when, Words};
use super::show::{app_name, table_name};
use super::stopped::Stopped;
use super::verify::walk;
use crate::keeper::files::from_log;
use crate::rows::row_in_words;
use crate::rows::store::hex;
use crate::state::{App, Changes, State};

/// More rows than this are left out.
const ROWS: usize = 100;

/// The first position where one store is wrong, or where two differ.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Difference {
    pub position: u64,
    pub what: String,
    /// The frame in each folder: epoch, time, hash and stated state hash.
    pub frames: Vec<String>,
    pub rows: Vec<RowDifference>,
}

/// One row of that frame as each folder has it. `None`: the frame does not
/// touch it there.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RowDifference {
    pub app: Option<String>,
    pub table: &'static str,
    pub one: Option<Value>,
    pub other: Option<Value>,
}

/// With one folder: the first frame that does not follow from the ones before
/// it, or whose rows do not give the state hash that it states. With two: the
/// first position where their logs differ, else the same as with one, in the
/// first folder and then in the second. `None`: nothing was found.
pub fn bisect(one: &Stopped, other: Option<&Stopped>) -> RustvelloResult<Option<Difference>> {
    if let Some(other) = other {
        if let Some(found) = first_other_frame(one, other)? {
            return Ok(Some(found));
        }
    }
    for folder in std::iter::once(one).chain(other) {
        if let Err(broken) = walk(folder, || ()) {
            let frame = folder.reader().frame(broken.position).ok().flatten();
            let rows = match &frame {
                Some(frame) => row_differences(folder, frame, None)?,
                None => Vec::new(),
            };
            return Ok(Some(Difference {
                position: broken.position,
                what: format!("{}: {}", folder.path().display(), broken.what),
                frames: frame.iter().map(describe).collect(),
                rows,
            }));
        }
    }
    Ok(None)
}

fn describe(frame: &Frame) -> String {
    format!(
        "epoch {}, {}, hash {}, state {}",
        frame.head.epoch,
        when(frame.head.wall_time),
        hex(&frame.end().hash),
        hex(&frame.head.state)
    )
}

/// Every frame holds the hash of the one before it, so all frames after the
/// first different one differ too, and halving finds it.
fn first_other_frame(one: &Stopped, other: &Stopped) -> RustvelloResult<Option<Difference>> {
    let (a, b) = (one.reader(), other.reader());
    if a.facts().store != b.facts().store {
        return Err(refused(format!(
            "{} and {} are not copies of one store",
            one.path().display(),
            other.path().display()
        )));
    }
    let differs = |position: u64| -> RustvelloResult<bool> {
        let hash = |end: Option<End>| end.map(|end| end.hash);
        let in_one = a.end_at(position).map_err(from_log)?;
        let in_other = b.end_at(position).map_err(from_log)?;
        Ok(hash(in_one) != hash(in_other))
    };
    // The end before the first frame counts too.
    let mut same = a.first().max(b.first()).saturating_sub(1);
    let end = a.end().position.min(b.end().position);
    if same > end {
        return Err(refused(format!(
            "the two logs have no position in common: {} to {}, and {} to {}",
            a.first(),
            a.end().position,
            b.first(),
            b.end().position
        )));
    }
    if differs(same)? {
        return Ok(Some(Difference {
            position: same,
            what: "the logs differ here already; the frames before are deleted in one of them"
                .into(),
            frames: Vec::new(),
            rows: Vec::new(),
        }));
    }
    if !differs(end)? {
        return Ok(None);
    }
    let mut wrong = end;
    while wrong - same > 1 {
        let middle = u64::midpoint(same, wrong);
        if differs(middle)? {
            wrong = middle;
        } else {
            same = middle;
        }
    }
    let frames = (
        a.frame(wrong).map_err(from_log)?,
        b.frame(wrong).map_err(from_log)?,
    );
    let (Some(in_one), Some(in_other)) = frames else {
        return Err(refused(format!("the frame at position {wrong} is gone")));
    };
    Ok(Some(Difference {
        position: wrong,
        what: "the first frame that differs".into(),
        frames: vec![describe(&in_one), describe(&in_other)],
        rows: row_differences(one, &in_one, Some(&in_other))?,
    }))
}

type Rows<'a> = BTreeMap<(u32, u8, Vec<u8>), (bool, &'a [u8])>;

fn rows_of(frame: &Frame) -> RustvelloResult<Rows<'_>> {
    let nothing = App::default();
    let mut rows = Rows::new();
    for change in Changes(&frame.changes) {
        let change = change?;
        let (key, _) = nothing.before(change.table, change.put, change.bytes)?;
        rows.insert((change.app, change.table, key), (change.put, change.bytes));
    }
    Ok(rows)
}

/// The rows that two frames leave differently; without a second frame all rows
/// of the first.
fn row_differences(
    names: &Stopped,
    one: &Frame,
    other: Option<&Frame>,
) -> RustvelloResult<Vec<RowDifference>> {
    let names = names
        .load(Some(one.head.position.saturating_sub(1)))
        .map_or_else(|_| State::default(), |loaded| loaded.state);
    let ones = rows_of(one)?;
    let others = other.map(rows_of).transpose()?.unwrap_or_default();
    let mut keys: Vec<&(u32, u8, Vec<u8>)> = ones.keys().chain(others.keys()).collect();
    keys.sort();
    keys.dedup();
    let mut found = Vec::new();
    for key in keys {
        let (in_one, in_other) = (ones.get(key), others.get(key));
        if in_one == in_other {
            continue;
        }
        if found.len() == ROWS {
            break;
        }
        let words = Words {
            names: names.app(key.0),
            files: None,
        };
        let say = |row: Option<&(bool, &[u8])>| {
            row.map(|(put, bytes)| {
                if *put {
                    row_in_words(key.1, true, bytes, words)
                } else {
                    Ok(Value::String("deleted".into()))
                }
            })
            .transpose()
        };
        found.push(RowDifference {
            app: app_name(&names, key.0),
            table: table_name(key.1),
            one: say(in_one)?,
            other: say(in_other)?,
        });
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::made::Made;

    fn open(made: &Made) -> Stopped {
        Stopped::open(made.path()).unwrap()
    }

    /// Two copies that are the same up to position 6.
    fn copies(last: [u64; 2]) -> [Made; 2] {
        last.map(|last| {
            let mut made = Made::with_runs(6);
            made.run(last);
            made.run(20);
            made.run(21);
            made
        })
    }

    #[test]
    fn equal_logs_have_no_difference() {
        let [one, other] = copies([7, 7]);
        assert_eq!(bisect(&open(&one), Some(&open(&other))).unwrap(), None);
    }

    #[test]
    fn the_first_position_where_two_logs_differ_is_found_with_its_rows() {
        let [one, other] = copies([7, 8]);
        let found = bisect(&open(&one), Some(&open(&other))).unwrap().unwrap();
        assert_eq!(found.position, 7);
        assert_eq!(found.frames.len(), 2);
        let runs: Vec<&RowDifference> = found
            .rows
            .iter()
            .filter(|row| row.table == "runs")
            .collect();
        assert_eq!(runs.len(), 2, "{found:?}");
        assert_eq!(runs[0].app.as_deref(), Some("shop"));
        assert!(runs
            .iter()
            .all(|row| row.one.is_none() != row.other.is_none()));
    }

    #[test]
    fn the_first_frame_with_a_wrong_state_hash_is_found_in_one_folder() {
        let mut made = Made::with_runs(4);
        assert_eq!(bisect(&open(&made), None).unwrap(), None);
        let head = made.head(5, [3; 16]);
        made.append(&Frame::new(head, &[], &[]));
        let found = bisect(&open(&made), None).unwrap().unwrap();
        assert_eq!(found.position, 5);
        assert!(found.what.contains("HASH DIFFERENCE"), "{found:?}");
    }

    #[test]
    fn folders_of_two_stores_are_refused() {
        let made = Made::with_runs(1);
        let other = Made::of_store([1; 16]);
        assert!(bisect(&open(&made), Some(&open(&other))).is_err());
    }
}
