//! Put good files from another keeper in the place of damaged or missing ones.

use std::path::Path;

use rustvello_celler_log::disk::RealDisk;
use rustvello_celler_log::folder::LogFile;
use rustvello_celler_log::{Folder, LogError, LogResult, Reader};
use rustvello_core::error::RustvelloResult;
use serde::Serialize;

use super::refused;
use super::restore::{copy, read_whole, same_size};
use super::stopped::{whole, Stopped};
use super::verify::{verify, Fault};
use crate::keeper::files::from_log;
use crate::keeper::store_folder;

/// What was done, and what is still wrong.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Repaired {
    /// First and last position of each log file that was written again.
    pub frames: Vec<(u64, u64)>,
    /// Large payloads and finished runs.
    pub files: Vec<String>,
    /// First and last position that were brought back at the end of the log.
    pub end: Option<(u64, u64)>,
    pub faults: Vec<Fault>,
}

/// Repair the stopped store in `path` with files of the store in `from`, which
/// has to be a copy of the same store. Only bytes with the hash that the list
/// of `path` names are taken; for the end of the log, only frames that `from`
/// knows to be accepted and that follow the last good one.
pub fn repair(path: &Path, from: &Stopped) -> RustvelloResult<Repaired> {
    if !path.is_dir() {
        return Err(refused(format!("there is no folder {}", path.display())));
    }
    let path = &store_folder(path);
    whole(path)?;
    let (mut folder, opened) =
        Folder::open(RealDisk::new(), path, same_size(from.reader())).map_err(from_log)?;
    let store = folder.facts().store;
    if store.is_none() || store != from.reader().facts().store {
        return Err(refused(format!(
            "{} and {} are not copies of one store",
            path.display(),
            from.path().display()
        )));
    }
    let good = from.reader();
    let mut repaired = Repaired::default();
    for file in damaged_logs(&folder.reader()) {
        if let Some(last) = file.last {
            let count = usize::try_from(last - file.first + 1).unwrap_or(usize::MAX);
            // What cannot be mended is named by the check at the end.
            let done = folder.replace_log(file.number, good.frames(file.first).take(count));
            if mended(done)? {
                repaired.frames.push((file.first, last));
            }
        }
    }
    for named in folder.files() {
        if read_whole(&folder.reader(), &named, |_| Ok(())).unwrap_or(false) {
            continue;
        }
        let Some(other) = good.file(named.kind, &named.name).map_err(from_log)? else {
            continue;
        };
        if other.hash != named.hash {
            continue;
        }
        let mut file = folder.new_file().map_err(from_log)?;
        if copy(good, &other, &mut file).unwrap_or(false)
            && mended(folder.replace_file(named.kind, &named.name, file))?
        {
            repaired.files.push(named.name);
        }
    }
    let end = folder.end();
    if opened.damage.iter().any(|(_, lost)| *lost > end.position) {
        let last = good.facts().accepted.min(good.end().position);
        if last > end.position && good.end_at(end.position).map_err(from_log)? == Some(end) {
            bring_end(&mut folder, good, last).map_err(from_log)?;
            repaired.end = Some((end.position + 1, last));
        }
    }
    drop(folder);
    repaired.faults = verify(&Stopped::open(path)?).faults;
    Ok(repaired)
}

/// Whether it worked. A failed write or sync of this folder ends the repair.
fn mended(done: LogResult<()>) -> RustvelloResult<bool> {
    match done {
        Ok(()) => Ok(true),
        Err(error @ (LogError::Disk { .. } | LogError::Full(_) | LogError::NoHandles(_))) => {
            Err(from_log(error))
        }
        Err(_) => Ok(false),
    }
}

/// The closed log files with a frame that is not whole.
fn damaged_logs(reader: &Reader) -> Vec<LogFile> {
    let mut found = Vec::new();
    for file in reader.log_files() {
        let Some(last) = file.last.filter(|last| *last >= file.first) else {
            continue;
        };
        let whole = reader
            .frames(file.first)
            .take_while(|frame| !matches!(frame, Ok(frame) if frame.head.position > last))
            .all(|frame| frame.is_ok());
        if !whole {
            found.push(file);
        }
    }
    found
}

fn bring_end(folder: &mut Folder, good: &Reader, last: u64) -> LogResult<()> {
    let end = folder.end().position;
    folder.set_aside_after(end)?;
    for frame in good.frames(end + 1) {
        let frame = frame?;
        if frame.head.position > last {
            break;
        }
        folder.append(&frame)?;
    }
    folder.sync()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::made::{flip, Made};

    /// Two folders with the same frames.
    fn twins() -> (Made, Made) {
        let make = || {
            let mut made = Made::with_runs(20);
            made.payload(&[5; 3000]);
            made
        };
        (make(), make())
    }

    #[test]
    fn a_damaged_closed_log_file_comes_from_the_other_keeper() {
        let (damaged, good) = twins();
        flip(&damaged.first_log_file());
        let damaged = damaged.stop();
        let from = Stopped::open(good.path()).unwrap();
        let repaired = repair(damaged.path(), &from).unwrap();
        assert_eq!(repaired.faults, []);
        assert_eq!(repaired.frames.len(), 1);
        assert_eq!(repaired.frames[0].0, 1);
    }

    #[test]
    fn a_missing_payload_comes_from_the_other_keeper() {
        let (damaged, good) = twins();
        std::fs::remove_file(damaged.file(&"09".repeat(32))).unwrap();
        let damaged = damaged.stop();
        let from = Stopped::open(good.path()).unwrap();
        let repaired = repair(damaged.path(), &from).unwrap();
        assert_eq!(repaired.faults, []);
        assert_eq!(repaired.files, ["09".repeat(32)]);
    }

    #[test]
    fn what_the_other_keeper_does_not_have_stays_a_fault() {
        let (damaged, _) = twins();
        let good = Made::with_runs(20);
        std::fs::remove_file(damaged.file(&"09".repeat(32))).unwrap();
        let damaged = damaged.stop();
        let from = Stopped::open(good.path()).unwrap();
        let repaired = repair(damaged.path(), &from).unwrap();
        assert_eq!(repaired.files, [""; 0]);
        assert!(!repaired.faults.is_empty());
    }

    #[test]
    fn a_folder_of_another_store_is_refused() {
        let damaged = Made::with_runs(1).stop();
        let other = Made::of_store([1; 16]);
        let from = Stopped::open(other.path()).unwrap();
        assert!(repair(damaged.path(), &from).is_err());
    }
}
