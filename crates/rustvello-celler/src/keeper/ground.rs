//! The disk of a store with the refuge around it: what is written goes on in
//! shared memory while the disk is slow or away.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use rustvello_celler_log::disk::{Disk, RealDisk};
use rustvello_celler_log::refuge::{is_half_done, memory_folder, Ground, Refuge, RefugeSettings};
use rustvello_core::error::RustvelloResult;

use super::files::from_log;
use super::settings::StoreSettings;
use super::status::Line;
use crate::care::machine;

/// An orderly end waits for a disk that is away so many times as long as a flush may
/// take. With the usual second that is less than the minute that a keeper gets to end
/// in the file for Kubernetes.
const LAST_TRY: u32 = 45;

/// The disk of this machine.
pub(crate) fn real_disk() -> Arc<dyn Disk> {
    let disk = RealDisk::new();
    #[cfg(feature = "trouble")]
    let disk = rustvello_celler_log::trouble::wrap(disk);
    disk
}

/// What a folder is written with, and the refuge in it if it has one.
type Under = (Arc<dyn Disk>, Option<Arc<Refuge>>);

/// The refuge around the folder in use. It stays the same one while a keeper
/// begins a new life on the same folder: when the shared memory is full, only this
/// process has what the disk lacks.
#[derive(Default)]
pub(crate) struct Grounds(Mutex<Option<(PathBuf, Arc<Refuge>)>>);

impl Grounds {
    /// The disk for this folder. Without a folder in memory it has no refuge: answers
    /// wait for the disk.
    pub fn of(
        &self,
        disk: &Arc<dyn Disk>,
        folder: &Path,
        settings: &StoreSettings,
    ) -> RustvelloResult<Under> {
        let mut held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let known = held.as_ref().filter(|(path, _)| path == folder);
        let refuge = match known {
            Some((_, refuge)) => Arc::clone(refuge),
            None => {
                let memory = settings
                    .refuge
                    .then(|| memory_folder(settings.refuge_folder.as_deref()));
                let memory = memory.flatten();
                let without = memory.is_none();
                let stall = Duration::from_millis(settings.stall_ms.max(1));
                let refuge = Refuge::new(
                    Arc::clone(disk),
                    RefugeSettings {
                        folder: memory,
                        max_bytes: machine::share(settings.refuge_bytes, machine::REFUGE),
                        stall,
                        // Who waits less for a slow disk also asks sooner if it is back.
                        probe: stall / 4,
                    },
                );
                if without {
                    tracing::info!("no folder in memory: answers wait while the disk is slow");
                    if is_half_done(folder) {
                        // It had one, and only a refuge ends what that one began.
                        drop(refuge.lock(folder).map_err(from_log)?);
                    }
                    return Ok((Arc::clone(disk), None));
                }
                *held = Some((folder.to_owned(), Arc::clone(&refuge)));
                refuge
            }
        };
        let disk: Arc<dyn Disk> = Arc::<Refuge>::clone(&refuge);
        Ok((disk, Some(refuge)))
    }

    /// This folder is not used any more: what only the memory has goes too.
    pub fn give_up(&self, folder: &Path) {
        let mut held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if held.as_ref().is_some_and(|(path, _)| path == folder) {
            if let Some((_, refuge)) = held.take() {
                refuge.forget_journal();
            }
        }
    }
}

/// The keeper was told to end. A flush that waits for the disk, because nothing else has
/// its changes, waits no longer than until the answer: in an orderly end for a while,
/// else not at all.
pub(crate) fn ends(refuge: &Refuge, stall: Duration, orderly: bool) -> Instant {
    refuge.end_within(if orderly {
        stall * LAST_TRY
    } else {
        Duration::ZERO
    })
}

/// An orderly end: the disk gets what it lacks, if it answers in time.
pub(crate) fn settle(refuge: &Refuge, stall: Duration) {
    if refuge.stands() == 0 {
        return;
    }
    let by = ends(refuge, stall, true);
    let state = refuge.state();
    let seconds = by.saturating_duration_since(Instant::now()).as_secs();
    tracing::warn!(bytes = state.bytes, why = %state.why, seconds,
        "this keeper was told to stop, and only the memory of this machine has its newest \
         changes: it waits so long for its disk. Do not kill it, and do not restart the machine");
    loop {
        refuge.try_disk();
        if refuge.stands() == 0 {
            tracing::info!("the disk has everything: the keeper stops");
            return;
        }
        if Instant::now() >= by {
            break;
        }
        std::thread::sleep(stall / 10);
    }
    let state = refuge.state();
    if state.survives_process {
        tracing::error!(bytes = state.bytes, why = %state.why,
            "the disk is still away. The rest is in the memory of this machine: start the keeper \
             here again before the machine restarts, or before its volume in memory is removed");
    } else {
        tracing::error!(why = %state.why,
            "the disk is still away. The last changes are gone; nobody got an answer for them");
    }
}

/// The state line while the end of the log is only in memory.
pub(crate) fn line(refuge: &Refuge) -> Option<Line> {
    if refuge.stands() == 0 {
        return None;
    }
    let state = refuge.state();
    let mut why = match state.ground {
        Ground::Disk => return None,
        Ground::Memory => state.why,
        Ground::CatchingUp => format!("the disk is back and catches up ({})", state.why),
    };
    if !state.survives_process {
        why.push_str(
            "; there is no room for a journal in shared memory either, so every answer waits",
        );
    }
    Some(Line::InMemory {
        bytes: state.bytes,
        why,
    })
}

#[cfg(test)]
mod tests {
    use rustvello_celler_log::sim::{Away, SimDisk};

    use super::*;

    fn of(folder: &Path, settings: &StoreSettings) -> RustvelloResult<Under> {
        Grounds::default().of(&real_disk(), folder, settings)
    }

    #[test]
    fn without_a_folder_in_memory_answers_wait_for_the_disk() {
        let folder = tempfile::TempDir::new().unwrap();
        let named = |name: &str| StoreSettings {
            refuge_folder: Some(folder.path().join(name)),
            ..StoreSettings::default()
        };
        assert!(of(folder.path(), &named("memory")).unwrap().1.is_some());
        // A file is there: no folder can be made.
        std::fs::write(folder.path().join("taken"), "").unwrap();
        assert!(of(folder.path(), &named("taken")).unwrap().1.is_none());
    }

    /// Fails if a keeper that is told to stop gives its disk only a moment.
    #[test]
    fn a_keeper_that_is_told_to_stop_waits_for_its_disk() {
        let memory = tempfile::TempDir::new().unwrap();
        let disk = SimDisk::new(1);
        let settings = StoreSettings {
            refuge_folder: Some(memory.path().to_owned()),
            stall_ms: 40,
            ..StoreSettings::default()
        };
        let folder = Path::new("/store");
        let (ground, refuge) = Grounds::default()
            .of(&disk.boot(), folder, &settings)
            .unwrap();
        let refuge = refuge.unwrap();
        ground.create_dir_all(folder).unwrap();
        let _lock = ground.lock(folder).unwrap();
        disk.set_away(Away::Gone);
        refuge.leave_disk("a test");
        std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(Duration::from_millis(400));
                disk.set_away(Away::No);
            });
            settle(&refuge, Duration::from_millis(40));
            assert_eq!(refuge.stands(), 0);
        });
    }

    #[test]
    fn what_a_refuge_left_half_done_is_not_passed_over_without_one() {
        let folder = tempfile::TempDir::new().unwrap();
        let settings = StoreSettings {
            refuge: false,
            ..StoreSettings::default()
        };
        assert!(of(folder.path(), &settings).is_ok());
        // Records that cannot be read: only a refuge looks at them.
        std::fs::write(folder.path().join("refuge.redo"), "half").unwrap();
        assert!(of(folder.path(), &settings).is_err());
    }
}
