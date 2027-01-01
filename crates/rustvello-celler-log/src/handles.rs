//! The open files of this process: how many it may have, and a few handles that are
//! held back, so that the log goes on when everything else has used them up.

use std::fs::File;
use std::io;
use std::sync::Mutex;

use crate::shared::lock;

/// A new log file takes one of them for good, its index and the list of files some
/// for a moment.
const HELD_BACK: usize = 8;
#[cfg(windows)]
const EMPTY: &str = "NUL";
#[cfg(not(windows))]
const EMPTY: &str = "/dev/null";

static HELD: Mutex<Vec<File>> = Mutex::new(Vec::new());

/// Opens a file that the log cannot do without. When the process has no handle left,
/// it gives up one that was held back.
pub(crate) fn open(ask: impl Fn() -> io::Result<File>) -> io::Result<File> {
    loop {
        match ask() {
            Err(error) if is_none_left(&error) => {
                if lock(&HELD).pop().is_none() {
                    return Err(error);
                }
            }
            done => {
                hold_back();
                return done;
            }
        }
    }
}

/// As many as should be held back, if there are so many.
fn hold_back() {
    let mut held = lock(&HELD);
    while held.len() < HELD_BACK {
        match File::open(EMPTY) {
            Ok(file) => held.push(file),
            Err(_) => return,
        }
    }
}

pub(crate) use limits::is_none_left;
pub use limits::{most_open, raise_most_open};

#[cfg(unix)]
mod limits {
    use std::io;

    use rustix::io::Errno;
    use rustix::process::{getrlimit, setrlimit, Resource, Rlimit};

    /// More is never needed, and some systems say that there is no limit.
    const MOST: u64 = 1 << 20;
    /// What macOS allows a process that has not asked its administrator.
    const USUAL: u64 = 10_240;

    /// Whether an error only says that this process, or the machine, has too many open
    /// files.
    pub(crate) fn is_none_left(error: &io::Error) -> bool {
        matches!(
            Errno::from_io_error(error),
            Some(Errno::MFILE | Errno::NFILE)
        )
    }

    /// How many files and connections this process may have open.
    pub fn most_open() -> usize {
        let now = getrlimit(Resource::Nofile).current.unwrap_or(MOST);
        usize::try_from(now.min(MOST)).unwrap_or(usize::MAX)
    }

    /// Ask the system for as many as it lets this process have.
    pub fn raise_most_open() {
        let limit = getrlimit(Resource::Nofile);
        let before = limit.current.unwrap_or(MOST);
        let most = limit.maximum.unwrap_or(MOST).min(MOST);
        for more in [most, USUAL.min(most)] {
            let asked = Rlimit {
                current: Some(more),
                ..limit
            };
            if more > before && setrlimit(Resource::Nofile, asked).is_ok() {
                break;
            }
        }
        tracing::info!(before, now = most_open(), "open files of this process");
    }
}

#[cfg(not(unix))]
mod limits {
    use std::io;

    /// Not told apart here.
    pub(crate) fn is_none_left(_error: &io::Error) -> bool {
        false
    }

    /// How many files and connections this process may have open.
    pub fn most_open() -> usize {
        16_384
    }

    /// Ask the system for as many as it lets this process have.
    pub fn raise_most_open() {}
}

#[cfg(all(test, unix))]
mod tests {
    use std::cell::Cell;

    use super::*;

    #[test]
    fn the_log_gets_the_handles_that_were_held_back() {
        hold_back();
        let none_left = || io::Error::from(rustix::io::Errno::MFILE);
        let asked = Cell::new(0);
        let third = open(|| {
            asked.set(asked.get() + 1);
            match asked.get() {
                3 => File::open(EMPTY),
                _ => Err(none_left()),
            }
        });
        assert!(third.is_ok());
        let never = open(|| Err(none_left())).unwrap_err();
        assert!(is_none_left(&never));
        // Another error is no reason to give one up.
        assert!(!is_none_left(&io::ErrorKind::NotFound.into()));
    }

    #[test]
    fn the_limit_is_known_and_never_gets_smaller() {
        let before = most_open();
        raise_most_open();
        assert!(before > 0 && most_open() >= before);
    }
}
