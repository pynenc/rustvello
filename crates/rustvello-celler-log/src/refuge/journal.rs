//! The journal of a refuge: a file in a folder that lives in memory, so that it
//! outlives the process. A record is a length, a checksum and its content; one
//! that is cut or wrong ends the journal, and what comes after it never counted.
//!
//! The same records, in one file beside the store, say what a round of catching
//! up is about to change on the disk.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::error::{LogError, LogResult};
use crate::handles;

pub(super) const LAYOUT: u32 = 1;
/// Length and checksum.
const FRONT: usize = 12;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Record {
    /// The first of every journal.
    Head {
        layout: u32,
        /// For people.
        folder: String,
        id: [u8; 16],
        /// The round of the process before that was done when this process began,
        /// 0 for none: the names and numbers here are those after it.
        behind: u64,
    },
    /// The file that later records call `node`. With `zeros` it is a new one of
    /// so many zeros; else it is on the disk, under the first of these names
    /// that is there.
    File {
        node: u64,
        real: Vec<String>,
        zeros: Option<u64>,
        len: Option<u64>,
    },
    Name {
        name: String,
        node: u64,
    },
    Rename {
        from: String,
        to: String,
    },
    Remove {
        name: String,
    },
    Write {
        node: u64,
        at: u64,
        bytes: Bytes,
    },
    /// Only beside the store: a file as it has to be after the round. The writes
    /// for it follow.
    Item(Item),
    /// Only beside the store: the last record.
    End,
}

/// One file of a round of catching up.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Item {
    pub node: u64,
    /// The name it has afterwards.
    pub name: String,
    /// Where it may be before; empty for a new one.
    pub from: Vec<String>,
    pub zeros: Option<u64>,
    /// It goes to its name by way of this one, which nothing else ever had.
    pub stage: Option<String>,
    pub len: u64,
    #[serde(skip)]
    pub writes: Vec<(u64, Bytes)>,
}

/// A record and the number of the change it belongs to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Line {
    pub seq: u64,
    pub record: Record,
}

pub(super) fn encode(line: &Line, out: &mut Vec<u8>) -> LogResult<()> {
    let content = postcard::to_stdvec(line)
        .map_err(|e| LogError::Refused(format!("a record cannot be written: {e}")))?;
    let length = u32::try_from(content.len())
        .map_err(|_| LogError::Refused("a record has at most 4 GiB".to_owned()))?;
    out.extend_from_slice(&length.to_le_bytes());
    out.extend_from_slice(&xxhash_rust::xxh3::xxh3_64(&content).to_le_bytes());
    out.extend_from_slice(&content);
    Ok(())
}

/// All whole records from the front.
pub(super) fn decode(mut bytes: &[u8]) -> Vec<Line> {
    let mut lines = Vec::new();
    while let Some((front, rest)) = bytes.split_at_checked(FRONT) {
        let length = u32::from_le_bytes([front[0], front[1], front[2], front[3]]) as usize;
        let Some((content, rest)) = rest.split_at_checked(length) else {
            break;
        };
        if xxhash_rust::xxh3::xxh3_64(content).to_le_bytes() != front[4..] {
            break;
        }
        let Ok(line) = postcard::from_bytes(content) else {
            break;
        };
        lines.push(line);
        bytes = rest;
    }
    lines
}

/// The open journal. One thread at a time writes it.
pub(super) struct Journal {
    file: File,
    path: PathBuf,
    size: u64,
}

fn beside(path: &Path, ending: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(ending);
    PathBuf::from(name)
}

/// A new file that only this user can read.
fn private(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

/// Everybody may write into `/dev/shm`: a file that another user put there, or
/// could have changed, is not ours.
#[cfg(unix)]
fn is_ours(path: &Path) -> io::Result<bool> {
    use std::os::unix::fs::MetadataExt;
    let found = std::fs::symlink_metadata(path)?;
    let probe = beside(path, ".who");
    let _ = std::fs::remove_file(&probe);
    let me = private(&probe).and_then(|file| file.metadata());
    let _ = std::fs::remove_file(&probe);
    Ok(found.is_file() && found.mode() & 0o077 == 0 && found.uid() == me?.uid())
}

#[cfg(not(unix))]
fn is_ours(path: &Path) -> io::Result<bool> {
    Ok(std::fs::symlink_metadata(path)?.is_file())
}

impl Journal {
    /// A journal with these records in the place of the one before. A process
    /// that ends in the middle leaves the one before.
    pub fn make(path: &Path, lines: &[Line]) -> LogResult<Self> {
        let failed = |e: io::Error| match e.kind() {
            io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => {
                LogError::Full(path.display().to_string())
            }
            _ => LogError::disk(path.display().to_string(), e),
        };
        let new = beside(path, ".new");
        let _ = std::fs::remove_file(&new);
        let made = (|| {
            let mut file = handles::open(|| private(&new)).map_err(failed)?;
            let mut size = 0;
            let mut held = Vec::new();
            for line in lines {
                encode(line, &mut held)?;
                if held.len() >= 1024 * 1024 {
                    file.write_all(&held).map_err(failed)?;
                    size += held.len() as u64;
                    held.clear();
                }
            }
            file.write_all(&held).map_err(failed)?;
            size += held.len() as u64;
            std::fs::rename(&new, path).map_err(failed)?;
            Ok(Self {
                file,
                path: path.to_owned(),
                size,
            })
        })();
        if made.is_err() {
            let _ = std::fs::remove_file(&new);
        }
        made
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    /// Whole or not at all.
    pub fn append(&mut self, records: &[u8]) -> io::Result<()> {
        let done = self.file.write_all(records);
        if done.is_ok() {
            self.size += records.len() as u64;
        } else {
            // The next record goes over the half one.
            let _ = self.file.set_len(self.size);
            self.file.seek(SeekFrom::Start(self.size))?;
        }
        done
    }

    /// Its records; `None`: there is no journal.
    pub fn read(path: &Path) -> LogResult<Option<Vec<Line>>> {
        let failed = |e: io::Error| LogError::disk(path.display().to_string(), e);
        match is_ours(path) {
            Ok(true) => {}
            Ok(false) => {
                return Err(LogError::Refused(format!(
                    "{} belongs to somebody else",
                    path.display()
                )));
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(failed(e)),
        }
        let mut bytes = Vec::new();
        File::open(path)
            .and_then(|mut file| file.read_to_end(&mut bytes))
            .map_err(failed)?;
        Ok(Some(decode(&bytes)))
    }

    /// Nothing uses it any more.
    pub fn remove(self) {
        let _ = self.file.set_len(0);
        Self::remove_at(&self.path);
    }

    pub fn remove_at(path: &Path) {
        match std::fs::remove_file(path) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => {
                tracing::warn!(%error, file = %path.display(), "an old journal stays in memory");
            }
            _ => {}
        }
    }

    /// Of a folder that is not there any more. One such journal is kept.
    pub fn set_aside(path: &Path) {
        let aside = beside(path, ".other");
        tracing::error!(file = %aside.display(),
            "this journal belongs to another folder that was at the same place; it is not used");
        if std::fs::rename(path, &aside).is_err() {
            Self::remove_at(path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(seq: u64, bytes: &'static [u8]) -> Line {
        Line {
            seq,
            record: Record::Write {
                node: 3,
                at: 77,
                bytes: Bytes::from_static(bytes),
            },
        }
    }

    #[test]
    fn a_cut_or_changed_record_ends_the_journal() {
        let lines = [write(1, b"one"), write(2, b"two"), write(3, b"three")];
        let mut bytes = Vec::new();
        let mut ends = vec![0];
        for line in &lines {
            encode(line, &mut bytes).unwrap();
            ends.push(bytes.len());
        }
        for cut in 0..=bytes.len() {
            let whole = ends.iter().filter(|end| **end <= cut).count() - 1;
            assert_eq!(decode(&bytes[..cut]), lines[..whole], "cut at {cut}");
        }
        for at in 0..bytes.len() {
            let mut bytes = bytes.clone();
            bytes[at] ^= 4;
            let whole = ends.iter().filter(|end| **end <= at).count() - 1;
            assert_eq!(decode(&bytes)[..whole], lines[..whole]);
            assert!(decode(&bytes).len() <= whole, "changed at {at}");
        }
    }

    #[test]
    fn a_new_journal_takes_the_place_of_the_old_one_and_goes_on() {
        let folder = tempfile::TempDir::new().unwrap();
        let path = folder.path().join("journal");
        assert_eq!(Journal::read(&path).unwrap(), None);
        Journal::make(&path, &[write(1, b"old")]).unwrap();
        let mut journal = Journal::make(&path, &[write(2, b"new")]).unwrap();
        let mut more = Vec::new();
        encode(&write(3, b"more"), &mut more).unwrap();
        journal.append(&more).unwrap();
        let read = Journal::read(&path).unwrap().unwrap();
        assert_eq!(read, [write(2, b"new"), write(3, b"more")]);
        assert_eq!(journal.size(), std::fs::metadata(&path).unwrap().len());
        journal.remove();
        assert_eq!(std::fs::read_dir(folder.path()).unwrap().count(), 0);
    }

    #[cfg(unix)]
    #[test]
    fn a_journal_that_others_can_change_is_refused() {
        use std::os::unix::fs::PermissionsExt;
        let folder = tempfile::TempDir::new().unwrap();
        let path = folder.path().join("journal");
        Journal::make(&path, &[write(1, b"x")]).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o666)).unwrap();
        assert!(matches!(Journal::read(&path), Err(LogError::Refused(_))));
    }
}
