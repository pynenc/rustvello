//! Snapshots, payloads and other files in the bucket. A file is a row of parts
//! and, written last, an object `whole` that names their number, size and
//! hash: a file without it is not there. Everything is created once.

use std::collections::BTreeSet;
use std::io::{Read, Write};

use bytes::Bytes;
use object_store::path::Path;
use rustvello_celler_log::folder::Kind;
use rustvello_celler_log::Hash;
use serde::{Deserialize, Serialize};
use xxhash_rust::xxh3::Xxh3;

use super::{Bucket, BucketError, BucketReferee, BucketResult};

/// A file as its last object describes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredFile {
    pub kind: Kind,
    pub name: String,
    pub size: u64,
    /// Hash of all bytes, as [`rustvello_celler_log::frame::hash`] makes it.
    pub hash: Hash,
    /// What the maker noted about it.
    pub note: Vec<u8>,
    /// Every part has this size, the last one what is left.
    part_bytes: u64,
}

impl StoredFile {
    fn parts(&self) -> u64 {
        self.size.div_ceil(self.part_bytes.max(1))
    }
}

impl Bucket {
    /// Write a file from `from` until its end. The same file again is fine;
    /// other bytes under the same name are refused. After an error, ask again
    /// from the beginning: the parts that are there are not written twice.
    pub fn put_file(
        &self,
        kind: Kind,
        name: &str,
        note: Vec<u8>,
        from: &mut dyn Read,
    ) -> BucketResult<StoredFile> {
        let folder = self.file_folder(kind, name)?;
        let part_bytes = self.settings.part_bytes.max(1) as u64;
        let mut hash = Xxh3::new();
        let mut size = 0;
        for number in 0_u64.. {
            let mut part = Vec::new();
            (&mut *from)
                .take(part_bytes)
                .read_to_end(&mut part)
                .map_err(|error| BucketError::Refused(format!("reading {name}: {error}")))?;
            if part.is_empty() {
                break;
            }
            hash.update(&part);
            size += part.len() as u64;
            let object = part_name(&folder, number);
            if self.create(&object, &Bytes::from(part))?.is_some() {
                return Err(taken(&object));
            }
        }
        let file = StoredFile {
            kind,
            name: name.to_owned(),
            size,
            hash: hash.digest128().to_le_bytes(),
            note,
            part_bytes,
        };
        let object = folder.child("whole");
        let text = serde_json::to_vec(&file)
            .map_err(|error| BucketError::Refused(format!("{name}: {error}")))?;
        match self.create(&object, &Bytes::from(text))? {
            None => Ok(file),
            // The note may differ: the bytes are what counts.
            Some(found) => match stored_file(&object, &found)? {
                there if (there.size, there.hash) == (file.size, file.hash) => Ok(there),
                _ => Err(taken(&object)),
            },
        }
    }

    /// What is known about a file; `None` when it is not there, or not whole.
    pub fn file(&self, kind: Kind, name: &str) -> BucketResult<Option<StoredFile>> {
        let object = self.file_folder(kind, name)?.child("whole");
        match self.read(&object)? {
            Some(found) => stored_file(&object, &found.bytes).map(Some),
            None => Ok(None),
        }
    }

    /// The names of all whole files of this kind.
    pub fn files(&self, kind: Kind) -> BucketResult<Vec<String>> {
        Ok(self.names(kind, true)?.into_iter().collect())
    }

    /// Names under which there are parts, but no whole file: it is on its way, or
    /// its writer died, and then nobody else will ever name or delete it. Once no
    /// older writer can finish it, [`Self::delete_file`] takes the parts away.
    pub fn half_files(&self, kind: Kind) -> BucketResult<Vec<String>> {
        // The parts first: what gets whole meanwhile is no half file.
        let parts = self.names(kind, false)?;
        let whole = self.names(kind, true)?;
        Ok(parts.difference(&whole).cloned().collect())
    }

    /// The names of whole files, or those that have parts.
    fn names(&self, kind: Kind, whole: bool) -> BucketResult<BTreeSet<String>> {
        let folder = self.path(&["files", kind_name(kind)?]);
        let objects = self.list(folder.clone(), None)?;
        Ok(objects
            .iter()
            .filter_map(|(object, _)| {
                let mut parts = object.prefix_match(&folder)?;
                let name = parts.next()?.as_ref().to_owned();
                ((parts.next()?.as_ref() == "whole") == whole).then_some(name)
            })
            .collect())
    }

    /// Write the whole file to `into` and compare it with its hash. On an
    /// error, throw away what was written.
    pub fn read_file(
        &self,
        kind: Kind,
        name: &str,
        into: &mut dyn Write,
    ) -> BucketResult<StoredFile> {
        let file = self.known_file(kind, name)?;
        let folder = self.file_folder(kind, name)?;
        let mut hash = Xxh3::new();
        let (mut size, mut next, parts) = (0, 0, file.parts());
        // Few at a time: the parts are large.
        while next < parts {
            let until = parts.min(next + 4);
            let names: Vec<_> = (next..until)
                .map(|number| part_name(&folder, number))
                .collect();
            for (object, part) in names.iter().zip(self.read_all(names.clone())?) {
                let part = part.ok_or_else(|| damage(object, "a part of a file is missing"))?;
                hash.update(&part);
                size += part.len() as u64;
                into.write_all(&part)
                    .map_err(|error| BucketError::Refused(format!("writing {name}: {error}")))?;
            }
            next = until;
        }
        if (size, hash.digest128().to_le_bytes()) != (file.size, file.hash) {
            return Err(damage(&folder, "the parts are not what was written"));
        }
        Ok(file)
    }

    /// `length` bytes at `offset`, less at the end of the file. They are not
    /// checked: use it for content that carries checksums of its own.
    pub fn read_file_range(
        &self,
        file: &StoredFile,
        offset: u64,
        length: usize,
    ) -> BucketResult<Bytes> {
        let folder = self.file_folder(file.kind, &file.name)?;
        let until = file.size.min(offset.saturating_add(length as u64));
        if offset >= until {
            return Ok(Bytes::new());
        }
        let part_bytes = file.part_bytes.max(1);
        let mut out = Vec::new();
        for number in offset / part_bytes..=(until - 1) / part_bytes {
            let begin = number * part_bytes;
            let from = offset.max(begin) - begin;
            let to = until.min(begin + part_bytes) - begin;
            let object = part_name(&folder, number);
            let part = self
                .read_range(&object, from..to)?
                .filter(|part| part.len() as u64 == to - from)
                .ok_or_else(|| damage(&object, "a part of a file is missing or too short"))?;
            if out.is_empty() && to + begin == until {
                return Ok(part);
            }
            out.extend_from_slice(&part);
        }
        Ok(Bytes::from(out))
    }

    /// Delete a file that nothing needs after the frame at `needed_until`: for
    /// a payload the frame that dropped its last user, for a snapshot its own
    /// position. Refused unless the snapshot that the referee object names
    /// covers that frame, because a start reads everything after it.
    pub fn delete_file(
        &self,
        referee: &BucketReferee,
        kind: Kind,
        name: &str,
        needed_until: u64,
    ) -> BucketResult<()> {
        let folder = self.file_folder(kind, name)?;
        let snapshot = referee.read_all()?.and_then(|(_, _, snapshot)| snapshot);
        let Some(snapshot) = snapshot else {
            return Err(BucketError::Refused(
                "nothing is deleted before the referee names a snapshot".into(),
            ));
        };
        if needed_until > snapshot.at.position || (kind == Kind::Snapshot && name == snapshot.name)
        {
            return Err(BucketError::Refused(format!(
                "a start from the snapshot at {} still needs {name}",
                snapshot.at.position
            )));
        }
        // First the object that makes it a file: half a file is no file.
        self.delete(&folder.child("whole"))?;
        let parts = self.list(folder, None)?;
        self.delete_all(parts.into_iter().map(|(object, _)| object).collect())
    }

    fn known_file(&self, kind: Kind, name: &str) -> BucketResult<StoredFile> {
        self.file(kind, name)?
            .ok_or_else(|| BucketError::Refused(format!("the file {name} is not in the bucket")))
    }

    fn file_folder(&self, kind: Kind, name: &str) -> BucketResult<Path> {
        let fits = !name.is_empty()
            && !name.starts_with('.')
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte));
        if !fits {
            return Err(BucketError::Refused(format!(
                "{name:?} cannot be the name of a file"
            )));
        }
        Ok(self.path(&["files", kind_name(kind)?, name]))
    }
}

fn kind_name(kind: Kind) -> BucketResult<&'static str> {
    match kind {
        Kind::Snapshot => Ok("snapshot"),
        Kind::Payload => Ok("payload"),
        Kind::Cold => Ok("cold"),
        _ => Err(BucketError::Refused(format!(
            "files of kind {kind:?} have no place in a bucket yet"
        ))),
    }
}

fn part_name(folder: &Path, number: u64) -> Path {
    folder.child(format!("{number:08}"))
}

fn stored_file(object: &Path, bytes: &[u8]) -> BucketResult<StoredFile> {
    serde_json::from_slice(bytes)
        .map_err(|error| damage(object, &format!("the description of the file: {error}")))
}

fn damage(object: &Path, message: &str) -> BucketError {
    BucketError::Damage {
        object: object.to_string(),
        message: message.to_owned(),
    }
}

fn taken(object: &Path) -> BucketError {
    BucketError::Taken {
        object: object.to_string(),
    }
}
