//! The referee record as one object, changed with if-match. The same object
//! names the newest proven snapshot, so an old writer cannot move one without
//! the other being checked (rule 23).

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use object_store::path::Path;
use object_store::{PutMode, UpdateVersion};
use rustvello_celler_log::{End, Hash};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{lock, Bucket, BucketError, BucketResult, PutFailed};
use crate::referee::{Record, Referee, RefereeError, Version};

/// The snapshot that a start from the bucket begins with. Nothing that such a
/// start needs is ever deleted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotPointer {
    /// The snapshot covers the log up to here; a start reads the frames after it.
    pub at: End,
    /// Its rows name texts in the log after this. All of the log from here on is
    /// in the bucket; what is before may have been deleted.
    pub texts: End,
    /// Its name among the files of kind `Snapshot`.
    pub name: String,
    pub size: u64,
    pub hash: Hash,
}

/// What the object holds.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Kept {
    /// New for each write. Some buckets make the tag of an object from its
    /// content: without this, a record that was changed and changed back would
    /// pass for unchanged. It also shows whose write an object is.
    write: Uuid,
    record: Record,
    snapshot: Option<SnapshotPointer>,
}

/// The referee record in a bucket, at `<address>/referee`.
pub struct BucketReferee {
    bucket: Arc<Bucket>,
    name: Path,
    /// The object as last read or written.
    seen: Mutex<Option<(Version, Kept)>>,
}

impl BucketReferee {
    pub fn new(bucket: Arc<Bucket>) -> Self {
        let name = bucket.path(&["referee"]);
        Self {
            bucket,
            name,
            seen: Mutex::new(None),
        }
    }

    /// The record and the snapshot pointer, from one read.
    pub fn read_all(&self) -> BucketResult<Option<(Version, Record, Option<SnapshotPointer>)>> {
        Ok(self
            .get()?
            .map(|(version, kept)| (version, kept.record, kept.snapshot)))
    }

    /// Name another snapshot. Only the writer of `epoch` may do it, the pointer
    /// never goes back, and the snapshot has to be in the bucket, whole.
    ///
    /// This is a change of the record's object: the version that a keeper read
    /// before is old afterwards. The answer is the new one.
    pub fn move_snapshot(&self, epoch: u64, to: &SnapshotPointer) -> BucketResult<Version> {
        let stored = self
            .bucket
            .file(rustvello_celler_log::folder::Kind::Snapshot, &to.name)?
            .ok_or_else(|| {
                BucketError::Refused(format!("the snapshot {} is not in the bucket", to.name))
            })?;
        if (stored.size, stored.hash) != (to.size, to.hash) {
            return Err(BucketError::Refused(format!(
                "the snapshot {} in the bucket has other bytes",
                to.name
            )));
        }
        let mut last = BucketError::Away("nothing was tried".into());
        for turn in 0..self.bucket.settings.tries.max(1) {
            self.bucket.pause(turn);
            let (version, mut kept) = self.get()?.ok_or_else(|| {
                BucketError::Refused("the bucket has no referee record yet".into())
            })?;
            if kept.record.epoch != epoch {
                return Err(BucketError::Superseded {
                    by: kept.record.epoch,
                });
            }
            // Also the way to learn that an unclear write did land.
            if kept.snapshot.as_ref() == Some(to) {
                return Ok(version);
            }
            if let Some(old) = &kept.snapshot {
                if old.at.position >= to.at.position {
                    return Err(BucketError::Refused(format!(
                        "the bucket already names a snapshot at {}, this one is at {}",
                        old.at.position, to.at.position
                    )));
                }
                if old.texts.position > to.texts.position || to.texts.position > to.at.position {
                    return Err(BucketError::Refused(format!(
                        "the log in the bucket begins after {}, and the snapshot at {} is said \
                         to need what comes after {}",
                        old.texts.position, to.at.position, to.texts.position
                    )));
                }
            }
            kept.write = Uuid::new_v4();
            kept.snapshot = Some(to.clone());
            let Some(old) = update_of(&version) else {
                return Err(BucketError::Refused("the version has no tag".into()));
            };
            match self.put(PutMode::Update(old), kept) {
                Ok(version) => return Ok(version),
                Err(PutFailed::Taken) => {
                    last = BucketError::Unclear("others keep changing the record".into());
                }
                Err(failed @ PutFailed::Unclear(_)) => last = failed.into(),
                Err(failed) => return Err(failed.into()),
            }
        }
        Err(last)
    }

    fn get(&self) -> BucketResult<Option<(Version, Kept)>> {
        let Some(found) = self.bucket.read(&self.name)? else {
            return Ok(None);
        };
        let kept = serde_json::from_slice(&found.bytes).map_err(|error| BucketError::Damage {
            object: self.name.to_string(),
            message: format!("the referee record cannot be read: {error}"),
        })?;
        let now = (version_of(&found.version)?, kept);
        *lock(&self.seen) = Some(now.clone());
        Ok(Some(now))
    }

    /// One try: a second one could meet the first and call it somebody else's.
    fn put(&self, mode: PutMode, kept: Kept) -> Result<Version, PutFailed> {
        let bytes = serde_json::to_vec(&kept).map_err(|error| {
            PutFailed::Refused(format!("the record cannot be written: {error}"))
        })?;
        let answer = self.bucket.put_once(&self.name, Bytes::from(bytes), mode)?;
        let version = version_of(&answer)
            .map_err(|_| PutFailed::Unclear("written, but the answer names no version".into()))?;
        *lock(&self.seen) = Some((version.clone(), kept));
        Ok(version)
    }

    /// The snapshot pointer as it was at this version of the object.
    fn snapshot_at(&self, version: &Version) -> Result<Option<SnapshotPointer>, RefereeError> {
        if let Some((seen, kept)) = lock(&self.seen).as_ref() {
            if seen == version {
                return Ok(kept.snapshot.clone());
            }
        }
        match self.get().map_err(asked)? {
            Some((now, kept)) if now == *version => Ok(kept.snapshot),
            _ => Err(RefereeError::Changed),
        }
    }
}

impl Referee for BucketReferee {
    fn read(&self) -> Result<Option<(Version, Record)>, RefereeError> {
        let now = self.get().map_err(asked)?;
        Ok(now.map(|(version, kept)| (version, kept.record)))
    }

    fn write(&self, expect: Option<&Version>, record: &Record) -> Result<Version, RefereeError> {
        let (mode, snapshot) = match expect {
            None => (PutMode::Create, None),
            Some(version) => {
                let snapshot = self.snapshot_at(version)?;
                let old = update_of(version).ok_or(RefereeError::Changed)?;
                (PutMode::Update(old), snapshot)
            }
        };
        let kept = Kept {
            write: Uuid::new_v4(),
            record: record.clone(),
            snapshot,
        };
        self.put(mode, kept).map_err(|failed| match failed {
            PutFailed::Taken => RefereeError::Changed,
            PutFailed::Unclear(text) => RefereeError::Unclear(text),
            PutFailed::Refused(text) => RefereeError::Away(text),
            PutFailed::NoConditions => {
                RefereeError::Away("the bucket does not know conditional writes".into())
            }
        })
    }

    fn has_clock(&self) -> bool {
        true
    }

    /// The time that the bucket gives a new object; whole seconds in some.
    fn clock(&self) -> Option<i64> {
        self.bucket.clock().ok()
    }

    fn describe(&self) -> String {
        format!("object {}/referee", self.bucket.address())
    }
}

/// A read that failed wrote nothing.
fn asked(error: BucketError) -> RefereeError {
    RefereeError::Away(error.to_string())
}

/// Tag and version number in one text: S3 and Azure compare the tag, Google
/// the number.
fn version_of(version: &UpdateVersion) -> BucketResult<Version> {
    if version.e_tag.is_none() && version.version.is_none() {
        return Err(BucketError::NotConditional(
            "it gives its objects neither a tag nor a version".into(),
        ));
    }
    serde_json::to_string(&(&version.e_tag, &version.version))
        .map(Version)
        .map_err(|error| BucketError::Refused(error.to_string()))
}

fn update_of(version: &Version) -> Option<UpdateVersion> {
    let (e_tag, version) = serde_json::from_str(&version.0).ok()?;
    Some(UpdateVersion { e_tag, version })
}
