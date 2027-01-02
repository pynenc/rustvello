//! The referee record as one object, changed with if-match.

use std::sync::Arc;

use bytes::Bytes;
use object_store::path::Path;
use object_store::{PutMode, UpdateVersion};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Bucket, BucketError, BucketResult, PutFailed};
use crate::referee::{Record, Referee, RefereeError, Version};

/// What the object holds.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Kept {
    /// New for each write. Some buckets make the tag of an object from its
    /// content: without this, a record that was changed and changed back would
    /// pass for unchanged. It also shows whose write an object is.
    write: Uuid,
    record: Record,
}

/// The referee record in a bucket, at `<address>/referee`.
pub struct BucketReferee {
    bucket: Arc<Bucket>,
    name: Path,
}

impl BucketReferee {
    pub fn new(bucket: Arc<Bucket>) -> Self {
        let name = bucket.path(&["referee"]);
        Self { bucket, name }
    }

    fn get(&self) -> BucketResult<Option<(Version, Kept)>> {
        let Some(found) = self.bucket.read(&self.name)? else {
            return Ok(None);
        };
        let kept = serde_json::from_slice(&found.bytes).map_err(|error| BucketError::Damage {
            object: self.name.to_string(),
            message: format!("the referee record cannot be read: {error}"),
        })?;
        Ok(Some((version_of(&found.version)?, kept)))
    }

    /// One try: a second one could meet the first and call it somebody else's.
    fn put(&self, mode: PutMode, kept: &Kept) -> Result<Version, PutFailed> {
        let bytes = serde_json::to_vec(kept).map_err(|error| {
            PutFailed::Refused(format!("the record cannot be written: {error}"))
        })?;
        let answer = self.bucket.put_once(&self.name, Bytes::from(bytes), mode)?;
        version_of(&answer)
            .map_err(|_| PutFailed::Unclear("written, but the answer names no version".into()))
    }
}

impl Referee for BucketReferee {
    fn read(&self) -> Result<Option<(Version, Record)>, RefereeError> {
        let now = self.get().map_err(asked)?;
        Ok(now.map(|(version, kept)| (version, kept.record)))
    }

    fn write(&self, expect: Option<&Version>, record: &Record) -> Result<Version, RefereeError> {
        let mode = match expect {
            None => PutMode::Create,
            Some(version) => PutMode::Update(update_of(version).ok_or(RefereeError::Changed)?),
        };
        let kept = Kept {
            write: Uuid::new_v4(),
            record: record.clone(),
        };
        self.put(mode, &kept).map_err(|failed| match failed {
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
