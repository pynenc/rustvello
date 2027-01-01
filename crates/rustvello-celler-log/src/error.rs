/// What can go wrong with the files of a store.
#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum LogError {
    /// A write or a sync failed. Final for the file: nobody tries again.
    #[error("disk error on {file}: {message}")]
    Disk { file: String, message: String },
    /// No room for a new file. Nothing was written, so this one is not final:
    /// the same call works once there is room again.
    #[error("no room on the disk for {0}")]
    Full(String),
    /// This process has too many open files. The disk is well, nothing was written,
    /// and the same call works once there is a handle again.
    #[error(
        "{0} cannot be opened: this process has too many open files. Raise its limit \
         (`ulimit -n`), or connect fewer clients"
    )]
    NoHandles(String),
    /// Bytes are not what was written.
    #[error("damage in {file}: {message}")]
    Damage { file: String, message: String },
    /// A frame that does not follow the one before it.
    #[error("frame {position} does not follow: the log ends at {end} with another hash")]
    NotNext { position: u64, end: u64 },
    #[error("the folder {0} is in use by another process")]
    Locked(String),
    #[error("the folder {0} is on a network file system")]
    NetworkDisk(String),
    #[error("{0} is not in the store")]
    NotFound(String),
    #[error("{0}")]
    Refused(String),
}

pub type LogResult<T> = Result<T, LogError>;

impl LogError {
    pub(crate) fn disk(file: impl Into<String>, message: impl ToString) -> Self {
        Self::Disk {
            file: file.into(),
            message: message.to_string(),
        }
    }

    /// Nothing was written, and the same call can work a little later.
    pub fn is_for_now(&self) -> bool {
        matches!(self, Self::Full(_) | Self::NoHandles(_))
    }

    /// The same error in the middle of a change, where no room is as final as any
    /// other failed write.
    pub(crate) fn last_word(self) -> Self {
        match self {
            Self::Full(file) => Self::disk(file, "no room"),
            Self::NoHandles(file) => Self::disk(file, "too many open files"),
            other => other,
        }
    }

    pub(crate) fn damage(file: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Damage {
            file: file.into(),
            message: message.into(),
        }
    }
}
