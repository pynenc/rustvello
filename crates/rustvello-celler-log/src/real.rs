//! The real disk, with `std::fs`.

use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Once, OnceLock};

use crate::disk::{Disk, DiskFile, DiskLock};
use crate::error::{LogError, LogResult};
use crate::handles;

/// Zeros are written, and direct reads are aligned, in these sizes.
const FILL: usize = 1024 * 1024;
const ALIGN: usize = 4096;

/// The disk of this machine.
#[derive(Debug, Clone, Copy, Default)]
pub struct RealDisk;

impl RealDisk {
    #[allow(clippy::new_ret_no_self)]
    pub fn new() -> Arc<dyn Disk> {
        Arc::new(Self)
    }
}

fn shown(path: &Path) -> String {
    path.display().to_string()
}

fn failed(path: &Path, error: &io::Error) -> LogError {
    match error.kind() {
        ErrorKind::NotFound => LogError::NotFound(shown(path)),
        ErrorKind::StorageFull | ErrorKind::QuotaExceeded => LogError::Full(shown(path)),
        _ if handles::is_none_left(error) => LogError::NoHandles(shown(path)),
        _ => LogError::disk(shown(path), error),
    }
}

/// Once per process: the next files are on the same disk.
fn warn_cached(path: &Path, error: &io::Error) {
    static TOLD: Once = Once::new();
    TOLD.call_once(|| {
        tracing::warn!(file = %path.display(), %error,
            "this disk cannot be read past the cache; the cache is dropped instead");
    });
}

struct RealLock {
    _file: File,
}

impl DiskLock for RealLock {}

struct RealFile {
    file: File,
    path: PathBuf,
    /// A second handle that goes past the cache; `None` when there is none here.
    direct: OnceLock<Option<File>>,
}

impl RealFile {
    fn shared(file: File, path: &Path) -> Arc<dyn DiskFile> {
        Arc::new(Self {
            file,
            path: path.to_path_buf(),
            direct: OnceLock::new(),
        })
    }

    fn failed(&self, error: &io::Error) -> LogError {
        failed(&self.path, error)
    }
}

impl DiskFile for RealFile {
    fn write_at(&self, offset: u64, bytes: &[u8]) -> LogResult<()> {
        at::write(&self.file, offset, bytes).map_err(|e| self.failed(&e))
    }

    fn read_at(&self, offset: u64, into: &mut [u8]) -> LogResult<()> {
        at::read(&self.file, offset, into).map_err(|e| self.failed(&e))
    }

    fn read_at_uncached(&self, offset: u64, into: &mut [u8]) -> LogResult<()> {
        let direct = self
            .direct
            .get_or_init(|| match uncached::open(&self.path) {
                Ok(file) => Some(file),
                Err(error) => {
                    warn_cached(&self.path, &error);
                    None
                }
            });
        if let Some(direct) = direct {
            match read_aligned(direct, offset, into) {
                Ok(()) => return Ok(()),
                Err(e) if e.kind() == ErrorKind::InvalidInput => warn_cached(&self.path, &e),
                Err(e) => return Err(self.failed(&e)),
            }
        }
        uncached::drop_cache(&self.file);
        self.read_at(offset, into)
    }

    /// Without the times of the file, which nobody reads. On Linux to flush them too can
    /// mean to wait for what was written into other files. The size does go along.
    fn sync(&self) -> LogResult<()> {
        self.file.sync_data().map_err(|e| self.failed(&e))
    }

    fn len(&self) -> LogResult<u64> {
        self.file
            .metadata()
            .map(|m| m.len())
            .map_err(|e| self.failed(&e))
    }
}

/// Reads whole aligned pieces into aligned memory, as direct reads ask for.
fn read_aligned(file: &File, offset: u64, into: &mut [u8]) -> io::Result<()> {
    if into.is_empty() {
        return Ok(());
    }
    let skip = (offset % ALIGN as u64) as usize;
    let from = offset - skip as u64;
    let need = skip + into.len();
    let size = need.next_multiple_of(ALIGN);
    let mut memory = vec![0; size + ALIGN];
    let start = memory.as_ptr().align_offset(ALIGN);
    let piece = &mut memory[start..start + size];
    let mut have = 0;
    while have < need {
        match at::read_some(file, from + have as u64, &mut piece[have..]) {
            Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
            Ok(n) => have += n,
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    into.copy_from_slice(&piece[skip..need]);
    Ok(())
}

impl Disk for RealDisk {
    fn create_dir_all(&self, path: &Path) -> LogResult<()> {
        // Every new folder is a new name in its parent, and that needs a sync.
        let new: Vec<&Path> = path
            .ancestors()
            .take_while(|p| !p.as_os_str().is_empty() && !p.exists())
            .collect();
        std::fs::create_dir_all(path).map_err(|e| failed(path, &e))?;
        for folder in new {
            match folder.parent() {
                Some(parent) if !parent.as_os_str().is_empty() => self.sync_dir(parent)?,
                _ => self.sync_dir(Path::new("."))?,
            }
        }
        Ok(())
    }

    fn lock(&self, path: &Path) -> LogResult<Box<dyn DiskLock>> {
        match network::check(path) {
            Some(true) => return Err(LogError::NetworkDisk(shown(path))),
            Some(false) => {}
            None => tracing::warn!(folder = %path.display(),
                "cannot tell whether this folder is on a network file system"),
        }
        let name = path.join("LOCK");
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&name)
            .map_err(|e| failed(&name, &e))?;
        match file.try_lock() {
            Ok(()) => Ok(Box::new(RealLock { _file: file })),
            Err(TryLockError::WouldBlock) => Err(LogError::Locked(shown(path))),
            Err(TryLockError::Error(e)) => Err(failed(&name, &e)),
        }
    }

    fn create(&self, path: &Path, size: u64) -> LogResult<Arc<dyn DiskFile>> {
        let mut new = OpenOptions::new();
        new.create_new(true).read(true).write(true);
        let file = handles::open(|| new.open(path)).map_err(|e| failed(path, &e))?;
        let zeros = vec![0; FILL.min(usize::try_from(size).unwrap_or(FILL))];
        let mut offset = 0;
        while offset < size {
            let piece = &zeros[..zeros.len().min((size - offset) as usize)];
            if let Err(e) = at::write(&file, offset, piece) {
                // Half a file would only take room.
                let _ = std::fs::remove_file(path);
                return Err(failed(path, &e));
            }
            offset += piece.len() as u64;
        }
        Ok(RealFile::shared(file, path))
    }

    fn open(&self, path: &Path) -> LogResult<Arc<dyn DiskFile>> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .or_else(|e| {
                // Enough for a reader.
                match e.kind() {
                    ErrorKind::PermissionDenied | ErrorKind::ReadOnlyFilesystem => File::open(path),
                    _ => Err(e),
                }
            })
            .map_err(|e| failed(path, &e))?;
        Ok(RealFile::shared(file, path))
    }

    fn exists(&self, path: &Path) -> LogResult<bool> {
        path.try_exists().map_err(|e| failed(path, &e))
    }

    fn list(&self, path: &Path) -> LogResult<Vec<PathBuf>> {
        let mut out = std::fs::read_dir(path)
            .and_then(|entries| {
                entries
                    .map(|e| e.map(|e| e.path()))
                    .collect::<io::Result<Vec<_>>>()
            })
            .map_err(|e| failed(path, &e))?;
        out.sort();
        Ok(out)
    }

    fn rename(&self, from: &Path, to: &Path) -> LogResult<()> {
        std::fs::rename(from, to).map_err(|e| failed(from, &e))
    }

    fn remove(&self, path: &Path) -> LogResult<()> {
        std::fs::remove_file(path).map_err(|e| failed(path, &e))
    }

    #[cfg(unix)]
    fn sync_dir(&self, path: &Path) -> LogResult<()> {
        handles::open(|| File::open(path))
            .and_then(|dir| dir.sync_all())
            .map_err(|e| failed(path, &e))
    }

    /// A folder cannot be synced here; the system keeps its names in a journal.
    #[cfg(not(unix))]
    fn sync_dir(&self, _path: &Path) -> LogResult<()> {
        Ok(())
    }

    fn free(&self, path: &Path) -> LogResult<u64> {
        free::bytes(path).map_err(|e| failed(path, &e))
    }
}

#[cfg(unix)]
mod at {
    use std::fs::File;
    use std::io;
    use std::os::unix::fs::FileExt;

    pub fn write(file: &File, offset: u64, bytes: &[u8]) -> io::Result<()> {
        file.write_all_at(bytes, offset)
    }
    pub fn read(file: &File, offset: u64, into: &mut [u8]) -> io::Result<()> {
        file.read_exact_at(into, offset)
    }
    pub fn read_some(file: &File, offset: u64, into: &mut [u8]) -> io::Result<usize> {
        file.read_at(into, offset)
    }
}

#[cfg(windows)]
mod at {
    use std::fs::File;
    use std::io::{self, ErrorKind};
    use std::os::windows::fs::FileExt;

    pub fn write(file: &File, mut offset: u64, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            match file.seek_write(bytes, offset) {
                Ok(0) => return Err(ErrorKind::WriteZero.into()),
                Ok(n) => {
                    bytes = &bytes[n..];
                    offset += n as u64;
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
    pub fn read(file: &File, mut offset: u64, mut into: &mut [u8]) -> io::Result<()> {
        while !into.is_empty() {
            match file.seek_read(into, offset) {
                Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
                Ok(n) => {
                    into = &mut into[n..];
                    offset += n as u64;
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
    pub fn read_some(file: &File, offset: u64, into: &mut [u8]) -> io::Result<usize> {
        file.seek_read(into, offset)
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
mod uncached {
    use std::fs::{File, OpenOptions};
    use std::io;
    use std::os::unix::fs::OpenOptionsExt;
    use std::path::Path;

    use rustix::fs::{fadvise, Advice, OFlags};

    /// `O_DIRECT`: the system first writes what it still holds, then reads the disk.
    pub fn open(path: &Path) -> io::Result<File> {
        OpenOptions::new()
            .read(true)
            .custom_flags(OFlags::DIRECT.bits() as i32)
            .open(path)
    }

    pub fn drop_cache(file: &File) {
        if let Err(error) = fadvise(file, 0, None, Advice::DontNeed) {
            tracing::warn!(%error, "the cache of a file could not be dropped");
        }
    }
}

#[cfg(target_vendor = "apple")]
mod uncached {
    use std::fs::File;
    use std::io;
    use std::path::Path;

    /// `F_NOCACHE`: nothing new enters the cache. What is in it already may
    /// still be served from there; macOS has no call to forbid that. So a start
    /// writes the frames again that no mark calls synced.
    pub fn open(path: &Path) -> io::Result<File> {
        let file = File::open(path)?;
        rustix::fs::fcntl_nocache(&file, true)?;
        Ok(file)
    }

    pub fn drop_cache(_file: &File) {}
}

#[cfg(not(any(target_os = "linux", target_os = "android", target_vendor = "apple")))]
mod uncached {
    use std::fs::File;
    use std::io;
    use std::path::Path;

    pub fn open(_path: &Path) -> io::Result<File> {
        Err(io::ErrorKind::Unsupported.into())
    }

    pub fn drop_cache(_file: &File) {}
}

#[cfg(any(target_os = "linux", target_os = "android"))]
mod network {
    use std::path::Path;

    /// The numbers `statfs(2)` gives for file systems that other machines share.
    const SHARED: [u64; 16] = [
        0x6969,      // nfs
        0x517b,      // smb
        0xfe53_4d42, // smb2
        0xff53_4d42, // cifs
        0x00c3_6400, // ceph
        0x5346_414f, // afs
        0x6b41_4653, // kafs
        0x0102_1997, // 9p
        0x7375_7245, // coda
        0x0bd0_0bd0, // lustre
        0x0116_1970, // gfs2
        0x7461_636f, // ocfs2
        0x1983_0326, // beegfs
        0x4750_4653, // gpfs
        0x2003_0528, // orangefs
        0xaad7_aaea, // panfs
    ];
    /// A program behind it: a local disk, a machine's folder or a bucket.
    const FUSE: u64 = 0x6573_5546;

    /// Whether the folder is on a network file system; `None` when nobody can tell.
    #[allow(clippy::unnecessary_cast)] // the field has another type on other machines
    pub fn check(path: &Path) -> Option<bool> {
        let kind = rustix::fs::statfs(path).ok()?.f_type as u64 & 0xffff_ffff;
        if kind == FUSE {
            return None;
        }
        Some(SHARED.contains(&kind))
    }
}

#[cfg(target_vendor = "apple")]
mod network {
    use std::path::Path;

    const LOCAL: u32 = 0x1000;

    /// Whether the folder is on a network file system; `None` when nobody can tell.
    pub fn check(path: &Path) -> Option<bool> {
        Some(rustix::fs::statfs(path).ok()?.f_flags & LOCAL == 0)
    }
}

#[cfg(not(any(target_os = "linux", target_os = "android", target_vendor = "apple")))]
mod network {
    use std::path::Path;

    pub fn check(_path: &Path) -> Option<bool> {
        None
    }
}

#[cfg(target_vendor = "apple")]
mod free {
    use std::io;
    use std::path::Path;

    pub fn bytes(path: &Path) -> io::Result<u64> {
        // `statvfs` counts blocks in 32 bits here, `statfs` in 64.
        let s = rustix::fs::statfs(path)?;
        Ok(s.f_bavail.saturating_mul(u64::from(s.f_bsize)))
    }
}

#[cfg(all(unix, not(target_vendor = "apple")))]
mod free {
    use std::io;
    use std::path::Path;

    pub fn bytes(path: &Path) -> io::Result<u64> {
        let s = rustix::fs::statvfs(path)?;
        Ok(s.f_bavail.saturating_mul(s.f_frsize))
    }
}

#[cfg(not(unix))]
mod free {
    use std::io;
    use std::path::Path;

    /// Unknown here, so nobody is refused for it.
    pub fn bytes(_path: &Path) -> io::Result<u64> {
        Ok(u64::MAX)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_is_made_at_full_size_with_zeros_and_its_name_is_taken_once() {
        let folder = tempfile::TempDir::new().unwrap();
        let disk = RealDisk::new();
        let path = folder.path().join("a");
        let size = FILL as u64 + 4097;
        let file = disk.create(&path, size).unwrap();
        assert_eq!(file.len().unwrap(), size);
        let mut all = vec![1; size as usize];
        file.read_at(0, &mut all).unwrap();
        assert!(crate::frame::all_zero(&all));
        assert!(disk.create(&path, 1).is_err());
        assert!(disk.exists(&path).unwrap());
        assert_eq!(disk.list(folder.path()).unwrap(), vec![path.clone()]);
        disk.remove(&path).unwrap();
        assert!(matches!(disk.open(&path), Err(LogError::NotFound(_))));
    }

    #[test]
    fn reads_past_the_cache_give_the_same_bytes_at_any_offset() {
        let folder = tempfile::TempDir::new().unwrap();
        let disk = RealDisk::new();
        let file = disk.create(&folder.path().join("a"), 0).unwrap();
        let bytes: Vec<u8> = (0..20_000_u32).map(|n| (n % 251) as u8).collect();
        file.write_at(0, &bytes).unwrap();
        file.sync().unwrap();
        for (from, to) in [
            (0, 20_000),
            (1, 2),
            (4095, 4097),
            (8192, 12_288),
            (19_999, 20_000),
        ] {
            let mut read = vec![0; to - from];
            file.read_at_uncached(from as u64, &mut read).unwrap();
            assert_eq!(read, bytes[from..to], "{from}..{to}");
        }
        let mut more = vec![0; 2];
        assert!(file.read_at_uncached(19_999, &mut more).is_err());
        assert!(file.read_at(19_999, &mut more).is_err());
    }

    #[test]
    fn a_second_holder_of_the_lock_is_refused() {
        let folder = tempfile::TempDir::new().unwrap();
        let first = RealDisk::new().lock(folder.path()).unwrap();
        assert!(matches!(
            RealDisk::new().lock(folder.path()),
            Err(LogError::Locked(_))
        ));
        drop(first);
        RealDisk::new().lock(folder.path()).unwrap();
    }

    #[test]
    fn folders_are_made_with_their_parents_and_know_their_room() {
        let folder = tempfile::TempDir::new().unwrap();
        let disk = RealDisk::new();
        let deep = folder.path().join("a/b/c");
        disk.create_dir_all(&deep).unwrap();
        disk.create_dir_all(&deep).unwrap();
        disk.sync_dir(&deep).unwrap();
        assert!(disk.free(&deep).unwrap() > 0);
    }
}
