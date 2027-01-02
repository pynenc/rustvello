//! A disk that misbehaves when it is told to: the disk of a running process, with
//! orders from a small file. For demos and tests; a normal build does not have it.
//!
//! ```sh
//! RUSTVELLO_TROUBLE=/tmp/disk-1 rustvello celler serve ..
//! echo slow 300 > /tmp/disk-1
//! ```
//!
//! | Order | What the disk does |
//! | --- | --- |
//! | `ok`, or no file | works |
//! | `slow 300` | every flush takes 300 ms longer |
//! | `hang` | a flush does not end until another order comes |
//! | `gone` | every write and every flush fails |
//! | `read-only` | every write fails |
//! | `full` | there is no room for new bytes |
//! | `no-reads` | every read fails |
//!
//! Several orders can stand in the file. After a flush that failed, what was
//! written since the flush before is not in the file any more, and the next flush
//! says that all is well: that is what a system does with a disk that comes back.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use crate::disk::{Disk, DiskFile, DiskLock};
use crate::error::{LogError, LogResult};

/// The variable of the environment that names the file with the orders.
pub const VARIABLE: &str = "RUSTVELLO_TROUBLE";
/// The file is read at most this often.
const LOOK: Duration = Duration::from_millis(20);

/// `disk` under the orders of the file that [`VARIABLE`] names, or as it is when
/// there is no such variable.
pub fn wrap(disk: Arc<dyn Disk>) -> Arc<dyn Disk> {
    match std::env::var_os(VARIABLE).filter(|control| !control.is_empty()) {
        Some(control) => {
            let control = PathBuf::from(control);
            tracing::warn!(file = %control.display(), "this disk makes trouble when it is told to");
            TroubleDisk::new(disk, control)
        }
        None => disk,
    }
}

/// Give the disk with this file an order. It comes into force within 20 ms.
pub fn tell(control: &Path, order: &str) -> io::Result<()> {
    Order::read(order).map_err(|why| io::Error::new(io::ErrorKind::InvalidInput, why))?;
    // The disk never sees half an order.
    let new = control.with_extension("new");
    std::fs::write(&new, order)?;
    std::fs::rename(&new, control)
}

const HANG: u64 = 1;
const GONE: u64 = 1 << 1;
const READ_ONLY: u64 = 1 << 2;
const FULL: u64 = 1 << 3;
const NO_READS: u64 = 1 << 4;
/// Above the bits: the milliseconds that a flush takes longer.
const SLOW: u32 = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Order(u64);

impl Order {
    fn read(text: &str) -> Result<Self, String> {
        let mut order = 0;
        let mut words = text.split_whitespace();
        while let Some(word) = words.next() {
            order |= match word {
                "ok" => 0,
                "hang" => HANG,
                "gone" => GONE,
                "read-only" => READ_ONLY,
                "full" => FULL,
                "no-reads" => NO_READS,
                "slow" => {
                    let ms = words.next().and_then(|ms| ms.parse::<u32>().ok());
                    u64::from(ms.ok_or("`slow` needs a number of milliseconds")?) << SLOW
                }
                other => return Err(format!("no order for a disk: {other:?}")),
            };
        }
        Ok(Self(order))
    }

    fn has(self, what: u64) -> bool {
        self.0 & what != 0
    }

    fn slower_by(self) -> Duration {
        Duration::from_millis(self.0 >> SLOW)
    }
}

/// The orders as they are now.
struct Orders {
    control: PathBuf,
    began: Instant,
    /// When to read the file again, milliseconds since `began`.
    look_at: AtomicU64,
    order: AtomicU64,
    /// A file with a wrong word is told of once.
    told: AtomicBool,
}

impl Orders {
    fn now(&self) -> Order {
        let now = u64::try_from(self.began.elapsed().as_millis()).unwrap_or(u64::MAX);
        if now >= self.look_at.load(Ordering::Relaxed) {
            let next = now + LOOK.as_millis() as u64;
            self.look_at.store(next, Ordering::Relaxed);
            // Without the file nobody can end the trouble: then there is none.
            let text = std::fs::read_to_string(&self.control).unwrap_or_default();
            match Order::read(&text) {
                Ok(order) => self.order.store(order.0, Ordering::Relaxed),
                Err(why) => {
                    if !self.told.swap(true, Ordering::Relaxed) {
                        tracing::error!(file = %self.control.display(), "{why}");
                    }
                }
            }
        }
        Order(self.order.load(Ordering::Relaxed))
    }

    fn may_write(&self, path: &Path) -> LogResult<Order> {
        let order = self.now();
        if order.has(GONE) {
            return Err(broken(path));
        }
        if order.has(READ_ONLY) {
            return Err(LogError::disk(shown(path), "read-only file system"));
        }
        Ok(order)
    }

    fn may_read(&self, path: &Path) -> LogResult<()> {
        if self.now().has(NO_READS) {
            return Err(broken(path));
        }
        Ok(())
    }

    fn flush(&self, path: &Path, flush: impl FnOnce() -> LogResult<()>) -> LogResult<()> {
        let mut order = self.now();
        std::thread::sleep(order.slower_by());
        while order.has(HANG) {
            std::thread::sleep(LOOK);
            order = self.now();
        }
        if order.has(GONE) {
            return Err(broken(path));
        }
        flush()
    }
}

fn shown(path: &Path) -> String {
    path.display().to_string()
}

fn broken(path: &Path) -> LogError {
    LogError::disk(shown(path), "input/output error")
}

fn full(path: &Path) -> LogError {
    LogError::Full(shown(path))
}

/// A disk that does what a file tells it.
pub struct TroubleDisk {
    disk: Arc<dyn Disk>,
    orders: Arc<Orders>,
}

impl TroubleDisk {
    /// `control` does not have to be there.
    pub fn new(disk: Arc<dyn Disk>, control: PathBuf) -> Arc<Self> {
        Arc::new(Self {
            disk,
            orders: Arc::new(Orders {
                control,
                began: Instant::now(),
                look_at: AtomicU64::new(0),
                order: AtomicU64::new(0),
                told: AtomicBool::new(false),
            }),
        })
    }

    fn file(&self, path: &Path, file: Arc<dyn DiskFile>) -> Arc<dyn DiskFile> {
        Arc::new(TroubleFile {
            file,
            path: path.to_owned(),
            orders: Arc::clone(&self.orders),
            unflushed: Mutex::default(),
        })
    }
}

/// What stood there before a write.
struct Before {
    offset: u64,
    bytes: Vec<u8>,
}

struct TroubleFile {
    file: Arc<dyn DiskFile>,
    /// The name it was opened with: a file may get another one later.
    path: PathBuf,
    orders: Arc<Orders>,
    /// Since the last flush, oldest first.
    unflushed: Mutex<Vec<Before>>,
}

impl TroubleFile {
    fn unflushed(&self) -> MutexGuard<'_, Vec<Before>> {
        self.unflushed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl DiskFile for TroubleFile {
    fn write_at(&self, offset: u64, bytes: &[u8]) -> LogResult<()> {
        let order = self.orders.may_write(&self.path)?;
        if order.has(FULL) && offset + bytes.len() as u64 > self.file.len()? {
            return Err(full(&self.path));
        }
        // Bytes that make a file longer have nothing before them, and stay.
        let mut before = vec![0; bytes.len()];
        if self.file.read_at(offset, &mut before).is_ok() {
            self.unflushed().push(Before {
                offset,
                bytes: before,
            });
        }
        self.file.write_at(offset, bytes)
    }

    fn read_at(&self, offset: u64, into: &mut [u8]) -> LogResult<()> {
        self.orders.may_read(&self.path)?;
        self.file.read_at(offset, into)
    }

    fn read_at_uncached(&self, offset: u64, into: &mut [u8]) -> LogResult<()> {
        self.orders.may_read(&self.path)?;
        self.file.read_at_uncached(offset, into)
    }

    fn sync(&self) -> LogResult<()> {
        // What is written while this one waits belongs to the next one.
        let unflushed = std::mem::take(&mut *self.unflushed());
        let done = self.orders.flush(&self.path, || self.file.sync());
        if done.is_err() {
            for before in unflushed.iter().rev() {
                self.file.write_at(before.offset, &before.bytes)?;
            }
        }
        done
    }

    fn len(&self) -> LogResult<u64> {
        self.file.len()
    }
}

impl Disk for TroubleDisk {
    fn create_dir_all(&self, path: &Path) -> LogResult<()> {
        if !self.disk.exists(path)? {
            self.orders.may_write(path)?;
        }
        self.disk.create_dir_all(path)
    }

    fn lock(&self, path: &Path) -> LogResult<Box<dyn DiskLock>> {
        self.orders.may_write(path)?;
        self.disk.lock(path)
    }

    fn create(&self, path: &Path, size: u64) -> LogResult<Arc<dyn DiskFile>> {
        if self.orders.may_write(path)?.has(FULL) && size > 0 {
            return Err(full(path));
        }
        Ok(self.file(path, self.disk.create(path, size)?))
    }

    fn open(&self, path: &Path) -> LogResult<Arc<dyn DiskFile>> {
        self.orders.may_read(path)?;
        Ok(self.file(path, self.disk.open(path)?))
    }

    fn exists(&self, path: &Path) -> LogResult<bool> {
        self.orders.may_read(path)?;
        self.disk.exists(path)
    }

    fn list(&self, path: &Path) -> LogResult<Vec<PathBuf>> {
        self.orders.may_read(path)?;
        self.disk.list(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> LogResult<()> {
        self.orders.may_write(from)?;
        self.disk.rename(from, to)
    }

    fn remove(&self, path: &Path) -> LogResult<()> {
        self.orders.may_write(path)?;
        self.disk.remove(path)
    }

    fn sync_dir(&self, path: &Path) -> LogResult<()> {
        self.orders.flush(path, || self.disk.sync_dir(path))
    }

    fn free(&self, path: &Path) -> LogResult<u64> {
        let order = self.orders.now();
        if order.has(GONE) {
            return Err(broken(path));
        }
        if order.has(FULL) {
            return Ok(0);
        }
        self.disk.free(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::disk::RealDisk;

    struct Made {
        folder: tempfile::TempDir,
        disk: Arc<TroubleDisk>,
    }

    impl Made {
        fn new() -> Self {
            let folder = tempfile::TempDir::new().unwrap();
            let disk = TroubleDisk::new(RealDisk::new(), folder.path().join("orders"));
            Self { folder, disk }
        }

        /// In force at once.
        fn tell(&self, order: &str) {
            tell(&self.disk.orders.control, order).unwrap();
            self.disk.orders.look_at.store(0, Ordering::Relaxed);
        }

        fn at(&self, name: &str) -> PathBuf {
            self.folder.path().join(name)
        }
    }

    fn read(file: &dyn DiskFile) -> [u8; 4] {
        let mut bytes = [0; 4];
        file.read_at(0, &mut bytes).unwrap();
        bytes
    }

    #[test]
    fn each_order_breaks_what_it_names_and_nothing_else() {
        let made = Made::new();
        let file = made.disk.create(&made.at("a"), 4).unwrap();
        let mut bytes = [0; 4];
        for (order, writes, flushes, reads, grows) in [
            ("ok", true, true, true, true),
            ("slow 1", true, true, true, true),
            ("gone", false, false, true, false),
            ("read-only", false, true, true, false),
            ("full", true, true, true, false),
            ("no-reads", true, true, false, true),
            ("gone no-reads", false, false, false, false),
            ("", true, true, true, true),
        ] {
            made.tell(order);
            assert_eq!(file.write_at(0, b"data").is_ok(), writes, "{order}");
            assert_eq!(file.sync().is_ok(), flushes, "{order}");
            assert_eq!(made.disk.sync_dir(made.folder.path()).is_ok(), flushes);
            assert_eq!(file.read_at(0, &mut bytes).is_ok(), reads, "{order}");
            assert_eq!(made.disk.open(&made.at("a")).is_ok(), reads, "{order}");
            let new = made.disk.create(&made.at("b"), 4);
            assert_eq!(new.is_ok(), grows, "{order}");
            if grows {
                made.disk.remove(&made.at("b")).unwrap();
            }
        }
        made.tell("full");
        assert_eq!(file.write_at(2, b"data"), Err(full(&made.at("a"))));
        assert_eq!(made.disk.free(made.folder.path()), Ok(0));
        assert!(tell(&made.at("orders"), "slow").is_err());
        assert!(tell(&made.at("orders"), "on fire").is_err());
    }

    #[test]
    fn a_flush_that_hangs_ends_with_the_next_order() {
        let made = Made::new();
        let file = made.disk.create(&made.at("a"), 4).unwrap();
        made.tell("hang");
        std::thread::scope(|scope| {
            let flush = scope.spawn(|| file.sync());
            std::thread::sleep(3 * LOOK);
            assert!(!flush.is_finished());
            // Not `made.tell`: the disk has to see it by itself.
            tell(&made.at("orders"), "ok").unwrap();
            flush.join().unwrap().unwrap();
        });
    }

    #[test]
    fn what_a_failed_flush_did_not_bring_to_the_disk_is_lost_without_a_word() {
        let made = Made::new();
        let file = made.disk.create(&made.at("a"), 4).unwrap();
        file.write_at(0, b"old.").unwrap();
        file.sync().unwrap();
        file.write_at(0, b"new.").unwrap();
        file.write_at(1, b"ew").unwrap();
        made.tell("gone");
        file.sync().unwrap_err();
        assert_eq!(&read(&*file), b"old.");
        made.tell("ok");
        file.sync().unwrap();
        assert_eq!(&read(&*file), b"old.");
    }
}
