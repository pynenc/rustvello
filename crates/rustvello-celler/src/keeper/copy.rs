//! Files from another keeper: the ones that a copy lacks, or a whole store into
//! an empty folder. And where the folders of a keeper are.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};
use std::{fmt, iter};

use bytes::Bytes;
use rustvello_celler_log::disk::{Disk, DiskLock};
use rustvello_celler_log::folder::{Facts, Kind as FileKind, Naming, SnapshotNote};
use rustvello_celler_log::{End, Folder, Frame, LogError, Options};
use rustvello_core::error::{InfraErrorKind, RustvelloError, RustvelloResult};
use tokio::task::JoinSet;

use super::decider::{folder_answer, on_folder, Back, FolderWork};
use super::files::{from_log, StoreFiles};
use super::folder_store::{begin_file, blocking, end_files};
use super::gate::ask_again;
use crate::net::conn::Conn;
use crate::net::wire::{Ask, Tell};
use crate::net::{ask_one, told, FileInfo, FolderInfo, Tried};

/// Files that are fetched at the same time.
const AT_ONCE: usize = 32;
/// Frames that a new folder takes between two syncs: so many, or so many bytes.
const FRAMES: usize = 1_024;
const FRAME_BYTES: usize = 16 << 20;
/// How long a copy that has already got files waits for the other keeper, which may start
/// again. It keeps its files for longer than that.
const COMES_BACK: Duration = Duration::from_secs(30);
const ASK_AGAIN: Duration = Duration::from_millis(200);

/// How far a whole copy has come. It can take long: this tells a slow one from
/// one that hangs.
#[derive(Debug, Default)]
pub(crate) struct CopyProgress {
    files: AtomicU64,
    of: AtomicU64,
    bytes: AtomicU64,
}

impl CopyProgress {
    fn begins(&self, files: usize) {
        self.of
            .store(u64::try_from(files).unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    fn files(&self) -> u64 {
        self.files.load(Ordering::Relaxed)
    }

    /// Only files that the own folder has now, or that nobody needs any more.
    fn has_files(&self, files: usize) {
        let files = u64::try_from(files).unwrap_or(u64::MAX);
        self.files.fetch_add(files, Ordering::Relaxed);
    }

    fn has_bytes(&self, bytes: usize) {
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
    }
}

impl fmt::Display for CopyProgress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let [files, of, bytes] =
            [&self.files, &self.of, &self.bytes].map(|count| count.load(Ordering::Relaxed));
        write!(
            f,
            "{files} of {of} files are here, {} KB so far",
            bytes >> 10
        )
    }
}

fn lost(conn: &Conn) -> RustvelloError {
    let why = conn.why_gone();
    ask_again(format!(
        "the connection to the other keeper was lost: {why}"
    ))
}

/// The connection broke, while the question or while its answer was on the way, or the
/// other keeper cannot answer now.
fn is_lost(error: &RustvelloError) -> bool {
    let RustvelloError::Infrastructure { kind, .. } = error else {
        return false;
    };
    *kind == InfraErrorKind::Connection
}

/// What an answer says that is not the one that was asked for.
fn refusal(tell: Tell, body: &[u8]) -> RustvelloError {
    match told::<()>(tell, body) {
        Some(Tried::Error(error)) => error,
        Some(Tried::Lost(why)) => ask_again(why),
        _ => ask_again("the other keeper gave an answer to another question"),
    }
}

pub(crate) async fn look_at_folder(conn: &Conn) -> RustvelloResult<FolderInfo> {
    ask_one(conn, |no| Ask::LookAtFolder { no }, &()).await
}

/// Fetch a file, without its name yet; nothing when the own folder has it, or
/// when the other side has removed it meanwhile.
async fn get_file(
    conn: &Conn,
    back: &Arc<dyn Back>,
    files: &Arc<StoreFiles>,
    info: &FileInfo,
    progress: &CopyProgress,
) -> RustvelloResult<Option<Naming>> {
    let kind = FileKind::from(info.kind);
    let Some(mut file) = begin_file(back, files, kind, &info.name).await? else {
        progress.has_files(1);
        return Ok(None);
    };
    let question = |no| Ask::GetFile {
        no,
        kind: info.kind,
        name: info.name.clone(),
    };
    let mut question = conn.ask(question, Bytes::new()).await?;
    loop {
        let (last, piece) = match question.next().await.ok_or_else(|| lost(conn))? {
            (Tell::Piece { last, .. }, piece) => (last, piece),
            (Tell::NoFile { .. }, _) => {
                progress.has_files(1);
                return Ok(None);
            }
            (tell, body) => return Err(refusal(tell, &body)),
        };
        progress.has_bytes(piece.len());
        file = blocking(move || {
            file.write(&piece)?;
            if last {
                file.finish()?;
            }
            Ok(file)
        })
        .await?
        .map_err(from_log)?;
        if last {
            break;
        }
    }
    if file.size() != info.size || file.hash() != info.hash {
        return Err(RustvelloError::payload_corrupt(format!(
            "the file {} was changed on its way between two keepers",
            info.name
        )));
    }
    Ok(Some(Naming {
        file,
        kind,
        name: info.name.clone(),
        note: info.note.clone(),
    }))
}

/// Fetch those of these files that the own folder does not have. All that came
/// meanwhile get their names together: each naming waits three times for the disk,
/// and a store can have many thousand small files.
pub(crate) async fn get_files(
    conn: &Arc<Conn>,
    back: &Arc<dyn Back>,
    files: &Arc<StoreFiles>,
    wanted: Vec<FileInfo>,
) -> RustvelloResult<()> {
    get_files_of(conn, back, files, wanted, &Arc::default()).await
}

async fn get_files_of(
    conn: &Arc<Conn>,
    back: &Arc<dyn Back>,
    files: &Arc<StoreFiles>,
    wanted: Vec<FileInfo>,
    progress: &Arc<CopyProgress>,
) -> RustvelloResult<()> {
    let reader = files.reader().clone();
    let mut missing = wanted
        .into_iter()
        .filter(move |info| !matches!(reader.file(info.kind.into(), &info.name), Ok(Some(_))));
    let mut fetches = JoinSet::new();
    loop {
        while fetches.len() < AT_ONCE {
            let Some(info) = missing.next() else { break };
            let (conn, back, files) = (Arc::clone(conn), Arc::clone(back), Arc::clone(files));
            let progress = Arc::clone(progress);
            fetches.spawn(async move { get_file(&conn, &back, &files, &info, &progress).await });
        }
        let Some(first) = fetches.join_next().await else {
            return Ok(());
        };
        let (mut fetched, mut failed) = (Vec::new(), None);
        for done in iter::once(first).chain(iter::from_fn(|| fetches.try_join_next())) {
            let done = done.map_err(|error| RustvelloError::Internal {
                message: format!("a file was not fetched: {error}"),
            });
            match done.flatten() {
                Ok(file) => fetched.extend(file),
                Err(error) => failed = Some(error),
            }
        }
        // Also when another one failed: the next try need not bring these again.
        if !fetched.is_empty() {
            let count = fetched.len();
            end_files(back, files, fetched).await?;
            progress.has_files(count);
        }
        if let Some(error) = failed {
            return Err(error);
        }
    }
}

/// A folder that nobody serves yet.
pub(crate) struct Direct(pub(crate) Mutex<Folder>);

impl Back for Direct {
    fn frame(&self, _: Frame) {}

    fn folder(&self, work: FolderWork) {
        work(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner));
    }
}

/// Copy the store of another keeper into a new, empty folder: its files, then
/// the frames after its newest proven snapshot (rule 20), and before them those
/// with the texts that its rows name. The writer goes on meanwhile. Without a
/// snapshot the folder stays empty: the log comes later.
///
/// The files are nearly all of it. When the connection breaks, the copy goes on with
/// another one and the files that it lacks, as long as each one brings some. The other
/// keeper has [`COMES_BACK`] to answer again.
pub(crate) async fn copy_store(
    connect: impl AsyncFn() -> RustvelloResult<Arc<Conn>>,
    folder: Folder,
    progress: &Arc<CopyProgress>,
) -> RustvelloResult<()> {
    let files = Arc::new(StoreFiles::new(folder.reader(), 0));
    let back: Arc<dyn Back> = Arc::new(Direct(Mutex::new(folder)));
    let conn = &connect().await?;
    let info = look_at_folder(conn).await?;
    let snapshot = info
        .files
        .iter()
        .filter(|file| FileKind::from(file.kind) == FileKind::Snapshot && file.proven)
        .filter_map(|file| SnapshotNote::from_bytes(&file.note).map(|note| (file.clone(), note)))
        .max_by_key(|(_, note)| note.end.position);
    let others = |info: &FolderInfo| {
        let others = info.files.iter();
        let others = others.filter(|file| FileKind::from(file.kind) != FileKind::Snapshot);
        others.cloned().collect::<Vec<_>>()
    };
    let wanted = others(&info);
    progress.begins(wanted.len() + usize::from(snapshot.is_some()));
    let mut accepted = 0;
    if let Some((file, note)) = snapshot {
        if let Some(fetched) = get_file(conn, &back, &files, &file, progress).await? {
            end_files(&back, &files, vec![fetched]).await?;
            progress.has_files(1);
        }
        // What the other one has removed since then, no row there needs any more.
        let from = later(note.texts, info.before);
        folder_answer(on_folder(&*back, move |folder| folder.start_after(from)).await)?;
        accepted = get_log(conn, &back, from.position, progress).await?;
        if accepted < note.end.position {
            return Err(ask_again(
                "the log came only up to the middle of a snapshot",
            ));
        }
        let reader = files.reader().clone();
        let begin = blocking(move || reader.end_at(note.begin.position)).await?;
        if begin.map_err(from_log)? != Some(note.begin) {
            return Err(RustvelloError::payload_corrupt(
                "the log that came does not lead to the snapshot".to_owned(),
            ));
        }
        // It was proven where it was made, and every byte came as it was there.
        let name = file.name;
        let proven = on_folder(&*back, move |folder| {
            folder.set_proven(FileKind::Snapshot, &name)
        });
        folder_answer(proven.await)?;
    }
    let mut before = progress.files();
    let mut fetched = get_files_of(conn, &back, &files, wanted, progress).await;
    while let Err(error) = fetched {
        if !is_lost(&error) || progress.files() == before {
            return Err(error);
        }
        tracing::info!(%error, %progress, "the copy goes on with the files that it lacks");
        before = progress.files();
        let (conn, now) = &look_again(&connect).await?;
        if now.store != info.store {
            return Err(error);
        }
        fetched = get_files_of(conn, &back, &files, others(now), progress).await;
    }
    let facts = Facts {
        store: info.store,
        epoch: 0,
        accepted,
        format: info.format,
        grounds: Vec::new(),
    };
    folder_answer(on_folder(&*back, move |folder| folder.set_facts(facts)).await)
}

/// Another connection, and what the other keeper has now. It may need a moment.
async fn look_again(
    connect: impl AsyncFn() -> RustvelloResult<Arc<Conn>>,
) -> RustvelloResult<(Arc<Conn>, FolderInfo)> {
    let begin = Instant::now();
    loop {
        let look = async {
            let conn = connect().await?;
            let info = look_at_folder(&conn).await?;
            Ok((conn, info))
        };
        match look.await {
            Err(error) if is_lost(&error) && begin.elapsed() < COMES_BACK => {
                tokio::time::sleep(ASK_AGAIN).await;
            }
            looked => return looked,
        }
    }
}

/// The later one of two ends of the same log.
pub(crate) fn later(a: End, b: End) -> End {
    if b.position > a.position {
        b
    } else {
        a
    }
}

/// Append the accepted frames after this position; the last position.
pub(crate) async fn get_log(
    conn: &Conn,
    back: &Arc<dyn Back>,
    after: u64,
    progress: &CopyProgress,
) -> RustvelloResult<u64> {
    let mut question = conn
        .ask(|no| Ask::GetLog { no, after }, Bytes::new())
        .await?;
    let mut end = after;
    let (mut frames, mut bytes) = (Vec::new(), 0);
    loop {
        let (last, piece) = match question.next().await.ok_or_else(|| lost(conn))? {
            (Tell::Piece { last, .. }, piece) => (last, piece),
            (tell, body) => return Err(refusal(tell, &body)),
        };
        if !piece.is_empty() {
            let frame = Frame::read(&piece).map_err(from_log)?;
            let frame = frame.ok_or_else(|| ask_again("a frame came without its end"))?;
            end = frame.head.position;
            bytes += piece.len();
            progress.has_bytes(piece.len());
            frames.push(frame);
        }
        if last || frames.len() >= FRAMES || bytes >= FRAME_BYTES {
            let batch = std::mem::take(&mut frames);
            bytes = 0;
            let back = Arc::clone(back);
            let written = blocking(move || {
                on_folder(&*back, move |folder| {
                    for frame in &batch {
                        folder.append(frame)?;
                    }
                    folder.sync()
                })
                .blocking_recv()
            });
            folder_answer(written.await?)?;
        }
        if last {
            return Ok(end);
        }
    }
}

// --- Folders ---

/// Names the folder in use, beside the others.
const CURRENT: &str = "current";
const STORE: &str = "store-";

fn is_store(name: &str) -> bool {
    let number = name.strip_prefix(STORE).unwrap_or_default();
    !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit())
}

/// The number of a folder with a store; 0 for the first store, in the root.
fn store_number(path: &Path) -> u64 {
    let name = path.file_name().and_then(|name| name.to_str());
    let number = name.and_then(|name| name.strip_prefix(STORE));
    number.and_then(|number| number.parse().ok()).unwrap_or(0)
}

/// The folder in which the store of a keeper is now. A keeper that had to take
/// a full copy has it in a folder of its own inside the one of its settings.
pub fn store_folder(folder: &Path) -> PathBuf {
    match std::fs::read_to_string(folder.join(CURRENT)) {
        Ok(name) if is_store(name.trim()) => folder.join(name.trim()),
        _ => folder.to_owned(),
    }
}

/// The folders of one keeper. The first store is in the root itself.
pub(crate) struct Layout {
    root: PathBuf,
    disk: Arc<dyn Disk>,
    /// Holds the root while the store is not in it (rule 8).
    held: Option<Box<dyn DiskLock>>,
    next: u64,
}

impl Layout {
    pub fn open(root: &Path, disk: Arc<dyn Disk>) -> RustvelloResult<Self> {
        disk.create_dir_all(root).map_err(from_log)?;
        let mut layout = Self {
            root: root.to_owned(),
            disk,
            held: None,
            next: 1,
        };
        for name in layout.stores() {
            layout.next = layout.next.max(store_number(Path::new(&name)) + 1);
        }
        if layout.path() != layout.root {
            layout.hold(Duration::ZERO)?;
        }
        Ok(layout)
    }

    pub fn path(&self) -> PathBuf {
        store_folder(&self.root)
    }

    fn stores(&self) -> Vec<String> {
        let entries = std::fs::read_dir(&self.root)
            .into_iter()
            .flatten()
            .flatten();
        let names = entries.filter_map(|entry| entry.file_name().into_string().ok());
        names.filter(|name| is_store(name)).collect()
    }

    /// The own last life may keep the lock for a moment.
    fn hold(&mut self, patience: Duration) -> RustvelloResult<()> {
        let begin = Instant::now();
        while self.held.is_none() {
            match self.disk.lock(&self.root) {
                Ok(held) => self.held = Some(held),
                Err(LogError::Locked(_)) if begin.elapsed() < patience => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(error) => return Err(from_log(error)),
            }
        }
        Ok(())
    }

    /// A new folder that is not in use yet.
    pub fn make(&mut self) -> RustvelloResult<PathBuf> {
        self.hold(Duration::from_secs(10))?;
        self.remove_unfinished();
        let path = self.root.join(format!("{STORE}{}", self.next));
        self.next += 1;
        self.disk.create_dir_all(&path).map_err(from_log)?;
        Ok(path)
    }

    /// Copies that a stop of the process cut short: nothing uses them, and a few
    /// of them fill the disk.
    fn remove_unfinished(&self) {
        let current = store_number(&self.path());
        if current == 0 && self.root.join(CURRENT).exists() {
            // It names a folder and cannot be read: nobody knows which one.
            return;
        }
        for name in self.stores() {
            let path = self.root.join(name);
            if store_number(&path) > current {
                if let Err(error) = std::fs::remove_dir_all(&path) {
                    tracing::warn!(folder = %path.display(), %error, "half a copy stays");
                }
            }
        }
    }

    /// From now on this one is in use.
    pub fn switch(&mut self, to: &Path) -> RustvelloResult<()> {
        use std::io::Write;
        let name = to
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default();
        let new = self.root.join("current.new");
        let written = std::fs::File::create(&new)
            .and_then(|mut file| {
                writeln!(file, "{name}")?;
                file.sync_all()
            })
            .and_then(|()| std::fs::rename(&new, self.root.join(CURRENT)));
        written.map_err(|error| {
            RustvelloError::connection_err(format!("the folder {name} was not named: {error}"))
        })?;
        self.disk.sync_dir(&self.root).map_err(from_log)
    }

    /// It did not work out: the folder in use stays.
    pub fn drop_new(&mut self, path: &Path) {
        if path != self.path() {
            let _ = std::fs::remove_dir_all(path);
        }
        if self.path() == self.root {
            self.held = None;
        }
    }

    /// Removes the folders that are not in use, once the others count on the new
    /// one; `None`: there are none.
    pub fn old_ones(&self) -> Option<Box<dyn FnOnce() + Send>> {
        let current = self.path();
        if current == self.root {
            return None;
        }
        let root = self.root.clone();
        let old: Vec<PathBuf> = self.stores().iter().map(|name| root.join(name)).collect();
        Some(Box::new(move || {
            for path in old.iter().filter(|path| **path != current) {
                if let Err(error) = std::fs::remove_dir_all(path) {
                    tracing::warn!(folder = %path.display(), %error, "an old folder stays");
                }
            }
            remove_store_in(&root);
        }))
    }
}

/// Remove the files of the first store from the root, and nothing else there.
fn remove_store_in(root: &Path) {
    const NAMES: [&str; 3] = ["list.a", "list.b", "running"];
    const KINDS: [&str; 5] = ["log-", "snapshot-", "payload-", "cold-", "tmp-"];
    for entry in std::fs::read_dir(root).into_iter().flatten().flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let ours = NAMES.contains(&name) || KINDS.iter().any(|kind| name.starts_with(kind));
        if ours && entry.file_type().is_ok_and(|kind| kind.is_file()) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

/// Open a folder; the lock of an earlier life may stay for a moment.
pub(crate) fn open_folder(
    disk: &Arc<dyn Disk>,
    path: &Path,
    options: Options,
    goes_on: impl Fn() -> bool,
) -> RustvelloResult<(Folder, rustvello_celler_log::folder::Opened)> {
    loop {
        match Folder::open(Arc::clone(disk), path, options.clone()) {
            Err(LogError::Locked(_)) if goes_on() => {
                std::thread::sleep(Duration::from_millis(10));
            }
            opened => return opened.map_err(from_log),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustvello_celler_log::disk::RealDisk;

    #[test]
    fn a_copy_that_was_cut_short_goes_before_the_next_one_begins() {
        let root = tempfile::TempDir::new().unwrap();
        let open = || Layout::open(root.path(), RealDisk::new()).unwrap();
        // The process stopped twice in the middle of a copy.
        for _ in 0..2 {
            open().make().unwrap();
        }
        let mut layout = open();
        let used = layout.make().unwrap();
        assert_eq!(layout.stores(), ["store-3"], "the others are gone");
        layout.switch(&used).unwrap();
        drop(layout);
        open().make().unwrap();
        // The one in use stays, whatever comes after it.
        open().make().unwrap();
        let mut left = open().stores();
        left.sort();
        assert_eq!(left, ["store-3", "store-5"]);
        assert_eq!(open().path(), used);
    }
}
