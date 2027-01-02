//! How much memory this process may have, and how much of it is free: of its container
//! when that has a limit, else of the machine.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

/// What each part of a keeper may take at most, in hundredths of what the process may
/// have. The settings can only say less. With 10 for the calls that wait, 4 for pieces
/// of files and 4 for other keepers this makes 80; the rest is for the program itself
/// and for what no budget counts.
pub(crate) const ROWS: u64 = 40;
pub(crate) const CACHE: u64 = 4;
/// It takes this twice: the journal in shared memory counts for the container too.
pub(crate) const REFUGE: u64 = 9;

/// `wanted`, or so many hundredths of what this process may have, if that is less.
pub(crate) fn share(wanted: u64, hundredths: u64) -> u64 {
    static LIMIT: OnceLock<Option<u64>> = OnceLock::new();
    part(wanted, hundredths, *LIMIT.get_or_init(limit))
}

fn part(wanted: u64, hundredths: u64, limit: Option<u64>) -> u64 {
    limit.map_or(wanted, |limit| wanted.min(limit / 100 * hundredths))
}

fn limit() -> Option<u64> {
    let container = container().map(|memory| memory.all);
    container.into_iter().chain(machine().map(|m| m.all)).min()
}

/// In thousandths, of the container or the machine, whichever has less; `None` where
/// neither can be read.
pub(crate) fn free_permille() -> Option<u16> {
    let both = container().into_iter().chain(machine());
    both.filter_map(|memory| memory.free_permille()).min()
}

/// Ask the C library to give the system what it holds and nobody uses. After a peak of many
/// small pieces that is half of all memory of the process. It takes about 0.1 s, and who
/// needs memory meanwhile may wait for a part of that. On other systems there is no such
/// call, or the system takes what it needs.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[allow(unsafe_code)]
pub(crate) fn give_back() {
    // SAFETY: any thread may call it at any time.
    unsafe { libc::malloc_trim(0) };
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub(crate) fn give_back() {}

/// In bytes.
#[derive(Debug, PartialEq, Eq)]
struct Memory {
    all: u64,
    free: u64,
}

impl Memory {
    fn free_permille(&self) -> Option<u16> {
        let part = self.free.saturating_mul(1_000).checked_div(self.all)?;
        u16::try_from(part.min(1_000)).ok()
    }
}

fn machine() -> Option<Memory> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    of_machine(&std::fs::read_to_string("/proc/meminfo").ok()?)
}

fn of_machine(text: &str) -> Option<Memory> {
    let value = |name: &str| {
        let rest = text.lines().find_map(|line| line.strip_prefix(name))?;
        let kilobytes: u64 = rest.split_whitespace().next()?.parse().ok()?;
        kilobytes.checked_mul(1024)
    };
    Some(Memory {
        all: value("MemTotal:")?,
        free: value("MemAvailable:")?,
    })
}

fn container() -> Option<Memory> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let groups = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    of_container(Path::new("/sys/fs/cgroup"), &groups)
}

/// The limit of the control group of this process, version 2 or 1. In a container its
/// own group is usually shown as the root. `None`: there is no limit.
fn of_container(root: &Path, groups: &str) -> Option<Memory> {
    // Limit, use, and what of that the system can take back at once.
    type Names = (&'static str, &'static str, &'static str);
    const SECOND: Names = ("memory.max", "memory.current", "inactive_file ");
    const FIRST: Names = (
        "memory.limit_in_bytes",
        "memory.usage_in_bytes",
        "total_inactive_file ",
    );
    /// Version 1 says a very large number when there is no limit.
    const NONE: u64 = 1 << 60;

    let group = |controllers: &str| -> PathBuf {
        let path = groups.lines().find_map(|line| {
            let (_, rest) = line.split_once(':')?;
            let (names, path) = rest.split_once(':')?;
            (names == controllers).then_some(path)
        });
        PathBuf::from(path.unwrap_or_default().trim_start_matches('/'))
    };
    let first = root.join("memory");
    let places = [
        (root.join(group("")), SECOND),
        (root.to_owned(), SECOND),
        (first.join(group("memory")), FIRST),
        (first, FIRST),
    ];
    places.iter().find_map(|(folder, (limit, used, spare))| {
        let read = |name: &str| std::fs::read_to_string(folder.join(name)).ok();
        let number = |name: &str| read(name)?.trim().parse::<u64>().ok();
        let all = number(limit).filter(|all| *all < NONE)?;
        let stat = read("memory.stat").unwrap_or_default();
        let spare = stat.lines().find_map(|line| line.strip_prefix(*spare));
        let spare = spare.and_then(|bytes| bytes.trim().parse().ok());
        let used = number(used)?.saturating_sub(spare.unwrap_or(0));
        Some(Memory {
            all,
            free: all.saturating_sub(used),
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_programs_can_have_counts_as_free() {
        let text = "MemTotal:       16000000 kB\nMemFree:          100000 kB\n\
                    MemAvailable:    4000000 kB\n";
        let free = |text| of_machine(text).and_then(|memory| memory.free_permille());
        assert_eq!(free(text), Some(250));
        assert_eq!(free("MemTotal: 5 kB\n"), None);
        assert_eq!(free("MemTotal: 0 kB\nMemAvailable: 0 kB\n"), None);
    }

    /// A folder that looks like the one of the system.
    fn system(files: &[(&str, &str)]) -> tempfile::TempDir {
        let root = tempfile::TempDir::new().unwrap();
        for (name, text) in files {
            let path = root.path().join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        }
        root
    }

    #[test]
    fn the_limit_of_the_container_is_read_in_both_versions() {
        let second = system(&[
            ("memory.max", "1000\n"),
            ("memory.current", "900\n"),
            ("memory.stat", "anon 500\ninactive_file 150\n"),
        ]);
        let memory = of_container(second.path(), "0::/\n").unwrap();
        assert_eq!((memory.all, memory.free), (1_000, 250));
        assert_eq!(memory.free_permille(), Some(250));

        let first = system(&[
            ("memory/shop/memory.limit_in_bytes", "1000\n"),
            ("memory/shop/memory.usage_in_bytes", "600\n"),
            ("memory/memory.limit_in_bytes", "9223372036854771712\n"),
        ]);
        let groups = "5:cpu,cpuacct:/shop\n4:memory:/shop\n";
        let memory = of_container(first.path(), groups).unwrap();
        assert_eq!((memory.all, memory.free), (1_000, 400));

        let none = system(&[("memory.max", "max\n"), ("memory.current", "9\n")]);
        assert_eq!(of_container(none.path(), "0::/\n"), None);
    }

    #[test]
    fn a_budget_is_never_more_than_its_share() {
        assert_eq!(part(4_000, ROWS, Some(1_000)), 400);
        assert_eq!(part(100, ROWS, Some(1_000)), 100);
        assert_eq!(part(4_000, ROWS, None), 4_000);
        const { assert!(ROWS + CACHE + 2 * REFUGE + 10 + 4 + 4 <= 80) };
    }
}
