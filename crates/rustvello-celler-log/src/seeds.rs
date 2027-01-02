//! The seeds of random tests: the same ones in every run, and new ones when asked.
//!
//! With `CELLER_SEED=<number>` a test also plays the seeds from that number on: as
//! many as it has of its own, and those first. `CELLER_SEED=new` takes the number from
//! the clock. A test that fails says how its seed is played again.

use std::any::Any;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::SystemTime;

const VARIABLE: &str = "CELLER_SEED";
/// One test takes no more threads than this: others run beside it.
const THREADS: usize = 8;

/// Seconds, with room for the seeds of a long run between two of them.
fn from_the_clock() -> u64 {
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    now.map_or(0, |now| now.as_secs()) << 20
}

/// The first new seed, the same one for all tests of this program.
fn asked() -> Option<u64> {
    static FIRST: OnceLock<Option<u64>> = OnceLock::new();
    *FIRST.get_or_init(|| {
        let text = std::env::var(VARIABLE).unwrap_or_default();
        match text.trim() {
            "" => None,
            "new" => Some(from_the_clock()),
            number => Some(number.parse().unwrap_or_else(|_| {
                panic!("{VARIABLE} is a number or `new`, not {number:?}");
            })),
        }
    })
}

/// These seeds, and before them as many new ones when somebody asked for them.
pub fn and_new(own: impl IntoIterator<Item = u64>) -> Vec<u64> {
    let own: Vec<u64> = own.into_iter().collect();
    let mut seeds: Vec<u64> = match asked() {
        Some(first) => (0..own.len() as u64)
            .map(|n| first.wrapping_add(n))
            .collect(),
        None => Vec::new(),
    };
    seeds.extend(own);
    seeds
}

/// So many seeds for a long run, other ones each time, or those from the number that
/// was asked for.
pub fn only_new(count: u64) -> Vec<u64> {
    let first = asked().unwrap_or_else(from_the_clock);
    println!("{count} seeds from {first} on");
    (0..count).map(|n| first.wrapping_add(n)).collect()
}

/// Play these seeds in a few threads until `enough` of them have failed; one that panics
/// has failed too. The answers of the others, and the failures, both in no order.
pub fn run<T: Send>(
    seeds: &[u64],
    enough: usize,
    play: impl Fn(u64) -> Result<T, String> + Sync,
) -> (Vec<T>, Vec<(u64, String)>) {
    let next = AtomicUsize::new(0);
    let all = Mutex::new((Vec::new(), Vec::new()));
    let threads = std::thread::available_parallelism().map_or(2, usize::from);
    std::thread::scope(|scope| {
        for _ in 0..threads.min(THREADS).min(seeds.len()) {
            scope.spawn(|| {
                while let Some(&seed) = seeds.get(next.fetch_add(1, Ordering::Relaxed)) {
                    let played = catch_unwind(AssertUnwindSafe(|| play(seed)))
                        .unwrap_or_else(|panic| Err(said(&*panic)));
                    let mut all = all.lock().unwrap_or_else(PoisonError::into_inner);
                    match played {
                        Ok(answer) => all.0.push(answer),
                        Err(why) => all.1.push((seed, why)),
                    }
                    if all.1.len() >= enough {
                        break;
                    }
                }
            });
        }
    });
    all.into_inner().unwrap_or_else(PoisonError::into_inner)
}

/// Play these seeds in a few threads. When one panics the test ends, and says how that
/// one is played again.
pub fn play<T: Send>(seeds: &[u64], play: impl Fn(u64) -> T + Sync) -> Vec<T> {
    let (answers, failed) = run(seeds, 1, |seed| Ok(play(seed)));
    if let Some((seed, why)) = failed.first() {
        panic!("{}", told(*seed, why));
    }
    answers
}

/// What is told of a seed that failed. For the thread of the test: it has its name.
pub fn told(seed: u64, why: &str) -> String {
    let package = std::env::var("CARGO_PKG_NAME").unwrap_or_else(|_| "<package>".to_owned());
    let thread = std::thread::current();
    let test = thread.name().filter(|name| *name != "main");
    let test = test.unwrap_or("<test>");
    format!(
        "seed {seed}, again with `{VARIABLE}={seed} cargo test -p {package} --all-features \
         {test} -- --exact --include-ignored`: {why}"
    )
}

fn said(panic: &(dyn Any + Send)) -> String {
    let text = panic.downcast_ref::<String>().map(String::as_str);
    let text = text.or_else(|| panic.downcast_ref::<&str>().copied());
    text.unwrap_or("it panicked").to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_seed_is_played_once_and_a_failure_names_its_seed() {
        let (mut played, failed) = run(&[3, 1, 7, 2], 9, |seed| {
            assert!(seed != 7, "seven is wrong");
            if seed == 2 {
                return Err("two too".to_owned());
            }
            Ok(seed)
        });
        played.sort_unstable();
        assert_eq!(played, [1, 3]);
        let failed: std::collections::BTreeMap<u64, String> = failed.into_iter().collect();
        assert_eq!(failed.len(), 2);
        assert_eq!((&*failed[&2], &*failed[&7]), ("two too", "seven is wrong"));

        let test = "seeds::tests::every_seed_is_played_once_and_a_failure_names_its_seed";
        let told = told(7, "seven is wrong");
        assert!(told.starts_with("seed 7, "), "{told}");
        assert!(told.contains("CELLER_SEED=7 cargo test"), "{told}");
        assert!(told.contains(test) || told.contains("<test>"), "{told}");
        assert!(told.ends_with(": seven is wrong"), "{told}");
    }
}
