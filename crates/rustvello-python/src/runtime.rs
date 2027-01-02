//! Shared tokio runtime for PyO3 bridge objects.
//!
//! All Python wrapper structs share a single runtime to avoid spawning
//! separate OS thread-pools per object.
//!
//! **Important**: Every Python method that calls async Rust code must use
//! `py.detach(|| shared_runtime()?.block_on(...))`: without `detach`, all threads of
//! Python stand still until the store answers (a test below looks for that). Never
//! call `block_on` from within an already-running tokio context (i.e. from inside
//! another `block_on` or from a spawned task). Doing so will deadlock.

use std::sync::OnceLock;

use pyo3::prelude::*;

/// Stores the runtime or an error message if creation failed.
static RUNTIME: OnceLock<Result<tokio::runtime::Runtime, String>> = OnceLock::new();

/// Get or initialise the shared tokio runtime.
///
/// Returns `PyResult` so failures propagate to Python as `PyRuntimeError`
/// instead of panicking inside a library.
pub fn shared_runtime() -> PyResult<&'static tokio::runtime::Runtime> {
    let result = RUNTIME.get_or_init(|| tokio::runtime::Runtime::new().map_err(|e| e.to_string()));
    result.as_ref().map_err(|e| {
        pyo3::exceptions::PyRuntimeError::new_err(format!(
            "failed to create shared tokio runtime: {e}"
        ))
    })
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::{Path, PathBuf};

    use super::*;

    /// Calls that wait for a store.
    const WAITS: [&str; 3] = ["block_on(", "open_with_options(", ".synchronization()"];

    /// The text in front of each bracket that is still open at the end of `before`.
    fn open_calls(before: &str) -> Vec<&str> {
        let mut open = Vec::new();
        for (at, letter) in before.char_indices() {
            match letter {
                '(' | '[' | '{' => open.push(&before[..at]),
                ')' | ']' | '}' => {
                    open.pop();
                }
                _ => {}
            }
        }
        open
    }

    /// The lines of `source` that wait for a store while this thread keeps Python's lock.
    fn kept_locks(source: &str) -> Vec<String> {
        let code = source.split("#[cfg(test)]").next().unwrap_or_default();
        let code: Vec<&str> = code
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect();
        let code = code.join("\n");
        let waits = WAITS.iter().flat_map(|call| code.match_indices(call));
        waits
            .filter(|(at, _)| {
                let mut around = open_calls(&code[..*at]).into_iter();
                !around.any(|text| text.ends_with(".detach"))
            })
            .map(|(at, _)| {
                let line = code[..at].rfind('\n').map_or(0, |end| end + 1);
                let line = code[line..].lines().next().unwrap_or_default();
                line.trim().to_owned()
            })
            .collect()
    }

    fn sources(folder: &Path) -> Vec<PathBuf> {
        let mut found = Vec::new();
        for file in fs::read_dir(folder).unwrap() {
            let path = file.unwrap().path();
            if path.is_dir() {
                found.extend(sources(&path));
            } else {
                found.push(path);
            }
        }
        found
    }

    #[test]
    fn a_thread_that_waits_for_a_store_gives_the_lock_of_python_back() {
        let kept = "fn a() { runtime.block_on(ask()) }\nfn b() { py.detach(|| c()); }";
        assert_eq!(kept_locks(kept), ["fn a() { runtime.block_on(ask()) }"]);
        let given = "// block_on(\nfn a() { py.detach(|| { runtime.block_on(ask()) }) }";
        assert_eq!(kept_locks(given), [""; 0]);

        let files = sources(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"));
        let mut waits = 0;
        for path in files {
            let source = fs::read_to_string(&path).unwrap();
            waits += source.matches("block_on(").count();
            let kept = kept_locks(&source);
            assert!(
                kept.is_empty(),
                "{}: put these inside `py.detach`: {kept:?}",
                path.display()
            );
        }
        assert!(waits > 100, "the calls moved? only {waits} found");
    }

    #[test]
    fn shared_runtime_is_same_instance() {
        pyo3::Python::initialize();
        let a = shared_runtime().unwrap() as *const _;
        let b = shared_runtime().unwrap() as *const _;
        assert_eq!(a, b);
    }

    #[test]
    fn shared_runtime_can_block_on_future() {
        pyo3::Python::initialize();
        let rt = shared_runtime().unwrap();
        let result = rt.block_on(async { 1 + 1 });
        assert_eq!(result, 2);
    }
}
