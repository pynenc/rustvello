//! Every backend runs every suite of this crate, or says here why not. It reads the
//! source files, so it needs no server and no backend.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

const NO_PUBLICATION: &str = "it has no publication; the engine writes one thing after the other";
const IN_ITS_PUBLICATION: &str = "it has only a publication, which does this in one transaction";
const NOT_A_SOURCE: &str = "no tool copies the runs of an app out of it into another store";
const ONLY_A_BROKER: &str = "it is a queue beside another backend";

/// They are no backends: their tests use only the whole lists of [`crate::whole`].
const NO_BACKENDS: [&str; 2] = ["rustvello", "rustvello-monitoring"];

/// Backend, the suites and single tests that it does not run, and why.
const EXCEPTIONS: &[(&str, &[&str], &str)] = &[
    (
        "mem",
        &[
            "publication_suite",
            "rate_publication_suite",
            "suspension_suite",
        ],
        NO_PUBLICATION,
    ),
    (
        "mem",
        &["isolation_suite"],
        "each value is a store of its own, without application ids",
    ),
    ("mem", &["test_queued_runs"], NOT_A_SOURCE),
    ("celler", &["test_queued_runs"], NOT_A_SOURCE),
    (
        "mongo3",
        &[
            "publication_suite",
            "rate_publication_suite",
            "suspension_suite",
        ],
        NO_PUBLICATION,
    ),
    (
        "sqlite",
        &[
            "rate_store_suite",
            "queue_intent_suite",
            "test_forget_invocation",
        ],
        IN_ITS_PUBLICATION,
    ),
    (
        "postgres",
        &[
            "rate_store_suite",
            "queue_intent_suite",
            "test_forget_invocation",
        ],
        IN_ITS_PUBLICATION,
    ),
    (
        "redis",
        &[
            "rate_store_suite",
            "queue_intent_suite",
            "test_forget_invocation",
        ],
        IN_ITS_PUBLICATION,
    ),
    (
        "rabbitmq",
        &[
            "concurrency_suite",
            "isolation_suite",
            "join_suite",
            "lifecycle_suite",
            "next_delivery_suite",
            "orchestrator_suite",
            "payload_store_suite",
            "publication_suite",
            "purge_suite",
            "queue_intent_suite",
            "rate_publication_suite",
            "rate_store_suite",
            "state_backend_suite",
            "suspension_suite",
            "trigger_suite",
            "waiting_suite",
            "test_declared_guarantees",
        ],
        ONLY_A_BROKER,
    ),
    (
        "rabbitmq",
        &[
            "waited_delivery_suite",
            "test_forget_invocation",
            "test_queued_runs",
        ],
        "it cannot pick one message out of a queue",
    ),
];

/// A Rust file without its comment lines.
fn code_of(file: &Path) -> String {
    let mut code = String::new();
    for line in fs::read_to_string(file).unwrap().lines() {
        if !line.trim_start().starts_with("//") {
            code.push_str(line);
            code.push('\n');
        }
    }
    code
}

/// The code of all Rust files below `folder`.
fn code_below(folder: &Path) -> String {
    let mut code = String::new();
    for entry in fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            code.push_str(&code_below(&path));
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            code.push_str(&code_of(&path));
        }
    }
    code
}

/// The names that come right after `start`.
fn names_after(code: &str, start: &str) -> Vec<String> {
    let name = |rest: &str| -> String {
        rest.chars()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
            .collect()
    };
    code.split(start).skip(1).map(name).collect()
}

/// What a backend has to run: each suite, by its name without `async_`, and each
/// test that is in no suite. With it come the tests to call where a backend does not
/// use the macro.
fn shared() -> BTreeMap<String, BTreeSet<String>> {
    let mut modules = BTreeMap::new();
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    for entry in fs::read_dir(source).unwrap() {
        let path = entry.unwrap().path();
        let module = path.file_stem().unwrap().to_str().unwrap();
        if !["helpers", "wiring"].contains(&module) {
            modules.insert(module.to_owned(), code_of(&path));
        }
    }
    // A suite may have tests of another module.
    let all: String = modules.values().map(String::as_str).collect();

    let mut wanted: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (module, code) in &modules {
        let called = format!("$crate::{module}::");
        for definition in code.split("macro_rules! ").skip(1) {
            let name = definition.split_whitespace().next().unwrap();
            if name.ends_with("_suite") {
                let name = name.strip_prefix("async_").unwrap_or(name);
                let tests = names_after(definition, &called);
                wanted.entry(name.to_owned()).or_default().extend(tests);
            }
        }
        let in_suites = names_after(&all, &called);
        let functions = ["\npub async fn ", "\npub fn "].map(|start| names_after(code, start));
        for test in functions.concat() {
            if test.starts_with("test_") && !in_suites.contains(&test) {
                wanted.insert(test.clone(), BTreeSet::from([test]));
            }
        }
    }
    wanted
}

fn runs(code: &str, suite: &str, tests: &BTreeSet<String>) -> bool {
    let calls = |name: &str| code.contains(&format!("rustvello_test_suite::{name}!"));
    let calls_test = |test: &String| code.contains(&format!("::{test}("));
    calls(suite)
        || calls(&format!("async_{suite}"))
        || (!tests.is_empty() && tests.iter().all(calls_test))
}

#[test]
fn every_backend_runs_every_suite() {
    let wanted = shared();
    let mut wrong = Vec::new();
    let mut backends = BTreeSet::new();
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    for entry in fs::read_dir(crates).unwrap() {
        let folder = entry.unwrap().path();
        let name = folder.file_name().unwrap().to_str().unwrap();
        let manifest = fs::read_to_string(folder.join("Cargo.toml")).unwrap_or_default();
        if [env!("CARGO_PKG_NAME")]
            .iter()
            .chain(&NO_BACKENDS)
            .any(|no| *no == name)
            || !manifest.contains(env!("CARGO_PKG_NAME"))
        {
            continue;
        }
        let backend = name.trim_start_matches("rustvello-");
        backends.insert(backend.to_owned());
        let code = code_below(&folder.join("src")) + &code_below(&folder.join("tests"));
        for (suite, tests) in &wanted {
            let excused = EXCEPTIONS
                .iter()
                .any(|(name, suites, _)| *name == backend && suites.contains(&suite.as_str()));
            match (runs(&code, suite, tests), excused) {
                (false, false) => wrong.push(format!("{backend} does not run {suite}")),
                (true, true) => wrong.push(format!("{backend} runs {suite}: no exception")),
                _ => {}
            }
        }
    }
    for (backend, suites, reason) in EXCEPTIONS {
        assert!(backends.contains(*backend), "no backend {backend}");
        for suite in *suites {
            assert!(wanted.contains_key(*suite), "no {suite}, but: {reason}");
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
