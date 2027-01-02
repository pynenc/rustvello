//! Tests that need a database file, a process of their own or every task of the
//! program. They share one program, because each program links all backends.

mod celler_backend;
mod discovery_tests;
mod execution_lineage;
mod large_payloads;
mod runtime_backend_acceptance;
mod saved_steps;
mod submit_many;
mod waiting_slots;
mod waits;

/// The full name of a test for `--exact`, for a test that starts this program again.
/// `module` is its `module_path!()`, which begins with the name of the program.
#[cfg(feature = "sqlite")]
fn test_name(module: &str, test: &str) -> String {
    let (_program, module) = module.split_once("::").expect("a module of this program");
    format!("{module}::{test}")
}

/// The seed of a random test: a new one, or `RUSTVELLO_TEST_SEED` to play a run again.
/// Cargo shows the printed line when the test fails.
#[cfg(feature = "sqlite")]
fn test_seed() -> u64 {
    let seed = match std::env::var("RUSTVELLO_TEST_SEED") {
        Ok(text) if !text.is_empty() => text.parse().expect("RUSTVELLO_TEST_SEED: a number"),
        _ => rand::random(),
    };
    println!("play this run again: RUSTVELLO_TEST_SEED={seed}");
    seed
}
