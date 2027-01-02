//! A rule for the traits of the backends, checked in their source: a method that answers
//! with a list says how long it can get. Otherwise it works in every test, and stops the
//! process of somebody with a million runs.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

/// An argument that holds the list short: a page, a limit, or the ids asked for.
const BOUNDS: [&str; 7] = [
    "PageSize", "limit:", "most:", "max:", "max_num:", "&[", "Vec<",
];

/// Methods without such an argument, and why their list is short all the same.
const SHORT: &[(&str, &str)] = &[
    ("run_auto_purge", "one batch per call"),
    ("get_all_app_infos", "one line per app"),
    ("store_keepers", "the few processes that keep the store"),
    (
        "get_member_joins",
        "the joins that a program put one run in",
    ),
    ("wake_parked", "the free places of one task"),
    ("join_line", "at most the burst of a limit"),
    ("leave_line", "at most the burst of a limit"),
    ("repair_line", "at most the burst of a limit, or one batch"),
    ("get_conditions_for_task", "what the program defines"),
    ("get_cron_conditions", "what the program defines"),
    ("get_event_conditions", "what the program defines"),
    ("get_triggers_for_condition", "what the program defines"),
];

/// The methods of the public traits in `source`: name and signature.
fn methods(source: &str) -> Vec<(String, String)> {
    let mut found = Vec::new();
    let mut in_trait = false;
    let mut signature = String::new();
    for line in source.lines() {
        in_trait |= line.starts_with("pub trait ");
        in_trait &= line != "}";
        let text = line.trim();
        if !in_trait {
            continue;
        }
        if !signature.is_empty() || text.starts_with("async fn ") || text.starts_with("fn ") {
            signature.push_str(text);
            if text.ends_with(';') || text.ends_with('{') || text.ends_with('}') {
                let after = signature.split("fn ").nth(1).unwrap_or_default();
                let name = after.split(['(', '<']).next().unwrap_or_default();
                let name = name.to_owned();
                found.push((name, std::mem::take(&mut signature)));
            }
        }
    }
    found
}

#[test]
fn every_list_of_a_backend_is_bounded() {
    let mut wrong = Vec::new();
    let mut lists = 0;
    let mut short: BTreeSet<&str> = SHORT.iter().map(|(name, _)| *name).collect();
    let sources = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    for file in fs::read_dir(sources).unwrap() {
        let path = file.unwrap().path();
        if path.is_dir() {
            continue;
        }
        let source = fs::read_to_string(path).unwrap();
        for (name, signature) in methods(&source) {
            let Some((asked, answer)) = signature.split_once("-> RustvelloResult<") else {
                continue;
            };
            if !answer.contains("Vec<") {
                continue;
            }
            lists += 1;
            let is_bounded = BOUNDS.iter().any(|bound| asked.contains(bound));
            let is_short = short.remove(name.as_str());
            if !is_bounded && !is_short {
                wrong.push(name);
            }
        }
    }
    assert!(lists > 30, "the traits moved? only {lists} lists found");
    assert!(
        wrong.is_empty(),
        "give these a page or a limit (see `page`): {wrong:?}"
    );
    assert!(short.is_empty(), "no such methods any more: {short:?}");
}
