//! Tests of the parts that need no store. `tests/pages/logs.rs` has the others.

use super::parser::{parse_log_line, parse_log_lines};
use super::refs::{self, Target, BARE};
use super::render::message_html;
use super::resolve::{Known, KnownRun, Lookup};
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::status::InvocationStatus;

const RUN: &str = "cc6c0e34-5678-4abc-9ef0-123456789abc";
const RUNNER: &str = "a86ab1f8-43fb-4979-a024-7b092f0fff6f";
const WORKER: &str = "d1241003-3344-4566-8788-99aabbccddee";

/// Kind and value of each reference in a text.
fn found(text: &str) -> Vec<(String, String)> {
    refs::tokens(text)
        .into_iter()
        .map(|token| (token.kind, token.value))
        .collect()
}

fn pair(kind: &str, value: &str) -> (String, String) {
    (kind.to_owned(), value.to_owned())
}

/// A store with one failed run.
fn with_run() -> Known {
    let mut known = Known::default();
    let run = KnownRun {
        id: RUN.to_owned(),
        task: TaskId::new("shop", "pay"),
        status: InvocationStatus::Failed,
        parent: None,
        workflow: None,
        history: Vec::new(),
    };
    known.runs.insert(RUN.to_owned(), Lookup::Found(run));
    known
}

// ── Lines ───────────────────────────────────────────────────────────────────

#[test]
fn own_format_with_a_context() {
    let line = parse_log_line(&format!(
        "2026-03-27T10:23:45.123Z INFO  [R] shop [PTR(a86ab1f8).W(d1241003){RUN}:rust::shop.pay] rustvello::runner Invocation completed"
    ));
    assert!(line.is_valid && line.is_log());
    assert_eq!(line.timestamp.as_deref(), Some("2026-03-27T10:23:45.123Z"));
    assert_eq!(line.level.as_deref(), Some("INFO"));
    assert_eq!(line.system.as_deref(), Some("RUST"));
    assert_eq!(line.app_id.as_deref(), Some("shop"));
    assert_eq!(line.runners.len(), 1, "W is the worker, not a runner");
    assert_eq!(line.runners[0].cls_abbr, "PTR");
    assert_eq!(line.runners[0].partial_id, "a86ab1f8");
    assert_eq!(line.worker_id.as_deref(), Some("d1241003"));
    assert_eq!(line.invocation_id.as_deref(), Some(RUN));
    assert_eq!(line.task_key.as_deref(), Some("rust::shop.pay"));
    assert_eq!(line.module.as_deref(), Some("rustvello::runner"));
    assert_eq!(line.message, "Invocation completed");
}

#[test]
fn own_format_of_python_and_without_a_context() {
    let line = parse_log_line(
        "2026-03-27T10:23:45.123Z WARN  [P] shop [TR(abcd1234)] pynenc.runner Status change",
    );
    assert_eq!(line.level.as_deref(), Some("WARNING"));
    assert_eq!(line.system.as_deref(), Some("PYTHON"));
    assert_eq!(line.module.as_deref(), Some("pynenc.runner"));
    assert_eq!(line.runners[0].partial_id, "abcd1234");
    assert!(line.invocation_id.is_none());

    let line = parse_log_line("2026-03-27T10:23:45.123Z DEBUG [R] rustvello::app Starting up");
    assert_eq!(line.module.as_deref(), Some("rustvello::app"));
    assert_eq!(line.message, "Starting up");
    assert!(line.runners.is_empty() && !line.is_valid && line.is_log());

    let line = parse_log_line("2026-03-27T10:23:45.123Z DEBUG [R]");
    assert_eq!(line.module, None, "no name is not an empty name");
}

#[test]
fn spans_of_tracing_lose_their_quotes() {
    let line = parse_log_line(&format!(
        "2026-03-21T15:39:09.107782Z  INFO runner{{runner_id={RUNNER} cls=\"PTR\" app_id=\"shop\"}}:worker{{worker_id={WORKER}}}:invocation{{invocation_id={RUN} task_id=rust::shop.pay}}: rustvello::runner: Invocation completed successfully"
    ));
    assert_eq!(line.runners.len(), 1);
    assert_eq!(line.runners[0].cls_abbr, "PTR");
    assert_eq!(line.runners[0].partial_id, RUNNER);
    assert_eq!(line.app_id.as_deref(), Some("shop"));
    assert_eq!(line.worker_id.as_deref(), Some(WORKER));
    assert_eq!(line.invocation_id.as_deref(), Some(RUN));
    assert_eq!(line.task_key.as_deref(), Some("rust::shop.pay"));
    assert_eq!(line.module.as_deref(), Some("rustvello::runner"));
    assert_eq!(line.message, "Invocation completed successfully");
}

#[test]
fn older_lines_with_a_context_in_brackets() {
    let line = parse_log_line(&format!(
        "2024-01-15 10:30:00.123+01:00 INFO shop.app [MTR(parent01).TR(a86ab1f8){RUN}:module.func] message"
    ));
    let classes: Vec<&str> = line.runners.iter().map(|r| r.cls_abbr.as_str()).collect();
    assert_eq!(classes, ["MTR", "TR"]);
    assert_eq!(line.invocation_id.as_deref(), Some(RUN));
    assert_eq!(line.task_key.as_deref(), Some("module.func"));
    assert_eq!(line.message, "message");
    let time = line.time().expect("a time with a zone");
    assert_eq!(time.to_rfc3339(), "2024-01-15T09:30:00.123+00:00");
}

#[test]
fn python_logging_and_docker_compose() {
    let line = parse_log_line(&format!(
        "2024-01-15 10:30:00,250 INFO shop - Processing invocation:{RUN}"
    ));
    assert_eq!(line.message, format!("Processing invocation:{RUN}"));
    assert_eq!(line.ids(Target::Run), [RUN]);
    assert!(line.time().is_some(), "a comma before the milliseconds");

    let line = parse_log_line("web-1  | 2024-01-15T10:30:00Z ERROR [R] shop::pay No answer");
    assert_eq!(line.level.as_deref(), Some("ERROR"));
    assert_eq!(line.message, "No answer");
}

#[test]
fn brackets_that_are_no_context_stay_in_the_message() {
    let line = parse_log_line("2024-01-15T10:30:00Z INFO shop [step 2] Paid");
    assert_eq!(line.message, "[step 2] Paid");
    assert!(!line.is_valid);
}

#[test]
fn json_lines() {
    let own = format!(
        r#"{{"timestamp":"2024-01-15T10:30:00Z","severity":"INFO","runner_id":"{RUNNER}","text":"2024-01-15T10:30:00Z INFO  [R] shop [TR(a86ab1f8)] shop::pay hello"}}"#
    );
    let line = parse_log_line(&own);
    assert_eq!(line.message, "hello");
    assert_eq!(line.runners.len(), 1);
    assert_eq!(line.runners[0].cls_abbr, "TR");
    assert_eq!(line.runners[0].partial_id, RUNNER, "the whole id wins");

    let tracing = format!(
        r#"{{"timestamp":"2024-01-15T10:30:00Z","level":"WARN","fields":{{"message":"slow"}},"target":"shop","spans":[{{"name":"invocation","invocation_id":"{RUN}"}}]}}"#
    );
    let line = parse_log_line(&tracing);
    assert_eq!(line.level.as_deref(), Some("WARNING"));
    assert_eq!(line.message, "slow");
    assert_eq!(line.invocation_id.as_deref(), Some(RUN));
}

#[test]
fn a_traceback_stays_with_its_line() {
    let lines = parse_log_lines(
        "\x1b[31m2024-01-15 10:30:00 ERROR shop - failed\x1b[0m\nTraceback (most recent call last):\n  File \"pay.py\", line 3\n\nValueError: no card\n2024-01-15 10:30:01 INFO shop - next",
    );
    assert_eq!(lines.len(), 2);
    assert!(lines[0].message.starts_with("failed\nTraceback"));
    assert!(lines[0].message.ends_with("ValueError: no card"));
    assert_eq!(lines[1].message, "next");
}

#[test]
fn text_that_is_no_log_is_a_line_each() {
    let lines = parse_log_lines("hello\n\n{not json}\n[]");
    assert_eq!(lines.len(), 3);
    assert!(lines.iter().all(|line| !line.is_log() && !line.is_valid));
}

// ── References ──────────────────────────────────────────────────────────────

#[test]
fn every_way_to_write_a_reference() {
    assert_eq!(
        found(&format!("invocation:{RUN} on worker:{WORKER}: lost")),
        [pair("invocation", RUN), pair("worker", WORKER)]
    );
    assert_eq!(
        found(&format!("invocations:[{RUN}, '{WORKER}']")),
        [pair("invocation", RUN), pair("invocation", WORKER)]
    );
    assert_eq!(
        found(&format!(
            "saved invocation_id={RUN} task_id=\"rust::shop.pay\""
        )),
        [pair("invocation", RUN), pair("task", "rust::shop.pay")]
    );
    assert_eq!(found(&format!("held by {RUN}.")), [pair(BARE, RUN)]);
}

#[test]
fn references_of_the_trigger_system() {
    assert_eq!(
        found("event:ev-1 trigger:t1 trigger-run:tr-1 condition:cron_*/5 * * * * is due"),
        [
            pair("event", "ev-1"),
            pair("trigger", "t1"),
            pair("trigger-run", "tr-1"),
            pair("condition", "cron_*/5 * * * *"),
        ]
    );
    for kind in ["source-invocation", "triggered-invocation"] {
        assert_eq!(found(&format!("{kind}:{RUN}")), [pair(kind, RUN)]);
        assert_eq!(Target::of(kind), Target::Run);
    }
    assert_eq!(
        found("events:[a-1,b-2]"),
        [pair("event", "a-1"), pair("event", "b-2")]
    );
}

#[test]
fn a_part_of_a_word_is_no_reference() {
    assert!(found("rerunner:x subtask:y no event: here").is_empty());
}

#[test]
fn an_id_never_changes_the_path() {
    assert_eq!(
        refs::page_of("task", "rust::shop.pay").as_deref(),
        Some("/tasks/rust::shop.pay")
    );
    assert_eq!(
        refs::page_of("invocation", "../a?b").as_deref(),
        Some("/invocations/..%2Fa%3Fb")
    );
    assert_eq!(refs::page_of("condition", "c1"), None);
}

// ── The message as HTML ─────────────────────────────────────────────────────

#[test]
fn a_known_run_has_a_link_status_and_task() {
    let html = message_html(&format!("held by {RUN}"), &with_run(), None);
    assert!(html.contains(&format!("href=\"/invocations/{RUN}\"")));
    assert!(html.contains(&format!("data-invocation-id=\"{RUN}\"")));
    assert!(html.contains("Failed") && html.contains("shop.pay"));

    let own = message_html(&format!("held by {RUN}"), &with_run(), Some(RUN));
    assert!(!own.contains("lx-chip"), "its status stands at the left");
}

#[test]
fn an_unknown_id_has_no_link() {
    let bare = message_html(&format!("held by {RUN}"), &Known::default(), None);
    assert_eq!(bare, format!("held by {RUN}"));

    let mut known = Known::default();
    known.runs.insert(RUN.to_owned(), Lookup::Missing);
    let html = message_html(&format!("invocation:{RUN}"), &known, None);
    assert!(html.contains("not stored here") && !html.contains("href"));
}

#[test]
fn statuses_have_a_colour_and_the_rest_is_escaped() {
    let html = message_html(
        "status:FAILED <img src=x> task:a\"b status:none",
        &Known::default(),
        None,
    );
    assert_eq!(html.matches("status-token").count(), 1);
    assert!(!html.contains("<img") && html.contains("&lt;img"));
    assert!(!html.contains("a\"b"));
}
