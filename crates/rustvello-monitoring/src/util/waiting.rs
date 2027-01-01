//! What a suspended workflow waits for, as JSON and in words.
//!
//! Its stored status is `Retry`, which on its own would read as a failure.

use chrono::{DateTime, Utc};
use rustvello_core::suspension::{get_waiting, WaitKind, Waiting, WAITING_KEY};
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::status::InvocationStatus;

use crate::AppInstance;

/// What the invocation waits for now. Reads nothing unless `status` is `Retry`.
pub async fn load_waiting(
    app: &AppInstance,
    invocation_id: &InvocationId,
    status: InvocationStatus,
) -> Option<Waiting> {
    get_waiting(app.state_backend.as_ref(), invocation_id, status)
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(error = %error, invocation_id = %invocation_id, "cannot read what the workflow waits for");
            None
        })
}

/// How often the invocation was retried. A wait also has a `Retry` entry in the
/// history but uses up no retry, so a workflow that waited is answered from the
/// stored counter. Zero means that waits made every `Retry` entry.
///
/// `gap` says that states are missing in `history` ([`BothEnds::gap`]): then only the
/// counter knows.
///
/// [`BothEnds::gap`]: crate::util::history::BothEnds::gap
pub async fn count_retries(
    app: &AppInstance,
    invocation_id: &InvocationId,
    history: &[InvocationHistory],
    gap: Option<usize>,
) -> usize {
    let entries = history
        .iter()
        .filter(|entry| entry.status_record.status == InvocationStatus::Retry)
        .count();
    if gap.is_none() {
        if entries == 0 {
            return 0;
        }
        let waited = app
            .state_backend
            .get_workflow_data(invocation_id, WAITING_KEY)
            .await;
        if !matches!(waited, Ok(Some(_))) {
            return entries;
        }
    }
    app.orchestrator
        .get_invocation_retries(invocation_id)
        .await
        .map_or(entries, |retries| retries as usize)
}

/// The `waiting` object of the JSON API.
pub fn waiting_json(waiting: &Waiting) -> serde_json::Value {
    serde_json::json!({
        "kind": waiting.kind,
        "name": waiting.name,
        "until": waiting.until.map(|until| until.to_rfc3339()),
        "since": waiting.since.to_rfc3339(),
    })
}

/// One line for the pages. The name is user text: escape it in HTML.
pub fn waiting_text(waiting: &Waiting, now: DateTime<Utc>) -> String {
    let name = &waiting.name;
    let since = utc(waiting.since);
    let ended = waiting.until.filter(|until| *until <= now).map(utc);
    let until = waiting.until.map(utc);
    match (waiting.kind, ended, until) {
        (WaitKind::Sleep, Some(ended), _) => {
            format!("Sleep \"{name}\" ended at {ended}; waiting for a worker")
        }
        (WaitKind::Sleep, None, Some(until)) => {
            format!("Sleeping until {until} (\"{name}\"), since {since}")
        }
        (WaitKind::Signal, Some(ended), _) => {
            format!("Wait for signal \"{name}\" ended at {ended}; waiting for a worker")
        }
        (WaitKind::Signal, None, Some(until)) => {
            format!("Waiting for signal \"{name}\" until {until}, since {since}")
        }
        (WaitKind::Signal, None, None) => {
            format!("Waiting for signal \"{name}\", since {since}")
        }
        _ => format!("Waiting for \"{name}\", since {since}"),
    }
}

fn utc(time: DateTime<Utc>) -> String {
    time.format("%Y-%m-%d %H:%M:%S UTC").to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(time: &str) -> DateTime<Utc> {
        time.parse().unwrap()
    }

    fn waiting(kind: WaitKind, name: &str, until: Option<&str>) -> Waiting {
        Waiting {
            kind,
            name: name.to_owned(),
            until: until.map(at),
            since: at("2026-01-01T10:00:00Z"),
            attempt: 0,
        }
    }

    #[test]
    fn says_what_the_workflow_waits_for() {
        let now = at("2026-01-01T11:00:00Z");
        let later = Some("2026-01-01T14:00:00Z");
        let passed = Some("2026-01-01T10:30:00Z");
        for (kind, name, until, expected) in [
            (
                WaitKind::Sleep,
                "trial period",
                later,
                "Sleeping until 2026-01-01 14:00:00 UTC (\"trial period\"), since 2026-01-01 10:00:00 UTC",
            ),
            (
                WaitKind::Sleep,
                "trial period",
                passed,
                "Sleep \"trial period\" ended at 2026-01-01 10:30:00 UTC; waiting for a worker",
            ),
            (
                WaitKind::Signal,
                "approval",
                None,
                "Waiting for signal \"approval\", since 2026-01-01 10:00:00 UTC",
            ),
            (
                WaitKind::Signal,
                "approval",
                later,
                "Waiting for signal \"approval\" until 2026-01-01 14:00:00 UTC, since 2026-01-01 10:00:00 UTC",
            ),
            (
                WaitKind::Signal,
                "approval",
                passed,
                "Wait for signal \"approval\" ended at 2026-01-01 10:30:00 UTC; waiting for a worker",
            ),
        ] {
            assert_eq!(waiting_text(&waiting(kind, name, until), now), expected);
        }
    }

    #[test]
    fn json_has_kind_name_until_and_since() {
        assert_eq!(
            waiting_json(&waiting(WaitKind::Signal, "approval", None)),
            serde_json::json!({
                "kind": "signal",
                "name": "approval",
                "until": null,
                "since": "2026-01-01T10:00:00+00:00",
            })
        );
    }
}
