//! The ids and names in a log message, and where they stand.
//!
//! Four ways to write one: `invocation:<id>`, `invocations:[<id>,<id>]`,
//! `invocation_id=<id>` (a field of a tracing event) and a UUID on its own.

use std::sync::OnceLock;

use regex::Regex;

/// The kind of a UUID that stands alone, until it is looked up.
pub const BARE: &str = "id";

const KINDS: &str = "parent-invocation|child-invocation|new-invocation|source-invocation|\
    triggered-invocation|invocation|current-owner-runner|attempted-owner-runner|runner|worker|\
    task|sub-workflow|parent-workflow|workflow|trigger-run|trigger|valid-condition|condition|\
    event|atomic-service-run|cron";
const FIELDS: &str = "invocation_id|invocation|inv_id|parent_invocation_id|waiter|member|\
    runner_id|worker_id|task_id|workflow_id|event_id|trigger_run_id|trigger_id|condition_id";
const VALUE: &str = "[0-9a-z._:+#-]+";
const UUID: &str = "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}";

fn token_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        // The id of a cron condition is the only one with spaces: its five fields.
        Regex::new(&format!(
            r"(?i)(?P<list>{KINDS})s:\[(?P<items>[^\]]*)\]|(?P<cron>condition):(?P<five>cron_(?:\S+\s+){{4}}\S+)|(?P<kind>{KINDS}):(?P<value>{VALUE})|(?P<field>{FIELDS})=\x22?(?P<text>{VALUE})|(?P<uuid>{UUID})"
        ))
        .expect("valid regex")
    })
}

fn uuid_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(&format!("(?i)^{UUID}")).expect("valid regex"))
}

/// Whether `text` begins with a UUID.
pub fn begins_with_uuid(text: &str) -> bool {
    uuid_re().is_match(text)
}

/// Whether `text` is a UUID and nothing else.
pub fn is_uuid(text: &str) -> bool {
    text.len() == 36 && begins_with_uuid(text)
}

/// A reference in a text: `text[start..end]` is what becomes the link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Token {
    pub start: usize,
    pub end: usize,
    /// `invocation`, `worker`, `trigger-run`… or [`BARE`].
    pub kind: String,
    pub value: String,
}

/// A structured reference: what kind of thing, and its id or name.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EntityRef {
    pub kind: String,
    pub value: String,
}

/// What a kind points to. Several kinds are roles of the same thing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Target {
    Run,
    Runner,
    Task,
    Workflow,
    Event,
    TriggerRun,
    /// Known by name only: the monitor has no page for it.
    Other,
}

impl Target {
    pub fn of(kind: &str) -> Self {
        match kind {
            "invocation"
            | "parent-invocation"
            | "child-invocation"
            | "new-invocation"
            | "source-invocation"
            | "triggered-invocation" => Self::Run,
            "runner" | "worker" | "current-owner-runner" | "attempted-owner-runner" => Self::Runner,
            "task" => Self::Task,
            "workflow" | "sub-workflow" | "parent-workflow" => Self::Workflow,
            "event" => Self::Event,
            "trigger-run" => Self::TriggerRun,
            _ => Self::Other,
        }
    }
}

/// The kind of the thing that a field of a tracing event or span holds.
pub fn kind_of_field(name: &str) -> Option<&'static str> {
    Some(match name {
        "invocation_id" | "invocation" | "inv_id" | "waiter" | "member" => "invocation",
        "parent_invocation_id" => "parent-invocation",
        "runner_id" => "runner",
        "worker_id" => "worker",
        "task_id" => "task",
        "workflow_id" => "workflow",
        "event_id" => "event",
        "trigger_run_id" => "trigger-run",
        "trigger_id" => "trigger",
        "condition_id" => "condition",
        _ => return None,
    })
}

/// The value without the punctuation of the sentence around it.
fn clean<'a>(kind: &str, value: &'a str) -> &'a str {
    let value = value.trim_end_matches(['.', ':', '+', '#', '-']);
    let has_uuid = !matches!(kind, "task" | "condition" | "valid-condition" | "trigger");
    // `worker:<id>:error` is an id and the rest of the sentence.
    if has_uuid && begins_with_uuid(value) && value[36..].starts_with([':', '.', '+', '#']) {
        return &value[..36];
    }
    value
}

/// `rerunner:x` or `my-task:x` is not a reference.
fn starts_a_word(text: &str, at: usize) -> bool {
    !text[..at]
        .chars()
        .next_back()
        .is_some_and(|before| before.is_alphanumeric() || matches!(before, '_' | '-'))
}

/// Every reference in `text`, in order and without overlap.
pub fn tokens(text: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    let mut at = 0;
    while let Some(found) = token_re().captures_at(text, at) {
        let Some(whole) = found.get(0) else { break };
        if !starts_a_word(text, whole.start()) {
            let first = whole.as_str().chars().next();
            at = whole.start() + first.map_or(1, char::len_utf8);
            continue;
        }
        at = whole.end();
        if let (Some(kind), Some(items)) = (found.name("list"), found.name("items")) {
            push_items(
                &mut tokens,
                &kind.as_str().to_lowercase(),
                items.as_str(),
                items.start(),
            );
            continue;
        }
        // `kind:value` is a link as a whole, of a field only its value.
        let (kind, value, start) = if let (Some(kind), Some(value)) = (
            found.name("kind").or(found.name("cron")),
            found.name("value").or(found.name("five")),
        ) {
            (kind.as_str().to_lowercase(), value, whole.start())
        } else if let (Some(field), Some(value)) = (found.name("field"), found.name("text")) {
            let name = field.as_str().to_lowercase();
            let kind = kind_of_field(&name).unwrap_or(BARE);
            (kind.to_owned(), value, value.start())
        } else {
            (BARE.to_owned(), whole, whole.start())
        };
        let cleaned = clean(&kind, value.as_str());
        if cleaned.is_empty() {
            continue;
        }
        let end = value.start() + cleaned.len();
        at = end;
        tokens.push(Token {
            start,
            end,
            value: cleaned.to_owned(),
            kind,
        });
    }
    tokens
}

fn push_items(tokens: &mut Vec<Token>, kind: &str, items: &str, mut start: usize) {
    let around = |c: char| c.is_whitespace() || matches!(c, '\'' | '"');
    for item in items.split(',') {
        let value = item.trim_matches(around);
        if !value.is_empty() {
            let before = item.len() - item.trim_start_matches(around).len();
            tokens.push(Token {
                start: start + before,
                end: start + before + value.len(),
                kind: kind.to_owned(),
                value: value.to_owned(),
            });
        }
        start += item.len() + 1;
    }
}

/// The address of the page of a thing. `None` when the monitor has no such page.
pub fn page_of(kind: &str, value: &str) -> Option<String> {
    let value = path_segment(value);
    match Target::of(kind) {
        Target::Run => Some(format!("/invocations/{value}")),
        Target::Runner => Some(format!("/runners/{value}")),
        Target::Task => Some(format!("/tasks/{value}")),
        Target::Workflow => Some("/workflows/runs".to_owned()),
        Target::Event => Some(format!("/events/{value}")),
        Target::TriggerRun => Some(format!("/trigger-runs/{value}")),
        Target::Other => None,
    }
}

/// `text` as one segment of a path: what a log line says never changes the path.
fn path_segment(text: &str) -> String {
    let mut segment = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~:".contains(&byte) {
            segment.push(char::from(byte));
        } else {
            segment.push_str(&format!("%{byte:02X}"));
        }
    }
    segment
}
