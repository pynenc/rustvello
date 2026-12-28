//! Takes log lines apart: time, level, worker, run, task and message.
//!
//! Three text formats, and JSON (`json.rs`):
//!
//! 1. **Rustvello's own** (`init_logging`, also pynenc with the tag `[P]`):
//!    ```text
//!    2026-03-27T10:23:45.123Z INFO  [R] my_app [PTR(a86ab1f8).W(d1241003)cc6c0e34-5678-9abc-def0-123456789abc:rust::shop.pay] rustvello::runner message
//!    ```
//! 2. **The default of `tracing-subscriber`**:
//!    ```text
//!    2026-03-21T15:39:09.107782Z  INFO runner{runner_id=… cls="PTR"}:worker{worker_id=…}:invocation{invocation_id=… task_id=…}: rustvello::runner: message
//!    ```
//! 3. **Older lines and Python's `logging`**, with or without a context in brackets:
//!    ```text
//!    2026-03-05 00:13:51.125+01:00 INFO pynenc.app [TR(a86ab1f8)cc6c0e34-…:module.func] message
//!    ```
//!
//! A line without a time or level of its own belongs to the entry before it, as the
//! lines of a traceback do.

use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

use chrono::{DateTime, NaiveDateTime, Utc};
use regex::Regex;

use super::json;
use super::refs::{self, EntityRef, Target};

fn ansi_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\x1b\[[0-9;]*m").expect("valid regex"))
}

/// Time and level, after what `docker compose logs` writes before a line (`web-1  | `).
fn header_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"^\s*(?:[\w./-]+\s+\|\s+)?(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:[.,]\d+)?(?:Z|[+-]\d{2}:?\d{2})?)\s+(TRACE|DEBUG|INFO|WARNING|WARN|ERROR|CRITICAL|CRIT)\b:?\s*",
        )
        .expect("valid regex")
    })
}

/// `ERROR:shop.worker:message`, what Python's `logging.basicConfig()` writes.
fn bare_python_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"^(DEBUG|INFO|WARNING|ERROR|CRITICAL):([\w.]+):").expect("valid regex")
    })
}

/// One `CLS(id)` at the start of a context in brackets.
fn runner_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^\.?([A-Za-z]+)\(([^()\s]+)\)").expect("valid regex"))
}

/// One runner of the context of a line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedRunner {
    /// Short class name, `PTR` or `R`.
    pub cls_abbr: String,
    /// The id as the log has it: often only its first 8 characters.
    pub partial_id: String,
}

/// A log line taken apart.
#[derive(Debug, Clone, Default)]
pub struct ParsedLogLine {
    /// The line as it was pasted.
    pub raw: String,
    /// The runners of the context, parent first.
    pub runners: Vec<ParsedRunner>,
    pub worker_id: Option<String>,
    pub invocation_id: Option<String>,
    pub task_key: Option<String>,
    /// The app that wrote the line, where the format has it.
    pub app_id: Option<String>,
    pub timestamp: Option<String>,
    /// `INFO`, `WARNING`, `ERROR`…
    pub level: Option<String>,
    /// `RUST` or `PYTHON`, where the format has it.
    pub system: Option<String>,
    /// Logger name, module or target.
    pub module: Option<String>,
    pub message: String,
    /// The references in the message, each once.
    pub entity_refs: Vec<EntityRef>,
    /// UUIDs in the message without a word that says what they are.
    pub bare_ids: Vec<String>,
    /// The line names a runner, a run, a task or something else with an id.
    pub is_valid: bool,
}

impl ParsedLogLine {
    /// Has a level, so a logger wrote it. Anything else is some other text.
    pub fn is_log(&self) -> bool {
        self.level.is_some()
    }

    pub fn time(&self) -> Option<DateTime<Utc>> {
        parse_time(self.timestamp.as_deref()?)
    }

    pub(super) fn set_message(&mut self, message: &str) {
        let mut seen = HashSet::new();
        self.entity_refs.clear();
        self.bare_ids.clear();
        for token in refs::tokens(message) {
            if token.kind == refs::BARE {
                if !self.bare_ids.contains(&token.value) {
                    self.bare_ids.push(token.value);
                }
                continue;
            }
            let reference = EntityRef {
                kind: token.kind,
                value: token.value,
            };
            if seen.insert(reference.clone()) {
                self.entity_refs.push(reference);
            }
        }
        message.trim_end().clone_into(&mut self.message);
        self.is_valid = self.names_something();
    }

    pub(super) fn names_something(&self) -> bool {
        !self.runners.is_empty()
            || self.worker_id.is_some()
            || self.invocation_id.is_some()
            || self.task_key.is_some()
            || !self.entity_refs.is_empty()
    }

    /// The ids of one kind of thing in this line, context first.
    pub fn ids(&self, target: Target) -> Vec<&str> {
        let mut ids: Vec<&str> = match target {
            Target::Run => self.invocation_id.as_deref().into_iter().collect(),
            Target::Task => self.task_key.as_deref().into_iter().collect(),
            Target::Runner => self
                .runners
                .iter()
                .map(|runner| runner.partial_id.as_str())
                .chain(self.worker_id.as_deref())
                .collect(),
            _ => Vec::new(),
        };
        ids.extend(
            self.entity_refs
                .iter()
                .filter(|reference| Target::of(&reference.kind) == target)
                .map(|reference| reference.value.as_str()),
        );
        ids
    }

    fn lacks(&self, name: &str) -> bool {
        match name {
            "runner_id" => self.runners.is_empty(),
            "worker_id" => self.worker_id.is_none(),
            "invocation_id" | "inv_id" => self.invocation_id.is_none(),
            "task_id" => self.task_key.is_none(),
            _ => true,
        }
    }

    fn take_field(&mut self, name: &str, value: &str) {
        if value.is_empty() {
            return;
        }
        let value = value.to_owned();
        match name {
            "runner_id" => self.runners.push(ParsedRunner {
                cls_abbr: "R".to_owned(),
                partial_id: value,
            }),
            "worker_id" => self.worker_id = Some(value),
            "invocation_id" | "inv_id" => self.invocation_id = Some(value),
            "task_id" => self.task_key = Some(value),
            "app_id" => self.app_id = Some(value),
            _ => {}
        }
    }
}

/// The entries of a pasted text, taken apart.
pub fn parse_log_lines(text: &str) -> Vec<ParsedLogLine> {
    split_log_entries(text)
        .iter()
        .map(|entry| parse_log_line(entry))
        .collect()
}

/// One entry: its first line, and the lines of a traceback after it.
pub fn parse_log_line(entry: &str) -> ParsedLogLine {
    let clean = strip_ansi(entry);
    let clean = clean.trim();
    if let Some(object) = json::object(clean) {
        return json::parse(&object, entry);
    }
    let mut line = ParsedLogLine {
        raw: entry.trim().to_owned(),
        ..ParsedLogLine::default()
    };
    if let Some(header) = header_re().captures(clean) {
        line.timestamp = Some(header[1].to_owned());
        line.level = level_name(&header[2]);
        let rest = &clean[header[0].len()..];
        if !read_own_format(rest, &mut line) && !read_spans(rest, &mut line) {
            read_older(rest, &mut line);
        }
    } else if let Some(header) = bare_python_re().captures(clean) {
        line.level = level_name(&header[1]);
        line.module = Some(header[2].to_owned());
        line.set_message(&clean[header[0].len()..]);
    } else {
        line.set_message(clean);
    }
    line
}

/// A new entry begins at a line with a time and a level, or that is a JSON entry.
fn split_log_entries(text: &str) -> Vec<String> {
    let clean = strip_ansi(text);
    let mut entries: Vec<String> = Vec::new();
    let mut inside = false;
    for line in clean.lines() {
        let line = line.trim_end();
        let begins = header_re().is_match(line)
            || bare_python_re().is_match(line)
            || json::object(line).is_some();
        if inside && !begins {
            if let Some(entry) = entries.last_mut() {
                entry.push('\n');
                entry.push_str(line);
            }
        } else if !line.is_empty() {
            entries.push(line.to_owned());
        }
        inside |= begins;
    }
    for entry in &mut entries {
        entry.truncate(entry.trim_end().len());
    }
    entries
}

// ── The three text formats ──────────────────────────────────────────────────

/// `[R] app [context] target message`, or `[R] target message` outside a runner.
fn read_own_format(rest: &str, line: &mut ParsedLogLine) -> bool {
    let (system, rest) = if let Some(rest) = rest.strip_prefix("[R]") {
        ("RUST", rest)
    } else if let Some(rest) = rest.strip_prefix("[P]") {
        ("PYTHON", rest)
    } else {
        return false;
    };
    line.system = Some(system.to_owned());
    let (first, after) = first_word(rest);
    let target_and_message = match in_brackets(after) {
        // Outside a runner there is no app: the first word is the target.
        Some((context, after)) if !first.contains("::") && read_context(context, line) => {
            line.app_id = Some(first.to_owned());
            after
        }
        _ => rest,
    };
    let (target, message) = first_word(target_and_message);
    if !target.is_empty() {
        line.module = Some(target.to_owned());
    }
    line.set_message(message);
    true
}

/// `span{field=value …}:span{…}: target: message`
fn read_spans(rest: &str, line: &mut ParsedLogLine) -> bool {
    let Some((spans, rest)) = split_spans(rest) else {
        return false;
    };
    for (name, fields) in spans {
        let fields = parse_kv_fields(fields);
        // Other spans, as those of a backend, may be about another run.
        let of_runner = matches!(name, "runner" | "worker" | "invocation");
        for (field, value) in &fields {
            if of_runner || line.lacks(field) {
                line.take_field(field, value);
            }
        }
        if name == "runner" {
            if let (Some(runner), Some(cls)) = (line.runners.last_mut(), fields.get("cls")) {
                (*cls).clone_into(&mut runner.cls_abbr);
            }
        }
    }
    let message = read_target(rest, line);
    line.set_message(message);
    true
}

/// `target [context] message`, `target: message` or `target - message`.
fn read_older(rest: &str, line: &mut ParsedLogLine) {
    let mut rest = rest;
    if !rest.starts_with('[') {
        let (target, after) = first_word(rest);
        // A word and nothing else is the message.
        if !after.is_empty() {
            line.module = Some(target.trim_end_matches(':').to_owned());
            rest = after;
        }
    }
    if let Some((context, after)) = in_brackets(rest) {
        if read_context(context, line) {
            rest = after;
        }
    }
    let rest = rest.trim_start();
    line.set_message(rest.strip_prefix("- ").unwrap_or(rest));
}

/// The first word, and the text after the space that ends it.
fn first_word(text: &str) -> (&str, &str) {
    let text = text.trim_start();
    text.split_once(char::is_whitespace)
        .map_or((text, ""), |(word, rest)| {
            (word, rest.trim_start_matches(' '))
        })
}

fn in_brackets(text: &str) -> Option<(&str, &str)> {
    text.trim_start().strip_prefix('[')?.split_once(']')
}

fn read_target<'a>(rest: &'a str, line: &mut ParsedLogLine) -> &'a str {
    let rest = rest.trim_start();
    match rest.split_once(": ") {
        Some((target, message)) if !target.is_empty() && !target.contains(char::is_whitespace) => {
            line.module = Some(target.to_owned());
            message
        }
        _ => rest,
    }
}

/// `CLS(id).W(id)run:task`, or `name=value` pairs. False for any other text in
/// brackets, which then stays in the message.
fn read_context(context: &str, line: &mut ParsedLogLine) -> bool {
    let context = context.trim();
    let mut rest = context;
    let mut runners = Vec::new();
    let mut worker = None;
    while let Some(found) = runner_re().captures(rest) {
        let id = found[2].to_owned();
        match &found[1] {
            "W" => worker = Some(id),
            // A run of pynenc's atomic service: no worker, and no page here.
            "AS" => {}
            cls => runners.push(ParsedRunner {
                cls_abbr: cls.to_owned(),
                partial_id: id,
            }),
        }
        rest = &rest[found[0].len()..];
    }
    if rest.contains(char::is_whitespace) || rest.contains('=') {
        // Not the context of a runner, or fields in the place of one.
        let fields = parse_kv_fields(context);
        for (name, value) in &fields {
            line.take_field(name, value);
        }
        return line.names_something();
    }
    let (run, task) = rest.split_once(':').unwrap_or((rest, ""));
    let has_runner = rest.len() < context.len();
    if !has_runner && !refs::begins_with_uuid(run) {
        return false;
    }
    line.runners = runners;
    line.worker_id = worker;
    line.invocation_id = (!run.is_empty()).then(|| run.to_owned());
    line.task_key = (!task.is_empty()).then(|| task.to_owned());
    true
}

/// The spans at the start of a line, each with its fields, and the rest after them.
fn split_spans(text: &str) -> Option<(Vec<(&str, &str)>, &str)> {
    let mut spans = Vec::new();
    let mut rest = text;
    loop {
        let end = rest
            .find(|c: char| !(c.is_alphanumeric() || matches!(c, '_' | '-' | '.')))
            .filter(|end| *end > 0);
        let Some(end) = end else { break };
        let (name, after) = rest.split_at(end);
        if let Some(fields) = after.strip_prefix('{') {
            let Some(close) = closing_brace(fields) else {
                break;
            };
            let Some(next) = fields[close + 1..].strip_prefix(':') else {
                break;
            };
            spans.push((name, &fields[..close]));
            rest = next;
        } else {
            // A span without fields has the next span right behind its colon.
            match after.strip_prefix(':') {
                Some(next) if next.starts_with(char::is_alphabetic) => rest = next,
                _ => break,
            }
        }
    }
    (!spans.is_empty()).then_some((spans, rest))
}

/// Where the brace of the fields closes; braces in quotes or in pairs do not count.
fn closing_brace(fields: &str) -> Option<usize> {
    let mut depth = 0_usize;
    let mut quoted = false;
    let mut escaped = false;
    for (at, c) in fields.char_indices() {
        match c {
            _ if escaped => escaped = false,
            '\\' if quoted => escaped = true,
            '"' => quoted = !quoted,
            '{' if !quoted => depth += 1,
            '}' if !quoted && depth == 0 => return Some(at),
            '}' if !quoted => depth -= 1,
            _ => {}
        }
    }
    None
}

/// `name=value` pairs, without the quotes that a text value has around it.
fn parse_kv_fields(fields: &str) -> HashMap<&str, &str> {
    fields
        .split_whitespace()
        .filter_map(|part| part.split_once('='))
        .map(|(name, value)| (name, value.trim_matches(['"', ','])))
        .collect()
}

// ── Time and level ──────────────────────────────────────────────────────────

pub(super) fn level_name(level: &str) -> Option<String> {
    let level = level.to_uppercase();
    Some(
        match level.as_str() {
            "WARN" | "WARNING" => "WARNING",
            "CRIT" | "CRITICAL" | "FATAL" => "CRITICAL",
            "TRACE" | "DEBUG" | "INFO" | "ERROR" => level.as_str(),
            _ => return None,
        }
        .to_owned(),
    )
}

/// The time of a line. One without a time zone is read as UTC.
fn parse_time(text: &str) -> Option<DateTime<Utc>> {
    let text = text.replacen(' ', "T", 1).replace(',', ".");
    DateTime::parse_from_rfc3339(&text)
        .or_else(|_| DateTime::parse_from_str(&text, "%Y-%m-%dT%H:%M:%S%.f%z"))
        .map(|time| time.with_timezone(&Utc))
        .or_else(|_| {
            NaiveDateTime::parse_from_str(&text, "%Y-%m-%dT%H:%M:%S%.f").map(|time| time.and_utc())
        })
        .ok()
}

fn strip_ansi(text: &str) -> String {
    ansi_re().replace_all(text, "").into_owned()
}
