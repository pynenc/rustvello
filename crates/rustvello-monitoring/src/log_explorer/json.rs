//! Log lines written as one JSON object each.
//!
//! Rustvello and pynenc write the line of the text format in `text`, with short ids,
//! and the whole ids beside it. The JSON of `tracing-subscriber` has no such text: the
//! message is in `fields` and the context in `spans`.

use serde_json::{Map, Value};

use super::parser::{self, ParsedLogLine, ParsedRunner};

/// The object of a line that is one JSON log entry.
pub(super) fn object(line: &str) -> Option<Map<String, Value>> {
    let line = line.trim();
    if !line.starts_with('{') {
        return None;
    }
    let object: Map<String, Value> = serde_json::from_str(line).ok()?;
    ["text", "message", "msg", "fields"]
        .iter()
        .any(|key| object.contains_key(*key))
        .then_some(object)
}

fn text<'a>(object: &'a Map<String, Value>, keys: &[&str]) -> Option<&'a str> {
    keys.iter()
        .find_map(|key| object.get(*key).and_then(Value::as_str))
        .filter(|text| !text.is_empty())
}

pub(super) fn parse(object: &Map<String, Value>, raw: &str) -> ParsedLogLine {
    let mut line = text(object, &["text"]).map_or_else(
        || without_text(object),
        |text| parser::parse_log_line(text.trim()),
    );
    raw.trim().clone_into(&mut line.raw);
    if line.timestamp.is_none() {
        line.timestamp = text(object, &["timestamp", "time", "ts"]).map(str::to_owned);
    }
    if line.level.is_none() {
        line.level = text(object, &["severity", "level"]).and_then(parser::level_name);
    }
    if line.module.is_none() {
        line.module = text(object, &["logger", "target"]).map(str::to_owned);
    }
    take_ids(object, &mut line);
    line
}

fn without_text(object: &Map<String, Value>) -> ParsedLogLine {
    let mut line = ParsedLogLine::default();
    let fields = object.get("fields").and_then(Value::as_object);
    let mut message = text(object, &["message", "msg"])
        .or_else(|| fields.and_then(|fields| text(fields, &["message"])))
        .unwrap_or_default()
        .to_owned();
    for (name, value) in fields.into_iter().flatten() {
        if name != "message" {
            let value = value
                .as_str()
                .map_or_else(|| value.to_string(), str::to_owned);
            message.push_str(&format!(" {name}={value}"));
        }
    }
    line.set_message(&message);
    let spans = object.get("spans").and_then(Value::as_array);
    for span in spans.into_iter().flatten().chain(object.get("span")) {
        if let Some(span) = span.as_object() {
            take_ids(span, &mut line);
        }
    }
    line
}

/// The whole ids beside the text take the place of its short ones.
fn take_ids(object: &Map<String, Value>, line: &mut ParsedLogLine) {
    if let Some(id) = text(object, &["runner_id"]) {
        let known = line
            .runners
            .iter_mut()
            .find(|runner| id.starts_with(&runner.partial_id));
        if let Some(runner) = known {
            id.clone_into(&mut runner.partial_id);
        } else {
            line.runners.push(ParsedRunner {
                cls_abbr: text(object, &["cls", "runner_class"])
                    .unwrap_or("R")
                    .to_owned(),
                partial_id: id.to_owned(),
            });
        }
    }
    if let Some(id) = text(object, &["worker_id"]) {
        line.worker_id = Some(id.to_owned());
    }
    if let Some(id) = text(object, &["invocation_id", "inv_id"]) {
        line.invocation_id = Some(id.to_owned());
    }
    if let Some(task) = text(object, &["task_id"]) {
        line.task_key = Some(task.to_owned());
    }
    if let Some(app) = text(object, &["app_id"]) {
        line.app_id = Some(app.to_owned());
    }
    line.is_valid = line.names_something();
}
