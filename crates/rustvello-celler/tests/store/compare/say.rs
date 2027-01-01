//! Answers as JSON, without what two correct backends may differ in.
//!
//! Left out, and why:
//! - the exact time of a change: each backend reads its clock when it is called.
//!   Such times are said as minutes since the case began; times that the caller
//!   gave (they are years old) are compared to the microsecond;
//! - the numbers of queue entries: they are the backend's own. Whether there is
//!   one is compared;
//! - the order of a list for which the contract names none: it is sorted
//!   ([`Say::set`]). Lists with a promised order go through [`Say::answer`], unless the
//!   order is that of the backend's own clock (see [`super::look`]);
//! - two fields of a history entry that say the same: SQLite keeps one worker per
//!   entry and gives it twice, as its writer and as the owner of the status, where
//!   the other backends give the owner only while there is one; and the time of the
//!   entry, which is that of the status when it is missing. Readers take the writer
//!   first and the owner when there is none, and so does the comparison;
//! - the words of an error: its kind is compared, and for a refused status change
//!   also the statuses and owners.

use chrono::{DateTime, TimeDelta, Utc};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use serde::Serialize;
use serde_json::{json, Map, Value};

#[derive(Clone, Copy)]
pub struct Say {
    began: DateTime<Utc>,
}

/// Everything in a case is whole minutes away, plus the time the case has run. Rounded
/// down, so that the two sides differ only when a case runs for most of a minute.
fn whole_minutes(seconds: f64) -> f64 {
    ((seconds + 5.0) / 60.0).floor()
}

impl Say {
    pub fn new() -> Self {
        Self { began: Utc::now() }
    }

    pub fn answer<T: Serialize>(&self, answer: RustvelloResult<T>) -> Value {
        match answer {
            Ok(answer) => self.plain(serde_json::to_value(answer).unwrap()),
            Err(error) => said_error(&error),
        }
    }

    /// A list in any order.
    pub fn set<T: Serialize>(&self, answer: RustvelloResult<Vec<T>>) -> Value {
        match self.answer(answer) {
            Value::Array(mut all) => {
                all.sort_by_key(Value::to_string);
                Value::Array(all)
            }
            other => other,
        }
    }

    /// How many, where the contract leaves open which.
    pub fn count<T>(&self, answer: RustvelloResult<Vec<T>>) -> Value {
        self.answer(answer.map(|all| all.len()))
    }

    fn time(&self, at: DateTime<Utc>) -> String {
        let since = at - self.began;
        if since.abs() > TimeDelta::days(100) {
            return at.to_rfc3339();
        }
        let minutes = whole_minutes(since.num_milliseconds() as f64 / 1_000.0);
        format!("now{minutes:+}min")
    }

    fn plain(&self, value: Value) -> Value {
        match value {
            Value::String(text) => Value::String(self.text(&text)),
            Value::Array(all) => all.into_iter().map(|value| self.plain(value)).collect(),
            Value::Object(fields) => self.fields(fields),
            other => other,
        }
    }

    fn fields(&self, mut fields: Map<String, Value>) -> Value {
        if fields.contains_key("registered_by_inv_id") {
            one_worker_and_one_time(&mut fields);
        }
        if let (2, Some(Value::Number(seconds)), Some(_)) =
            (fields.len(), fields.get("secs"), fields.get("nanos"))
        {
            // Time in a line, counted by the backend's clock.
            let minutes = whole_minutes(seconds.as_f64().unwrap_or(0.0));
            return json!(format!("{minutes}min"));
        }
        fields
            .into_iter()
            .map(|(name, value)| {
                let value = match name.as_str() {
                    "entry" => json!(!value.is_null()),
                    _ => self.plain(value),
                };
                (name, value)
            })
            .collect()
    }

    /// Times alone or inside a sentence, as the notes of the history have them.
    fn text(&self, text: &str) -> String {
        if !text.contains('T') || !text.contains(':') {
            return text.to_owned();
        }
        text.split(' ')
            .map(|word| {
                let bare = word.trim_end_matches([':', ',']);
                match bare.parse::<DateTime<Utc>>() {
                    Ok(at) => format!("{}{}", self.time(at), &word[bare.len()..]),
                    Err(_) => word.to_owned(),
                }
            })
            .collect::<Vec<_>>()
            .join(" ")
    }
}

/// A history entry with the worker and the time that its readers use.
fn one_worker_and_one_time(entry: &mut Map<String, Value>) {
    let Some(Value::Object(status)) = entry.get_mut("status_record") else {
        return;
    };
    let owner = status.remove("runner_id").unwrap_or_default();
    let time = status.get("timestamp").cloned().unwrap_or_default();
    for (name, otherwise) in [("runner_id", owner), ("history_timestamp", time)] {
        if entry.get(name).is_none_or(Value::is_null) {
            entry.insert(name.to_owned(), otherwise);
        }
    }
}

pub fn said_error(error: &RustvelloError) -> Value {
    match error {
        RustvelloError::InvalidStatusTransition {
            from_status,
            to_status,
            ..
        } => json!({ "refused": [from_status, to_status] }),
        RustvelloError::OwnershipViolation {
            from_status,
            to_status,
            current_owner,
            attempted_owner,
            ..
        } => json!({ "not the owner": [from_status, to_status, current_owner, attempted_owner] }),
        other => {
            let words = format!("{other:?}");
            let kind: String = words.chars().take_while(|c| c.is_alphanumeric()).collect();
            json!({ "error": kind })
        }
    }
}

/// Where two answers differ, one line each.
pub fn differences(path: &str, a: &Value, b: &Value, into: &mut Vec<String>) {
    const MOST: usize = 12;
    if a == b || into.len() >= MOST {
        return;
    }
    match (a, b) {
        (Value::Object(a), Value::Object(b)) => {
            let names: std::collections::BTreeSet<&String> = a.keys().chain(b.keys()).collect();
            for name in names {
                let (a, b) = (a.get(name), b.get(name));
                differences(
                    &format!("{path}/{name}"),
                    a.unwrap_or(&Value::Null),
                    b.unwrap_or(&Value::Null),
                    into,
                );
            }
        }
        (Value::Array(a), Value::Array(b)) if a.len() == b.len() => {
            for (n, (a, b)) in a.iter().zip(b).enumerate() {
                differences(&format!("{path}/{n}"), a, b, into);
            }
        }
        (Value::Array(a), Value::Array(b)) => {
            let only = |some: &[Value], others: &[Value]| -> Vec<Value> {
                let only = some.iter().filter(|value| !others.contains(value));
                only.cloned().collect()
            };
            into.push(format!(
                "{path}: {} of {} | {} of {}",
                short(&only(a, b).into()),
                a.len(),
                short(&only(b, a).into()),
                b.len(),
            ));
        }
        _ => into.push(format!("{path}: {} | {}", short(a), short(b))),
    }
}

pub fn short(value: &Value) -> String {
    const MOST: usize = 300;
    let text = value.to_string();
    match text.char_indices().nth(MOST) {
        Some((end, _)) => format!("{}.. ({} bytes)", &text[..end], text.len()),
        None => text,
    }
}
