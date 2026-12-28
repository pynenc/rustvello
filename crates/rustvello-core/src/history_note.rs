//! The text beside a history entry: why the run got this status.
//!
//! A status alone does not say what a run waits for. `Retry` is a failed attempt,
//! a sleep or a signal; `Registered` does not name the queue. The note does, in
//! words a person can read and [`HistoryNote::parse`] can read back. The monitor
//! uses it to explain waits that are over. A note is never needed to run anything.

use std::fmt;

use chrono::{DateTime, SecondsFormat, Utc};

use crate::error::TaskError;
use crate::suspension::{WaitKind, Waiting};

/// Longest error text, or key of a rate limit, kept in a note. The whole error is stored only for the last attempt.
const MAX_CHARS: usize = 200;

const QUEUE: &str = "queue: ";
const RATED: &str = "waited for its rate limit since ";
const RATE_KEY: &str = ", key: ";
const SLEEP: &str = "sleeps until ";
const SIGNAL: &str = "waits for signal";
const NEXT: &str = "next attempt";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HistoryNote {
    /// On `Registered`: the queue, when it is not the default one.
    Queue(String),
    /// On `Pending`: the run stood in the line of its rate limit.
    Rated {
        since: DateTime<Utc>,
        key: Option<String>,
    },
    /// On `Retry`: a workflow sleeps.
    Sleep { name: String, until: DateTime<Utc> },
    /// On `Retry`: a workflow waits for a signal.
    Signal {
        name: String,
        until: Option<DateTime<Utc>>,
    },
    /// On `Retry`: the attempt failed and another one follows.
    NextAttempt {
        at: Option<DateTime<Utc>>,
        /// Type and first line of the error.
        error: Option<String>,
    },
}

impl HistoryNote {
    /// The note of a submission; `None` for the default queue.
    pub fn queue(queue: &str) -> Option<Self> {
        (queue != crate::broker::DEFAULT_QUEUE).then(|| Self::Queue(one_line(queue)))
    }

    pub fn next_attempt(at: Option<DateTime<Utc>>, error: Option<&TaskError>) -> Self {
        Self::NextAttempt {
            at,
            error: error.map(|error| {
                let line = one_line(&error.message);
                let error_type = one_line(&error.error_type);
                let text = if line.is_empty() {
                    error_type
                } else {
                    format!("{error_type}: {line}")
                };
                cut(&text)
            }),
        }
    }

    pub fn suspended(waiting: &Waiting) -> Self {
        let name = one_line(&waiting.name);
        match (waiting.kind, waiting.until) {
            (WaitKind::Sleep, Some(until)) => Self::Sleep { name, until },
            (_, until) => Self::Signal { name, until },
        }
    }

    /// `None` for any other text, also for the notes of a newer version.
    pub fn parse(text: &str) -> Option<Self> {
        if let Some(queue) = text.strip_prefix(QUEUE) {
            return Some(Self::Queue(queue.to_owned()));
        }
        if let Some(rest) = text.strip_prefix(RATED) {
            let (since, key) = match rest.split_once(RATE_KEY) {
                Some((since, key)) => (since, Some(key.to_owned())),
                None => (rest, None),
            };
            return Some(Self::Rated {
                since: since.parse().ok()?,
                key,
            });
        }
        if let Some(rest) = text.strip_prefix(SLEEP) {
            let (until, name) = rest.split_once(": ")?;
            return Some(Self::Sleep {
                name: name.to_owned(),
                until: until.parse().ok()?,
            });
        }
        if let Some(rest) = text.strip_prefix(SIGNAL) {
            let (until, name) = rest.split_once(": ")?;
            let until = match until.strip_prefix(" until ") {
                Some(until) => Some(until.parse().ok()?),
                None if until.is_empty() => None,
                None => return None,
            };
            return Some(Self::Signal {
                name: name.to_owned(),
                until,
            });
        }
        let rest = text.strip_prefix(NEXT)?;
        let (at, error) = match rest.split_once(" after ") {
            Some((at, error)) => (at, Some(error.to_owned())),
            None => (rest, None),
        };
        let at = match at.strip_prefix(" at ") {
            Some(at) => Some(at.parse().ok()?),
            None if at.is_empty() => None,
            None => return None,
        };
        Some(Self::NextAttempt { at, error })
    }
}

impl fmt::Display for HistoryNote {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Queue(queue) => write!(f, "{QUEUE}{queue}"),
            Self::Rated { since, key } => {
                write!(f, "{RATED}{}", time(*since))?;
                key.as_ref()
                    .map_or(Ok(()), |key| write!(f, "{RATE_KEY}{key}"))
            }
            Self::Sleep { name, until } => write!(f, "{SLEEP}{}: {name}", time(*until)),
            Self::Signal { name, until } => {
                f.write_str(SIGNAL)?;
                if let Some(until) = until {
                    write!(f, " until {}", time(*until))?;
                }
                write!(f, ": {name}")
            }
            Self::NextAttempt { at, error } => {
                f.write_str(NEXT)?;
                if let Some(at) = at {
                    write!(f, " at {}", time(*at))?;
                }
                error
                    .as_ref()
                    .map_or(Ok(()), |error| write!(f, " after {error}"))
            }
        }
    }
}

fn time(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Micros, true)
}

/// The first line, without control characters: PostgreSQL refuses a NUL in a text,
/// and a note must never be the reason that a status is not written.
pub(crate) fn one_line(text: &str) -> String {
    let line = text.lines().next().unwrap_or_default();
    let line: String = line.chars().filter(|c| !c.is_control()).collect();
    line.trim().to_owned()
}

pub(crate) fn cut(text: &str) -> String {
    match text.char_indices().nth(MAX_CHARS) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(text: &str) -> DateTime<Utc> {
        text.parse().unwrap()
    }

    #[test]
    fn every_note_can_be_read_back() {
        let time = at("2026-01-01T10:00:00.123456Z");
        let error = Some("ConnectionError: reset after 3 s: peer".to_owned());
        for note in [
            HistoryNote::Queue("media".into()),
            HistoryNote::Rated {
                since: time,
                key: None,
            },
            HistoryNote::Rated {
                since: time,
                key: Some("customer 42, key: x".into()),
            },
            HistoryNote::Sleep {
                name: "trial: period".into(),
                until: time,
            },
            HistoryNote::Signal {
                name: "approval".into(),
                until: None,
            },
            HistoryNote::Signal {
                name: "a: b".into(),
                until: Some(time),
            },
            HistoryNote::NextAttempt {
                at: None,
                error: None,
            },
            HistoryNote::NextAttempt {
                at: Some(time),
                error: None,
            },
            HistoryNote::NextAttempt {
                at: None,
                error: error.clone(),
            },
            HistoryNote::NextAttempt {
                at: Some(time),
                error,
            },
        ] {
            let text = note.to_string();
            assert_eq!(HistoryNote::parse(&text), Some(note), "{text}");
        }
    }

    #[test]
    fn other_text_is_no_note() {
        for text in [
            "",
            "retried",
            "waited for its rate limit since noon",
            "next attempts",
            "sleeps until late: x",
        ] {
            assert_eq!(HistoryNote::parse(text), None, "{text}");
        }
    }

    #[test]
    fn keeps_the_first_line_of_an_error_and_cuts_it() {
        let error = TaskError {
            error_type: "ValueError".into(),
            message: format!("\0{}\nsecond line", "é".repeat(500)),
            traceback: None,
        };
        let HistoryNote::NextAttempt {
            error: Some(text), ..
        } = HistoryNote::next_attempt(None, Some(&error))
        else {
            panic!("no error");
        };
        assert_eq!(text.chars().count(), MAX_CHARS + 1);
        assert!(text.starts_with("ValueError: éé") && text.ends_with('…'));
    }

    #[test]
    fn the_default_queue_needs_no_note() {
        assert_eq!(HistoryNote::queue(crate::broker::DEFAULT_QUEUE), None);
        assert_eq!(
            HistoryNote::queue("media").unwrap().to_string(),
            "queue: media"
        );
    }
}
