//! The time range in the top bar and in the address.

use chrono::{DateTime, Duration, Utc};
use serde::Deserialize;

use crate::navigation::{parse_datetime, TimeWindow};
use crate::util::time_range::parse_time_range;

pub const DEFAULT_RANGE: &str = "15m";

/// Value and words of the choices in the top bar.
pub const PRESETS: &[(&str, &str)] = &[
    ("1m", "last minute"),
    ("5m", "last 5 min"),
    ("15m", "last 15 min"),
    ("1h", "last hour"),
    ("3h", "last 3 h"),
    ("12h", "last 12 h"),
    ("1d", "last day"),
    ("3d", "last 3 days"),
    ("1w", "last week"),
];

/// The query parameters of a range. Put them into a page's query struct with
/// `#[serde(flatten)]`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct RangeParams {
    /// A preset such as `15m`, or `custom` with the two dates.
    #[serde(default)]
    pub time_range: Option<String>,
    #[serde(default)]
    pub start_date: Option<String>,
    #[serde(default)]
    pub end_date: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeRange {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    /// The preset; `None` for a range with fixed dates.
    pub preset: Option<String>,
}

impl TimeRange {
    pub fn parse(params: &RangeParams, now: DateTime<Utc>) -> Self {
        let preset = params.time_range.as_deref().unwrap_or(DEFAULT_RANGE);
        if preset == "custom" {
            let date = |value: &Option<String>| value.as_deref().and_then(parse_datetime);
            let end = date(&params.end_date).unwrap_or(now);
            let start = date(&params.start_date).unwrap_or(end - Duration::minutes(15));
            return Self::fixed(start, end);
        }
        let known = PRESETS.iter().any(|(value, _)| *value == preset);
        let preset = if known { preset } else { DEFAULT_RANGE };
        Self {
            start: now - parse_time_range(preset).unwrap_or_else(|| Duration::minutes(15)),
            end: now,
            preset: Some(preset.to_owned()),
        }
    }

    pub fn fixed(start: DateTime<Utc>, end: DateTime<Utc>) -> Self {
        let window = TimeWindow::new(start, end);
        Self {
            start: window.start,
            end: window.end,
            preset: None,
        }
    }

    /// Whether the range ends now, so that the page may show what waits now.
    pub fn is_live(&self) -> bool {
        self.preset.is_some()
    }

    pub fn seconds(&self) -> f64 {
        super::words::seconds_between(self.start, self.end)
    }

    /// `last 15 min`, or `08:26:18 to 08:27:30 UTC, 27 Dec`.
    pub fn label(&self) -> String {
        if let Some(preset) = &self.preset {
            return PRESETS
                .iter()
                .find(|(value, _)| value == preset)
                .map_or_else(|| preset.clone(), |(_, words)| (*words).to_owned());
        }
        let (start, end) = (self.start, self.end);
        if start.date_naive() == end.date_naive() {
            format!(
                "{} to {} UTC, {}",
                start.format("%H:%M:%S"),
                end.format("%H:%M:%S"),
                end.format("%-d %b")
            )
        } else {
            format!(
                "{} to {} UTC",
                start.format("%-d %b %H:%M"),
                end.format("%-d %b %H:%M")
            )
        }
    }

    /// The range as query parameters, without `?` or `&` at the ends.
    pub fn query(&self) -> String {
        match &self.preset {
            Some(preset) => format!("time_range={preset}"),
            None => format!(
                "time_range=custom&start_date={}&end_date={}",
                self.input_start(),
                self.input_end()
            ),
        }
    }

    /// For the date fields: milliseconds, UTC, no zone.
    pub fn input_start(&self) -> String {
        input(self.start)
    }

    pub fn input_end(&self) -> String {
        input(self.end)
    }
}

fn input(at: DateTime<Utc>) -> String {
    at.format("%Y-%m-%dT%H:%M:%S%.3f").to_string()
}
