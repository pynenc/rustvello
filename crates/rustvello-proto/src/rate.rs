//! Rate limits as a user writes them: `"10/m"`, by task or by key, and a burst.
//!
//! This module parses and checks the values. How a limit is applied is in
//! `rustvello_core::rate`.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// Most starts a limit may allow in one second.
pub const MAX_STARTS_PER_SECOND: u32 = 1000;

/// Largest `rate_limit_burst`.
pub const MAX_RATE_BURST: u32 = 1000;

/// Why a rate limit was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RateLimitError {
    /// Not `<whole number>/<s, m, h or d>`.
    Malformed(String),
    /// A number without a period. In Celery it means "per second".
    MissingPeriod(String),
    /// `0/m`: nothing could ever start.
    Zero(String),
    /// More than [`MAX_STARTS_PER_SECOND`].
    TooFast(String),
    /// `rate_limit_burst` is not between 1 and [`MAX_RATE_BURST`].
    Burst(u32),
    /// `rate_limit_by = "keys"` without `key_arguments`.
    KeysWithoutArguments,
    /// `rate_limit_by = "keys"` with one concurrency limit for the whole task:
    /// one key could hold all its places while it waits for its rate.
    KeysWithTaskConcurrency,
}

impl fmt::Display for RateLimitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Malformed(text) => write!(
                f,
                "invalid rate_limit {text:?}; expected \"<whole number>/<s, m, h or d>\", for example \"10/m\""
            ),
            Self::MissingPeriod(text) => write!(
                f,
                "invalid rate_limit {text:?}: the period is missing; for {text} starts per second write \"{text}/s\""
            ),
            Self::Zero(text) => write!(
                f,
                "invalid rate_limit {text:?}: at least 1 start per period is needed"
            ),
            Self::TooFast(text) => write!(
                f,
                "invalid rate_limit {text:?}: at most {MAX_STARTS_PER_SECOND} starts per second are possible"
            ),
            Self::Burst(burst) => write!(
                f,
                "invalid rate_limit_burst {burst}; expected 1 to {MAX_RATE_BURST}"
            ),
            Self::KeysWithoutArguments => f.write_str(
                "rate_limit_by=\"keys\" needs key_arguments: the arguments that share one limit",
            ),
            Self::KeysWithTaskConcurrency => f.write_str(
                "rate_limit_by=\"keys\" does not work with concurrency=\"task\": one key could hold \
                 every place of the task; use concurrency=\"argument\" or rate_limit_by=\"task\"",
            ),
        }
    }
}

impl std::error::Error for RateLimitError {}

/// The period of a limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RatePeriod {
    Second,
    Minute,
    Hour,
    Day,
}

impl RatePeriod {
    /// Length in seconds.
    pub fn seconds(self) -> u32 {
        match self {
            Self::Second => 1,
            Self::Minute => 60,
            Self::Hour => 3_600,
            Self::Day => 86_400,
        }
    }

    /// The letter of the text form.
    pub fn letter(self) -> char {
        match self {
            Self::Second => 's',
            Self::Minute => 'm',
            Self::Hour => 'h',
            Self::Day => 'd',
        }
    }

    /// `"minute"`, for texts such as "10 per minute".
    pub fn name(self) -> &'static str {
        match self {
            Self::Second => "second",
            Self::Minute => "minute",
            Self::Hour => "hour",
            Self::Day => "day",
        }
    }
}

/// `quota` starts per period. Always valid: 1 or more, and at most
/// [`MAX_STARTS_PER_SECOND`].
///
/// The text form is Celery's (`"10/m"`); serialization uses it too.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct RateLimit {
    quota: u32,
    period: RatePeriod,
}

impl RateLimit {
    pub fn new(quota: u32, period: RatePeriod) -> Result<Self, RateLimitError> {
        let limit = Self { quota, period };
        if quota == 0 {
            return Err(RateLimitError::Zero(limit.to_string()));
        }
        if quota > MAX_STARTS_PER_SECOND * period.seconds() {
            return Err(RateLimitError::TooFast(limit.to_string()));
        }
        Ok(limit)
    }

    /// Starts allowed per period.
    pub fn quota(self) -> u32 {
        self.quota
    }

    pub fn period(self) -> RatePeriod {
        self.period
    }
}

impl fmt::Display for RateLimit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.quota, self.period.letter())
    }
}

impl FromStr for RateLimit {
    type Err = RateLimitError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let text = text.trim();
        let is_number = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
        let malformed = || RateLimitError::Malformed(text.to_owned());
        let Some((quota, period)) = text.split_once('/') else {
            return Err(if is_number(text) {
                RateLimitError::MissingPeriod(text.to_owned())
            } else {
                malformed()
            });
        };
        let period = match period {
            "s" => RatePeriod::Second,
            "m" => RatePeriod::Minute,
            "h" => RatePeriod::Hour,
            "d" => RatePeriod::Day,
            _ => return Err(malformed()),
        };
        if !is_number(quota) {
            return Err(malformed());
        }
        // Only digits: a number that does not fit is too large.
        let quota = quota
            .parse::<u32>()
            .map_err(|_| RateLimitError::TooFast(text.to_owned()))?;
        Self::new(quota, period)
    }
}

impl TryFrom<String> for RateLimit {
    type Error = RateLimitError;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        text.parse()
    }
}

impl From<RateLimit> for String {
    fn from(limit: RateLimit) -> Self {
        limit.to_string()
    }
}

/// What shares one limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RateLimitBy {
    /// All runs of the task.
    #[default]
    Task,
    /// The runs with the same values of the task's `key_arguments`.
    Keys,
}

impl FromStr for RateLimitBy {
    type Err = crate::config::ConfigParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_ascii_lowercase().as_str() {
            "task" => Ok(Self::Task),
            "keys" => Ok(Self::Keys),
            _ => Err(crate::config::ConfigParseError(format!(
                "invalid rate_limit_by: {value}; expected task or keys"
            ))),
        }
    }
}

impl fmt::Display for RateLimitBy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Task => "task",
            Self::Keys => "keys",
        })
    }
}

/// A limit with its burst: what a backend needs to decide about a start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RatePolicy {
    limit: RateLimit,
    burst: u32,
}

impl RatePolicy {
    /// `burst`: starts allowed at once after a quiet time. `None` is one
    /// second's worth of `limit`, at least 1.
    pub fn new(limit: RateLimit, burst: Option<u32>) -> Result<Self, RateLimitError> {
        let burst = burst.unwrap_or_else(|| (limit.quota / limit.period.seconds()).max(1));
        if !(1..=MAX_RATE_BURST).contains(&burst) {
            return Err(RateLimitError::Burst(burst));
        }
        Ok(Self { limit, burst })
    }

    pub fn limit(self) -> RateLimit {
        self.limit
    }

    pub fn burst(self) -> u32 {
        self.burst
    }

    /// Length of the period in microseconds.
    pub fn window_us(self) -> i64 {
        i64::from(self.limit.period.seconds()) * 1_000_000
    }

    /// Microseconds between two starts at a steady rate, rounded up: rounded
    /// down, a period could see one start too many.
    pub fn gap_us(self) -> i64 {
        let quota = i64::from(self.limit.quota);
        (self.window_us() + quota - 1) / quota
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limit(text: &str) -> RateLimit {
        text.parse().unwrap()
    }

    #[test]
    fn parses_and_prints_every_period() {
        for (text, quota, period) in [
            ("100/s", 100, RatePeriod::Second),
            ("10/m", 10, RatePeriod::Minute),
            ("5/h", 5, RatePeriod::Hour),
            ("1/d", 1, RatePeriod::Day),
        ] {
            let parsed = limit(text);
            assert_eq!((parsed.quota(), parsed.period()), (quota, period));
            assert_eq!(parsed.to_string(), text);
        }
        assert_eq!(limit(" 10/m "), limit("10/m"));
    }

    #[test]
    fn refuses_what_is_not_a_limit() {
        for text in [
            "", "/", "/m", "10/", "10/x", "10/M", "10/min", "-1/m", "+1/m", "1.5/s", "10 / m",
            "10/m/s", "ten/m",
        ] {
            assert_eq!(
                text.parse::<RateLimit>(),
                Err(RateLimitError::Malformed(text.to_owned())),
                "{text:?}"
            );
        }
        assert_eq!(
            "0/m".parse::<RateLimit>(),
            Err(RateLimitError::Zero("0/m".into()))
        );
    }

    #[test]
    fn a_bare_number_says_what_to_write() {
        let error = "10".parse::<RateLimit>().unwrap_err();
        assert_eq!(error, RateLimitError::MissingPeriod("10".into()));
        assert!(error.to_string().contains("\"10/s\""));
    }

    #[test]
    fn at_most_a_thousand_starts_per_second() {
        for (fits, too_fast) in [
            ("1000/s", "1001/s"),
            ("60000/m", "60001/m"),
            ("3600000/h", "3600001/h"),
            ("86400000/d", "86400001/d"),
        ] {
            assert!(fits.parse::<RateLimit>().is_ok(), "{fits}");
            assert_eq!(
                too_fast.parse::<RateLimit>(),
                Err(RateLimitError::TooFast(too_fast.into()))
            );
        }
        assert!(matches!(
            "99999999999999999999/s".parse::<RateLimit>(),
            Err(RateLimitError::TooFast(_))
        ));
    }

    #[test]
    fn serializes_as_its_text() {
        let json = serde_json::to_string(&limit("10/m")).unwrap();
        assert_eq!(json, "\"10/m\"");
        assert_eq!(
            serde_json::from_str::<RateLimit>(&json).unwrap(),
            limit("10/m")
        );
        assert!(serde_json::from_str::<RateLimit>("\"0/m\"").is_err());
    }

    #[test]
    fn the_default_burst_is_one_seconds_worth() {
        for (text, burst) in [
            ("10/m", 1),
            ("90/m", 1),
            ("120/m", 2),
            ("100/s", 100),
            ("1000/s", 1000),
            ("1/d", 1),
        ] {
            assert_eq!(RatePolicy::new(limit(text), None).unwrap().burst(), burst);
        }
        assert_eq!(RatePolicy::new(limit("10/m"), Some(5)).unwrap().burst(), 5);
        for burst in [0, 1001] {
            assert_eq!(
                RatePolicy::new(limit("10/m"), Some(burst)),
                Err(RateLimitError::Burst(burst))
            );
        }
    }

    #[test]
    fn the_gap_is_never_too_short() {
        let gap = |text| RatePolicy::new(limit(text), None).unwrap().gap_us();
        assert_eq!(gap("10/m"), 6_000_000);
        assert_eq!(gap("1000/s"), 1_000);
        assert_eq!(gap("3/s"), 333_334);
        assert_eq!(gap("1/d"), 86_400_000_000);
    }

    #[test]
    fn by_parses_and_defaults_to_task() {
        assert_eq!(RateLimitBy::default(), RateLimitBy::Task);
        assert_eq!("KEYS".parse::<RateLimitBy>().unwrap(), RateLimitBy::Keys);
        assert_eq!(RateLimitBy::Keys.to_string(), "keys");
        assert!("customer".parse::<RateLimitBy>().is_err());
        assert_eq!(
            serde_json::to_string(&RateLimitBy::Keys).unwrap(),
            "\"keys\""
        );
    }
}
