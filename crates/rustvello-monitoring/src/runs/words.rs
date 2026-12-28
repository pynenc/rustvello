//! One way to write a duration, a time, a state. Pages have no copy of their own.

use chrono::{DateTime, Duration, Utc};
use rustvello_proto::status::InvocationStatus;

pub fn seconds_between(start: DateTime<Utc>, end: DateTime<Utc>) -> f64 {
    let span = end - start;
    span.num_microseconds()
        .map_or_else(|| span.num_seconds() as f64, |us| us as f64 / 1e6)
}

/// `<1 ms`, `340 ms`, `7.48 s`, `31.6 s`, `2 min 5 s`, `2 h 39 min`, `3 d 4 h`.
pub fn duration(seconds: f64) -> String {
    if seconds < 0.001 {
        return "<1 ms".to_owned();
    }
    if seconds < 0.9995 {
        return format!("{:.0} ms", seconds * 1000.0);
    }
    if seconds < 9.995 {
        return format!("{seconds:.2} s");
    }
    if seconds < 59.95 {
        return format!("{seconds:.1} s");
    }
    let whole = seconds.round() as u64;
    let two = |big: u64, a: &str, small: u64, b: &str| {
        if small == 0 {
            format!("{big} {a}")
        } else {
            format!("{big} {a} {small} {b}")
        }
    };
    if whole < 3600 {
        two(whole / 60, "min", whole % 60, "s")
    } else if whole < 86_400 {
        two(whole / 3600, "h", whole % 3600 / 60, "min")
    } else {
        two(whole / 86_400, "d", whole % 86_400 / 3600, "h")
    }
}

/// `08:26:28`, with the date in front when it is not the day of `now`.
pub fn clock(at: DateTime<Utc>, now: DateTime<Utc>) -> String {
    dated(at, now, "%H:%M:%S")
}

/// `08:26:28.884`, with the date in front when it is not the day of `now`.
pub fn clock_ms(at: DateTime<Utc>, now: DateTime<Utc>) -> String {
    dated(at, now, "%H:%M:%S%.3f")
}

fn dated(at: DateTime<Utc>, now: DateTime<Utc>, time: &str) -> String {
    if at.date_naive() == now.date_naive() {
        at.format(time).to_string()
    } else {
        at.format(&format!("%-d %b {time}")).to_string()
    }
}

/// `10.4`, `0.25`, `120`: three digits that count.
pub fn number(value: f64) -> String {
    if value == 0.0 {
        "0".to_owned()
    } else if value < 10.0 {
        format!("{value:.2}")
    } else if value < 100.0 {
        format!("{value:.1}")
    } else {
        format!("{value:.0}")
    }
}

/// `1.2 %`; `0 %` only for a true zero.
pub fn percent(part: usize, all: usize) -> String {
    if part == 0 || all == 0 {
        return "0 %".to_owned();
    }
    let value = part as f64 * 100.0 / all as f64;
    if value < 0.1 {
        "<0.1 %".to_owned()
    } else {
        format!("{value:.1} %")
    }
}

/// `1 run`, `12 runs`.
pub fn count(n: usize, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

/// The middle cut out of a long id: `a820…ea59`.
pub fn id(id: &str) -> String {
    cut_middle(id, 4)
}

/// `text` with `keep` characters at each end when it is longer than both and a mark.
pub fn cut_middle(text: &str, keep: usize) -> String {
    let chars: Vec<char> = text.chars().collect();
    if chars.len() <= keep * 2 + 1 {
        return text.to_owned();
    }
    let head: String = chars[..keep].iter().collect();
    let tail: String = chars[chars.len() - keep..].iter().collect();
    format!("{head}…{tail}")
}

/// `python::shop.export_orders` as `export_orders`. The full name goes in the title.
pub fn task(task_id: &str) -> &str {
    let name = task_id.rsplit("::").next().unwrap_or(task_id);
    name.rsplit('.').next().unwrap_or(name)
}

/// The word for a stored status: its own name, as the logs and the JSON write it.
pub fn status(status: InvocationStatus) -> &'static str {
    use InvocationStatus as S;
    match status {
        S::Registered => "Registered",
        S::ConcurrencyControlled => "Concurrency controlled",
        S::ConcurrencyControlledFinal => "Refused by concurrency control",
        S::Rerouted => "Rerouted",
        S::Pending => "Pending",
        S::PendingRecovery => "Pending recovery",
        S::RunningRecovery => "Running recovery",
        S::Running => "Running",
        S::Paused => "Paused",
        S::Killed => "Killed",
        S::Success => "Success",
        S::Failed => "Failed",
        S::Retry => "Retry",
        S::Cancelled => "Cancelled",
        _ => "Unknown",
    }
}

/// The CSS class of a status mark. Each status has the colour of
/// [`hex_color`](crate::util::status_colors::hex_color).
pub fn status_class(status: InvocationStatus) -> &'static str {
    use InvocationStatus as S;
    match status {
        S::Failed | S::Killed => "s-fail",
        S::Success => "s-done",
        S::Running => "s-run",
        S::Cancelled | S::ConcurrencyControlledFinal => "s-off",
        S::Registered => "s-reg",
        S::Pending => "s-pend",
        S::Retry => "s-retry",
        S::Rerouted => "s-rero",
        S::Paused => "s-paus",
        S::ConcurrencyControlled | S::PendingRecovery | S::RunningRecovery => "s-rec",
        _ => "s-wait",
    }
}

/// The value at `quantile` (0 to 1) of **sorted** values: the nearest one above.
pub fn quantile(sorted: &[f64], quantile: f64) -> Option<f64> {
    let last = sorted.len().checked_sub(1)?;
    let index = (quantile * sorted.len() as f64).ceil() as usize;
    Some(sorted[index.saturating_sub(1).min(last)])
}

/// `at` as a share of the range, in percent, kept inside it.
pub fn position(at: DateTime<Utc>, start: DateTime<Utc>, end: DateTime<Utc>) -> f64 {
    let whole = seconds_between(start, end);
    if whole <= 0.0 {
        return 0.0;
    }
    (seconds_between(start, at) / whole * 100.0).clamp(0.0, 100.0)
}

/// Up to `most` round times inside the range, for the labels of an axis.
pub fn ticks(start: DateTime<Utc>, end: DateTime<Utc>, most: usize) -> Vec<DateTime<Utc>> {
    const STEPS: &[i64] = &[
        1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 10_800, 21_600, 43_200,
        86_400, 172_800, 604_800,
    ];
    let span = (end - start).num_seconds().max(1);
    let step = STEPS
        .iter()
        .copied()
        .find(|step| span / step < most.max(1) as i64)
        .unwrap_or(604_800);
    let mut at = start.timestamp().div_euclid(step) * step;
    if at < start.timestamp() || start.timestamp_subsec_nanos() > 0 {
        at += step;
    }
    let mut ticks = Vec::new();
    while let Some(time) = DateTime::from_timestamp(at, 0).filter(|time| *time <= end) {
        ticks.push(time);
        at += step;
    }
    ticks
}

/// The label of a tick: with seconds when the range is short, with the day when long.
pub fn tick_label(at: DateTime<Utc>, span: Duration) -> String {
    let format = if span <= Duration::minutes(10) {
        "%H:%M:%S"
    } else if span <= Duration::days(1) {
        "%H:%M"
    } else {
        "%-d %b %H:%M"
    };
    at.format(format).to_string()
}
