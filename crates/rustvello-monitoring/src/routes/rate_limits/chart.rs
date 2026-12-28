//! The charts of one rate limit: its starts per window, and its line as it drains.
//!
//! Every place is in percent of the plot. The page draws them with HTML, so that
//! their words keep their size at every width.

use chrono::{DateTime, Duration, Utc};
use rustvello_core::rate::{RateLimitView, RateWindow};

use crate::runs::table::percent;

/// Columns between two labels of the time axis.
const LABEL_EVERY: usize = 10;

/// A label of an axis and its place: from the left, or from the base line.
pub(super) struct Tick {
    pub place: String,
    pub text: String,
}

/// The starts of one window.
pub(super) struct Column {
    /// `None` without a start.
    pub height: Option<String>,
    pub title: String,
    /// The current window, which is not over.
    pub current: bool,
}

/// Starts per window as columns, with the quota as a line.
pub(super) struct StartsChart {
    pub summary: String,
    pub counts: Vec<Tick>,
    pub columns: Vec<Column>,
    pub times: Vec<Tick>,
    pub quota: Tick,
}

impl StartsChart {
    /// The last column is the current window. Without columns when `view` was read
    /// without its starts.
    pub fn new(view: &RateLimitView) -> Self {
        let quota = u64::from(view.quota);
        let windows = view.starts.len();
        let busiest = view.starts.iter().map(|w| w.starts).max().unwrap_or(0);
        let scale = Scale::new(quota.max(busiest));
        let format = window_format(view.window);
        let is_current = |index: usize| index + 1 == windows;
        let column = |(index, window): (usize, &RateWindow)| Column {
            height: (window.starts > 0).then(|| scale.place(window.starts)),
            title: format!(
                "{} UTC: {} of {quota} starts{}",
                window.start.format(format),
                window.starts,
                if is_current(index) { " so far" } else { "" },
            ),
            current: is_current(index),
        };
        Self {
            summary: format!(
                "Starts in each of the last {windows} windows. Quota {quota}, busiest window {busiest}, current window {} so far.",
                view.used,
            ),
            columns: view.starts.iter().enumerate().map(column).collect(),
            times: view
                .starts
                .iter()
                .enumerate()
                .filter(|(index, _)| is_current(*index) || index % LABEL_EVERY == 0)
                .map(|(index, window)| Tick {
                    place: percent((index as f64 + 0.5) * 100.0 / windows as f64),
                    text: if is_current(index) {
                        "now".to_owned()
                    } else {
                        window.start.format(format).to_string()
                    },
                })
                .collect(),
            quota: Tick {
                place: scale.place(quota),
                text: format!("quota {}", compact(quota)),
            },
            counts: scale.labels(),
        }
    }
}

/// The line from now until its last start, if no run joins it.
pub(super) struct LineChart {
    pub summary: String,
    pub counts: Vec<Tick>,
    pub times: Vec<Tick>,
    /// The path of the line in a box of 100 by 100.
    pub path: String,
}

impl LineChart {
    /// `None` when no run waits or all of them can start now.
    pub fn new(view: &RateLimitView, now: DateTime<Utc>) -> Option<Self> {
        let last = view.last_start.filter(|last| *last > now)?;
        let next = view.next_start.unwrap_or(now).clamp(now, last);
        let scale = Scale::new(view.waiting);
        let span_ms = (last - now).num_milliseconds().max(1);
        let from_left = |at: DateTime<Utc>| {
            percent((at - now).num_milliseconds() as f64 * 100.0 / span_ms as f64)
        };
        let from_top = |count: u64| percent(100.0 - scale.share(count));
        // The burst that is free starts together, then one run per gap.
        let first = u64::from(view.remaining).clamp(1, view.waiting.max(1));
        let format = span_format(last - now);
        Some(Self {
            summary: format!(
                "{} runs in line now. If no run joins, the last one starts at {} UTC.",
                view.waiting,
                last.format("%Y-%m-%d %H:%M:%S"),
            ),
            path: format!(
                "M0,{} H{} V{} L100,100",
                from_top(view.waiting),
                from_left(next),
                from_top(view.waiting.saturating_sub(first)),
            ),
            times: (0..=4_i32)
                .map(|step| Tick {
                    place: percent(f64::from(step) * 25.0),
                    text: if step == 0 {
                        "now".to_owned()
                    } else {
                        let at = now + Duration::milliseconds(span_ms / 4 * i64::from(step));
                        at.format(format).to_string()
                    },
                })
                .collect(),
            counts: scale.labels(),
        })
    }
}

/// The vertical axis: from zero to a round count.
struct Scale {
    ticks: Vec<u64>,
}

impl Scale {
    fn new(highest: u64) -> Self {
        Self {
            ticks: count_ticks(highest),
        }
    }

    /// Percent of the height.
    fn share(&self, count: u64) -> f64 {
        let top = self.ticks.last().copied().unwrap_or(1).max(1);
        count as f64 * 100.0 / top as f64
    }

    fn place(&self, count: u64) -> String {
        percent(self.share(count))
    }

    fn labels(&self) -> Vec<Tick> {
        self.ticks
            .iter()
            .map(|tick| Tick {
                place: self.place(*tick),
                text: compact(*tick),
            })
            .collect()
    }
}

/// Zero and up to four round steps, the last one at or above `highest`.
fn count_ticks(highest: u64) -> Vec<u64> {
    let mut decade = 1_u64;
    let step = 'found: loop {
        for factor in [1, 2, 5] {
            let step = decade.saturating_mul(factor);
            if highest.div_ceil(step) <= 4 {
                break 'found step;
            }
        }
        decade = decade.saturating_mul(10);
    };
    (0..=highest.div_ceil(step).max(1))
        .map(|index| index.saturating_mul(step))
        .collect()
}

/// `9500`, `12K`, `86.4M`.
fn compact(count: u64) -> String {
    let (unit, letter) = match count {
        0..=9_999 => return count.to_string(),
        10_000..=999_999 => (1e3, 'K'),
        1_000_000..=999_999_999 => (1e6, 'M'),
        _ => (1e9, 'B'),
    };
    let value = format!("{:.1}", count as f64 / unit);
    format!("{}{letter}", value.trim_end_matches(".0"))
}

/// How the start of a window of `seconds` is written.
pub(super) fn window_format(seconds: u32) -> &'static str {
    match seconds {
        0..=59 => "%H:%M:%S",
        60..=3_599 => "%H:%M",
        3_600..=86_399 => "%m-%d %H:%M",
        _ => "%Y-%m-%d",
    }
}

fn span_format(span: Duration) -> &'static str {
    match span.num_minutes() {
        ..=59 => "%H:%M:%S",
        60..=1_439 => "%H:%M",
        1_440..=43_199 => "%m-%d %H:%M",
        _ => "%Y-%m-%d",
    }
}

#[cfg(test)]
mod tests {
    use rustvello_core::rate::{window_start_us, RateKey, RateRow, RateState};
    use rustvello_proto::identifiers::TaskId;
    use rustvello_proto::rate::RatePolicy;

    use super::*;

    const SECOND: i64 = 1_000_000;
    /// The start of a minute.
    const T0: i64 = 1_800_000_000 * SECOND;

    fn view(limit: &str, burst: u32, state: RateState, counted: &[(i64, u64)]) -> RateLimitView {
        let policy = RatePolicy::new(limit.parse().unwrap(), Some(burst)).unwrap();
        assert_eq!(window_start_us(policy, T0), T0);
        let row = RateRow {
            key: RateKey::new(TaskId::new("shop", "send"), "k1"),
            label: "{customer_id: 42}".to_owned(),
            policy,
            state,
            counted: counted.to_vec(),
        };
        RateLimitView::new(row, T0, true)
    }

    fn now() -> DateTime<Utc> {
        DateTime::from_timestamp_micros(T0).unwrap()
    }

    #[test]
    fn one_column_per_window_and_the_quota_as_a_line() {
        let minute = 60 * SECOND;
        let counted = [(T0 - 2 * minute, 10), (T0 - minute, 7), (T0, 3)];
        let chart = StartsChart::new(&view("10/m", 1, RateState::default(), &counted));
        assert_eq!(chart.columns.len(), 60);
        let heights: Vec<&str> = chart
            .columns
            .iter()
            .filter_map(|column| column.height.as_deref())
            .collect();
        assert_eq!(heights, ["100.00", "70.00", "30.00"]);
        assert_eq!(chart.columns.iter().filter(|c| c.current).count(), 1);
        assert!(chart.columns[57].title.ends_with(": 10 of 10 starts"));
        assert!(chart.columns[59].title.ends_with(": 3 of 10 starts so far"));
        assert_eq!(chart.quota.text, "quota 10");
        assert_eq!(chart.quota.place, "100.00");
        assert!(chart
            .summary
            .contains("busiest window 10, current window 3 so far"));
        assert_eq!(chart.times.len(), 7);
        assert_eq!(chart.times[6].text, "now");
    }

    #[test]
    fn a_window_above_its_quota_stays_inside_the_chart() {
        // Burst 5: a window can see 14 starts.
        let chart = StartsChart::new(&view("10/m", 5, RateState::default(), &[(T0, 14)]));
        assert!(Scale::new(14).share(14) <= 100.0);
        assert!(chart.columns[59].title.contains(": 14 of 10 starts so far"));
    }

    #[test]
    fn the_line_drains_until_the_last_start() {
        let state = RateState {
            next_at: T0 + 6 * SECOND,
            called: 1,
            waiting: 99_999,
        };
        let chart = LineChart::new(&view("10/m", 1, state, &[]), now()).unwrap();
        assert!(chart.summary.starts_with("100000 runs in line now. If no"));
        assert_eq!(chart.counts.last().unwrap().text, "100K");
        assert!(chart.path.starts_with("M0,0.00 H"));
        assert!(chart.path.ends_with("L100,100"));
        assert_eq!(chart.times.len(), 5);
    }

    #[test]
    fn no_chart_when_nothing_has_to_wait() {
        assert!(LineChart::new(&view("10/m", 1, RateState::default(), &[]), now()).is_none());
        let due_now = RateState {
            next_at: 0,
            called: 2,
            waiting: 0,
        };
        assert!(LineChart::new(&view("10/m", 3, due_now, &[]), now()).is_none());
    }

    #[test]
    fn ticks_are_round_and_reach_the_highest_count() {
        assert_eq!(count_ticks(0), [0, 1]);
        assert_eq!(count_ticks(3), [0, 1, 2, 3]);
        assert_eq!(count_ticks(10), [0, 5, 10]);
        assert_eq!(count_ticks(14), [0, 5, 10, 15]);
        assert_eq!(count_ticks(100_000), [0, 50_000, 100_000]);
        assert!(count_ticks(u64::MAX).len() <= 5);
    }

    #[test]
    fn large_counts_are_short() {
        for (count, text) in [
            (9_999, "9999"),
            (12_000, "12K"),
            (12_500, "12.5K"),
            (86_400_000, "86.4M"),
        ] {
            assert_eq!(compact(count), text);
        }
    }
}
