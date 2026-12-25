//! Charts of one rate limit: its starts per window, and its line as it drains.
//!
//! They are drawn inside a page and take their colours from `rate_limits.css`.

use std::fmt::Write;

use chrono::{DateTime, Duration, Utc};
use rustvello_core::rate::RateLimitView;

use super::rate_waits::RATE_WAIT_PATTERN;
use crate::util::escape::xml_escape;

const WIDTH: f64 = 960.0;
const LEFT: f64 = 56.0;
/// Room for the name of the quota line.
const RIGHT: f64 = 96.0;
const TOP: f64 = 16.0;
const BOTTOM: f64 = 26.0;
const PLOT_WIDTH: f64 = WIDTH - LEFT - RIGHT;
const PLOT_HEIGHT: f64 = 170.0;
const BASE: f64 = TOP + PLOT_HEIGHT;
const HEIGHT: f64 = BASE + BOTTOM;
/// Columns between two labels of the time axis.
const LABEL_EVERY: usize = 10;

/// Starts per window as columns, with the quota as a line. The last column is the
/// current window. Empty when `view` was read without its starts.
pub fn render_starts(view: &RateLimitView) -> String {
    let Some(current) = view.starts.len().checked_sub(1) else {
        return String::new();
    };
    let quota = u64::from(view.quota);
    let busiest = view.starts.iter().map(|w| w.starts).max().unwrap_or(0);
    let ticks = count_ticks(quota.max(busiest));
    let scale = Scale::new(&ticks);
    let summary = format!(
        "Starts in each of the last {} windows. Quota {quota}, busiest window {busiest}, current window {} so far.",
        view.starts.len(),
        view.used,
    );
    let mut buf = open_chart(&summary);
    scale.render(&mut buf, &ticks);

    let slot = PLOT_WIDTH / view.starts.len() as f64;
    let width = (slot - 2.0).min(24.0);
    let format = window_format(view.window);
    for (index, window) in view.starts.iter().enumerate() {
        let left = LEFT + index as f64 * slot;
        let is_current = index == current;
        let title = format!(
            "{} UTC: {} of {quota} starts{}",
            window.start.format(format),
            window.starts,
            if is_current { " so far" } else { "" },
        );
        let _ = write!(
            buf,
            r#"<g class="rate-window"><title>{}</title><rect x="{left:.1}" y="{TOP}" width="{slot:.1}" height="{PLOT_HEIGHT}" fill="transparent"/>"#,
            xml_escape(&title),
        );
        if window.starts > 0 {
            let class = if is_current {
                "rate-column rate-column-current"
            } else {
                "rate-column"
            };
            let y = scale.y(window.starts as f64).min(BASE - 2.0);
            let path = column(left + (slot - width) / 2.0, y, width);
            let _ = write!(buf, r#"<path class="{class}" d="{path}"/>"#);
        }
        buf.push_str("</g>");
        let label = if is_current {
            "now".to_owned()
        } else if index % LABEL_EVERY == 0 {
            window.start.format(format).to_string()
        } else {
            continue;
        };
        text(&mut buf, left + slot / 2.0, BASE + 17.0, "middle", &label);
    }

    let y = scale.y(quota as f64);
    let _ = write!(
        buf,
        r#"<line class="rate-quota-line" x1="{LEFT}" y1="{y:.1}" x2="{:.1}" y2="{y:.1}"/>"#,
        LEFT + PLOT_WIDTH,
    );
    let name = format!("quota {}", compact(quota));
    text(&mut buf, LEFT + PLOT_WIDTH + 8.0, y + 4.0, "start", &name);
    buf.push_str("</svg>");
    buf
}

/// The line from now until its last start, if no run joins it. `None` when no run
/// waits or all of them can start now.
pub fn render_line(view: &RateLimitView, now: DateTime<Utc>) -> Option<String> {
    let last = view.last_start.filter(|last| *last > now)?;
    let next = view.next_start.unwrap_or(now).clamp(now, last);
    let ticks = count_ticks(view.waiting);
    let scale = Scale::new(&ticks);
    let summary = format!(
        "{} runs in line now. If no run joins, the last one starts at {} UTC.",
        view.waiting,
        last.format("%Y-%m-%d %H:%M:%S"),
    );
    let mut buf = open_chart(&summary);
    let _ = write!(buf, "<title>{}</title>", xml_escape(&summary));
    scale.render(&mut buf, &ticks);

    let span_ms = (last - now).num_milliseconds().max(1);
    let x = |time: DateTime<Utc>| {
        LEFT + (time - now).num_milliseconds() as f64 / span_ms as f64 * PLOT_WIDTH
    };
    // The burst that is free starts together, then one run per gap.
    let first = u64::from(view.remaining).clamp(1, view.waiting.max(1));
    let left_then = view.waiting.saturating_sub(first);
    let line = format!(
        "M{LEFT},{top:.1} H{next_x:.1} V{then:.1} L{end:.1},{BASE}",
        top = scale.y(view.waiting as f64),
        next_x = x(next),
        then = scale.y(left_then as f64),
        end = x(last),
    );
    let _ = write!(
        buf,
        concat!(
            r#"<path class="rate-line-wash" d="{line} H{left} Z"/>"#,
            r#"<path d="{line} H{left} Z" fill="url(#rate-wait-dots)"/>"#,
            r#"<path class="rate-line" d="{line}"/>"#,
        ),
        line = line,
        left = LEFT,
    );
    let format = span_format(last - now);
    for step in 0..=4_i32 {
        let time = now + Duration::milliseconds(span_ms / 4 * i64::from(step));
        let label = if step == 0 {
            "now".to_owned()
        } else {
            time.format(format).to_string()
        };
        text(&mut buf, x(time), BASE + 17.0, "middle", &label);
    }
    buf.push_str("</svg>");
    Some(buf)
}

fn open_chart(summary: &str) -> String {
    let mut buf = String::with_capacity(16_384);
    let _ = write!(
        buf,
        r#"<svg xmlns="http://www.w3.org/2000/svg" class="rate-chart" viewBox="0 0 {WIDTH} {HEIGHT}" role="img" aria-label="{}">"#,
        xml_escape(summary),
    );
    buf.push_str(RATE_WAIT_PATTERN);
    buf
}

fn text(buf: &mut String, x: f64, y: f64, anchor: &str, label: &str) {
    let _ = write!(
        buf,
        r#"<text x="{x:.1}" y="{y:.1}" text-anchor="{anchor}">{}</text>"#,
        xml_escape(label),
    );
}

/// A column that grows from the base line, rounded at its top.
fn column(x: f64, y: f64, width: f64) -> String {
    let radius = 3.0_f64.min(BASE - y).min(width / 2.0);
    let right = x + width;
    format!(
        "M{x:.1},{BASE} V{:.1} Q{x:.1},{y:.1} {:.1},{y:.1} H{:.1} Q{right:.1},{y:.1} {right:.1},{:.1} V{BASE} Z",
        y + radius,
        x + radius,
        right - radius,
        y + radius,
    )
}

/// The vertical axis: counts from zero to the last tick.
struct Scale {
    highest: f64,
}

impl Scale {
    fn new(ticks: &[u64]) -> Self {
        Self {
            highest: ticks.last().copied().unwrap_or(1).max(1) as f64,
        }
    }

    fn y(&self, count: f64) -> f64 {
        BASE - count / self.highest * PLOT_HEIGHT
    }

    fn render(&self, buf: &mut String, ticks: &[u64]) {
        for tick in ticks {
            let y = self.y(*tick as f64);
            let _ = write!(
                buf,
                r#"<line class="rate-grid" x1="{LEFT}" y1="{y:.1}" x2="{:.1}" y2="{y:.1}"/>"#,
                LEFT + PLOT_WIDTH,
            );
            text(buf, LEFT - 8.0, y + 4.0, "end", &compact(*tick));
        }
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
pub fn window_format(seconds: u32) -> &'static str {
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
    fn one_column_per_window_with_starts_and_the_quota_as_a_line() {
        let minute = 60 * SECOND;
        let counted = [(T0 - 2 * minute, 10), (T0 - minute, 7), (T0, 3)];
        let svg = render_starts(&view("10/m", 1, RateState::default(), &counted));
        assert_eq!(svg.matches("class=\"rate-window\"").count(), 60);
        assert_eq!(svg.matches("<path class=\"rate-column").count(), 3);
        assert_eq!(svg.matches("rate-column-current").count(), 1);
        assert!(svg.contains(": 10 of 10 starts</title>"));
        assert!(svg.contains(": 3 of 10 starts so far</title>"));
        assert!(svg.contains("rate-quota-line"));
        assert!(svg.contains(">quota 10</text>"));
        assert!(svg.contains("busiest window 10, current window 3 so far"));
    }

    #[test]
    fn a_window_above_its_quota_stays_inside_the_chart() {
        // Burst 5: a window can see 14 starts.
        let view = view("10/m", 5, RateState::default(), &[(T0, 14)]);
        let ticks = count_ticks(14);
        assert!(Scale::new(&ticks).y(14.0) >= TOP);
        assert!(render_starts(&view).contains(": 14 of 10 starts so far"));
    }

    #[test]
    fn the_line_drains_until_the_last_start() {
        let state = RateState {
            next_at: T0 + 6 * SECOND,
            called: 1,
            waiting: 99_999,
        };
        let svg = render_line(&view("10/m", 1, state, &[]), now()).unwrap();
        assert!(svg.contains("100000 runs in line now"));
        assert!(svg.contains(">100K</text>"));
        assert!(svg.contains("url(#rate-wait-dots)"));
        assert!(svg.len() < 4_000, "its size does not grow with the line");
    }

    #[test]
    fn no_chart_when_nothing_has_to_wait() {
        assert!(render_line(&view("10/m", 1, RateState::default(), &[]), now()).is_none());
        let due_now = RateState {
            next_at: 0,
            called: 2,
            waiting: 0,
        };
        assert!(render_line(&view("10/m", 3, due_now, &[]), now()).is_none());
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
