//! Waits for a rate limit, in a band of their own above the runner lanes: a run
//! that waits belongs to no runner, and its wait would cover the marks of others.

use std::fmt::Write;

use chrono::{DateTime, Utc};
use rustvello_core::rate::RateWait;

use super::bounds::TimelineBounds;
use super::config::TimelineConfig;
use crate::util::escape::xml_escape;
use crate::util::formatting::{format_duration_secs, truncate_chars};
use crate::util::status_colors::RATE_WAIT_COLOR;

/// White dots over the colour, so that a rate wait is not told by colour alone.
pub const RATE_WAIT_PATTERN: &str = r#"<defs><pattern id="rate-wait-dots" patternUnits="userSpaceOnUse" width="6" height="6"><circle cx="3" cy="3" r="1.2" fill="white" fill-opacity="0.8"/></pattern></defs>"#;

/// Rows of the band. Waits that overlap more than this are counted, not drawn,
/// so a long line cannot push the runner lanes off the page.
const MAX_ROWS: usize = 12;
const ROW_HEIGHT: f64 = 14.0;
const BAR_HEIGHT: f64 = 10.0;
/// Room for the two lines of the label.
const MIN_HEIGHT: f64 = 30.0;
const SPACING: f64 = 6.0;

/// One wait of one run.
#[derive(Debug, Clone)]
pub struct RateWaitSpan {
    pub invocation_id: String,
    pub task_id: String,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    /// The wait itself while it lasts; `None` once the run started.
    pub open: Option<RateWait>,
}

impl RateWaitSpan {
    fn tooltip(&self) -> String {
        let seconds = (self.end - self.start).num_milliseconds() as f64 / 1000.0;
        let mut lines = vec![format!(
            "Invocation: {}",
            truncate_chars(&self.invocation_id, 12)
        )];
        if !self.task_id.is_empty() {
            lines.push(format!("Task: {}", self.task_id));
        }
        let from = self.start.format("%H:%M:%S%.3f");
        if let Some(wait) = &self.open {
            lines.push(format!("Waits for its rate limit {}", wait.policy.limit()));
            lines.push(format!(
                "Since {from}, so far {}",
                format_duration_secs(seconds)
            ));
            if let Some(due) = wait.due {
                lines.push(format!("Next start: {}", due.format("%H:%M:%S%.3f")));
            }
        } else {
            lines.push("Waited for its rate limit".to_owned());
            lines.push(format!("{from} → {}", self.end.format("%H:%M:%S%.3f")));
            lines.push(format!("Duration: {}", format_duration_secs(seconds)));
        }
        lines.join("\n")
    }
}

/// The waits of a timeline, packed into rows.
#[derive(Debug, Clone, Default)]
pub struct RateWaitBand {
    rows: Vec<Vec<RateWaitSpan>>,
    hidden: usize,
}

impl RateWaitBand {
    /// Leaves out what lies outside `bounds`, and ended waits too short to see:
    /// also a run that starts at once stands in the line for a moment.
    pub fn new(
        mut spans: Vec<RateWaitSpan>,
        bounds: &TimelineBounds,
        config: &TimelineConfig,
    ) -> Self {
        spans.retain(|span| {
            let seconds = (span.end - span.start).num_milliseconds() as f64 / 1000.0;
            span.start < bounds.end
                && span.end > bounds.start
                && (span.open.is_some()
                    || bounds.duration_to_width(seconds) >= config.min_segment_width)
        });
        spans.sort_by(|a, b| (a.start, &a.invocation_id).cmp(&(b.start, &b.invocation_id)));
        let mut band = Self::default();
        for mut span in spans {
            span.start = span.start.max(bounds.start);
            span.end = span.end.min(bounds.end);
            let free = band
                .rows
                .iter_mut()
                .find(|row| row.last().is_none_or(|last| last.end <= span.start));
            if let Some(row) = free {
                row.push(span);
            } else if band.rows.len() < MAX_ROWS {
                band.rows.push(vec![span]);
            } else {
                band.hidden += 1;
            }
        }
        band
    }

    /// Height including the space below; zero without waits.
    pub fn height(&self) -> f64 {
        if self.rows.is_empty() {
            0.0
        } else {
            self.body_height() + SPACING
        }
    }

    fn body_height(&self) -> f64 {
        (self.rows.len() as f64 * ROW_HEIGHT).max(MIN_HEIGHT)
    }

    fn drawn(&self) -> usize {
        self.rows.iter().map(Vec::len).sum()
    }
}

/// Draw the band right below the time axis.
pub fn render(
    buf: &mut String,
    config: &TimelineConfig,
    bounds: &TimelineBounds,
    band: &RateWaitBand,
) {
    if band.rows.is_empty() {
        return;
    }
    let top = config.top_margin;
    let height = band.body_height();
    let _ = write!(
        buf,
        concat!(
            r#"<g class="rate-wait-band">"#,
            r#"<rect x="0" y="{top}" width="{width}" height="{height}" fill="{color}" opacity="0.06"/>"#,
            r#"<rect x="0" y="{top}" width="4" height="{height}" fill="{color}" opacity="0.8"/>"#,
        ),
        top = top,
        width = config.width,
        height = height,
        color = RATE_WAIT_COLOR,
    );
    render_label(buf, top, band);
    for (index, row) in band.rows.iter().enumerate() {
        let y = top + index as f64 * ROW_HEIGHT + (ROW_HEIGHT - BAR_HEIGHT) / 2.0;
        for span in row {
            render_span(buf, config, bounds, span, y);
        }
    }
    buf.push_str("</g>");
}

fn render_label(buf: &mut String, top: f64, band: &RateWaitBand) {
    let drawn = band.drawn();
    let waits = if drawn == 1 { "wait" } else { "waits" };
    let hidden = if band.hidden == 0 {
        String::new()
    } else {
        format!(", {} more at the same time not drawn", band.hidden)
    };
    let _ = write!(
        buf,
        concat!(
            r#"<g clip-path="url(#label-clip)"><a href="/rate-limits">"#,
            r#"<text x="12" y="{name_y}" font-size="10" font-weight="700" fill="{color}">Waiting for a rate limit</text></a>"#,
            r##"<text x="12" y="{count_y}" font-size="9" fill="#475569">{drawn} {waits}{hidden}</text></g>"##,
        ),
        name_y = top + 13.0,
        count_y = top + 25.0,
        color = RATE_WAIT_COLOR,
        drawn = drawn,
        waits = waits,
        hidden = hidden,
    );
}

fn render_span(
    buf: &mut String,
    config: &TimelineConfig,
    bounds: &TimelineBounds,
    span: &RateWaitSpan,
    y: f64,
) {
    let x = bounds.time_to_x(span.start);
    let width = (bounds.time_to_x(span.end) - x).max(config.min_segment_width);
    let _ = write!(
        buf,
        concat!(
            r#"<rect x="{x:.1}" y="{y:.1}" width="{width:.1}" height="{height}" rx="2" fill="{color}" class="rate-wait" data-invocation-id="{id}" data-task-key="{task}" data-start="{start}" data-end="{end}" style="cursor:pointer"><title>{title}</title></rect>"#,
            r#"<rect x="{x:.1}" y="{y:.1}" width="{width:.1}" height="{height}" rx="2" fill="url(#rate-wait-dots)" pointer-events="none"/>"#,
        ),
        x = x,
        y = y,
        width = width,
        height = BAR_HEIGHT,
        color = RATE_WAIT_COLOR,
        id = xml_escape(&span.invocation_id),
        task = xml_escape(&span.task_id),
        start = span.start.to_rfc3339(),
        end = span.end.to_rfc3339(),
        title = xml_escape(&span.tooltip()),
    );
}

#[cfg(test)]
mod tests {
    use chrono::{Duration, TimeZone};

    use super::*;

    fn at(second: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap() + Duration::seconds(second)
    }

    fn span(id: &str, start: i64, end: i64) -> RateWaitSpan {
        RateWaitSpan {
            invocation_id: id.to_owned(),
            task_id: "rust::shop.send".to_owned(),
            start: at(start),
            end: at(end),
            open: None,
        }
    }

    fn band(spans: Vec<RateWaitSpan>) -> (RateWaitBand, TimelineConfig, TimelineBounds) {
        let config = TimelineConfig::default();
        let bounds =
            TimelineBounds::new(at(0), at(100), config.left_margin, config.drawable_width());
        (RateWaitBand::new(spans, &bounds, &config), config, bounds)
    }

    #[test]
    fn waits_share_a_row_only_when_they_do_not_overlap() {
        let (band, ..) = band(vec![span("b", 5, 20), span("a", 0, 10), span("c", 10, 30)]);
        let rows: Vec<Vec<&str>> = band
            .rows
            .iter()
            .map(|row| row.iter().map(|span| span.invocation_id.as_str()).collect())
            .collect();
        assert_eq!(rows, [vec!["a", "c"], vec!["b"]]);
    }

    #[test]
    fn a_long_line_stays_a_dozen_rows_high() {
        let spans = (0..1000)
            .map(|index| span(&format!("run-{index:04}"), 0, 50 + index % 50))
            .collect();
        let (band, config, bounds) = band(spans);
        assert_eq!(band.rows.len(), MAX_ROWS);
        assert_eq!(band.drawn() + band.hidden, 1000);
        assert_eq!(band.height(), 12.0 * ROW_HEIGHT + SPACING);
        let mut svg = String::new();
        render(&mut svg, &config, &bounds, &band);
        assert!(svg.contains("988 more at the same time not drawn"));
        assert_eq!(svg.matches("data-invocation-id").count(), MAX_ROWS);
    }

    #[test]
    fn leaves_out_what_is_not_in_view_or_too_short_to_see() {
        let mut blink = span("blink", 10, 10);
        blink.end = blink.start + Duration::milliseconds(3);
        let (band, config, bounds) = band(vec![
            span("before", -50, -10),
            blink,
            span("cut", -50, 40),
            span("after", 100, 120),
        ]);
        assert_eq!(band.drawn(), 1);
        assert_eq!(band.rows[0][0].start, at(0), "cut to the view");
        let mut svg = String::new();
        render(&mut svg, &config, &bounds, &band);
        assert!(svg.contains("data-invocation-id=\"cut\""));
        assert!(svg.contains("url(#rate-wait-dots)"));
        assert!(svg.contains("Waited for its rate limit"));
    }

    #[test]
    fn nothing_is_drawn_without_waits() {
        let (band, config, bounds) = band(Vec::new());
        let mut svg = String::new();
        render(&mut svg, &config, &bounds, &band);
        assert!(svg.is_empty());
        assert_eq!(band.height(), 0.0);
    }
}
