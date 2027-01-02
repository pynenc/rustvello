//! A small writer for the Prometheus text format, version 0.0.4.
//!
//! Prometheus is a program that reads numbers from other programs over HTTP.
//! The format is plain lines, so it is written by hand here: no dependency.
//!
//! ```
//! use rustvello_core::prometheus::PrometheusText;
//!
//! let mut text = PrometheusText::new();
//! text.gauge("shop_waiting", "Orders waiting.", &[(&[("queue", "default")], 3.0)]);
//! assert!(text.finish().ends_with("\nshop_waiting{queue=\"default\"} 3\n"));
//! ```

use std::fmt::Write as _;

/// The value of the `Content-Type` header of a response in this format.
pub const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Collects metrics and gives them back as one text.
///
/// Call it once per metric name, with all its samples: the format allows a
/// name only one block. A metric without samples is left out, so a number that
/// is not known is absent instead of a false zero.
#[derive(Debug, Default)]
pub struct PrometheusText {
    out: String,
}

impl PrometheusText {
    pub fn new() -> Self {
        Self::default()
    }

    /// A number that goes up and down. Each sample is its labels and its value.
    pub fn gauge(&mut self, name: &str, help: &str, samples: &[(&[(&str, &str)], f64)]) {
        self.metric("gauge", name, help, samples);
    }

    /// A number that only grows; its name ends in `_total` by convention.
    pub fn counter(&mut self, name: &str, help: &str, samples: &[(&[(&str, &str)], f64)]) {
        self.metric("counter", name, help, samples);
    }

    /// The text of every metric added so far.
    pub fn finish(self) -> String {
        self.out
    }

    fn metric(&mut self, kind: &str, name: &str, help: &str, samples: &[(&[(&str, &str)], f64)]) {
        if samples.is_empty() {
            return;
        }
        self.out.push_str("# HELP ");
        self.out.push_str(name);
        self.out.push(' ');
        push_escaped(&mut self.out, help, false);
        self.out.push('\n');
        // Writing to a `String` cannot fail.
        let _ = writeln!(self.out, "# TYPE {name} {kind}");
        for (labels, value) in samples {
            self.sample(name, labels, *value);
        }
    }

    fn sample(&mut self, name: &str, labels: &[(&str, &str)], value: f64) {
        self.out.push_str(name);
        if !labels.is_empty() {
            self.out.push('{');
            for (index, (label, text)) in labels.iter().enumerate() {
                if index > 0 {
                    self.out.push(',');
                }
                self.out.push_str(label);
                self.out.push_str("=\"");
                push_escaped(&mut self.out, text, true);
                self.out.push('"');
            }
            self.out.push('}');
        }
        self.out.push(' ');
        if value.is_nan() {
            self.out.push_str("NaN");
        } else if value.is_infinite() {
            self.out.push_str(if value > 0.0 { "+Inf" } else { "-Inf" });
        } else {
            let _ = write!(self.out, "{value}");
        }
        self.out.push('\n');
    }
}

/// Escape a backslash and a line break, and a double quote inside a label.
fn push_escaped(out: &mut String, text: &str, label: bool) {
    for ch in text.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '"' if label => out.push_str("\\\""),
            other => out.push(other),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prometheus_text_writes_help_type_and_samples() {
        let mut text = PrometheusText::new();
        text.gauge(
            "waiting",
            "Runs waiting.",
            &[
                (&[("app_id", "shop"), ("queue", "default")], 3.0),
                (&[("app_id", "shop"), ("queue", "mail")], 0.5),
            ],
        );
        text.counter("sent_total", "Mails sent.", &[(&[], 12.0)]);
        assert_eq!(
            text.finish(),
            "# HELP waiting Runs waiting.\n\
             # TYPE waiting gauge\n\
             waiting{app_id=\"shop\",queue=\"default\"} 3\n\
             waiting{app_id=\"shop\",queue=\"mail\"} 0.5\n\
             # HELP sent_total Mails sent.\n\
             # TYPE sent_total counter\n\
             sent_total 12\n"
        );
    }

    #[test]
    fn prometheus_text_escapes_labels_and_help() {
        let mut text = PrometheusText::new();
        text.gauge(
            "waiting",
            "A \"back\\slash\"\nand a line.",
            &[(&[("queue", "a\"b\\c\nd")], 1.0)],
        );
        assert_eq!(
            text.finish(),
            "# HELP waiting A \"back\\\\slash\"\\nand a line.\n\
             # TYPE waiting gauge\n\
             waiting{queue=\"a\\\"b\\\\c\\nd\"} 1\n"
        );
    }

    #[test]
    fn prometheus_text_writes_special_numbers_and_skips_empty_metrics() {
        let mut text = PrometheusText::new();
        text.gauge("unknown", "Not measured.", &[]);
        text.gauge(
            "odd",
            "Odd numbers.",
            &[
                (&[], f64::NAN),
                (&[], f64::INFINITY),
                (&[], f64::NEG_INFINITY),
            ],
        );
        assert_eq!(
            text.finish(),
            "# HELP odd Odd numbers.\n# TYPE odd gauge\nodd NaN\nodd +Inf\nodd -Inf\n"
        );
    }
}
