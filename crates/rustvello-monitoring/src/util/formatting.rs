//! Text formatting utilities.

/// Truncate a string to at most `n` characters, respecting char boundaries.
pub fn truncate_chars(s: &str, n: usize) -> &str {
    match s.char_indices().nth(n) {
        Some((idx, _)) => &s[..idx],
        None => s,
    }
}

/// Truncate an ID to 7 characters (like git short SHA).
pub fn truncate_id(id: &str) -> String {
    truncate_chars(id, 7).to_owned()
}

/// Shorten an ID to first 8 chars for display, appending `…` if truncated.
pub fn short_id(id: &str) -> String {
    if id.chars().count() > 8 {
        format!("{}…", truncate_chars(id, 8))
    } else {
        id.to_owned()
    }
}

/// A count with separators: `1234567` as `1,234,567`.
pub fn thousands(number: usize) -> String {
    let digits = number.to_string();
    let mut text = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            text.push(',');
        }
        text.push(digit);
    }
    text
}

/// Format a duration in seconds to a human-readable string.
pub fn format_duration_secs(seconds: f64) -> String {
    if seconds < 0.001 {
        format!("{:.0}µs", seconds * 1_000_000.0)
    } else if seconds < 1.0 {
        format!("{:.1}ms", seconds * 1000.0)
    } else if seconds < 60.0 {
        format!("{seconds:.1}s")
    } else if seconds < 3600.0 {
        let mins = (seconds / 60.0).floor();
        let secs = seconds % 60.0;
        format!("{mins:.0}m {secs:.0}s")
    } else {
        let hours = (seconds / 3600.0).floor();
        let mins = ((seconds % 3600.0) / 60.0).floor();
        format!("{hours:.0}h {mins:.0}m")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_truncate_id() {
        assert_eq!(truncate_id("abcdefghijk"), "abcdefg");
        assert_eq!(truncate_id("abc"), "abc");
        assert_eq!(truncate_id(""), "");
    }

    #[test]
    fn test_short_id() {
        assert_eq!(short_id("abcdefghijklm"), "abcdefgh…");
        assert_eq!(short_id("abcdefgh"), "abcdefgh");
        assert_eq!(short_id("abc"), "abc");
        assert_eq!(short_id(""), "");
        // char-safe: multi-byte chars don't panic
        assert_eq!(short_id("αβγδεζηθικ"), "αβγδεζηθ…");
    }

    #[test]
    fn test_thousands() {
        for (number, text) in [
            (0, "0"),
            (999, "999"),
            (1000, "1,000"),
            (10_407, "10,407"),
            (1_234_567, "1,234,567"),
        ] {
            assert_eq!(thousands(number), text);
        }
    }

    #[test]
    fn test_format_duration() {
        assert_eq!(format_duration_secs(0.5), "500.0ms");
        assert_eq!(format_duration_secs(1.5), "1.5s");
        assert_eq!(format_duration_secs(90.0), "1m 30s");
        assert_eq!(format_duration_secs(3700.0), "1h 1m");
    }
}
