//! The pages and the APIs of the monitor, asked over HTTP as a browser does. Every test
//! starts a server of its own, on a free port, with in-memory backends.
//!
//! `KEEP_ALIVE=1` keeps the pages of a test up, to look at them in a browser:
//!
//! ```bash
//! KEEP_ALIVE=1 cargo test -p rustvello-monitoring \
//!     --test pages the_page_tells_a_bad_quarter -- --nocapture
//! ```

#[allow(dead_code)]
#[path = "../common/mod.rs"]
mod common;

mod bounds;
mod dashboard;
mod depth;
mod lists;
mod logs;
mod outage;
mod rate_limits;
mod store;
mod walks;
mod writes;

#[test]
fn keep_alive_truthy_values_are_recognized() {
    for value in ["1", "true", "TRUE", "yes", "on", " on "] {
        assert!(
            common::is_truthy(value),
            "{value:?} should enable keep-alive"
        );
    }
}

#[test]
fn keep_alive_falsey_values_are_ignored() {
    for value in ["", "0", "false", "no", "off", "maybe"] {
        assert!(
            !common::is_truthy(value),
            "{value:?} should not enable keep-alive"
        );
    }
}
