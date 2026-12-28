//! The runs of one time range, as the overview, the lists and the timeline show them.
//!
//! [`load`] reads the stored history of a [`TimeRange`] once and turns it into
//! [`Run`]s: what each one did, for how long, and why it waited. All pages use
//! the same [`RunWindow`], so two pages never show different numbers for the
//! same question. A window shows its runs **as of its end**.

mod load;
mod model;
pub mod overview;
mod range;
mod strip;
pub mod table;
pub mod task_stats;
#[cfg(test)]
mod tests;
pub mod why;
pub mod words;

pub(crate) use load::RunCache;
pub use load::{history_note, life_of, load, load_ids, load_run};
pub use model::{
    begins_attempt, build_segments, Activity, Outcome, Run, RunIdentity, RunState, RunWindow,
    Segment, Slot, WaitReason, Worker, WorkerState,
};
pub use range::{RangeParams, TimeRange, DEFAULT_RANGE, PRESETS};
pub use strip::{Strip, StripLabel, StripPiece, STRIP_BUCKETS};
