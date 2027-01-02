//! One keeper beside the page: what it holds, how it does, what happened to it.

use rustvello_core::store_story::{StoreStory, StoryRole};
use rustvello_proto::payload::human_size;

use super::says::{said, Said};
use super::{events, flow, time, words, Line, Reading};
use crate::runs::TimeRange;

/// Events in the panel.
const MAX_EVENTS: usize = 12;

#[derive(Debug, Clone)]
pub struct Panel {
    pub name: String,
    pub short: String,
    pub host: String,
    pub role: &'static str,
    pub role_class: &'static str,
    /// `Copy, in memory` and since when.
    pub is: String,
    pub since: String,
    /// What its status page says beside `OK`.
    pub says: Vec<Said>,
    /// Name and value.
    pub now: Vec<(&'static str, String)>,
    pub place: Vec<(&'static str, String)>,
    /// Newest first.
    pub events: Vec<Line>,
    /// The clock of the moment that it is true for.
    pub at: String,
    /// The time range as a query.
    pub range: String,
}

/// `None` when the diary does not know this keeper.
pub fn keeper_panel(story: &StoreStory, range: &TimeRange, name: &str) -> Option<Panel> {
    let reading = Reading::new(story, range);
    let lane = story
        .keepers
        .iter()
        .position(|keeper| keeper.name == name)?;
    let keeper = story.keepers.get(lane)?;
    let frame = &reading.frame;
    let last = reading.lanes.get(lane)?.last()?;
    let sample = keeper
        .samples
        .iter()
        .filter(|sample| sample.at <= frame.until)
        .max_by_key(|sample| sample.at);
    let flushes = flow::peaks(&keeper.samples, frame, flow::longest_flush);

    let mut now = vec![
        ("Role", words::is(last.role, last.footing)),
        ("Epoch", last.epoch.to_string()),
    ];
    // What it said last is not true any more when nobody hears it.
    let is_heard = !matches!(last.role, StoryRole::Away | StoryRole::Stopped);
    if let Some(sample) = sample.filter(|_| is_heard) {
        let of = |used: u64, all: u64| match all {
            0 => human_size(used),
            all => format!("{} of {}", human_size(used), human_size(all)),
        };
        now.push((
            "Behind",
            match sample.behind {
                0 => "nothing, it has all changes".to_owned(),
                frames => time::count(frames as usize, "change", "changes"),
            },
        ));
        now.push(("Only in memory", human_size(sample.refuge_bytes)));
        now.push(("Live state", of(sample.memory_bytes, sample.memory_budget)));
        let free = sample
            .disk_free
            .map_or_else(String::new, |free| format!(", {} free", human_size(free)));
        now.push((
            "On its disk",
            format!("{}{free}", human_size(sample.disk_bytes)),
        ));
        now.push(("Calls that wait", sample.waiting_calls.to_string()));
        if let Some(permille) = sample.machine_free_permille {
            let percent = f64::from(permille) / 10.0;
            now.push(("Free memory of the machine", format!("{percent:.1} %")));
        }
    }
    if let Some(micros) = flow::last_flush(keeper, frame) {
        now.push(("Flush", words::micros(micros)));
    }
    if let Some(most) = flushes.iter().flatten().max() {
        now.push(("Longest flush of this time", words::micros(*most)));
    }

    Some(Panel {
        name: keeper.name.clone(),
        short: reading.names.get(lane).cloned().unwrap_or_default(),
        host: keeper.host.clone(),
        role: words::role(last.role),
        role_class: words::role_class(last.role),
        is: words::is(last.role, last.footing),
        since: time::clock(last.from, frame.end),
        says: if is_heard {
            said("", &keeper.lines)
        } else {
            Vec::new()
        },
        now,
        place: vec![
            ("Machine", keeper.host.clone()),
            (
                "Process id",
                keeper
                    .pid
                    .map_or_else(|| "not known".to_owned(), |pid| pid.to_string()),
            ),
            ("Folder", keeper.folder.clone()),
        ],
        events: events::lines_of(&reading, name, MAX_EVENTS),
        at: time::clock(frame.until, frame.end),
        range: range.query(),
    })
}
