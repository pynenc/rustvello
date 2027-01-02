//! One way to say what a keeper is and what happened. For people who never saw it.

use std::collections::HashSet;

use rustvello_core::store_story::{Footing, Risk, StoryKind, StoryRole};

use super::time;

pub(super) fn role(role: StoryRole) -> &'static str {
    match role {
        StoryRole::Starting => "starting",
        StoryRole::Writer => "writer",
        StoryRole::Copy => "copy",
        StoryRole::Standby => "standby",
        StoryRole::Away => "away",
        StoryRole::Stopped => "stopped",
        _ => "unknown",
    }
}

pub(super) fn role_class(role: StoryRole) -> &'static str {
    match role {
        StoryRole::Writer => "r-writer",
        StoryRole::Copy => "r-copy",
        StoryRole::Away => "r-away",
        StoryRole::Stopped => "r-stopped",
        _ => "r-standby",
    }
}

pub(super) fn footing(role: StoryRole, footing: Footing) -> &'static str {
    match (role, footing) {
        (StoryRole::Away, _) => "nobody hears it",
        (StoryRole::Stopped, _) => "",
        (_, Footing::Disk) => "on its disk",
        (_, Footing::Memory) => "in memory",
        (_, Footing::CatchingUp) => "disk catches up",
        _ => "holds nothing yet",
    }
}

pub(super) fn footing_class(footing: Footing) -> &'static str {
    match footing {
        Footing::Disk => "f-disk",
        Footing::Memory => "f-memory",
        Footing::CatchingUp => "f-catching",
        _ => "f-nothing",
    }
}

/// `Writer, on its disk`.
pub(super) fn is(which: StoryRole, on: Footing) -> String {
    let word = role(which);
    let (first, rest) = word.split_at(1);
    let footing = footing(which, on);
    let comma = if footing.is_empty() { "" } else { ", " };
    format!("{}{rest}{comma}{footing}", first.to_uppercase())
}

pub(super) fn risk(risk: Risk) -> &'static str {
    match risk {
        Risk::None => "No risk",
        Risk::Watch => "Watch",
        Risk::High => "High risk",
    }
}

/// Its shape and its colour: a circle, a diamond, a square.
pub(crate) fn risk_class(risk: Risk) -> &'static str {
    match risk {
        Risk::None => "k-none",
        Risk::Watch => "k-watch",
        Risk::High => "k-high",
    }
}

/// `320 µs`, `4.2 ms`, `412 ms`, `1.24 s`.
pub(super) fn micros(micros: u64) -> String {
    match micros {
        0..=999 => format!("{micros} µs"),
        1_000..=9_999 => format!("{:.1} ms", micros as f64 / 1e3),
        _ => time::duration(micros as f64 / 1e6),
    }
}

/// `keeper-1.example.org:7717` as `keeper-1`, if no two keepers get the same name.
pub(super) fn short_names(names: &[&str]) -> Vec<String> {
    let are_names = |short: &[&str]| {
        let mut seen = HashSet::new();
        short
            .iter()
            .all(|name| !name.is_empty() && seen.insert(*name))
    };
    let owned = |short: Vec<&str>| short.into_iter().map(str::to_owned).collect();
    let is_number = |name: &&str| name.bytes().all(|b| b.is_ascii_digit());
    let heads: Vec<&str> = names
        .iter()
        .map(|name| name.split(['.', ':']).next().unwrap_or_default())
        .collect();
    // The first part of an address like 10.0.0.5 says nothing.
    if are_names(&heads) && !heads.iter().any(is_number) {
        return owned(heads);
    }
    let hosts: Vec<&str> = names
        .iter()
        .map(|name| name.rsplit_once(':').map_or(*name, |(host, _)| host))
        .collect();
    if are_names(&hosts) {
        return owned(hosts);
    }
    owned(names.to_vec())
}

/// What a person needs to know about one kind of event.
pub(super) struct Kind {
    /// One sign, so that the kinds differ by their shape.
    pub sign: &'static str,
    pub name: &'static str,
    pub means: &'static str,
    pub can_do: &'static str,
}

const NOTHING: &str = "Nothing, the store did it by itself.";

pub(super) fn kind(kind: StoryKind) -> Kind {
    let (sign, name, means, can_do) = match kind {
        StoryKind::KeeperStarted => (
            "▷",
            "keeper started",
            "Its process is up. It counts when it has everything and is on the list.",
            NOTHING,
        ),
        StoryKind::KeeperStopped => (
            "✕",
            "keeper gone",
            "It ended, or nobody hears it any more. The others go on while enough of them are left.",
            "If nobody stopped it on purpose, read its last log lines and look at its machine.",
        ),
        StoryKind::KeeperListed => (
            "+",
            "joined the list",
            "Its confirmations count from now on, and it can become the writer.",
            NOTHING,
        ),
        StoryKind::KeeperUnlisted => (
            "−",
            "left the list",
            "Its confirmations do not count any more, so nobody waits for it.",
            "Nothing if it comes back by itself. If its machine is gone, start a keeper on another one.",
        ),
        StoryKind::WriterChanged => (
            "⇅",
            "writer moved",
            "Another keeper decides now. Calls waited in the short time between the two.",
            "Nothing. If it happens often, compare the flush times of the disks.",
        ),
        StoryKind::OnMemory => (
            "▨",
            "on memory",
            "The disk is slow or away, so changes go to the memory of the machine. A killed process loses nothing. A machine that goes down loses what only its memory had.",
            "Look at the disk of this keeper: is it full, broken, or busy with something else?",
        ),
        StoryKind::DiskBack => (
            "◒",
            "disk is back",
            "The disk answers again and gets what it missed, in order.",
            "Leave the machine on until everything is on the disk.",
        ),
        StoryKind::Reconciled => (
            "✓",
            "all on disk",
            "What was only in memory is on the disk, read back and compared.",
            NOTHING,
        ),
        StoryKind::MemoryLost => (
            "☒",
            "memory lost",
            "A machine went down with changes that its disk did not have. It gets them from another keeper. If no other keeper had them, they are lost.",
            "Read the numbers: they say since when. Compare the runs of that time with what your app expected.",
        ),
        StoryKind::RefereeAway => (
            "◌",
            "referee away",
            "The record that says who may write cannot be read or changed. Work goes on, but the writer cannot move.",
            "Look at what keeps the record: the Kubernetes API, the bucket, or the other keepers.",
        ),
        StoryKind::RefereeBack => (
            "◉",
            "referee back",
            "The writer can move again when it has to.",
            NOTHING,
        ),
        StoryKind::OneCopy => (
            "◔",
            "too few copies",
            "Fewer keepers than wanted have the changes. Submits wait until there are enough.",
            "Bring back the keeper that is away, or start another one.",
        ),
        StoryKind::CopiesBack => (
            "●",
            "enough copies",
            "Enough keepers have the changes again.",
            NOTHING,
        ),
        StoryKind::SubmitsSlowed => (
            "↓",
            "submits slowed",
            "Those who submit wait a little, so that the workers can catch up.",
            "If it lasts, add workers or give the keepers more memory.",
        ),
        StoryKind::SubmitsNormal => (
            "↑",
            "submits normal",
            "Submits do not have to wait any more.",
            NOTHING,
        ),
        StoryKind::StoreFull => (
            "■",
            "store full",
            "There is no room for more. New runs are refused, those that exist go on.",
            "Make room on the disk, raise the memory budget, or keep finished runs for a shorter time.",
        ),
        StoryKind::SnapshotMade => (
            "▣",
            "snapshot",
            "The whole state is in one file: a start reads less, and the old log can go.",
            NOTHING,
        ),
        StoryKind::Damage => (
            "!",
            "damage found",
            "A file does not hold what was written to it.",
            "Do not trust this disk any more. Replace it: the keeper gets everything from the others.",
        ),
        StoryKind::Care => (
            "∗",
            "care",
            "The atomic service looked at all keepers and did something for the store.",
            "Nothing. The numbers are those it was decided on.",
        ),
        _ => ("·", "note", "A keeper says what it waits for, or what it cannot do.", NOTHING),
    };
    Kind {
        sign,
        name,
        means,
        can_do,
    }
}
