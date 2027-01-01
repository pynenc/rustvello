//! The history of one run, however long it is: its beginning and its end.

use rustvello_core::error::RustvelloResult;
use rustvello_core::page::{Order, PageSize};
use rustvello_core::state_backend::StateBackend;
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::invocation::InvocationHistory;

/// States read from the beginning and from the end of a long history.
pub const FIRST_STATES: usize = 20;
pub const LAST_STATES: usize = 200;

/// The states of a run, oldest first. Of a long history only the first and the last ones.
#[derive(Debug, Clone, Default)]
pub struct BothEnds {
    pub entries: Vec<InvocationHistory>,
    /// Index in `entries` of the first state after those that were left out. Nobody
    /// counted them: a store would have to read them all.
    pub gap: Option<usize>,
}

/// At most two reads, and the same two for a run with a million states.
pub async fn read_ends(store: &dyn StateBackend, id: &InvocationId) -> RustvelloResult<BothEnds> {
    // One more than is shown: without a state in common something lies between.
    let size = PageSize::new(LAST_STATES + 1);
    let end = store
        .list_history(id, None, size, Order::NewestFirst)
        .await?;
    let mut last = end.items;
    last.reverse();
    let mut history = if end.next.is_none() {
        BothEnds {
            entries: last,
            gap: None,
        }
    } else {
        let size = PageSize::new(FIRST_STATES);
        let start = store
            .list_history(id, None, size, Order::OldestFirst)
            .await?;
        join(start.items, last)
    };
    // Entries of one moment keep the order in which they were stored.
    let (before, after) = history.entries.split_at_mut(history.gap.unwrap_or(0));
    before.sort_by_key(time_of);
    after.sort_by_key(time_of);
    Ok(history)
}

fn time_of(entry: &InvocationHistory) -> chrono::DateTime<chrono::Utc> {
    entry.status_record.timestamp
}

/// `last` has one state more than is shown.
fn join(mut first: Vec<InvocationHistory>, mut last: Vec<InvocationHistory>) -> BothEnds {
    let most = first.len().min(last.len());
    let shared = (1..=most).rev().find(|count| {
        let end = &first[first.len() - count..];
        end.iter()
            .zip(&last)
            .all(|(one, other)| is_same(one, other))
    });
    let gap = if shared.is_some() {
        None
    } else {
        Some(first.len())
    };
    let from = shared.unwrap_or_else(|| last.len().saturating_sub(LAST_STATES));
    first.extend(last.drain(from..));
    BothEnds {
        entries: first,
        gap,
    }
}

fn is_same(one: &InvocationHistory, other: &InvocationHistory) -> bool {
    let (left, right) = (&one.status_record, &other.status_record);
    left.timestamp == right.timestamp
        && left.status == right.status
        && left.runner_id == right.runner_id
        && one.message == other.message
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{Duration, Utc};
    use rustvello_mem::state_backend::MemStateBackend;
    use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

    /// What is read of a history with so many states: their numbers, and the gap.
    async fn ends_of(states: usize) -> (Vec<usize>, Option<usize>) {
        let store = MemStateBackend::new();
        let id = InvocationId::from("run");
        let start = Utc::now();
        for number in 0..states {
            let mut record = InvocationStatusRecord::new(InvocationStatus::Running, None);
            record.timestamp = start + Duration::milliseconds(number as i64);
            let entry = InvocationHistory::new(id.clone(), record, Some(number.to_string()));
            rustvello_core::state_backend::StateBackendCore::add_history(&store, &entry)
                .await
                .unwrap();
        }
        let read = read_ends(&store, &id).await.unwrap();
        let numbers = read.entries.iter();
        let numbers = numbers.map(|entry| entry.message.as_ref().unwrap().parse().unwrap());
        (numbers.collect(), read.gap)
    }

    #[tokio::test]
    async fn a_long_history_has_its_first_and_its_last_states() {
        // Around the sizes at which the two reads meet.
        for states in [0, 1, 200, 201, 202, 219, 220] {
            let (numbers, gap) = ends_of(states).await;
            assert_eq!(numbers, (0..states).collect::<Vec<_>>(), "{states} states");
            assert_eq!(gap, None, "{states} states");
        }
        for states in [221, 1_000] {
            let (numbers, gap) = ends_of(states).await;
            let expected: Vec<usize> = (0..20).chain(states - 200..states).collect();
            assert_eq!(numbers, expected, "{states} states");
            assert_eq!(gap, Some(20), "{states} states");
        }
    }
}
