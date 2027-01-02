//! What the caller of a submit is told that its run was saved on.

use std::time::{Duration, Instant};

use crate::common::layouts::{memory, small, Machine};
use crate::common::work::plain;
use crate::common::{sqlite, Backends};
use rustvello_celler_log::sim::Away;
use rustvello_core::invocation::SavedOn;

/// Submit two runs at once, then one alone.
async fn submit(on: &Backends) -> [Option<SavedOn>; 2] {
    let block = vec![plain(), plain()];
    let (_, block) = on.publication.submit_block_saved(block).await.unwrap();
    let (_, one) = on.publication.submit_saved(plain()).await.unwrap();
    [block, one]
}

/// On a busy machine a healthy disk can look slow for a moment.
async fn until_on_disk(on: &Backends) {
    let began = Instant::now();
    loop {
        let told = submit(on).await;
        if told == [Some(SavedOn::Disk); 2] {
            return;
        }
        assert!(began.elapsed() < Duration::from_secs(60), "still {told:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Fails if the caller believes in a disk that hangs, or never hears that it is back.
#[tokio::test]
async fn a_submit_says_memory_while_the_disk_hangs() {
    let machine = Machine::with_memory(1, small());
    machine.start_at_last();
    let on = machine.backends();
    until_on_disk(&on).await;

    machine.disk.set_away(Away::SyncsHang);
    assert_eq!(submit(&on).await, [Some(SavedOn::Memory); 2]);

    machine.disk.set_away(Away::No);
    until_on_disk(&on).await;
}

#[tokio::test]
async fn sqlite_and_a_store_in_memory_do_not_tell() {
    for on in [sqlite(), memory().await.shop()] {
        assert_eq!(submit(&on).await, [None; 2]);
    }
}
