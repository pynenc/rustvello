//! A bucket as a place, with real keepers. The bucket is one in memory that
//! keeps conditions as the real ones do; its address is one folder in it.

use std::time::Instant;

use bytes::Bytes;
use rustvello_celler_repl::bucket::{
    Bucket, BucketError, BucketLog, BucketReferee, BucketSettings,
};
use rustvello_proto::status::InvocationStatus;

use super::folder_store::blocking;
use super::group_tests::{
    last_notes, many_files, note, note_an_old_text, notes, register, run, short, Group, PATIENCE,
};
use super::settings::StoreSettings;
use crate::calls::status::GetStatus;
use crate::keeper::hex;
use crate::net::ClientSettings;

fn address(test: &str) -> String {
    format!("memory://{test}/stores/one")
}

fn quiet() -> StoreSettings {
    StoreSettings {
        nightly_hour: None,
        log_file_bytes: 1 << 20,
        ..StoreSettings::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn with_a_bucket_one_keeper_is_enough_and_a_new_machine_starts_from_it() {
    let mut group = Group::new(quiet());
    group.bucket = Some(address("one-keeper"));
    group.add().await;
    group.until_listed(2).await;
    let link = group.link(ClientSettings::default()).await;
    for n in 0..20 {
        register(&link, n).await.unwrap();
    }
    let bytes = Bytes::from(vec![7; 2_500_000]);
    let name = hex(&crate::net::secret::sha256(&[&bytes]));
    link.put_blob(&name, bytes.clone()).await.unwrap();
    // The machine is gone with its disk.
    group.lose_disk(0).await;
    group.add().await;
    group.until("the new one writes", Group::writer).await;
    group.until_listed(2).await;
    let link = group.link(ClientSettings::default()).await;
    for n in 0..20 {
        let there = link.call(GetStatus { run: run(n) }).await.unwrap();
        assert_eq!(there.status, InvocationStatus::Registered, "run {n}");
    }
    assert_eq!(link.blob(&name).await.unwrap(), Some(bytes));
    register(&link, 20).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_writer_goes_on_where_the_log_in_the_bucket_was_closed() {
    let mut group = Group::new(quiet());
    group.bucket = Some(address("two-keepers"));
    group.add().await;
    group.until_listed(2).await;
    group.add().await;
    group.until_listed(3).await;
    let link = group.link(ClientSettings::default()).await;
    for n in 0..20 {
        register(&link, n).await.unwrap();
    }
    let first = group.writer().unwrap();
    drop(group.keepers[first].take());
    for n in 20..40 {
        register(&link, n).await.unwrap();
    }
    for n in 0..40 {
        let there = link.call(GetStatus { run: run(n) }).await.unwrap();
        assert_eq!(there.status, InvocationStatus::Registered, "run {n}");
    }
    // The lost one comes back: its log ends like all the others.
    group.start(first).await;
    group.until_listed(3).await;
    group.until_same().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_ran_without_a_bucket_gets_one_with_everything_in_it() {
    let mut group = Group::new(quiet());
    group.add().await;
    let link = group.link(ClientSettings::default()).await;
    for n in 0..100 {
        note(&link, n, short(n)).await;
    }
    group.keepers[0].take().unwrap().stop().await.unwrap();
    group.bucket = Some(address("later"));
    group.start(0).await;
    group.until_listed(2).await;
    group.lose_disk(0).await;
    group.add().await;
    group.until("the new one writes", Group::writer).await;
    let link = group.link(ClientSettings::default()).await;
    assert_eq!(notes(&link).await, (95..100).map(short).collect::<Vec<_>>());
}

/// Where the snapshot begins that the record in the bucket names.
async fn snapshot_in(address: String) -> u64 {
    let look = move || -> Result<u64, BucketError> {
        let bucket = Bucket::open(&address, BucketSettings::default())?;
        let record = BucketReferee::new(bucket).read_all()?;
        let snapshot = record.and_then(|(_, _, snapshot)| snapshot);
        Ok(snapshot.map_or(0, |snapshot| snapshot.at.position))
    };
    blocking(look).await.unwrap().unwrap()
}

/// Whether the record in this bucket names a snapshot, and the log before it is gone.
async fn is_short(address: String) -> bool {
    let look = move || -> Result<bool, BucketError> {
        let bucket = Bucket::open(&address, BucketSettings::default())?;
        let record = BucketReferee::new(std::sync::Arc::clone(&bucket)).read_all()?;
        let Some((_, record, Some(_))) = record else {
            return Ok(false);
        };
        let gone = match BucketLog::new(bucket, record.store).read_from(1) {
            Ok(mut frames) => matches!(frames.next(), Some(Err(BucketError::Gone { .. }))),
            Err(BucketError::Gone { .. }) => true,
            Err(error) => return Err(error),
        };
        Ok(gone)
    };
    blocking(look).await.unwrap().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bucket_that_is_the_referee_too_keeps_what_a_start_needs_and_no_more() {
    let mut group = Group::new(many_files());
    group.bucket = Some(address("referee"));
    group.referee_in_bucket = true;
    group.add().await;
    group.until_listed(2).await;
    let link = group.link(ClientSettings::default()).await;
    let (begin, mut n) = (Instant::now(), 0);
    while !is_short(address("referee")).await {
        note(&link, n, short(n)).await;
        n += 1;
        assert!(begin.elapsed() < PATIENCE, "the bucket keeps the whole log");
    }
    let text = note_an_old_text(&group, &link, &mut n).await;
    let far = group.keeper(0).status().store.position;
    while snapshot_in(address("referee")).await < far {
        note(&link, n, short(n)).await;
        n += 1;
        assert!(begin.elapsed() < 2 * PATIENCE, "it names no new snapshot");
    }
    note(&link, n, short(n)).await;
    n += 1;
    group.lose_disk(0).await;
    group.add().await;
    group.until("the new one writes", Group::writer).await;
    // It began with the snapshot, and the frames after that.
    assert!(group
        .files_of(1)
        .iter()
        .any(|file| file.starts_with("snapshot-")));
    let link = group.link(ClientSettings::default()).await;
    let mut there = notes(&link).await;
    there.sort();
    assert_eq!(there, last_notes(n, text));
}
