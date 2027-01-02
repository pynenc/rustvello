//! Limits by arguments: who has a place, and who was first.
use super::Fixture;
use crate::orchestrator::places::{first, is_busy, name_all, release, reserve, taken, Pair};
use rustvello_proto::status::InvocationStatus as Status;

const TASK: &str = "rust::shop.pay";

/// A question means the runs with just its arguments and those with more. It means too
/// the one that an older version put here, before and after its upgrade.
#[tokio::test]
#[ignore = "isolated network gate"]
async fn a_question_means_every_run_that_has_its_arguments() {
    let pair = |name: &str, digest: &str| -> Pair { (name.to_owned(), digest.to_owned()) };
    let (day, shop) = (pair("day", "monday"), pair("shop", "7"));
    let asked = [day.clone(), shop.clone()];
    let f = Fixture::new().await;
    let mut client = f.db.conn().await.unwrap();
    let tx = client.transaction().await.unwrap();
    for (second, id, pairs) in [
        (1, "half", vec![day.clone()]),
        (2, "other", vec![day.clone(), pair("shop", "8")]),
        (3, "older", vec![]),
        (4, "more", vec![day, pair("region", "eu"), shop]),
        (5, "same", asked.to_vec()),
    ] {
        tx.execute(
            "INSERT INTO invocations
                 (invocation_id, task_id, call_id, status, created_at, updated_at)
             VALUES ($1, $2, '', 'REGISTERED', to_timestamp($3), now())",
            &[&id, &TASK, &f64::from(second)],
        )
        .await
        .unwrap();
        assert!(reserve(&tx, TASK, &pairs, id, None).await.unwrap());
    }
    for (name, digest) in &asked {
        tx.execute(
            "INSERT INTO cc_arg_pairs (invocation_id, task_id, arg_key, arg_value)
             VALUES ('older', $1, $2, $3)",
            &[&TASK, name, digest],
        )
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();

    for _ in 0..2 {
        for (id, limit, others) in [("new", 9, 3), ("new", 2, 2), ("same", 9, 2)] {
            let rows = taken(TASK, &asked, id, Some(limit)).rows(&f.db).await;
            let found: i64 = rows.unwrap()[0].get(0);
            assert_eq!(found, others, "{id} {limit}");
        }
        let rows = first(TASK, &asked, &[Status::Registered]).rows(&f.db).await;
        assert_eq!(rows.unwrap()[0].get::<_, &str>(0), "older");
        let tx = client.transaction().await.unwrap();
        name_all(&tx).await.unwrap();
        tx.commit().await.unwrap();
    }
    assert_eq!(f.count("cc_arg_pairs WHERE place = '~'").await, 0);

    assert!(!is_busy(&f.db, TASK, &asked, 1).await.unwrap());
    let run = "UPDATE invocations SET status = 'RUNNING'";
    client.batch_execute(run).await.unwrap();
    assert!(is_busy(&f.db, TASK, &asked, 3).await.unwrap());
    assert!(!is_busy(&f.db, TASK, &asked, 4).await.unwrap());

    let tx = client.transaction().await.unwrap();
    let mut freed = release(&tx, "same").await.unwrap();
    freed.sort();
    assert_eq!(freed, asked);
    assert!(release(&tx, "same").await.unwrap().is_empty());
    // Two others are left: a third place is the last one.
    assert!(!reserve(&tx, TASK, &asked, "new", Some(2)).await.unwrap());
    assert!(reserve(&tx, TASK, &asked, "new", Some(3)).await.unwrap());
    assert!(!reserve(&tx, TASK, &asked, "newer", Some(3)).await.unwrap());
    tx.commit().await.unwrap();
}
