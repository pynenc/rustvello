//! Ids of removed runs.

use rustvello_core::state_backend::StateBackendCore;

use super::*;
use crate::calls::runs::CellerStateBackend;
use crate::rows::work::Removed;

fn state(shop: &Shop) -> CellerStateBackend {
    CellerStateBackend::new(shop.link.clone())
}

async fn is_refused(shop: &Shop, submission: SubmissionPublication) -> bool {
    match shop.publication.submit(submission).await {
        Ok(created) => {
            assert!(created, "a removed run is acknowledged");
            false
        }
        Err(error) => {
            assert!(error.to_string().contains("was removed"), "{error}");
            true
        }
    }
}

fn removed(shop: &Shop) -> usize {
    shop.store.look(App::len::<Removed>)
}

#[tokio::test]
async fn purging_either_port_cannot_acknowledge_a_removed_submission_replay() {
    for (first, second) in [
        ("control", ""),
        ("state", ""),
        ("control", "state"),
        ("state", "control"),
        ("control of the run", "state of the run"),
        ("state of the run", "control of the run"),
    ] {
        let shop = shop();
        let (one, other) = (submission(1, "pay"), submission(2, "pay"));
        shop.submit(one.clone()).await;
        let id = run_id(1);
        for part in [first, second] {
            match part {
                "control" => shop.control.purge().await.unwrap(),
                "state" => state(&shop).purge().await.unwrap(),
                "control of the run" => shop.control.remove_invocation(&id).await.unwrap(),
                "state of the run" => drop(state(&shop).purge_invocation(&id).await.unwrap()),
                _ => continue,
            }
            let refused = is_refused(&shop, one.clone()).await;
            assert!(refused, "{part} of {first}, {second}");
        }
        shop.submit(other).await;
    }
}

#[tokio::test]
async fn an_id_is_refused_for_7_days_after_its_run_was_removed() {
    let shop = shop();
    shop.submit(submission(1, "pay")).await;
    let purged = state(&shop).purge_invocation(&run_id(1)).await;
    purged.unwrap();
    shop.store.pass(86_400);
    // The time counts from the last thing that went.
    shop.control.remove_invocation(&run_id(1)).await.unwrap();
    shop.store.pass(7 * 86_400);
    assert!(is_refused(&shop, submission(1, "pay")).await);
    shop.store.pass_wall(1);
    assert!(!is_refused(&shop, submission(1, "pay")).await);
    assert_eq!(removed(&shop), 0);
}
