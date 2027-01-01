//! The buttons that change something: what each of them changes, what it leaves alone,
//! and that no other site can press them.

use std::sync::Arc;

use axum::http::Request;
use rustvello_core::payload::PayloadManager;
use rustvello_mem::payload_store::MemPayloadStore;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::{AppConfig, PayloadConfig, TaskConfig};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::InvocationHistory;
use rustvello_proto::payload::Payload;
use rustvello_proto::status::InvocationStatus;

use crate::common::{
    create_test_app, create_test_app_with_config, seed_invocations, start_test_server, InProcess,
    TestAppSetup, TestServer,
};
use crate::outage::Away;

/// Press a button of the app that the server shows, as a browser does. Returns the page
/// that it leads to: its status, its address and its text.
async fn press(server: &TestServer, path: &str) -> (u16, String, String) {
    let address = format!("{}{path}?app={}", server.url, server.app_id);
    let request = server.client().post(address);
    let response = request.send().await.expect("request");
    let status = response.status().as_u16();
    let page = response.url().as_str()[server.url.len()..].to_owned();
    (status, page, response.text().await.expect("body"))
}

/// A payload store that keeps nearly every value, and deletes an unused one at once.
fn eager_payloads() -> Arc<PayloadManager> {
    let config = PayloadConfig::default()
        .with_inline_threshold(8)
        .with_sweep_grace_secs(0);
    Arc::new(PayloadManager::new(
        Arc::new(MemPayloadStore::new()),
        config,
    ))
}

async fn seal(payloads: &PayloadManager, text: &str) -> Payload {
    let sealed = payloads.seal("result", text.to_owned()).await;
    let sealed = sealed.expect("seal");
    assert!(sealed.is_stored(), "it is above the threshold");
    sealed
}

async fn is_there(payloads: &PayloadManager, key: &str) -> bool {
    payloads.meta(key).await.expect("the store").is_some()
}

async fn queued(setup: &TestAppSetup) -> usize {
    let count = setup.broker.count_invocations(None).await;
    count.expect("the queue")
}

/// The same backends, for a look after the server took the first ones.
fn also(setup: &TestAppSetup) -> TestAppSetup {
    let mut same = create_test_app(&setup.config.app_id);
    same.broker = Arc::clone(&setup.broker);
    same.orchestrator = Arc::clone(&setup.orchestrator);
    same.state_backend = Arc::clone(&setup.state_backend);
    same.payloads = Arc::clone(&setup.payloads);
    same
}

async fn is_stored(setup: &TestAppSetup, run: &str) -> bool {
    let id = InvocationId::from_string(run);
    setup.state_backend.get_invocation(&id).await.is_ok()
}

#[tokio::test]
async fn a_purge_of_the_queue_keeps_the_runs() {
    let setup = create_test_app("test-purge-queue");
    let runs = seed_invocations(&setup.app, 3).await.expect("seed");
    let after = also(&setup);
    let server = start_test_server(setup).await;
    assert_eq!(queued(&after).await, 3);

    let (status, page, _) = press(&server, "/broker/purge").await;
    assert_eq!((status, page.as_str()), (200, "/broker"));
    assert_eq!(queued(&after).await, 0);
    for run in &runs {
        assert!(is_stored(&after, run).await, "{run}");
    }
    server.finish().await;
}

#[tokio::test]
async fn a_purge_of_the_state_deletes_the_runs() {
    let setup = create_test_app("test-purge-state");
    let runs = seed_invocations(&setup.app, 3).await.expect("seed");
    let after = also(&setup);
    let server = start_test_server(setup).await;
    for run in &runs {
        assert!(is_stored(&after, run).await, "{run}");
    }

    let (status, page, _) = press(&server, "/state-backend/purge").await;
    assert_eq!((status, page.as_str()), (200, "/state-backend"));
    for run in &runs {
        assert!(!is_stored(&after, run).await, "{run}");
    }
    assert_eq!(queued(&after).await, 3, "the queue has its own button");
    server.finish().await;
}

#[tokio::test]
async fn a_purge_of_the_payloads_deletes_also_those_in_use() {
    let mut setup = create_test_app("test-purge-payloads");
    let payloads = eager_payloads();
    setup.payloads = Arc::clone(&payloads);
    let held = seal(&payloads, "a run holds this").await;
    payloads.hold("run-1", [&held]).await.expect("hold");
    payloads
        .put_keyed("client-data", "kept until a purge")
        .await
        .expect("put");
    let server = start_test_server(setup).await;
    assert!(is_there(&payloads, &held.digest()).await);
    assert!(is_there(&payloads, "client-data").await);

    let (status, page, _) = press(&server, "/payloads/purge").await;
    assert_eq!((status, page.as_str()), (200, "/payloads"));
    assert!(!is_there(&payloads, &held.digest()).await);
    assert!(!is_there(&payloads, "client-data").await);
    server.finish().await;
}

#[tokio::test]
async fn a_sweep_of_the_payloads_deletes_only_the_unused() {
    let mut setup = create_test_app("test-sweep-payloads");
    let payloads = eager_payloads();
    setup.payloads = Arc::clone(&payloads);
    let unused = seal(&payloads, "nobody holds this").await;
    let held = seal(&payloads, "a run holds this").await;
    payloads.hold("run-1", [&held]).await.expect("hold");
    payloads
        .put_keyed("client-data", "kept until a purge")
        .await
        .expect("put");
    let server = start_test_server(setup).await;

    let (status, page, body) = press(&server, "/payloads/sweep").await;
    assert_eq!((status, page.as_str()), (200, "/payloads?swept=1"));
    assert!(body.contains("1 unused payload was deleted."));
    assert!(!is_there(&payloads, &unused.digest()).await);
    assert!(is_there(&payloads, &held.digest()).await);
    assert!(is_there(&payloads, "client-data").await);

    let (_, page, body) = press(&server, "/payloads/sweep").await;
    assert_eq!(page, "/payloads?swept=0");
    assert!(body.contains("No payload was unused, so none was deleted."));
    server.finish().await;
}

#[tokio::test]
async fn run_again_puts_the_run_in_the_queue() {
    let setup = create_test_app("test-run-again");
    let run = seed_invocations(&setup.app, 1)
        .await
        .expect("seed")
        .remove(0);
    let after = also(&setup);
    let taken = setup.broker.retrieve_invocation(None).await;
    let taken = taken.expect("the queue").expect("a run");
    assert_eq!(taken.as_str(), run);
    assert_eq!(queued(&setup).await, 0);
    let server = start_test_server(setup).await;

    let run_page = format!("/invocations/{run}");
    let (status, page, _) = press(&server, &format!("{run_page}/rerun")).await;
    assert_eq!((status, page), (200, run_page));
    // For the workers of its task, not for anybody.
    let other = TaskId::new("test", "other");
    let task = TaskId::new("test", "process_order");
    let next = async |task: &TaskId| {
        let next = after.broker.retrieve_invocation(Some(task)).await;
        next.expect("the queue").map(|id| id.to_string())
    };
    assert_eq!(next(&other).await, None);
    assert_eq!(next(&task).await, Some(run));

    let (status, page, _) = press(&server, "/invocations/no-such-run/rerun").await;
    assert_eq!((status, page.as_str()), (404, "/invocations/no-such-run"));
    assert_eq!(queued(&after).await, 0, "nothing to run");
    server.finish().await;
}

/// A worker takes only from the queues it was told to take from.
#[tokio::test]
async fn run_again_uses_the_queue_of_the_task() {
    let mut config = AppConfig::new("test-queue-of-task");
    config.broker_queues.push("mail".to_owned());
    let mut setup = create_test_app_with_config(config);
    let task = TaskId::new("test", "send");
    let mut options = TaskConfig::default();
    options.queue = "mail".to_owned();
    setup
        .app
        .register_task(
            task.clone(),
            options,
            Arc::new(|_: String| Ok("sent".to_owned())),
        )
        .expect("a new task");
    setup.task_ids.push(task.clone());
    let run = setup.app.submit(&task, SerializedArguments::new()).await;
    let run = run.expect("a run");
    let broker = Arc::clone(&setup.broker);
    let next = async || {
        let next = broker.retrieve_invocation_from_queue("mail", None).await;
        next.expect("the queue")
    };
    assert_eq!(next().await.as_ref(), Some(&run));
    let server = start_test_server(setup).await;

    let (status, ..) = press(&server, &format!("/invocations/{run}/rerun")).await;
    assert_eq!(status, 200);
    assert_eq!(next().await, Some(run));
    server.finish().await;
}

/// The next worker drops a run that has ended, so the button would do nothing.
#[tokio::test]
async fn a_run_that_has_ended_cannot_run_again() {
    let setup = create_test_app("test-ended");
    let run = seed_invocations(&setup.app, 1)
        .await
        .expect("seed")
        .remove(0);
    let taken = setup.broker.retrieve_invocation(None).await;
    assert!(taken.expect("the queue").is_some());
    let after = also(&setup);
    let server = start_test_server(setup).await;
    let run_page = format!("/invocations/{run}");
    let button = format!("{run_page}/rerun");
    assert!(server.page(&run_page).await.contains(&button));

    let (id, slot) = (
        InvocationId::from_string(run.as_str()),
        RunnerId::from("slot-1"),
    );
    for status in [
        InvocationStatus::Pending,
        InvocationStatus::Running,
        InvocationStatus::Success,
    ] {
        let change = after
            .orchestrator
            .set_invocation_status(&id, status, Some(&slot));
        let record = change.await.expect("the next status");
        let entry = InvocationHistory::new(id.clone(), record, None);
        let written = after.state_backend.add_history(&entry).await;
        written.expect("its history");
    }
    assert!(!server.page(&run_page).await.contains(&button));
    // The page may be open since before.
    let (status, _, body) = press(&server, &button).await;
    assert_eq!(status, 409, "{body}");
    assert!(body.contains("Its status is now Success"), "{body}");
    assert_eq!(queued(&after).await, 0);
    server.finish().await;
}

/// The page that a button leads to would look as if it had worked.
#[tokio::test]
async fn a_button_that_failed_says_so() {
    let mut setup = create_test_app("test-failed-button");
    let run = seed_invocations(&setup.app, 1)
        .await
        .expect("seed")
        .remove(0);
    setup.broker = Arc::new(Away { silent: false });
    let server = start_test_server(setup).await;
    for (path, what) in [
        ("/broker/purge".to_owned(), "Not all queues were purged"),
        (
            format!("/invocations/{run}/rerun"),
            "The run was not put into its queue",
        ),
    ] {
        let (status, _, body) = press(&server, &path).await;
        assert_eq!(status, 503, "{path}: {body}");
        assert!(body.contains(what), "{path}: {body}");
        assert!(body.contains("the queue is away"), "{path}: {body}");
    }
    server.finish().await;
}

/// A visitor goes to another app. Nobody else does, and the page that they have open in
/// another tab does not change the new app.
#[tokio::test]
async fn a_button_changes_only_the_app_that_its_visitor_sees() {
    let (shop, mail) = (create_test_app("test-shop"), create_test_app("test-mail"));
    for setup in [&shop, &mail] {
        seed_invocations(&setup.app, 2).await.expect("seed");
    }
    let (in_shop, in_mail) = (also(&shop), also(&mail));
    let monitor = InProcess::new(vec![shop, mail]);

    let (status, headers, _) = monitor.send(Request::get("/switch-app/test-mail")).await;
    assert_eq!(status, 303);
    let cookie = headers["set-cookie"].to_str().expect("a text");
    let cookie = cookie.split(';').next().expect("the cookie");
    let mine = Request::get("/broker").header("cookie", cookie);
    let (_, _, page) = monitor.send(mine).await;
    assert!(page.contains("/broker/purge?app=test-mail"), "{page}");
    let (_, page, _) = monitor.get("/broker").await;
    assert!(page.contains("/broker/purge?app=test-shop"), "{page}");

    for (path, expected, left) in [
        ("/broker/purge?app=test-shop", 409, (2, 2)),
        ("/broker/purge", 400, (2, 2)),
        ("/broker/purge?app=test-mail", 303, (2, 0)),
    ] {
        let button = Request::post(path)
            .header("host", "monitor")
            .header("origin", "http://monitor")
            .header("cookie", cookie);
        let (status, _, body) = monitor.send(button).await;
        assert_eq!(status, expected, "{path}: {body}");
        let found = (queued(&in_shop).await, queued(&in_mail).await);
        assert_eq!(found, left, "{path}");
    }
}

/// A page of another site can send a form to the monitor from the browser of somebody who
/// may open it. The browser says where the form came from.
#[tokio::test]
async fn no_other_site_can_press_a_button() {
    let mut setup = create_test_app("test-other-site");
    let payloads = eager_payloads();
    setup.payloads = Arc::clone(&payloads);
    let unused = seal(&payloads, "a sweep would delete this").await;
    let runs = seed_invocations(&setup.app, 2).await.expect("seed");
    // One of them is taken: to run it again would make two in the queue.
    let taken = setup.broker.retrieve_invocation(None).await;
    let taken = taken.expect("the queue").expect("a run");
    let after = also(&setup);
    let server = start_test_server(setup).await;

    let client = reqwest::Client::new();
    for path in [
        "/broker/purge".to_owned(),
        "/state-backend/purge".to_owned(),
        "/payloads/purge".to_owned(),
        "/payloads/sweep".to_owned(),
        format!("/invocations/{taken}/rerun"),
    ] {
        for from in [
            Some(("origin", "https://other.example.org")),
            Some(("origin", "http://127.0.0.1:1")),
            Some(("origin", "null")),
            Some(("referer", "https://other.example.org/page")),
            None,
        ] {
            let mut request = client.post(format!("{}{path}", server.url));
            if let Some((header, site)) = from {
                request = request.header(header, site);
            }
            let response = request.send().await.expect("request");
            assert_eq!(response.status(), 403, "{path} from {from:?}");
            let body = response.text().await.expect("body");
            assert_eq!(body, "CSRF validation failed", "{path} from {from:?}");
        }
    }
    assert_eq!(queued(&after).await, 1);
    for run in &runs {
        assert!(is_stored(&after, run).await, "{run}");
    }
    assert!(is_there(&payloads, &unused.digest()).await);

    // Nor can it show the button in a frame of its own, under something harmless.
    let page = client.get(format!("{}/broker", server.url)).send().await;
    let page = page.expect("request");
    assert_eq!(page.headers()["x-frame-options"], "DENY");
    let policy = &page.headers()["content-security-policy"];
    assert_eq!(policy, "frame-ancestors 'none'");
    server.finish().await;
}
