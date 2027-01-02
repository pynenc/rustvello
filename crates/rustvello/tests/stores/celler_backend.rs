//! Celler through the builder: for every part, and mixed with other backends.
#![cfg(feature = "celler")]

use rustvello::app::RustvelloApp;
use rustvello::celler::{CellerBroker, CellerOrchestrator, CellerStateBackend, OpenOptions};
use rustvello::prelude::*;

#[rustvello::task]
fn celler_add(x: i32, y: i32) -> i32 {
    x + y
}

/// Submit one run, let a worker empty the queue, and give the stored result.
async fn work(app: RustvelloApp) -> (InvocationId, String) {
    let handle = app
        .call(&CellerAddTask::new(), CellerAddParams { x: 1, y: 2 })
        .await
        .unwrap();
    let id = handle.invocation_id().clone();
    let state = app.state_backend();
    let runner = app.into_runner().with_num_workers(1);
    while runner.run_one().await.unwrap() {}
    let result = state.get_result(&id).await.unwrap().expect("no result");
    (id, result.as_inline().unwrap().to_owned())
}

#[tokio::test]
async fn a_store_in_memory_runs_a_task() {
    let app = Rustvello::builder()
        .app_id("celler-memory")
        .auto_discover_tasks()
        .celler("memory:", "celler-memory")
        .build()
        .await
        .unwrap();
    app.require_crash_consistent_publication().unwrap();
    assert_eq!(work(app).await.1, "3");
}

#[tokio::test]
async fn a_folder_keeps_the_result_for_the_next_app() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("tasks.celler");
    let open = || async {
        Rustvello::builder()
            .app_id("celler-folder")
            .auto_discover_tasks()
            .celler(folder.to_str().unwrap(), "celler-folder")
            .build()
            .await
            .unwrap()
    };
    let (id, result) = work(open().await).await;
    assert_eq!(result, "3");

    let again = open().await;
    let state = again.state_backend();
    let result = state.get_result(&id).await.unwrap().expect("no result");
    assert_eq!(result.as_inline(), Some("3"));
}

/// Every way to submit gives a handle that tells, and a store in memory says nothing.
#[tokio::test]
async fn a_handle_says_what_its_run_was_saved_on() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("tasks.celler");
    let mut options = OpenOptions::default();
    // Else a slow moment of this machine would be "memory", and rightly so.
    options.store.refuge = false;
    for (url, saved_on) in [
        (folder.to_str().unwrap(), Some(SavedOn::Disk)),
        ("memory:", None),
    ] {
        let app = Rustvello::builder()
            .app_id("celler-saved")
            .auto_discover_tasks()
            .celler_with_options(url, "celler-saved", options.clone())
            .build()
            .await
            .unwrap();
        let task = CellerAddTask::new();
        let params = || CellerAddParams { x: 1, y: 2 };
        let one = app.submit_call(&task, params()).await.unwrap();
        assert_eq!(one.saved_on(), saved_on, "{url}");
        assert_eq!(one.typed::<i64>().saved_on(), saved_on, "{url}");
        let call = app.call(&task, params()).await.unwrap();
        assert_eq!(call.saved_on(), saved_on, "{url}");
        let id = InvocationId::new();
        let named = app.submit_call_with_id(id, &task, params(), None).await;
        assert_eq!(named.unwrap().saved_on(), saved_on, "{url}");
        let many = vec![params(), params(), params()];
        for run in app.submit_many_calls(&task, many).await.unwrap() {
            assert_eq!(run.saved_on(), saved_on, "{url}");
        }
    }
}

#[tokio::test]
async fn two_apps_of_one_folder_do_not_see_each_other() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("file:{}", dir.path().join("shared").display());
    let mut apps = Vec::new();
    for name in ["shop", "mail"] {
        apps.push(
            Rustvello::builder()
                .app_id(name)
                .auto_discover_tasks()
                .celler(&url, name)
                .build()
                .await
                .unwrap(),
        );
    }
    let mail = apps.pop().unwrap();
    let shop = apps.pop().unwrap();
    let handle = shop
        .call(&CellerAddTask::new(), CellerAddParams { x: 1, y: 2 })
        .await
        .unwrap();
    let state = mail.state_backend();
    assert!(state.get_invocation(handle.invocation_id()).await.is_err());
    assert!(!mail.into_runner().run_one().await.unwrap());
}

#[cfg(feature = "mem")]
#[tokio::test]
async fn the_queue_alone_works_next_to_the_memory_backends() {
    let app = Rustvello::builder()
        .app_id("celler-queue")
        .auto_discover_tasks()
        .celler_broker("memory:", "celler-queue", OpenOptions::default())
        .build()
        .await
        .unwrap();
    assert_eq!(app.broker().backend_name(), "Celler");
    assert_ne!(app.state_backend().backend_name(), "Celler");
    assert_eq!(work(app).await.1, "3");
}

#[cfg(feature = "mem")]
#[tokio::test]
async fn the_queue_may_be_in_another_backend() {
    let app = Rustvello::builder()
        .app_id("celler-rest")
        .auto_discover_tasks()
        .celler("memory:", "celler-rest")
        .broker(std::sync::Arc::new(rustvello::mem::broker::MemBroker::new()))
        .build()
        .await
        .unwrap();
    assert!(app.require_crash_consistent_publication().is_err());
    assert_eq!(app.state_backend().backend_name(), "Celler");
    assert_eq!(work(app).await.1, "3");
}

#[tokio::test]
async fn parts_can_be_made_one_by_one() {
    let link = rustvello::celler::open("memory:", "celler-parts", OpenOptions::default())
        .await
        .unwrap();
    let app = Rustvello::builder()
        .app_id("celler-parts")
        .auto_discover_tasks()
        .broker(std::sync::Arc::new(CellerBroker::new(link.clone())))
        .orchestrator(std::sync::Arc::new(CellerOrchestrator::new(link.clone())))
        .state_backend(std::sync::Arc::new(CellerStateBackend::new(link)))
        .build()
        .await
        .unwrap();
    app.require_crash_consistent_publication().unwrap();
    assert_eq!(work(app).await.1, "3");
}
