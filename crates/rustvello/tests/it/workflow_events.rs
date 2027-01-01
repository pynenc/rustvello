//! A workflow run reports one start and one end, whatever its tasks do.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use rustvello::app::RustvelloApp;
use rustvello::orchestration::CancelOutcome;
use rustvello_core::error::RustvelloError;
use rustvello_core::observability::{
    EventEmitter, EventLevel, TaskLifecycleEvent, TaskLifecycleKind, WorkflowLifecycleEvent,
    WorkflowLifecycleKind, WorkflowOutcome,
};
use rustvello_core::runner::Runner;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::{AppConfig, TaskConfig};
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::InvocationStatus;

#[derive(Clone, Default)]
struct Recording {
    tasks: Arc<Mutex<Vec<TaskLifecycleEvent>>>,
    workflows: Arc<Mutex<Vec<WorkflowLifecycleEvent>>>,
}

impl EventEmitter for Recording {
    fn on_task_lifecycle(&self, event: &TaskLifecycleEvent) {
        self.tasks.lock().unwrap().push(event.clone());
    }

    fn on_workflow_lifecycle(&self, event: &WorkflowLifecycleEvent) {
        self.workflows.lock().unwrap().push(event.clone());
    }

    fn wants_workflow_events(&self) -> bool {
        true
    }
}

impl Recording {
    fn workflow_kinds(&self) -> Vec<WorkflowLifecycleKind> {
        self.workflows
            .lock()
            .unwrap()
            .iter()
            .map(|event| event.kind)
            .collect()
    }

    fn task_kinds(&self) -> Vec<&'static str> {
        self.tasks
            .lock()
            .unwrap()
            .iter()
            .map(|event| match event.kind {
                TaskLifecycleKind::Submitted => "submitted",
                TaskLifecycleKind::Started => "started",
                TaskLifecycleKind::Succeeded { .. } => "succeeded",
                TaskLifecycleKind::Failed { .. } => "failed",
                TaskLifecycleKind::RetryScheduled { .. } => "retry_scheduled",
                _ => "other",
            })
            .collect()
    }
}

fn finished(outcome: WorkflowOutcome) -> WorkflowLifecycleKind {
    WorkflowLifecycleKind::Finished { outcome }
}

fn task_id(name: &str) -> TaskId {
    TaskId::new("shop", name)
}

fn workflow_config(max_retries: u32) -> TaskConfig {
    let mut config = TaskConfig::default();
    config.is_workflow_task = true;
    config.max_retries = max_retries;
    config
}

fn app_with(recording: &Recording) -> RustvelloApp {
    RustvelloApp::new(AppConfig::new("shop"))
        .with_event_emitter(EventLevel::TaskLifecycle, recording.clone())
}

async fn drain(runner: &dyn Runner) {
    while runner.run_one().await.unwrap() {}
}

#[tokio::test]
async fn a_succeeding_workflow_reports_one_start_and_one_succeeded_end() {
    let recording = Recording::default();
    let mut app = app_with(&recording);
    app.register_task(
        task_id("checkout"),
        workflow_config(0),
        Arc::new(|_| Ok("null".into())),
    )
    .unwrap();
    let id = app
        .submit(&task_id("checkout"), SerializedArguments::new())
        .await
        .unwrap();
    drain(&app.into_runner()).await;

    assert_eq!(
        recording.workflow_kinds(),
        vec![
            WorkflowLifecycleKind::Started,
            finished(WorkflowOutcome::Succeeded)
        ]
    );
    for event in recording.workflows.lock().unwrap().iter() {
        assert_eq!(event.workflow.workflow_id, id);
        assert_eq!(event.workflow.workflow_type, task_id("checkout"));
        assert_eq!(event.worker.app_id.as_ref(), "shop");
    }
    // The task log events are the same as for any task.
    assert_eq!(
        recording.task_kinds(),
        vec!["submitted", "started", "succeeded"]
    );
}

#[tokio::test]
async fn a_failing_workflow_reports_a_failed_end() {
    let recording = Recording::default();
    let mut app = app_with(&recording);
    app.register_task(
        task_id("checkout"),
        workflow_config(0),
        Arc::new(|_| Err(RustvelloError::runner_err("boom"))),
    )
    .unwrap();
    app.submit(&task_id("checkout"), SerializedArguments::new())
        .await
        .unwrap();
    drain(&app.into_runner()).await;

    assert_eq!(
        recording.workflow_kinds(),
        vec![
            WorkflowLifecycleKind::Started,
            finished(WorkflowOutcome::Failed)
        ]
    );
    assert_eq!(
        recording.task_kinds(),
        vec!["submitted", "started", "failed"]
    );
}

#[tokio::test]
async fn a_retried_root_is_one_run_that_starts_once() {
    let recording = Recording::default();
    let mut app = app_with(&recording);
    let calls = Arc::new(AtomicU32::new(0));
    app.register_task(task_id("checkout"), workflow_config(2), {
        let calls = Arc::clone(&calls);
        Arc::new(move |_| {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(RustvelloError::runner_err("retry once"))
            } else {
                Ok("null".into())
            }
        })
    })
    .unwrap();
    app.submit(&task_id("checkout"), SerializedArguments::new())
        .await
        .unwrap();
    drain(&app.into_runner()).await;

    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        recording.workflow_kinds(),
        vec![
            WorkflowLifecycleKind::Started,
            finished(WorkflowOutcome::Succeeded)
        ],
        "two attempts, one run"
    );
}

#[tokio::test]
async fn a_cancelled_workflow_reports_once_even_when_cancelled_twice() {
    let recording = Recording::default();
    let mut app = app_with(&recording);
    app.register_task(
        task_id("checkout"),
        workflow_config(0),
        Arc::new(|_| Ok("null".into())),
    )
    .unwrap();
    let id = app
        .submit(&task_id("checkout"), SerializedArguments::new())
        .await
        .unwrap();

    assert!(app.cancel(&id).await.unwrap().was_cancelled());
    assert!(matches!(
        app.cancel(&id).await.unwrap(),
        CancelOutcome::AlreadyFinal(InvocationStatus::Cancelled)
    ));
    // A runner that finds the cancelled invocation never starts the run.
    drain(&app.into_runner()).await;

    let workflows = recording.workflows.lock().unwrap().clone();
    assert_eq!(workflows.len(), 1, "no start for a run that never ran");
    assert_eq!(workflows[0].kind, finished(WorkflowOutcome::Cancelled));
    assert_eq!(workflows[0].workflow.workflow_id, id);
}

#[tokio::test]
async fn a_second_final_status_never_reports_a_second_end() {
    let recording = Recording::default();
    let mut app = app_with(&recording);
    app.register_task(
        task_id("checkout"),
        workflow_config(0),
        Arc::new(|_| Ok("null".into())),
    )
    .unwrap();
    let id = app
        .submit(&task_id("checkout"), SerializedArguments::new())
        .await
        .unwrap();
    let runner_id = rustvello_core::context::get_or_create_runner_context().runner_id;
    // The same final status observed twice (a retry of the write, a late
    // attempt, a recovery pass): the status machine rejects the second.
    app.set_invocation_status(&id, InvocationStatus::Pending, &runner_id)
        .await
        .unwrap();
    app.set_invocation_status(&id, InvocationStatus::Running, &runner_id)
        .await
        .unwrap();
    app.set_invocation_status(&id, InvocationStatus::Success, &runner_id)
        .await
        .unwrap();
    assert!(app
        .set_invocation_status(&id, InvocationStatus::Success, &runner_id)
        .await
        .is_err());
    assert!(app
        .set_invocation_status(&id, InvocationStatus::Failed, &runner_id)
        .await
        .is_err());
    assert!(matches!(
        app.cancel(&id).await.unwrap(),
        CancelOutcome::AlreadyFinal(InvocationStatus::Success)
    ));

    assert_eq!(
        recording.workflow_kinds(),
        vec![finished(WorkflowOutcome::Succeeded)]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn children_and_plain_tasks_report_no_workflow_events() {
    let recording = Recording::default();
    let mut app = app_with(&recording);
    app.register_task(
        task_id("plain"),
        TaskConfig::default(),
        Arc::new(|_| Ok("null".into())),
    )
    .unwrap();
    app.register_task(
        task_id("failing_plain"),
        TaskConfig::default(),
        Arc::new(|_| Err(RustvelloError::runner_err("boom"))),
    )
    .unwrap();
    let id = app
        .submit(&task_id("plain"), SerializedArguments::new())
        .await
        .unwrap();
    let failing = app
        .submit(&task_id("failing_plain"), SerializedArguments::new())
        .await
        .unwrap();
    let cancelled = app
        .submit(&task_id("plain"), SerializedArguments::new())
        .await
        .unwrap();
    assert!(app.cancel(&cancelled).await.unwrap().was_cancelled());
    let _ = (id, failing);
    drain(&app.into_runner()).await;

    assert!(recording.workflows.lock().unwrap().is_empty());
    let kinds = recording.task_kinds();
    assert!(
        kinds.contains(&"started") && kinds.contains(&"succeeded") && kinds.contains(&"failed")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_inside_a_workflow_adds_no_events_and_a_sub_workflow_is_its_own_run() {
    let recording = Recording::default();
    let mut app = app_with(&recording);
    app.register_task(
        task_id("child"),
        TaskConfig::default(),
        Arc::new(|_| Ok("null".into())),
    )
    .unwrap();
    app.register_task(
        task_id("sub"),
        workflow_config(0),
        Arc::new(|_| Ok("null".into())),
    )
    .unwrap();
    let mut submitter = RustvelloApp::with_backends(
        app.config.clone(),
        app.broker(),
        app.orchestrator(),
        app.state_backend(),
        Arc::clone(app.payloads()),
    );
    submitter
        .register_foreign_task(task_id("child"), TaskConfig::default())
        .unwrap();
    submitter
        .register_foreign_task(task_id("sub"), workflow_config(0))
        .unwrap();
    let submitter = Arc::new(submitter);
    let submitted: Arc<Mutex<Vec<InvocationId>>> = Arc::default();
    let runtime = tokio::runtime::Handle::current();
    let mut root = workflow_config(0);
    root.blocking = true;
    app.register_task(task_id("root"), root, {
        let submitted = Arc::clone(&submitted);
        Arc::new(move |_| {
            runtime.block_on(async {
                for name in ["child", "sub"] {
                    let id = submitter
                        .submit(&task_id(name), SerializedArguments::new())
                        .await
                        .unwrap();
                    submitted.lock().unwrap().push(id);
                }
            });
            Ok("null".into())
        })
    })
    .unwrap();
    let root_id = app
        .submit(&task_id("root"), SerializedArguments::new())
        .await
        .unwrap();
    drain(&app.into_runner()).await;

    let ids = submitted.lock().unwrap().clone();
    let (child_id, sub_id) = (ids[0].clone(), ids[1].clone());
    let workflows = recording.workflows.lock().unwrap().clone();
    let of = |id: &InvocationId| -> Vec<WorkflowLifecycleKind> {
        workflows
            .iter()
            .filter(|event| event.workflow.workflow_id == *id)
            .map(|event| event.kind)
            .collect()
    };
    let both = vec![
        WorkflowLifecycleKind::Started,
        finished(WorkflowOutcome::Succeeded),
    ];
    assert_eq!(of(&root_id), both);
    assert_eq!(of(&sub_id), both, "a sub-workflow is a run of its own");
    assert!(of(&child_id).is_empty());
    assert_eq!(workflows.len(), 4, "the child adds no event");
}

/// The transactional path of a durable backend reports the same events.
#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_reports_each_outcome_once() {
    use rustvello::builder::Rustvello;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workflow-events.db");
    let recording = Recording::default();
    let mut app = Rustvello::builder()
        .app_id("shop")
        .sqlite(path.to_str().unwrap(), "shop")
        .build()
        .await
        .unwrap()
        .with_event_emitter(EventLevel::TaskLifecycle, recording.clone());
    app.register_task(
        task_id("ok"),
        workflow_config(0),
        Arc::new(|_| Ok("null".into())),
    )
    .unwrap();
    app.register_task(
        task_id("bad"),
        workflow_config(0),
        Arc::new(|_| Err(RustvelloError::runner_err("boom"))),
    )
    .unwrap();
    let ok = app
        .submit(&task_id("ok"), SerializedArguments::new())
        .await
        .unwrap();
    let bad = app
        .submit(&task_id("bad"), SerializedArguments::new())
        .await
        .unwrap();
    let cancelled = app
        .submit(&task_id("ok"), SerializedArguments::new())
        .await
        .unwrap();
    assert!(app.cancel(&cancelled).await.unwrap().was_cancelled());
    assert!(!app.cancel(&cancelled).await.unwrap().was_cancelled());
    drain(&app.into_runner()).await;

    let workflows = recording.workflows.lock().unwrap().clone();
    let of = |id: &InvocationId| -> Vec<WorkflowLifecycleKind> {
        workflows
            .iter()
            .filter(|event| event.workflow.workflow_id == *id)
            .map(|event| event.kind)
            .collect()
    };
    assert_eq!(
        of(&ok),
        vec![
            WorkflowLifecycleKind::Started,
            finished(WorkflowOutcome::Succeeded)
        ]
    );
    assert_eq!(
        of(&bad),
        vec![
            WorkflowLifecycleKind::Started,
            finished(WorkflowOutcome::Failed)
        ]
    );
    assert_eq!(of(&cancelled), vec![finished(WorkflowOutcome::Cancelled)]);
    assert_eq!(workflows.len(), 5);
}
