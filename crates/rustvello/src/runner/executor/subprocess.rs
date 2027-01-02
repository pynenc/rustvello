//! Executor that runs task code in a pool of external worker processes.
//!
//! Built for Python, where one interpreter means one GIL: N worker processes
//! give N independent interpreters, so CPU-bound Python tasks run in parallel
//! while the control plane (polling, admission, heartbeats, recovery) stays in
//! this process. The protocol is language-agnostic JSON lines over the worker's
//! stdin/stdout:
//!
//! - worker start: the worker prints `{"ready": true, ...}` once it can execute;
//! - request: `{"protocol": 1, "invocation_id", "task_id", "language", "module",
//!   "name", "args": {key: json}, "num_retries", "parent_invocation_id",
//!   "traceparent", "tracestate", "workflow": {"workflow_id", "workflow_type",
//!   "parent_id", "depth"} | null, "is_workflow_defining", "deadline_ms": <ms> |
//!   null}`;
//! - while the body runs, any number of event lines: `{"event": "wait", "on":
//!   ["<invocation id>", ...]}` when it waits for other runs, and `{"event":
//!   "resume"}` when it waits for nothing any more. A new `wait` replaces the one
//!   before. The runner lends the body a slot meanwhile ([`crate::runner::lending`]);
//! - response: `{"ok": true, "result": "<json>"}` or `{"ok": false, ...}`
//!   with the error report read by
//!   [`task_error_from_report`](rustvello_core::error::task_error_from_report)
//!   (`error_type`, `message`, `traceback`, `error_types`, `retry`). A workflow that
//!   sleeps or waits for a signal answers `{"ok": false, "suspended": {"kind",
//!   "name", "until"}}` ([`Suspended`]) and is no failure.
//!
//! The body of a workflow saves its steps itself, through the worker's own
//! connection to the backend. `traceparent` and `tracestate` identify the attempt
//! there: once a newer attempt has begun, the worker can no longer save a step.
//!
//! `deadline_ms` is the time left until the attempt's execution deadline when
//! the request is sent (at least 1), or `null` without a deadline. The worker
//! raises the timeout inside the body when it expires (the Python worker arms
//! `SIGALRM`), so cleanup code runs. If the body is still running after the
//! task's grace period, the runner drops the worker, which kills it.
//!
//! A worker that exits or breaks the protocol is dropped and replaced on the
//! next request; the in-flight invocation fails with error type
//! `WorkerProcessCrashed` so the task's retry policy decides what happens.

use std::sync::Arc;

use async_trait::async_trait;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::{Mutex, Semaphore};

use rustvello_core::context::{current_attempt_signal, InvocationContext, RunnerContext};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::payload::expect_inline;
use rustvello_core::steps::{StepCounter, Suspended};
use rustvello_core::task::DynTask;
use rustvello_core::waiting::WaitGuard;
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::identifiers::{ExecutorKind, InvocationId};

use super::TaskExecutor;

/// How worker processes are launched.
#[derive(Clone, Debug)]
pub struct SubprocessSpec {
    /// Program and arguments of one worker process.
    pub command: Vec<String>,
    /// Extra environment variables for the worker processes.
    pub env: Vec<(String, String)>,
    /// Executor kind reported in runner contexts and monitoring.
    pub kind: ExecutorKind,
    /// Canonical ids (`language::module.name`) of the tasks this runner knows.
    /// A worker whose ready line lists `tasks` must register every one of
    /// them, or it is refused with the missing tasks named. Filled from the
    /// runner's registry by `with_subprocess_executor` when left empty.
    pub expected_tasks: Vec<String>,
}

struct WorkerProcess {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

#[derive(Clone)]
pub(crate) struct SubprocessExecutor {
    spec: Arc<SubprocessSpec>,
    /// Shared with the lent executors.
    idle: Arc<Mutex<Vec<WorkerProcess>>>,
    permits: Arc<Semaphore>,
    /// Size of the pool, and most processes kept for the next task.
    size: usize,
}

impl std::fmt::Debug for SubprocessExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubprocessExecutor")
            .field("command", &self.spec.command)
            .field("size", &self.size)
            .finish_non_exhaustive()
    }
}

fn worker_crash(message: impl Into<String>) -> RustvelloError {
    RustvelloError::TaskExecution {
        error_type: "WorkerProcessCrashed".to_owned(),
        message: message.into(),
        traceback: None,
        error_types: Vec::new(),
    }
}

/// Tasks of `expected` that a worker's ready line does not list. `None` when
/// nothing is missing or the worker announces no `tasks` (an older protocol).
fn missing_tasks(expected: &[String], announcement: &serde_json::Value) -> Option<Vec<String>> {
    let announced = announcement.get("tasks")?.as_array()?;
    let announced: std::collections::HashSet<&str> = announced
        .iter()
        .filter_map(serde_json::Value::as_str)
        .collect();
    let missing: Vec<String> = expected
        .iter()
        .filter(|task| !announced.contains(task.as_str()))
        .cloned()
        .collect();
    (!missing.is_empty()).then_some(missing)
}

/// What an event line says the body waits for; empty when it names nothing.
fn wait_targets(event: &serde_json::Value) -> Vec<InvocationId> {
    event
        .get("on")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str)
        .map(InvocationId::from_string)
        .collect()
}

/// The sleep or the signal that ended the attempt, when the response names one.
fn suspension(response: &serde_json::Value) -> RustvelloResult<Option<Suspended>> {
    response
        .get("suspended")
        .filter(|value| !value.is_null())
        .map(|value| {
            serde_json::from_value(value.clone()).map_err(|error| {
                worker_crash(format!(
                    "worker sent an invalid suspension ({error}): {value}"
                ))
            })
        })
        .transpose()
}

impl SubprocessExecutor {
    pub(crate) fn new(spec: SubprocessSpec, size: usize) -> Self {
        let size = size.max(1);
        Self {
            spec: Arc::new(spec),
            idle: Arc::new(Mutex::new(Vec::with_capacity(size))),
            permits: Arc::new(Semaphore::new(size)),
            size,
        }
    }

    async fn spawn_worker(&self) -> RustvelloResult<WorkerProcess> {
        let (program, args) =
            self.spec
                .command
                .split_first()
                .ok_or_else(|| RustvelloError::Configuration {
                    message: "subprocess executor needs a worker command".to_owned(),
                })?;
        let mut child = Command::new(program)
            .args(args)
            .envs(self.spec.env.iter().map(|(k, v)| (k.as_str(), v.as_str())))
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .map_err(|error| RustvelloError::Configuration {
                message: format!("cannot start worker process {program:?}: {error}"),
            })?;
        let stdin = child.stdin.take().ok_or_else(|| RustvelloError::Internal {
            message: "worker stdin not piped".to_owned(),
        })?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| RustvelloError::Internal {
                message: "worker stdout not piped".to_owned(),
            })?;
        let mut worker = WorkerProcess {
            child,
            stdin,
            stdout: BufReader::new(stdout),
        };
        // The worker announces readiness after importing the application, so an
        // import failure surfaces here instead of failing every invocation.
        let mut ready = String::new();
        let read = worker.stdout.read_line(&mut ready).await;
        let announcement = match read {
            Ok(n) if n > 0 => serde_json::from_str::<serde_json::Value>(ready.trim()).ok(),
            _ => None,
        };
        let announced = announcement
            .as_ref()
            .and_then(|value| value.get("ready").and_then(serde_json::Value::as_bool))
            .unwrap_or(false);
        if !announced {
            let _ = worker.child.kill().await;
            return Err(RustvelloError::Configuration {
                message: format!(
                    "worker process {program:?} did not announce readiness (got {ready:?})"
                ),
            });
        }
        let announcement = announcement.unwrap_or_default();
        if let Some(missing) = missing_tasks(&self.spec.expected_tasks, &announcement) {
            let _ = worker.child.kill().await;
            let app = announcement
                .get("app")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("<unknown>");
            let registered = announcement
                .get("tasks")
                .and_then(serde_json::Value::as_array)
                .map_or(0, Vec::len);
            return Err(RustvelloError::Configuration {
                message: format!(
                    "worker process {program:?} (app {app:?}) registered {registered} task(s) but this \
                     runner knows {}; missing: {}. A worker process imports only its import_path, so \
                     that module must import every module that registers tasks",
                    self.spec.expected_tasks.len(),
                    missing.join(", ")
                ),
            });
        }
        tracing::info!(pid = ?worker.child.id(), "worker process ready");
        Ok(worker)
    }

    async fn checkout(&self) -> RustvelloResult<WorkerProcess> {
        if let Some(worker) = self.idle.lock().await.pop() {
            return Ok(worker);
        }
        self.spawn_worker().await
    }

    /// Keep the worker for the next task, or end it when enough are kept: lent
    /// slots start more than `size`.
    async fn check_in(&self, worker: WorkerProcess) {
        let mut idle = self.idle.lock().await;
        if idle.len() < self.size {
            idle.push(worker);
        } else {
            drop(idle);
            drop(worker);
        }
    }

    fn request_json(
        task: &dyn DynTask,
        args: &SerializedArguments,
        invocation: &InvocationContext,
        deadline_ms: Option<u64>,
    ) -> RustvelloResult<String> {
        let task_id = task.task_id();
        // The runner opened the arguments before this call.
        let mut opened = serde_json::Map::new();
        for (name, value) in &args.0 {
            let text = expect_inline(value, &format!("argument {name:?}"))?;
            opened.insert(name.clone(), serde_json::Value::String(text.to_owned()));
        }
        let args = opened;
        let workflow = invocation.workflow.as_ref().map(|workflow| {
            serde_json::json!({
                "workflow_id": workflow.workflow_id.to_string(),
                "workflow_type": workflow.workflow_type.to_string(),
                "parent_id": workflow.parent_id.as_ref().map(ToString::to_string),
                "depth": workflow.depth,
            })
        });
        Ok(serde_json::json!({
            "protocol": 1,
            "invocation_id": invocation.invocation_id.to_string(),
            "task_id": task_id.to_string(),
            "language": task_id.language().as_str(),
            "module": task_id.module(),
            "name": task_id.name(),
            "args": args,
            "num_retries": invocation.num_retries,
            "parent_invocation_id": invocation.parent_invocation_id.as_ref().map(ToString::to_string),
            "traceparent": invocation.trace_context.traceparent,
            "tracestate": invocation.trace_context.tracestate,
            "workflow": workflow,
            "is_workflow_defining": invocation.is_workflow_defining,
            "deadline_ms": deadline_ms,
        })
        .to_string())
    }

    /// Send the request and read the answer. `steps` is the runner's side of the
    /// attempt: it learns here that the body was suspended.
    async fn round_trip(
        worker: &mut WorkerProcess,
        request: &str,
        steps: &StepCounter,
    ) -> RustvelloResult<String> {
        worker
            .stdin
            .write_all(request.as_bytes())
            .await
            .map_err(|error| worker_crash(format!("cannot write to worker: {error}")))?;
        worker
            .stdin
            .write_all(b"\n")
            .await
            .map_err(|error| worker_crash(format!("cannot write to worker: {error}")))?;
        worker
            .stdin
            .flush()
            .await
            .map_err(|error| worker_crash(format!("cannot flush worker stdin: {error}")))?;
        let response = Self::read_response(worker).await?;
        if let Some(suspended) = suspension(&response)? {
            let waiting = suspended.name.clone();
            steps.suspend(suspended);
            return Err(RustvelloError::WorkflowSuspended { waiting });
        }
        if response.get("ok").and_then(serde_json::Value::as_bool) == Some(true) {
            return Ok(response
                .get("result")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("null")
                .to_owned());
        }
        Err(rustvello_core::error::task_error_from_report(&response))
    }

    /// Read up to the response. The event lines before it open and end the wait of
    /// the attempt; the wait also ends when this returns or is dropped.
    async fn read_response(worker: &mut WorkerProcess) -> RustvelloResult<serde_json::Value> {
        let signal = current_attempt_signal();
        let mut wait: Option<WaitGuard> = None;
        let mut line = String::new();
        loop {
            line.clear();
            let read = worker
                .stdout
                .read_line(&mut line)
                .await
                .map_err(|error| worker_crash(format!("cannot read from worker: {error}")))?;
            if read == 0 {
                return Err(worker_crash(
                    "worker process exited while executing the task",
                ));
            }
            let message: serde_json::Value =
                serde_json::from_str(line.trim()).map_err(|error| {
                    worker_crash(format!("worker returned invalid JSON ({error}): {line:?}"))
                })?;
            match message.get("event").and_then(serde_json::Value::as_str) {
                None => return Ok(message),
                Some("wait") => match (&wait, &signal) {
                    (Some(open), _) => open.set_targets(wait_targets(&message)),
                    (None, Some(signal)) => {
                        wait = Some(signal.waits().begin_wait(wait_targets(&message)));
                    }
                    (None, None) => {}
                },
                Some("resume") => wait = None,
                Some(event) => tracing::debug!(event, "unknown event of a worker process"),
            }
        }
    }
}

#[async_trait]
impl TaskExecutor for SubprocessExecutor {
    fn kind(&self) -> ExecutorKind {
        self.spec.kind
    }

    /// One more process beside the pool.
    fn lend(&self) -> RustvelloResult<Arc<dyn TaskExecutor>> {
        Ok(Arc::new(Self {
            permits: Arc::new(Semaphore::new(1)),
            ..self.clone()
        }))
    }

    /// Spawn the first worker now: its ready line proves the command starts,
    /// the application imports, and the worker registers every task this
    /// runner knows. The worker is kept for the first invocation.
    async fn start(&self) -> RustvelloResult<()> {
        let worker = self.spawn_worker().await?;
        self.idle.lock().await.push(worker);
        Ok(())
    }

    async fn execute(
        &self,
        task: Arc<dyn DynTask>,
        args: SerializedArguments,
        invocation_context: InvocationContext,
        _runner_context: RunnerContext,
    ) -> RustvelloResult<String> {
        let _permit = Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .map_err(|error| RustvelloError::Internal {
                message: format!("subprocess executor closed: {error}"),
            })?;
        let mut worker = self.checkout().await?;
        // Measured after checkout: starting a worker may take a while.
        let deadline_ms = current_attempt_signal()
            .and_then(|signal| signal.deadline())
            .map(|at| {
                let left = at.saturating_duration_since(std::time::Instant::now());
                u64::try_from(left.as_millis()).unwrap_or(u64::MAX).max(1)
            });
        let request =
            match Self::request_json(task.as_ref(), &args, &invocation_context, deadline_ms) {
                Ok(request) => request,
                Err(error) => {
                    self.check_in(worker).await;
                    return Err(error);
                }
            };
        let outcome = Self::round_trip(&mut worker, &request, &invocation_context.steps).await;
        match &outcome {
            // Protocol or process failures leave the worker unusable: drop it (kill_on_drop).
            Err(RustvelloError::TaskExecution { error_type, .. })
                if error_type == "WorkerProcessCrashed" =>
            {
                let _ = worker.child.kill().await;
            }
            _ => self.check_in(worker).await,
        }
        outcome
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rustvello_core::task::{TaskDefinition, TaskRegistry};
    use rustvello_proto::config::TaskConfig;
    use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId, TaskLanguage};

    use super::*;

    /// Whether python3 is there. Without it these tests check nothing: that passes on the
    /// machine of a developer, but not on a build server (which sets `CI`).
    fn has_python() -> bool {
        static FOUND: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        let found = *FOUND.get_or_init(|| {
            let version = std::process::Command::new("python3")
                .arg("--version")
                .output();
            version.is_ok_and(|output| output.status.success())
        });
        assert!(
            found || std::env::var_os("CI").is_none(),
            "python3 is missing, so the subprocess executor would not be tested"
        );
        found
    }

    fn python(script: String) -> Option<Vec<String>> {
        has_python().then(|| vec!["python3".to_owned(), "-c".to_owned(), script])
    }

    /// A tiny protocol-speaking worker written in Python; `None` without python3.
    fn python_worker(body: &str) -> Option<Vec<String>> {
        python(format!(
            "import sys, json\nprint(json.dumps({{'ready': True}}), flush=True)\n{body}\n"
        ))
    }

    /// A worker whose ready line is `announcement` (a Python dict literal) and that then exits.
    fn python_worker_announcing(announcement: &str) -> Option<Vec<String>> {
        python(format!(
            "import sys, json\nprint(json.dumps({announcement}), flush=True)\n"
        ))
    }

    fn echo_worker() -> Option<Vec<String>> {
        python_worker(
            "for line in sys.stdin:\n    req = json.loads(line)\n    out = {'ok': True, 'result': json.dumps({'echo': req['args'], 'task': req['task_id'], 'retries': req['num_retries']})}\n    print(json.dumps(out), flush=True)",
        )
    }

    fn task() -> Arc<dyn DynTask> {
        let task_id = TaskId::for_language(TaskLanguage::Python, "mod", "echo");
        let mut registry = TaskRegistry::new();
        registry
            .register(TaskDefinition::new(
                task_id.clone(),
                TaskConfig::default(),
                Arc::new(|_| {
                    panic!("in-process function must not run under the subprocess executor")
                }),
            ))
            .unwrap();
        registry.get_dyn(&task_id).unwrap()
    }

    fn invocation(num_retries: u32) -> InvocationContext {
        InvocationContext {
            steps: Default::default(),
            invocation_id: InvocationId::new(),
            task_id: TaskId::for_language(TaskLanguage::Python, "mod", "echo"),
            workflow: None,
            is_workflow_defining: false,
            state_backend: None,
            payloads: None,
            parent_invocation_id: None,
            num_retries,
            trace_context: Default::default(),
        }
    }

    fn runner() -> RunnerContext {
        RunnerContext::new(
            RunnerId::new(),
            Arc::from("subprocess-test"),
            "SubprocessTest",
        )
    }

    fn spec(command: Vec<String>) -> SubprocessSpec {
        SubprocessSpec {
            command,
            expected_tasks: Vec::new(),
            env: vec![],
            kind: ExecutorKind::Python,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn round_trips_arguments_and_context() {
        let Some(command) = echo_worker() else { return };
        let executor = SubprocessExecutor::new(spec(command), 2);
        let mut args = SerializedArguments::new();
        args.insert("x".to_owned(), "1".to_owned());
        let result = executor
            .execute(task(), args, invocation(3), runner())
            .await
            .unwrap();
        let value: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert_eq!(value["echo"]["x"], "1");
        assert_eq!(value["task"], "python::mod.echo");
        assert_eq!(value["retries"], 3);
        assert_eq!(executor.kind(), ExecutorKind::Python);
        // the worker went back to the pool
        assert_eq!(executor.idle.lock().await.len(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn request_carries_the_time_left_until_the_deadline() {
        use rustvello_core::context::{AttemptSignal, ATTEMPT_SIGNAL};
        use std::time::{Duration, Instant};

        let Some(command) = python_worker(
            "for line in sys.stdin:\n    req = json.loads(line)\n    print(json.dumps({'ok': True, 'result': json.dumps(req['deadline_ms'])}), flush=True)",
        ) else {
            return;
        };
        let executor = SubprocessExecutor::new(spec(command), 1);
        let without = executor
            .execute(task(), SerializedArguments::new(), invocation(0), runner())
            .await
            .unwrap();
        assert_eq!(without, "null");
        let signal = AttemptSignal::with_deadline(Some(Instant::now() + Duration::from_secs(30)));
        let left = ATTEMPT_SIGNAL
            .scope(
                signal,
                executor.execute(task(), SerializedArguments::new(), invocation(0), runner()),
            )
            .await
            .unwrap();
        let left: u64 = left.parse().unwrap();
        assert!((20_000..=30_000).contains(&left), "deadline_ms = {left}");
    }

    #[test]
    fn request_carries_the_workflow() {
        use rustvello_proto::invocation::WorkflowIdentity;

        let request = |context: &InvocationContext| -> serde_json::Value {
            let text = SubprocessExecutor::request_json(
                task().as_ref(),
                &SerializedArguments::new(),
                context,
                None,
            )
            .unwrap();
            serde_json::from_str(&text).unwrap()
        };
        let mut context = invocation(0);
        let plain = request(&context);
        assert_eq!(plain["workflow"], serde_json::Value::Null);
        assert_eq!(plain["is_workflow_defining"], false);

        let root = InvocationId::from_string("root");
        context.workflow = Some(WorkflowIdentity::child(
            root.clone(),
            TaskId::for_language(TaskLanguage::Python, "mod", "flow"),
            root,
            2,
        ));
        context.is_workflow_defining = true;
        let member = request(&context);
        assert_eq!(
            member["workflow"],
            serde_json::json!({
                "workflow_id": "root",
                "workflow_type": "python::mod.flow",
                "parent_id": "root",
                "depth": 2,
            })
        );
        assert_eq!(member["is_workflow_defining"], true);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_suspended_body_suspends_the_attempt_and_keeps_the_worker() {
        use rustvello_core::suspension::WaitKind;

        let Some(command) = python_worker(
            "for line in sys.stdin:\n    print(json.dumps({'ok': False, 'suspended': {'kind': 'sleep', 'name': 'nap', 'until': '2030-01-02T03:04:05.006Z'}}), flush=True)",
        ) else {
            return;
        };
        let executor = SubprocessExecutor::new(spec(command), 1);
        let context = invocation(0);
        let steps = context.steps.clone();
        let error = executor
            .execute(task(), SerializedArguments::new(), context, runner())
            .await
            .unwrap_err();
        assert!(
            matches!(&error, RustvelloError::WorkflowSuspended { waiting } if waiting == "nap"),
            "{error:?}"
        );
        let suspended = steps.suspended().expect("the runner's side knows");
        assert_eq!(suspended.kind, WaitKind::Sleep);
        assert_eq!(suspended.name, "nap");
        assert_eq!(
            suspended.until.map(|until| until.timestamp_millis()),
            Some(1_893_553_445_006)
        );
        assert_eq!(executor.idle.lock().await.len(), 1);
    }

    #[test]
    fn a_suspension_is_optional_and_checked() {
        let none = [
            serde_json::json!({"ok": true, "result": "1"}),
            serde_json::json!({"ok": true, "result": "1", "suspended": null}),
        ];
        for response in &none {
            assert_eq!(suspension(response).unwrap(), None);
        }
        // A signal without a deadline has no end.
        let signal = serde_json::json!({"suspended": {"kind": "signal", "name": "go"}});
        assert_eq!(suspension(&signal).unwrap().unwrap().until, None);
        let unknown = serde_json::json!({"suspended": {"kind": "moon", "name": "go"}});
        let error = suspension(&unknown).unwrap_err();
        assert!(
            matches!(&error, RustvelloError::TaskExecution { error_type, .. } if error_type == "WorkerProcessCrashed"),
            "{error:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn task_errors_keep_type_message_and_worker() {
        let Some(command) = python_worker(
            "for line in sys.stdin:\n    print(json.dumps({'ok': False, 'error_type': 'ValueError', 'message': 'bad input', 'traceback': 'tb'}), flush=True)",
        ) else {
            return;
        };
        let executor = SubprocessExecutor::new(spec(command), 1);
        let error = executor
            .execute(task(), SerializedArguments::new(), invocation(0), runner())
            .await
            .unwrap_err();
        match error {
            RustvelloError::TaskExecution {
                error_type,
                message,
                traceback,
                ..
            } => {
                assert_eq!(error_type, "ValueError");
                assert_eq!(message, "bad input");
                assert_eq!(traceback.as_deref(), Some("tb"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
        assert_eq!(executor.idle.lock().await.len(), 1);
    }

    /// Executes under an attempt signal while `watch` looks at its waits.
    async fn execute_watched(
        executor: &SubprocessExecutor,
        watch: impl AsyncFnOnce(rustvello_core::waiting::WaitHandle),
    ) -> (
        RustvelloResult<String>,
        rustvello_core::context::AttemptSignal,
    ) {
        use rustvello_core::context::{AttemptSignal, ATTEMPT_SIGNAL};

        let signal = AttemptSignal::new();
        let run = ATTEMPT_SIGNAL.scope(
            signal.clone(),
            executor.execute(task(), SerializedArguments::new(), invocation(0), runner()),
        );
        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            tokio::join!(run, watch(signal.waits().clone()))
        })
        .await
        .expect("the worker answered and its waits were seen");
        (result, signal)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn event_lines_open_replace_and_end_the_wait() {
        // Goes on only after the test has seen the step before.
        let dir = tempfile::tempdir().unwrap();
        let Some(mut command) = python_worker(
            // The limit ends it when a crash of the test left it alone.
            "import os, time\n\
             end = time.time() + 60\n\
             def seen(name):\n    while not os.path.exists(os.path.join(sys.argv[1], name)) and time.time() < end: time.sleep(0.005)\n\
             def say(**line): print(json.dumps(line), flush=True)\n\
             sys.stdin.readline()\n\
             say(event='wait', on=['a', 'b'])\n\
             seen('runs')\n\
             say(event='wait', on=['b'])\n\
             seen('one')\n\
             say(event='resume')\n\
             seen('resumed')\n\
             say(event='news')\n\
             say(event='wait', on=['c'])\n\
             say(ok=True, result='1')\n\
             sys.stdin.read()",
        ) else {
            return;
        };
        command.push(dir.path().to_str().unwrap().to_owned());
        let executor = SubprocessExecutor::new(spec(command), 1);
        let run = |id: &str| InvocationId::from_string(id);
        let (result, signal) = execute_watched(&executor, async |waits| {
            let targets = async |expected: Vec<InvocationId>| {
                while waits.targets() != expected {
                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                }
            };
            targets(vec![run("a"), run("b")]).await;
            std::fs::write(dir.path().join("runs"), "").unwrap();
            targets(vec![run("b")]).await;
            std::fs::write(dir.path().join("one"), "").unwrap();
            waits.resumed().await;
            std::fs::write(dir.path().join("resumed"), "").unwrap();
        })
        .await;
        assert_eq!(result.unwrap(), "1");
        assert!(!signal.waits().is_waiting(), "the answer ends the wait");
        assert_eq!(executor.idle.lock().await.len(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_worker_that_dies_while_waiting_waits_no_more() {
        let Some(command) = python_worker(
            "sys.stdin.readline()\nprint(json.dumps({'event': 'wait', 'on': ['a']}), flush=True)\nsys.exit(3)",
        ) else {
            return;
        };
        let executor = SubprocessExecutor::new(spec(command), 1);
        let (result, signal) = execute_watched(&executor, async |_| ()).await;
        assert!(result.unwrap_err().to_string().contains("exited"));
        assert!(signal.waits().has_waited() && !signal.waits().is_waiting());
        assert!(executor.idle.lock().await.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lent_executor_runs_beside_a_full_pool_and_keeps_no_extra_process() {
        let Some(command) = echo_worker() else { return };
        let executor = SubprocessExecutor::new(spec(command), 1);
        let _busy = Arc::clone(&executor.permits).acquire_owned().await.unwrap();
        let kept = executor.spawn_worker().await.unwrap();
        let lent = executor.lend().unwrap();
        for _ in 0..2 {
            lent.execute(task(), SerializedArguments::new(), invocation(0), runner())
                .await
                .unwrap();
        }
        assert_eq!(executor.idle.lock().await.len(), 1, "one is kept for reuse");
        executor.check_in(kept).await;
        assert_eq!(executor.idle.lock().await.len(), 1, "a second one is ended");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn crashed_worker_is_reported_and_replaced() {
        let Some(command) = python_worker("sys.stdin.readline()\nsys.exit(3)") else {
            return;
        };
        let executor = SubprocessExecutor::new(spec(command), 1);
        let error = executor
            .execute(task(), SerializedArguments::new(), invocation(0), runner())
            .await
            .unwrap_err();
        assert!(
            matches!(error, RustvelloError::TaskExecution { ref error_type, .. } if error_type == "WorkerProcessCrashed"),
            "{error:?}"
        );
        assert!(executor.idle.lock().await.is_empty());
        // the next call spawns a fresh worker instead of failing permanently
        let error = executor
            .execute(task(), SerializedArguments::new(), invocation(0), runner())
            .await
            .unwrap_err();
        assert!(matches!(error, RustvelloError::TaskExecution { .. }));
    }

    #[test]
    fn missing_tasks_compares_announced_with_expected() {
        let expected = vec![
            "python::mod.echo".to_owned(),
            "python::mod.other".to_owned(),
        ];
        let none = serde_json::json!({"ready": true});
        assert!(
            missing_tasks(&expected, &none).is_none(),
            "no tasks key: not checked"
        );
        let all = serde_json::json!({"ready": true, "tasks": ["python::mod.echo", "python::mod.other", "python::mod.extra"]});
        assert!(missing_tasks(&expected, &all).is_none());
        let fewer = serde_json::json!({"ready": true, "tasks": ["python::mod.echo"]});
        assert_eq!(
            missing_tasks(&expected, &fewer),
            Some(vec!["python::mod.other".to_owned()])
        );
    }

    #[tokio::test]
    async fn worker_with_fewer_tasks_than_the_runner_is_refused() {
        let Some(command) =
            python_worker_announcing("{'ready': True, 'app': 'loader:app', 'tasks': []}")
        else {
            return;
        };
        let mut spec = spec(command);
        spec.expected_tasks = vec!["python::mod.echo".to_owned()];
        let executor = SubprocessExecutor::new(spec, 1);
        let error = executor
            .execute(task(), SerializedArguments::new(), invocation(0), runner())
            .await
            .unwrap_err();
        let message = error.to_string();
        assert!(
            matches!(error, RustvelloError::Configuration { .. })
                && message.contains("loader:app")
                && message.contains("python::mod.echo"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn unready_worker_is_a_configuration_error() {
        let Some(command) = python("import sys; sys.exit(1)".to_owned()) else {
            return;
        };
        let executor = SubprocessExecutor::new(spec(command), 1);
        let error = executor
            .execute(task(), SerializedArguments::new(), invocation(0), runner())
            .await
            .unwrap_err();
        assert!(
            matches!(error, RustvelloError::Configuration { .. }),
            "{error:?}"
        );
    }
}
