use super::*;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use opentelemetry_proto::tonic::collector::{logs, metrics, trace};
use opentelemetry_proto::tonic::metrics::v1::{metric, number_data_point};
use prost::Message;
use rustvello_core::context::RunnerContext;
use rustvello_core::gauges::{
    QueueGauges, QUEUE_OLDEST_WAITING_METRIC, QUEUE_WAITING_METRIC, RUNS_RUNNING_METRIC,
};
use rustvello_core::observability::{
    allocate_execution_trace_context, AsyncExportConfig, BoundedAsyncEmitter, EventEmitter,
    TraceContextCarrier, WorkflowLifecycleEvent, WorkflowOutcome, RATE_LIMIT_DELAYED_METRIC,
    RATE_LIMIT_WAIT_METRIC,
};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::WorkflowIdentity;

#[derive(Clone)]
struct Request {
    path: String,
    headers: String,
    body: Vec<u8>,
}

struct Reply {
    status: u16,
    body: Vec<u8>,
    content_type: &'static str,
    delay: Duration,
    body_delay: Duration,
    length: bool,
}

impl Default for Reply {
    fn default() -> Self {
        Self {
            status: 200,
            body: Vec::new(),
            content_type: "application/x-protobuf",
            delay: Duration::ZERO,
            body_delay: Duration::ZERO,
            length: true,
        }
    }
}

/// No answer while the test runs: a [`Receiver`] that ends does not wait for it.
const SILENCE: Duration = Duration::from_secs(120);
/// The budget of a test whose receiver keeps this silence.
const SHORT_BUDGET: Duration = Duration::from_millis(300);
/// For what has to happen: long, because a busy machine is slow.
const PATIENCE: Duration = Duration::from_secs(60);

/// Real loopback receiver with deterministic fault replies and bounded teardown.
struct Receiver {
    endpoint: String,
    requests: Arc<Mutex<Vec<Request>>>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
    _turn: Turn,
}

/// Tests about what is sent run together. One about a short budget runs alone: the
/// HTTP clients that the others build would take its time.
#[allow(dead_code)] // Held, not read.
enum Turn {
    Together(RwLockReadGuard<'static, ()>),
    Alone(RwLockWriteGuard<'static, ()>),
}

static TURNS: RwLock<()> = RwLock::new(());

/// Sleep, unless the receiver ends before.
fn pause(delay: Duration, stopped: &AtomicBool) {
    let began = Instant::now();
    while began.elapsed() < delay && !stopped.load(Ordering::Acquire) {
        thread::sleep(Duration::from_millis(1));
    }
}

impl Receiver {
    fn new(reply: impl Fn(&Request) -> Reply + Send + 'static) -> Self {
        let turn = TURNS.read().unwrap_or_else(PoisonError::into_inner);
        Self::start(Turn::Together(turn), reply)
    }

    /// For a test with a short budget.
    fn alone(reply: impl Fn(&Request) -> Reply + Send + 'static) -> Self {
        let turn = TURNS.write().unwrap_or_else(PoisonError::into_inner);
        Self::start(Turn::Alone(turn), reply)
    }

    fn start(turn: Turn, reply: impl Fn(&Request) -> Reply + Send + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        listener.set_nonblocking(true).unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let received = Arc::clone(&requests);
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = Arc::clone(&stop);
        let thread = thread::spawn(move || {
            while !stopped.load(Ordering::Acquire) {
                let (mut stream, _) = match listener.accept() {
                    Ok(connection) => connection,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(1));
                        continue;
                    }
                    Err(error) => panic!("{error}"),
                };
                // macOS accepted sockets can inherit the listener's nonblocking
                // flag; request parsing must wait for bytes under its timeout.
                stream.set_nonblocking(false).unwrap();
                stream.set_read_timeout(Some(PATIENCE)).unwrap();
                let mut reader = BufReader::new(&mut stream);
                let mut headers = String::new();
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        break;
                    }
                    headers.push_str(&line);
                    if line == "\r\n" {
                        break;
                    }
                    assert!(headers.len() < 16_384);
                }
                let Some(path) = headers.split_whitespace().nth(1).map(str::to_owned) else {
                    continue;
                };
                let length = headers
                    .lines()
                    .find_map(|line| {
                        let (key, value) = line.split_once(':')?;
                        key.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap())
                    })
                    .unwrap();
                assert!(length < 1_048_576);
                let mut body = vec![0; length];
                if reader.read_exact(&mut body).is_err() {
                    continue;
                }
                let request = Request {
                    path,
                    headers,
                    body,
                };
                let response = reply(&request);
                received.lock().unwrap().push(request);
                pause(response.delay, &stopped);
                let mut headers = format!(
                    "HTTP/1.1 {} Test\r\nContent-Type: {}\r\nConnection: close\r\n",
                    response.status, response.content_type
                );
                if response.length {
                    headers.push_str(&format!("Content-Length: {}\r\n", response.body.len()));
                }
                headers.push_str("\r\n");
                let _ = stream.write_all(headers.as_bytes());
                pause(response.body_delay, &stopped);
                let _ = stream.write_all(&response.body);
            }
        });
        Self {
            endpoint,
            requests,
            stop,
            thread: Some(thread),
            _turn: turn,
        }
    }

    fn config(&self) -> OtlpLifecycleConfig {
        let mut config = OtlpLifecycleConfig::new(&self.endpoint, "test-token");
        // Tests about what is sent never wait for it to end. Those about the budget
        // set a short one.
        config.export_timeout = PATIENCE;
        config
    }

    fn exporter(&self) -> OtlpLifecycleExporter {
        OtlpLifecycleExporter::new(self.config()).unwrap()
    }

    fn requests(&self) -> Vec<Request> {
        self.requests.lock().unwrap().clone()
    }

    /// The requests, once there are so many: a client that gave up can be ahead of
    /// what is read here.
    fn requests_after(&self, count: usize) -> Vec<Request> {
        let began = Instant::now();
        while self.requests.lock().unwrap().len() < count {
            assert!(began.elapsed() < PATIENCE, "fewer than {count} requests");
            thread::sleep(Duration::from_millis(1));
        }
        self.requests()
    }

    fn spans(&self) -> Vec<opentelemetry_proto::tonic::trace::v1::Span> {
        self.requests()
            .into_iter()
            .filter(|r| r.path == "/v1/traces")
            .flat_map(|r| {
                trace::v1::ExportTraceServiceRequest::decode(r.body.as_slice())
                    .unwrap()
                    .resource_spans
            })
            .flat_map(|r| r.scope_spans)
            .flat_map(|s| s.spans)
            .collect()
    }

    fn logs(&self) -> Vec<opentelemetry_proto::tonic::logs::v1::LogRecord> {
        self.requests()
            .into_iter()
            .filter(|r| r.path == "/v1/logs")
            .flat_map(|r| {
                logs::v1::ExportLogsServiceRequest::decode(r.body.as_slice())
                    .unwrap()
                    .resource_logs
            })
            .flat_map(|r| r.scope_logs)
            .flat_map(|s| s.log_records)
            .collect()
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.thread.take().unwrap().join().unwrap();
    }
}

/// An exporter that has its HTTP client already. To build the first one takes long on a
/// busy machine, and a short budget is about the requests.
fn warm_exporter(config: OtlpLifecycleConfig) -> OtlpLifecycleExporter {
    let mut exporter = OtlpLifecycleExporter::new(config).unwrap();
    let mut nobody = exporter.config.clone();
    nobody.endpoint = "http://127.0.0.1:1".to_owned();
    let one = transport::Pending {
        logs: vec![Default::default()],
        ..Default::default()
    };
    let deadline = Instant::now() + PATIENCE;
    let refused = exporter.transport.flush(&nobody, one, deadline);
    assert!(refused.is_err());
    let forget = |stats: &mut OtlpExportStats| *stats = OtlpExportStats::default();
    exporter.transport.accounting.update(forget);
    exporter
}

fn attempt(app: &str, invocation: &str, worker: &str, number: u32) -> TaskAttemptContext {
    let worker = RunnerContext::new(
        RunnerId::from_string(worker),
        Arc::from(app),
        "PersistentTokioWorker",
    );
    let parent = TraceContextCarrier {
        traceparent: Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_owned()),
        tracestate: Some("vendor=value".to_owned()),
    };
    let mut context = TaskAttemptContext::new(
        Arc::<str>::from(app),
        TaskId::new("orders", "charge"),
        InvocationId::from_string(invocation),
        number,
        "default",
        None,
        None,
        WorkerTelemetryContext::from(&worker),
        parent,
    );
    context.execution_trace_context = allocate_execution_trace_context(&context.trace_context);
    context
}

fn task(event: TaskLifecycleEvent) -> LifecycleEvent {
    LifecycleEvent::Task(Box::new(event))
}
fn worker(event: WorkerLifecycleEvent) -> LifecycleEvent {
    LifecycleEvent::Worker(event)
}

fn pair(context: TaskAttemptContext) -> [LifecycleEvent; 2] {
    let start = TaskLifecycleEvent::started(context.clone());
    let mut end = TaskLifecycleEvent::succeeded(context, Duration::from_millis(5));
    end.event_time = start.event_time + chrono::Duration::milliseconds(5);
    [task(start), task(end)]
}

#[test]
fn execution_identity_parent_retry_links_and_log_correlation_are_exact() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut exporter = receiver.exporter();
    let first = attempt("orders", "invocation", "worker-1", 0);
    let mut retry = attempt("orders", "invocation", "worker-2", 1);
    retry.previous_attempt_trace_context = first.execution_trace_context.clone();
    let mut events = pair(first.clone());
    if let LifecycleEvent::Task(event) = &mut events[1] {
        event.kind = TaskLifecycleKind::Failed {
            error_type: "secret-raw-error".to_owned(),
            duration: Duration::from_millis(5),
        };
    }
    exporter.export(&events).unwrap();
    exporter
        .export(&[task(TaskLifecycleEvent::retry_scheduled(first.clone(), 1))])
        .unwrap();
    exporter.export(&pair(retry.clone())).unwrap();
    exporter.shutdown().unwrap();
    let spans = receiver.spans();
    assert_eq!(spans.len(), 2);
    let carrier_context = |carrier: &TraceContextCarrier| {
        extract_w3c_trace_context(carrier)
            .span()
            .span_context()
            .clone()
    };
    for (span, context) in spans.iter().zip([&first, &retry]) {
        assert_eq!(span.span_id, context_fn(context).span_id().to_bytes());
        assert_eq!(span.trace_id, context_fn(context).trace_id().to_bytes());
        assert_eq!(
            span.parent_span_id,
            carrier_context(&first.trace_context).span_id().to_bytes()
        );
        assert_eq!(span.kind, 5);
        assert!(span.end_time_unix_nano > span.start_time_unix_nano);
    }
    assert!(spans[0].links.is_empty());
    assert_eq!(spans[1].links.len(), 1);
    assert_eq!(spans[1].links[0].span_id, spans[0].span_id);
    assert_eq!(spans[1].links[0].trace_id, spans[0].trace_id);
    assert_eq!(spans[0].status.as_ref().unwrap().code, 2);
    assert_eq!(spans[1].status.as_ref().unwrap().code, 1);
    for log in receiver.logs() {
        assert_eq!(
            log.span_id,
            if log.event_name == "task.retry_scheduled"
                || log.attributes.iter().any(|a| a.key == "rustvello.attempt"
                    && a.value.as_ref().unwrap().value
                        == Some(
                            opentelemetry_proto::tonic::common::v1::any_value::Value::IntValue(0)
                        ))
            {
                spans[0].span_id.clone()
            } else {
                spans[1].span_id.clone()
            }
        );
    }
    for request in receiver.requests() {
        assert!(request
            .headers
            .to_lowercase()
            .contains("authorization: bearer test-token"));
        assert!(!request
            .body
            .windows(b"secret-raw-error".len())
            .any(|w| w == b"secret-raw-error"));
    }
    let stats = exporter.accounting().stats();
    assert_eq!(stats.traces.acknowledged, 2);
    assert_eq!(stats.logs.acknowledged, 5);
    assert_eq!(stats.metrics.acknowledged, 2);
}

fn context_fn(context: &TaskAttemptContext) -> SpanContext {
    extract_w3c_trace_context(&context.execution_trace_context)
        .span()
        .span_context()
        .clone()
}

#[test]
fn child_parent_is_the_emitted_execution_span() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut exporter = receiver.exporter();
    let parent = attempt("orders", "parent", "worker", 0);
    let mut child = attempt("orders", "child", "worker", 0);
    child.trace_context = parent.execution_trace_context.clone();
    child.execution_trace_context = allocate_execution_trace_context(&child.trace_context);
    exporter.export(&pair(parent)).unwrap();
    exporter.export(&pair(child)).unwrap();
    let spans = receiver.spans();
    assert_eq!(spans[1].parent_span_id, spans[0].span_id);
}

#[test]
fn unsampled_logs_keep_runtime_identity_without_exporting_spans() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut exporter = receiver.exporter();
    let mut context = attempt("orders", "unsampled", "worker", 0);
    context.trace_context.traceparent =
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00".to_owned());
    context.execution_trace_context = allocate_execution_trace_context(&context.trace_context);
    exporter.export(&pair(context.clone())).unwrap();
    assert!(receiver.spans().is_empty());
    assert_eq!(receiver.logs().len(), 2);
    for log in receiver.logs() {
        assert_eq!(log.flags, 0);
        assert_eq!(log.span_id, context_fn(&context).span_id().to_bytes());
    }
    assert_eq!(exporter.accounting().stats().unsampled_attempts, 1);
    assert_eq!(exporter.accounting().stats().metrics.acknowledged, 1);
}

#[test]
fn missing_start_emits_only_truthful_terminal_log() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut exporter = receiver.exporter();
    let events = pair(attempt("orders", "missing", "worker", 0));
    assert!(exporter
        .export(&events[1..])
        .unwrap_err()
        .contains("no observed start"));
    assert_eq!(receiver.logs()[0].event_name, "task.succeeded");
    assert!(receiver.spans().is_empty());
    assert_eq!(exporter.accounting().stats().incomplete_attempts, 1);
    assert_eq!(exporter.accounting().stats().metrics.attempted, 0);
}

#[test]
fn missing_runtime_identity_never_allocates_an_export_thread_span() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut exporter = receiver.exporter();
    let mut context = attempt("orders", "missing", "worker", 0);
    context.execution_trace_context = TraceContextCarrier::default();
    assert!(exporter.export(&pair(context)).is_err());
    assert!(receiver.spans().is_empty());
    assert_eq!(receiver.logs().len(), 2);
}

#[test]
fn duplicates_do_not_end_or_replace_an_open_span_or_recount_completion() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut exporter = receiver.exporter();
    let events = pair(attempt("orders", "duplicate", "worker", 0));
    exporter.export(&events[..1]).unwrap();
    assert!(exporter.export(&events[..1]).is_err());
    assert!(receiver.spans().is_empty());
    exporter.export(&events[1..]).unwrap();
    assert!(exporter.export(&events).is_err());
    assert_eq!(receiver.spans().len(), 1);
    assert_eq!(exporter.accounting().stats().metrics.acknowledged, 1);
    assert_eq!(exporter.accounting().stats().duplicate_events, 3);
}

#[test]
fn worker_stop_abandons_open_attempts_releases_capacity_and_never_completes_them() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut config = receiver.config();
    config.max_worker_resources = 1;
    let mut exporter = OtlpLifecycleExporter::new(config).unwrap();
    let context = attempt("orders", "abandoned", "worker", 0);
    let events = pair(context.clone());
    exporter.export(&events[..1]).unwrap();
    assert!(exporter
        .export(&[worker(WorkerLifecycleEvent::stopped(context.worker))])
        .is_err());
    assert_eq!(exporter.accounting().stats().incomplete_attempts, 1);
    assert!(exporter.open_attempts.is_empty());
    assert!(exporter.workers.is_empty());
    assert!(receiver.spans().is_empty());
    assert!(exporter.export(&events[1..]).is_err());
    exporter
        .export(&pair(attempt("orders", "next", "other-worker", 0)))
        .unwrap();
    assert_eq!(receiver.spans().len(), 1);
}

#[test]
fn shutdown_and_drop_account_incomplete_attempts_without_network_work() {
    let receiver = Receiver::new(|_| Reply::default());
    for explicit in [true, false] {
        let mut exporter = receiver.exporter();
        let accounting = exporter.accounting();
        exporter
            .export(&pair(attempt("orders", "unfinished", "worker", 0))[..1])
            .unwrap();
        let requests = receiver.requests().len();
        if explicit {
            assert!(exporter.shutdown().is_err());
            exporter.shutdown().unwrap();
            assert!(exporter.export(&[]).is_err());
        }
        drop(exporter);
        assert_eq!(accounting.stats().incomplete_attempts, 1);
        assert_eq!(receiver.requests().len(), requests);
        assert!(receiver.spans().is_empty());
    }
}

#[test]
fn app_qualified_keys_isolate_equal_worker_and_attempt_names() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut exporter = receiver.exporter();
    let a = pair(attempt("app:a", "same", "worker", 0));
    let b = pair(attempt("app:b", "same", "worker", 0));
    exporter.export(&[a[0].clone(), b[0].clone()]).unwrap();
    assert_eq!(exporter.workers.len(), 2);
    assert_eq!(exporter.open_attempts.len(), 2);
    exporter.export(&[a[1].clone(), b[1].clone()]).unwrap();
    assert_eq!(receiver.spans().len(), 2);
    assert_ne!(
        worker_key(&attempt("a:b", "inv", "c", 0).worker),
        worker_key(&attempt("a", "inv", "b:c", 0).worker)
    );
    assert_ne!(
        attempt_key(&attempt("a:b", "c", "w", 0)),
        attempt_key(&attempt("a", "b:c", "w", 0))
    );
}

#[test]
fn open_and_recent_history_bounds_hold_without_eviction_completion() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut config = receiver.config();
    config.max_open_attempts = 1;
    let mut exporter = OtlpLifecycleExporter::new(config).unwrap();
    let a = pair(attempt("orders", "a", "worker", 0));
    let b = pair(attempt("orders", "b", "worker", 0));
    exporter.export(&a[..1]).unwrap();
    assert!(exporter.export(&b[..1]).is_err());
    assert_eq!(exporter.open_attempts.len(), 1);
    assert!(receiver.spans().is_empty());
    exporter.export(&a[1..]).unwrap();
    assert!(exporter.export(&b[1..]).is_err());
    assert_eq!(receiver.spans().len(), 1);
    for index in 0..5 {
        exporter
            .export(&pair(attempt(
                "orders",
                &format!("next-{index}"),
                "worker",
                0,
            )))
            .unwrap();
        assert!(exporter.closed_attempts.len() <= 1);
        assert!(exporter.closed_order.len() <= 1);
    }
}

#[test]
fn resource_overflow_and_invalid_event_do_not_skip_later_batch_events() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut config = receiver.config();
    config.max_worker_resources = 1;
    let mut exporter = OtlpLifecycleExporter::new(config).unwrap();
    let context = attempt("orders", "valid", "worker", 0);
    exporter
        .export(&[task(TaskLifecycleEvent::submitted(context.clone()))])
        .unwrap();
    let other = attempt("orders", "other", "other-worker", 0);
    let mut invalid = context.clone();
    invalid.context_version = 99;
    assert!(exporter
        .export(&[
            task(TaskLifecycleEvent::submitted(other)),
            task(TaskLifecycleEvent::submitted(invalid)),
            task(TaskLifecycleEvent::submitted(context)),
        ])
        .is_err());
    assert_eq!(receiver.logs().len(), 2);
    assert_eq!(exporter.workers.len(), 1);
    assert_eq!(exporter.accounting().stats().failed_events, 2);
}

#[test]
fn mismatched_terminal_and_invalid_timestamp_leave_start_intact() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut exporter = receiver.exporter();
    let events = pair(attempt("orders", "inv", "worker", 0));
    exporter.export(&events[..1]).unwrap();
    let mut wrong = events[1].clone();
    if let LifecycleEvent::Task(event) = &mut wrong {
        event.context.worker.runner_id = RunnerId::from_string("wrong");
    }
    assert!(exporter.export(&[wrong]).is_err());
    let mut wrong = events[1].clone();
    if let LifecycleEvent::Task(event) = &mut wrong {
        event.event_time = chrono::DateTime::from_timestamp(-1, 0).unwrap();
    }
    assert!(exporter.export(&[wrong]).is_err());
    assert!(receiver.spans().is_empty());
    assert_eq!(exporter.open_attempts.len(), 1);
    exporter.export(&events[1..]).unwrap();
    assert_eq!(receiver.spans().len(), 1);
}

#[test]
fn every_signal_accounts_for_401_503_malformed_and_partial_rejection() {
    for failure in 0..4 {
        let receiver = Receiver::new(move |_| match failure {
            0 => Reply {
                status: 401,
                ..Reply::default()
            },
            1 => Reply {
                status: 503,
                ..Reply::default()
            },
            2 => Reply {
                body: vec![0xff],
                ..Reply::default()
            },
            _ => Reply {
                body: vec![0x0a, 0x02, 0x08, 0x01],
                ..Reply::default()
            },
        });
        let mut exporter = receiver.exporter();
        assert!(exporter
            .export(&pair(attempt("orders", "inv", "worker", 0)))
            .is_err());
        let stats = exporter.accounting().stats();
        for (signal, count) in [(stats.logs, 2), (stats.traces, 1), (stats.metrics, 1)] {
            assert_eq!(signal.attempted, count);
            assert_eq!(
                signal.acknowledged,
                if failure == 3 { count - 1 } else { 0 }
            );
            assert_eq!(signal.rejected, if failure == 3 { 1 } else { 0 });
            assert_eq!(signal.failed, if failure == 3 { 0 } else { count });
        }
        exporter.shutdown().unwrap();
        assert_eq!(receiver.requests().len(), 3, "no request may be retried");
    }
}

#[test]
fn one_signal_failure_does_not_prevent_other_signals_from_exporting() {
    for failed in ["/v1/logs", "/v1/traces", "/v1/metrics"] {
        let receiver = Receiver::new(move |request| Reply {
            status: if request.path == failed { 503 } else { 200 },
            ..Reply::default()
        });
        let mut exporter = receiver.exporter();
        assert!(exporter
            .export(&pair(attempt("orders", "inv", "worker", 0)))
            .is_err());
        let stats = exporter.accounting().stats();
        for (path, signal) in [
            ("/v1/logs", stats.logs),
            ("/v1/traces", stats.traces),
            ("/v1/metrics", stats.metrics),
        ] {
            assert_eq!(
                signal.attempted,
                signal.acknowledged + signal.failed + signal.rejected
            );
            if path == failed {
                assert_eq!(signal.failed, signal.attempted);
            } else {
                assert_eq!(signal.acknowledged, signal.attempted);
            }
        }
    }
}

#[test]
fn partial_warning_is_not_loss_and_receiver_error_text_is_not_exposed() {
    let body = trace::v1::ExportTraceServiceResponse {
        partial_success: Some(trace::v1::ExportTracePartialSuccess {
            rejected_spans: 0,
            error_message: "private receiver warning".to_owned(),
        }),
    }
    .encode_to_vec();
    let receiver = Receiver::new(move |_| Reply {
        body: body.clone(),
        ..Reply::default()
    });
    let mut exporter = receiver.exporter();
    exporter
        .export(&pair(attempt("orders", "inv", "worker", 0)))
        .unwrap();
    assert_eq!(exporter.accounting().stats().response_warnings, 3);
    assert_eq!(exporter.accounting().stats().logs.acknowledged, 2);
}

#[test]
fn malformed_rejection_counts_and_response_bounds_are_visible_failures() {
    for fault in 0..6 {
        let receiver = Receiver::new(move |_| match fault {
            0 => Reply {
                body: vec![0x0a, 0x02, 0x08, 0x02],
                ..Reply::default()
            },
            1 => Reply {
                body: trace::v1::ExportTraceServiceResponse {
                    partial_success: Some(trace::v1::ExportTracePartialSuccess {
                        rejected_spans: -1,
                        error_message: String::new(),
                    }),
                }
                .encode_to_vec(),
                ..Reply::default()
            },
            2 => Reply {
                body: vec![0; 65_537],
                ..Reply::default()
            },
            3 => Reply {
                body: vec![0; 65_537],
                length: false,
                ..Reply::default()
            },
            4 => Reply {
                content_type: "text/html",
                ..Reply::default()
            },
            _ => Reply {
                status: 302,
                ..Reply::default()
            },
        });
        let mut exporter = receiver.exporter();
        assert!(exporter
            .export(&[task(TaskLifecycleEvent::submitted(attempt(
                "orders", "inv", "worker", 0
            )))])
            .is_err());
        assert_eq!(exporter.accounting().stats().logs.failed, 1);
        assert_eq!(exporter.accounting().stats().logs.acknowledged, 0);
        assert_eq!(receiver.requests().len(), 1);
    }
}

#[test]
fn real_http_failure_reaches_outer_emitter_accounting() {
    for failure in [401, 503, 200] {
        let receiver = Receiver::new(move |_| Reply {
            status: failure,
            body: if failure == 200 {
                vec![0x0a, 0x02, 0x08, 0x01]
            } else {
                Vec::new()
            },
            ..Reply::default()
        });
        let exporter = receiver.exporter();
        let accounting = exporter.accounting();
        let emitter = BoundedAsyncEmitter::new(AsyncExportConfig::default(), exporter);
        emitter.on_task_lifecycle(&TaskLifecycleEvent::submitted(attempt(
            "orders", "inv", "worker", 0,
        )));
        let stats = emitter.flush(PATIENCE).unwrap();
        assert_eq!(stats.accepted, 1);
        assert_eq!(stats.exported, 0);
        assert_eq!(stats.export_failed, 1);
        assert_eq!(accounting.stats().logs.acknowledged, 0);
        emitter.shutdown(PATIENCE).unwrap();
    }
}

#[test]
fn real_timeout_overflow_and_shutdown_keep_task_path_bounded() {
    let receiver = Receiver::alone(|_| Reply {
        delay: SILENCE,
        ..Reply::default()
    });
    let mut config = receiver.config();
    config.export_timeout = SHORT_BUDGET;
    let exporter = warm_exporter(config);
    let accounting = exporter.accounting();
    let emitter = BoundedAsyncEmitter::new(
        AsyncExportConfig {
            queue_capacity: 2,
            max_batch_size: 1,
            scheduled_delay: Duration::from_millis(1),
            ..AsyncExportConfig::default()
        },
        exporter,
    );
    let event = TaskLifecycleEvent::submitted(attempt("orders", "inv", "worker", 0));
    emitter.on_task_lifecycle(&event);
    receiver.requests_after(1);
    // The exporter waits for its answer now, and nobody else does: with room for two,
    // a task that waited for a place would wait for thirty exports.
    let start = Instant::now();
    for _ in 0..32 {
        emitter.on_task_lifecycle(&event);
    }
    assert!(start.elapsed() < 10 * SHORT_BUDGET);
    assert!(emitter.stats().dropped > 0);
    assert!(emitter.flush(Duration::from_millis(5)).is_err());
    // It gives up, although the exports that wait have not ended.
    assert!(emitter.shutdown(Duration::from_millis(5)).is_err());
    emitter.on_task_lifecycle(&event);
    assert_eq!(emitter.stats().rejected_after_shutdown, 1);
    let stats = emitter.shutdown(PATIENCE).unwrap();
    assert_eq!(stats.exported, 0);
    assert_eq!(stats.export_failed, stats.accepted);
    assert_eq!(accounting.stats().logs.failed, stats.accepted);
}

#[test]
fn the_slots_of_a_process_share_a_metric_series_whose_intervals_do_not_overlap() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut exporter = receiver.exporter();
    let first = pair(attempt("orders", "first", "slot-1", 0));
    let second = pair(attempt("orders", "second", "slot-2", 0));
    exporter
        .export(&[first[0].clone(), second[0].clone()])
        .unwrap();
    exporter.export(&first[1..]).unwrap();
    exporter.export(&second[1..]).unwrap();
    exporter.shutdown().unwrap();
    let requests: Vec<_> = receiver
        .requests()
        .into_iter()
        .filter(|r| r.path == "/v1/metrics")
        .collect();
    assert_eq!(requests.len(), 2);
    let mut prior = 0;
    for request in requests {
        let request =
            metrics::v1::ExportMetricsServiceRequest::decode(request.body.as_slice()).unwrap();
        let resource = request.resource_metrics[0].resource.as_ref().unwrap();
        let keys: HashSet<_> = resource.attributes.iter().map(|a| a.key.as_str()).collect();
        let about = [
            "service.name",
            "service.namespace",
            "rustvello.app.id",
            "host.name",
        ];
        assert_eq!(keys, HashSet::from(about));
        let metric = &request.resource_metrics[0].scope_metrics[0].metrics[0];
        let Some(metric::Data::Sum(sum)) = &metric.data else {
            panic!("expected sum")
        };
        assert_eq!(sum.aggregation_temporality, 1);
        assert!(sum.is_monotonic);
        let point = &sum.data_points[0];
        assert!(point.start_time_unix_nano >= prior);
        assert!(point.time_unix_nano > point.start_time_unix_nano);
        prior = point.time_unix_nano;
        let keys: HashSet<_> = point
            .attributes
            .iter()
            .map(|attribute| attribute.key.as_str())
            .collect();
        assert_eq!(
            keys,
            HashSet::from(["rustvello.task.id", "rustvello.queue", "outcome"])
        );
    }
}

#[test]
fn rate_limit_waits_are_counted_and_measured_by_task_only() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut exporter = receiver.exporter();
    let context = attempt("orders", "limited", "worker", 0);
    let (worker, task) = (context.worker, context.task_id);
    let waited = Duration::from_secs(15);
    exporter
        .export(&[
            LifecycleEvent::RateLimit(Box::new(RateLimitEvent::delayed(
                worker.clone(),
                task.clone(),
            ))),
            LifecycleEvent::RateLimit(Box::new(RateLimitEvent::started(
                worker,
                task.clone(),
                waited,
            ))),
        ])
        .unwrap();
    let stats = exporter.export_stats();
    assert_eq!((stats.metrics.acknowledged, stats.logs.attempted), (2, 0));

    let requests = receiver.requests();
    assert_eq!(requests.len(), 1);
    let request =
        metrics::v1::ExportMetricsServiceRequest::decode(requests[0].body.as_slice()).unwrap();
    let metrics: Vec<_> = request
        .resource_metrics
        .iter()
        .map(|resource| &resource.scope_metrics[0].metrics[0])
        .collect();
    let names: Vec<_> = metrics.iter().map(|metric| metric.name.as_str()).collect();
    assert_eq!(names, [RATE_LIMIT_DELAYED_METRIC, RATE_LIMIT_WAIT_METRIC]);

    let Some(metric::Data::Sum(delayed)) = &metrics[0].data else {
        panic!("expected a counter")
    };
    assert!(delayed.is_monotonic);
    let Some(metric::Data::Histogram(wait)) = &metrics[1].data else {
        panic!("expected a histogram")
    };
    assert_eq!(metrics[1].unit, "s");
    let point = &wait.data_points[0];
    assert_eq!((point.count, point.sum), (1, Some(15.0)));
    assert_eq!(point.bucket_counts.len(), point.explicit_bounds.len() + 1);
    let bucket = point.bucket_counts.iter().position(|count| *count == 1);
    assert_eq!(
        point.explicit_bounds[bucket.unwrap()],
        15.0,
        "the bound is inclusive"
    );
    assert!(point.start_time_unix_nano >= delayed.data_points[0].time_unix_nano);
    for attributes in [&delayed.data_points[0].attributes, &point.attributes] {
        let keys: Vec<_> = attributes.iter().map(|a| a.key.as_str()).collect();
        assert_eq!(keys, ["rustvello.task.id"]);
    }
}

#[test]
fn app_gauges_are_one_point_per_known_number_without_the_worker() {
    let mut gauges = AppGauges::new("shop");
    gauges.queues = vec![QueueGauges::new("default", 3), QueueGauges::new("mail", 0)];
    gauges.queues[0].oldest_waiting = Some(Duration::from_millis(1_500));
    gauges.running = Some(2);
    let receiver = Receiver::new(|_| Reply::default());
    let mut exporter = receiver.exporter();
    exporter
        .export(&[LifecycleEvent::Gauges(Box::new(gauges.clone()))])
        .unwrap();
    let stats = exporter.export_stats();
    assert_eq!((stats.metrics.acknowledged, stats.logs.attempted), (4, 0));

    let requests = receiver.requests();
    assert_eq!(requests.len(), 1);
    let request =
        metrics::v1::ExportMetricsServiceRequest::decode(requests[0].body.as_slice()).unwrap();
    let mut seen = Vec::new();
    for resource in &request.resource_metrics {
        let about = &resource.resource.as_ref().unwrap().attributes;
        let keys: HashSet<_> = about.iter().map(|a| a.key.as_str()).collect();
        assert_eq!(
            keys,
            HashSet::from(["service.name", "service.namespace", "rustvello.app.id"]),
            "the next worker continues the same series"
        );
        let metric = &resource.scope_metrics[0].metrics[0];
        let Some(metric::Data::Gauge(gauge)) = &metric.data else {
            panic!("expected a gauge")
        };
        let [point] = gauge.data_points.as_slice() else {
            panic!("expected one point")
        };
        let measured_at = gauges.measured_at.timestamp_nanos_opt().unwrap();
        assert_eq!(point.time_unix_nano, u64::try_from(measured_at).unwrap());
        let attributes: Vec<_> = point.attributes.iter().map(|a| a.key.as_str()).collect();
        let value = match point.value.unwrap() {
            number_data_point::Value::AsInt(value) => value as f64,
            number_data_point::Value::AsDouble(value) => value,
        };
        seen.push((
            metric.name.as_str(),
            metric.unit.as_str(),
            attributes,
            value,
        ));
    }
    let (app, queue) = ("rustvello.app.id", "rustvello.queue");
    assert_eq!(
        seen,
        [
            (QUEUE_WAITING_METRIC, "{run}", vec![app, queue], 3.0),
            (QUEUE_OLDEST_WAITING_METRIC, "s", vec![app, queue], 1.5),
            (QUEUE_WAITING_METRIC, "{run}", vec![app, queue], 0.0),
            (RUNS_RUNNING_METRIC, "{run}", vec![app], 2.0),
        ]
    );
}

#[test]
fn a_large_outer_batch_uses_only_three_requests_and_exact_partial_counts() {
    let receiver = Receiver::new(|_| Reply {
        body: vec![0x0a, 0x02, 0x08, 0x01],
        ..Reply::default()
    });
    let mut exporter = receiver.exporter();
    let events: Vec<_> = (0..32)
        .flat_map(|index| {
            pair(attempt(
                "orders",
                &format!("inv-{index}"),
                &format!("worker-{}", index % 2),
                0,
            ))
        })
        .collect();
    assert!(exporter.export(&events).is_err());
    assert_eq!(receiver.requests().len(), 3);
    let stats = exporter.export_stats();
    for (signal, count) in [(stats.logs, 64), (stats.traces, 32), (stats.metrics, 32)] {
        assert_eq!(signal.attempted, count);
        assert_eq!(signal.acknowledged, count - 1);
        assert_eq!(signal.rejected, 1);
        assert_eq!(signal.failed, 0);
        assert_eq!(signal.not_sent, 0);
    }
    exporter.shutdown().unwrap();
    assert_eq!(receiver.requests().len(), 3);
}

#[test]
fn shared_deadline_bounds_whole_batch_and_accounts_for_unsent_signals() {
    let receiver = Receiver::alone(|_| Reply {
        delay: SILENCE,
        ..Reply::default()
    });
    let mut config = receiver.config();
    config.export_timeout = SHORT_BUDGET;
    let mut exporter = warm_exporter(config);
    let events: Vec<_> = (0..32)
        .flat_map(|index| pair(attempt("orders", &format!("inv-{index}"), "worker", 0)))
        .collect();
    let start = Instant::now();
    assert!(exporter.export(&events).is_err());
    assert!(start.elapsed() < SILENCE, "it waited for the answer");
    // The first signal used up the budget of all three.
    let stats = exporter.export_stats();
    assert_eq!(stats.logs.attempted, 64);
    assert_eq!(stats.logs.failed, 64);
    assert_eq!(stats.traces.attempted, 0);
    assert_eq!(stats.traces.not_sent, 32);
    assert_eq!(stats.metrics.attempted, 0);
    assert_eq!(stats.metrics.not_sent, 32);
    assert_eq!(stats.unprocessed_events, 0);
    exporter.shutdown().unwrap();
    assert_eq!(receiver.requests_after(1).len(), 1);
}

#[test]
fn later_signal_uses_remaining_budget_instead_of_restarting_timeout() {
    // The logs take more than half of the budget and the traces get no answer. A timeout
    // of their own would end at `LOGS + BUDGET` at the earliest.
    const BUDGET: Duration = Duration::from_millis(1_000);
    const LOGS: Duration = Duration::from_millis(600);
    let receiver = Receiver::alone(|request| Reply {
        delay: if request.path == "/v1/logs" {
            LOGS
        } else {
            SILENCE
        },
        ..Reply::default()
    });
    let mut config = receiver.config();
    config.export_timeout = BUDGET;
    let mut exporter = warm_exporter(config);
    let start = Instant::now();
    assert!(exporter
        .export(&pair(attempt("orders", "inv", "worker", 0)))
        .is_err());
    assert!(start.elapsed() < LOGS + BUDGET);
    let stats = exporter.export_stats();
    assert_eq!(stats.logs.acknowledged, 2);
    assert_eq!(stats.traces.failed, 1);
    assert_eq!(stats.metrics.not_sent, 1);
    assert_eq!(receiver.requests_after(2).len(), 2);
}

#[test]
fn exhausted_mapping_budget_counts_events_without_claiming_network_loss() {
    let mut config = OtlpLifecycleConfig::new("http://127.0.0.1:1", "token");
    config.export_timeout = Duration::from_nanos(1);
    let mut exporter = OtlpLifecycleExporter::new(config).unwrap();
    let events = pair(attempt("orders", "inv", "worker", 0));
    assert!(exporter.export(&events).is_err());
    let stats = exporter.export_stats();
    assert_eq!(stats.unprocessed_events, 2);
    assert_eq!(stats.failed_events, 2);
    assert_eq!(stats.logs, SignalExportStats::default());
    assert_eq!(stats.traces, SignalExportStats::default());
    assert_eq!(stats.metrics, SignalExportStats::default());
    exporter.shutdown().unwrap();
}

#[test]
fn submitted_logs_use_submitter_parent_not_a_future_execution() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut exporter = receiver.exporter();
    let context = attempt("orders", "inv", "worker", 0);
    exporter
        .export(&[task(TaskLifecycleEvent::submitted(context.clone()))])
        .unwrap();
    let logs = receiver.logs();
    let parent = extract_w3c_trace_context(&context.trace_context)
        .span()
        .span_context()
        .clone();
    assert_eq!(logs[0].span_id, parent.span_id().to_bytes());
    assert!(receiver.spans().is_empty());
}

#[test]
fn invalid_retry_app_and_trace_identity_are_rejected_before_export() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut exporter = receiver.exporter();
    let context = attempt("orders", "inv", "worker", 0);
    assert!(exporter
        .export(&[task(TaskLifecycleEvent::retry_scheduled(
            context.clone(),
            0
        ))])
        .is_err());
    let mut wrong = context.clone();
    wrong.app_id = Arc::from("different-app");
    assert!(exporter.export(&pair(wrong)).is_err());
    let mut wrong = context.clone();
    wrong.execution_trace_context = context.trace_context.clone();
    assert!(exporter.export(&pair(wrong)).is_err());
    let mut wrong = context.clone();
    wrong.previous_attempt_trace_context = wrong.execution_trace_context.clone();
    assert!(exporter.export(&pair(wrong)).is_err());
    let mut wrong = context;
    wrong.execution_trace_context.traceparent = Some("invalid".to_owned());
    assert!(exporter.export(&pair(wrong)).is_err());
    assert!(receiver.requests().is_empty());
}

#[test]
fn worker_stop_only_abandons_attempts_in_its_app() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut exporter = receiver.exporter();
    let a = attempt("a", "same", "same", 0);
    let b = attempt("b", "same", "same", 0);
    let a_events = pair(a.clone());
    let b_events = pair(b);
    exporter
        .export(&[a_events[0].clone(), b_events[0].clone()])
        .unwrap();
    assert!(exporter
        .export(&[worker(WorkerLifecycleEvent::stopped(a.worker.clone()))])
        .is_err());
    // Repeated stop cannot recreate or finish the abandoned execution.
    exporter
        .export(&[worker(WorkerLifecycleEvent::stopped(a.worker))])
        .unwrap();
    assert_eq!(exporter.export_stats().incomplete_attempts, 1);
    exporter.export(&b_events[1..]).unwrap();
    assert_eq!(receiver.spans().len(), 1);
}

#[test]
fn response_body_timeout_is_unconfirmed_delivery_and_consumes_shared_budget() {
    let receiver = Receiver::alone(|_| Reply {
        body: vec![0x0a, 0x00],
        body_delay: SILENCE,
        ..Reply::default()
    });
    let mut config = receiver.config();
    config.export_timeout = SHORT_BUDGET;
    let mut exporter = warm_exporter(config);
    let start = Instant::now();
    let error = exporter
        .export(&pair(attempt("orders", "inv", "worker", 0)))
        .unwrap_err();
    assert!(error.contains("response read"));
    assert!(start.elapsed() < SILENCE, "it waited for the body");
    let stats = exporter.export_stats();
    assert_eq!(stats.logs.failed, 2);
    assert_eq!(stats.logs.acknowledged, 0);
    assert_eq!(stats.traces.not_sent, 1);
    assert_eq!(stats.metrics.not_sent, 1);
}

#[test]
fn worker_lifecycle_has_resource_facts_without_task_or_trace_fabrication() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut exporter = receiver.exporter();
    let context = attempt("orders", "unused", "worker", 0).worker;
    exporter
        .export(&[
            worker(WorkerLifecycleEvent::started(context.clone())),
            worker(WorkerLifecycleEvent::stopped(context)),
        ])
        .unwrap();
    assert_eq!(receiver.requests().len(), 1);
    let logs = receiver.logs();
    assert_eq!(logs.len(), 2);
    assert_eq!(logs[0].event_name, "worker.started");
    assert_eq!(logs[1].event_name, "worker.stopped");
    for log in logs {
        assert!(log.trace_id.is_empty());
        assert!(log.span_id.is_empty());
        let keys: HashSet<_> = log.attributes.iter().map(|a| a.key.as_str()).collect();
        assert_eq!(
            keys,
            HashSet::from(["telemetry.mapping.revision", "rustvello.event"])
        );
    }
    let request =
        logs::v1::ExportLogsServiceRequest::decode(receiver.requests()[0].body.as_slice()).unwrap();
    for resource in request.resource_logs {
        assert_eq!(
            resource.scope_logs[0].scope.as_ref().unwrap().name,
            INSTRUMENTATION_SCOPE
        );
        let attributes = resource.resource.unwrap().attributes;
        assert!(attributes.iter().any(|a| a.key == "rustvello.app.id"));
        assert!(attributes.iter().any(|a| a.key == "rustvello.worker.id"));
        assert!(attributes.iter().any(|a| a.key == "process.pid"));
    }
    assert!(exporter.workers.is_empty());
    assert!(receiver.spans().is_empty());
}

#[test]
fn request_byte_limit_defaults_to_receiver_cap_and_cannot_exceed_it() {
    let mut config = OtlpLifecycleConfig::new("http://127.0.0.1:1", "token");
    assert_eq!(config.max_request_bytes, 4 * 1024 * 1024);
    for invalid in [0, MAX_REQUEST_BYTES + 1, usize::MAX] {
        config.max_request_bytes = invalid;
        assert!(OtlpLifecycleExporter::new(config.clone()).is_err());
    }
    config.max_request_bytes = 1;
    assert!(OtlpLifecycleExporter::new(config).is_ok());
}

#[test]
fn oversized_task_and_worker_strings_reject_all_signal_bodies_without_network() {
    let receiver = Receiver::new(|_| Reply::default());
    for large_worker in [false, true] {
        let mut exporter = receiver.exporter();
        let mut context = attempt("orders", "inv", "worker", 0);
        let oversized = "x".repeat(MAX_REQUEST_BYTES);
        if large_worker {
            context.worker.hostname = oversized;
        } else {
            context.task_id = TaskId::new("orders", &oversized);
        }
        let error = exporter.export(&pair(context)).unwrap_err();
        assert!(error.contains("request body exceeds byte bound"));
        assert!(receiver.requests().is_empty());
        let stats = exporter.export_stats();
        for (signal, count) in [(stats.logs, 2), (stats.traces, 1), (stats.metrics, 1)] {
            assert_eq!(
                signal,
                SignalExportStats {
                    not_sent: count,
                    ..Default::default()
                }
            );
        }
        assert_eq!(stats.failed_events, 0);
        assert_eq!(stats.unprocessed_events, 0);
        assert_eq!(stats.incomplete_attempts, 0);
        assert!(exporter.open_attempts.is_empty());
        exporter.shutdown().unwrap();
    }
}

#[test]
fn configured_request_limit_accepts_exact_size_and_rejects_one_byte_less() {
    let receiver = Receiver::new(|_| Reply::default());
    let event = worker(WorkerLifecycleEvent::started(
        attempt("orders", "inv", "worker", 0).worker,
    ));
    receiver
        .exporter()
        .export(std::slice::from_ref(&event))
        .unwrap();
    let size = receiver.requests()[0].body.len();
    for (limit, accepted) in [(size, true), (size - 1, false)] {
        let mut config = receiver.config();
        config.max_request_bytes = limit;
        let mut exporter = OtlpLifecycleExporter::new(config).unwrap();
        assert_eq!(
            exporter.export(std::slice::from_ref(&event)).is_ok(),
            accepted
        );
        let stats = exporter.export_stats();
        assert_eq!(stats.logs.acknowledged, u64::from(accepted));
        assert_eq!(stats.logs.not_sent, u64::from(!accepted));
        assert_eq!(stats.logs.failed, 0);
        assert_eq!(stats.failed_events, 0);
    }
    assert_eq!(receiver.requests().len(), 2);
}

#[test]
fn oversized_batched_logs_do_not_suppress_smaller_trace_and_metric_requests() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut config = receiver.config();
    config.max_request_bytes = 4096;
    let mut exporter = OtlpLifecycleExporter::new(config).unwrap();
    let context = attempt("orders", "inv", "worker", 0);
    let mut events: Vec<_> = (0..16)
        .map(|_| task(TaskLifecycleEvent::submitted(context.clone())))
        .collect();
    events.extend(pair(context));
    assert!(exporter.export(&events).is_err());
    let stats = exporter.export_stats();
    assert_eq!(stats.logs.not_sent, 18);
    assert_eq!(stats.logs.attempted, 0);
    assert_eq!(stats.traces.acknowledged, 1);
    assert_eq!(stats.metrics.acknowledged, 1);
    assert_eq!(stats.failed_events, 0);
    assert_eq!(receiver.requests().len(), 2);
}

#[test]
fn worker_stop_cleans_up_after_oversized_body_and_counts_native_abandonment_separately() {
    let receiver = Receiver::new(|_| Reply::default());
    for incomplete in [false, true] {
        let mut config = receiver.config();
        config.max_request_bytes = 1;
        let mut exporter = OtlpLifecycleExporter::new(config).unwrap();
        let context = attempt("orders", "inv", "worker", 0);
        if incomplete {
            assert!(exporter.export(&pair(context.clone())[..1]).is_err());
            assert_eq!(exporter.export_stats().logs.not_sent, 1);
            assert_eq!(exporter.export_stats().failed_events, 0);
        }
        assert!(exporter
            .export(&[worker(WorkerLifecycleEvent::stopped(context.worker))])
            .is_err());
        assert!(exporter.workers.is_empty());
        assert!(exporter.open_attempts.is_empty());
        let stats = exporter.export_stats();
        assert_eq!(stats.logs.not_sent, 1 + u64::from(incomplete));
        assert_eq!(stats.logs.attempted, 0);
        assert_eq!(stats.logs.failed, 0);
        assert_eq!(stats.failed_events, u64::from(incomplete));
        assert_eq!(stats.incomplete_attempts, u64::from(incomplete));
        assert_eq!(stats.traces, SignalExportStats::default());
        assert_eq!(stats.metrics, SignalExportStats::default());
        exporter.shutdown().unwrap();
        assert_eq!(exporter.export_stats(), stats);
    }
    assert!(receiver.requests().is_empty());
}

#[test]
fn worker_stop_cleans_up_despite_malformed_response_and_accounts_both_failures() {
    let failed = Arc::new(AtomicBool::new(false));
    let fail_response = Arc::clone(&failed);
    let receiver = Receiver::new(move |_| Reply {
        body: if fail_response.load(Ordering::Acquire) {
            vec![0xff]
        } else {
            Vec::new()
        },
        ..Reply::default()
    });
    let mut exporter = receiver.exporter();
    let context = attempt("orders", "inv", "worker", 0);
    exporter.export(&pair(context.clone())[..1]).unwrap();
    failed.store(true, Ordering::Release);
    assert!(exporter
        .export(&[worker(WorkerLifecycleEvent::stopped(context.worker))])
        .is_err());
    assert!(exporter.workers.is_empty());
    assert!(exporter.open_attempts.is_empty());
    let stats = exporter.export_stats();
    assert_eq!(stats.logs.attempted, 2);
    assert_eq!(stats.logs.acknowledged, 1);
    assert_eq!(stats.logs.failed, 1);
    assert_eq!(stats.logs.not_sent, 0);
    assert_eq!(stats.failed_events, 1);
    assert_eq!(stats.incomplete_attempts, 1);
    assert!(receiver.spans().is_empty());
    exporter.shutdown().unwrap();
    assert_eq!(exporter.export_stats(), stats);
    assert_eq!(receiver.requests().len(), 2);
}

#[test]
fn oversized_request_failure_reaches_outer_emitter_without_network_loss_claim() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut config = receiver.config();
    config.max_request_bytes = 1;
    let exporter = OtlpLifecycleExporter::new(config).unwrap();
    let accounting = exporter.accounting();
    let emitter = BoundedAsyncEmitter::new(AsyncExportConfig::default(), exporter);
    emitter.on_task_lifecycle(&TaskLifecycleEvent::submitted(attempt(
        "orders", "inv", "worker", 0,
    )));
    let outer = emitter.shutdown(PATIENCE).unwrap();
    assert_eq!(outer.accepted, 1);
    assert_eq!(outer.export_failed, 1);
    assert_eq!(outer.exported, 0);
    let stats = accounting.stats();
    assert_eq!(stats.logs.not_sent, 1);
    assert_eq!(stats.logs.attempted, 0);
    assert_eq!(stats.logs.failed, 0);
    assert_eq!(stats.failed_events, 0);
    assert!(receiver.requests().is_empty());
}

fn workflow_identity(id: &str) -> WorkflowIdentity {
    WorkflowIdentity::root(
        InvocationId::from_string(id),
        TaskId::new("shop", "checkout"),
    )
}

fn workflow_event(event: WorkflowLifecycleEvent) -> LifecycleEvent {
    LifecycleEvent::Workflow(Box::new(event))
}

fn string_attribute(log: &opentelemetry_proto::tonic::logs::v1::LogRecord, key: &str) -> String {
    use opentelemetry_proto::tonic::common::v1::any_value::Value;
    log.attributes
        .iter()
        .find(|attribute| attribute.key == key)
        .and_then(|attribute| attribute.value.as_ref())
        .and_then(|value| match value.value.as_ref() {
            Some(Value::StringValue(text)) => Some(text.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("missing string attribute {key}"))
}

/// The OTel fixture for workflow runs: two events with an `eventName`, the
/// workflow type and id, and on finish the outcome.
#[test]
fn workflow_events_have_event_names_and_exact_attributes_for_every_outcome() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut exporter = receiver.exporter();
    let worker = attempt("shop", "unused", "worker", 0).worker;
    let mut events = Vec::new();
    for (id, outcome) in [
        ("run-ok", WorkflowOutcome::Succeeded),
        ("run-bad", WorkflowOutcome::Failed),
        ("run-stop", WorkflowOutcome::Cancelled),
    ] {
        events.push(workflow_event(WorkflowLifecycleEvent::started(
            worker.clone(),
            workflow_identity(id),
        )));
        events.push(workflow_event(WorkflowLifecycleEvent::finished(
            worker.clone(),
            workflow_identity(id),
            outcome,
        )));
    }
    exporter.export(&events).unwrap();

    let logs = receiver.logs();
    assert_eq!(logs.len(), 6);
    for (index, expected) in [
        ("run-ok", None),
        ("run-bad", Some("failed")),
        ("run-stop", Some("cancelled")),
    ]
    .into_iter()
    .enumerate()
    {
        let (id, failed_or_cancelled) = expected;
        let started = &logs[index * 2];
        let finished = &logs[index * 2 + 1];
        assert_eq!(started.event_name, "rustvello.workflow.started");
        assert_eq!(finished.event_name, "rustvello.workflow.finished");
        for log in [started, finished] {
            assert_eq!(string_attribute(log, "rustvello.workflow.id"), id);
            assert_eq!(
                string_attribute(log, "rustvello.workflow.type"),
                "rust::shop.checkout"
            );
            assert!(log.trace_id.is_empty() && log.span_id.is_empty());
        }
        let started_keys: HashSet<_> = started.attributes.iter().map(|a| a.key.as_str()).collect();
        assert_eq!(
            started_keys,
            HashSet::from([
                "telemetry.mapping.revision",
                "rustvello.workflow.id",
                "rustvello.workflow.type",
            ])
        );
        let finished_keys: HashSet<_> =
            finished.attributes.iter().map(|a| a.key.as_str()).collect();
        assert_eq!(
            finished_keys,
            HashSet::from([
                "telemetry.mapping.revision",
                "rustvello.workflow.id",
                "rustvello.workflow.type",
                "rustvello.workflow.outcome",
            ])
        );
        assert_eq!(
            string_attribute(finished, "rustvello.workflow.outcome"),
            failed_or_cancelled.unwrap_or("succeeded")
        );
    }
    assert!(receiver.spans().is_empty(), "workflow events are not spans");
}

#[test]
fn a_workflow_change_is_exported_once_even_if_observed_twice() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut exporter = receiver.exporter();
    let worker = attempt("shop", "unused", "worker", 0).worker;
    let started = workflow_event(WorkflowLifecycleEvent::started(
        worker.clone(),
        workflow_identity("run-1"),
    ));
    let finished = workflow_event(WorkflowLifecycleEvent::finished(
        worker.clone(),
        workflow_identity("run-1"),
        WorkflowOutcome::Succeeded,
    ));
    let other_app = attempt("other-shop", "unused", "worker", 0).worker;
    let same_id_other_app = workflow_event(WorkflowLifecycleEvent::finished(
        other_app,
        workflow_identity("run-1"),
        WorkflowOutcome::Succeeded,
    ));
    let error = exporter
        .export(&[
            started.clone(),
            started,
            finished.clone(),
            finished,
            same_id_other_app,
        ])
        .unwrap_err();
    assert!(error.contains("duplicate workflow lifecycle event"));
    let names: Vec<_> = receiver.logs().into_iter().map(|l| l.event_name).collect();
    assert_eq!(
        names,
        vec![
            "rustvello.workflow.started",
            "rustvello.workflow.finished",
            "rustvello.workflow.finished"
        ],
        "two duplicates dropped; the same id in another app is another run"
    );
    assert_eq!(exporter.export_stats().duplicate_events, 2);
}

#[test]
fn task_logs_do_not_change_and_a_plain_task_has_no_workflow_event() {
    let receiver = Receiver::new(|_| Reply::default());
    let mut exporter = receiver.exporter();
    let plain = attempt("shop", "plain-1", "worker", 0);
    let mut in_workflow = attempt("shop", "run-1", "worker", 0);
    in_workflow.workflow = Some(workflow_identity("run-1"));
    let mut events = Vec::new();
    events.extend(pair(plain));
    events.extend(pair(in_workflow.clone()));
    events.push(workflow_event(WorkflowLifecycleEvent::finished(
        in_workflow.worker.clone(),
        workflow_identity("run-1"),
        WorkflowOutcome::Succeeded,
    )));
    exporter.export(&events).unwrap();

    let logs = receiver.logs();
    let names: Vec<_> = logs.iter().map(|l| l.event_name.as_str()).collect();
    assert_eq!(
        names,
        vec![
            "task.started",
            "task.succeeded",
            "task.started",
            "task.succeeded",
            "rustvello.workflow.finished"
        ]
    );
    for log in &logs[..4] {
        assert_eq!(string_attribute(log, "rustvello.event"), log.event_name);
    }
    assert!(logs[..2].iter().all(|log| log
        .attributes
        .iter()
        .all(|a| !a.key.starts_with("rustvello.workflow"))));
    assert_eq!(string_attribute(&logs[2], "rustvello.workflow.id"), "run-1");
    assert!(logs[4]
        .attributes
        .iter()
        .all(|a| a.key != "rustvello.event" && a.key != "rustvello.task.id"));
    assert_eq!(receiver.spans().len(), 2, "one span per task attempt");
}
