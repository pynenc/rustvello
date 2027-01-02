//! The application of the comparison: everything a call names, made from a number
//! alone, so that both backends get the same and a shorter list of calls still
//! means the same.

use std::collections::BTreeMap;
use std::time::Duration;

use chrono::{DateTime, Utc};
use rustvello_core::error::TaskError;
use rustvello_core::orchestrator::ParkedInvocation;
use rustvello_core::publication::{PublicationRoute, SubmissionPublication};
use rustvello_core::rate::{RateKey, RateRequest};
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_core::trigger::{NotedReport, ReportNote};
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{ExecutorKind, InvocationId, RunnerId, TaskId, TaskLanguage};
use rustvello_proto::invocation::{InvocationDTO, TraceContextCarrier, WorkflowIdentity};
use rustvello_proto::join::{JoinFailurePolicy, JoinId, JoinRecord, JoinStep};
use rustvello_proto::payload::{digest_of, Codec, Payload, PayloadRef};
use rustvello_proto::rate::RatePolicy;
use rustvello_proto::status::InvocationStatus;
use rustvello_proto::trigger::{
    CompositeCondition, CompositeLogic, ConditionContext, CronCondition, EventCondition,
    EventContext, EventRecord, ExceptionCondition, ExceptionContext, ResultCondition,
    ResultContext, StatusCondition, StatusContext, TriggerCondition, TriggerDefinitionDTO,
    TriggerLogic, TriggerRunId, TriggerRunParticipant, TriggerRunRecord, ValidCondition,
};
use serde_json::json;

pub const RUNS: usize = 24;
pub const RUNNERS: usize = 3;
pub const JOINS: usize = 6;
pub const CONDITIONS: usize = 8;
pub const TRIGGERS: usize = 5;
pub const VALIDS: usize = 10;
pub const EVENTS: usize = 6;
pub const TRIGGER_RUNS: usize = 6;
pub const NOTES: usize = 5;
pub const PAYLOADS: usize = 6;
pub const QUEUES: [&str; 3] = ["default", "critical", "slow"];
pub const RATE_KEYS: usize = 2;
/// What one worker at a time does for all.
pub const SERVICES: [&str; 2] = ["recovery", "triggers"];

/// Its runs are limited by the argument `customer`.
pub const LIMITED: usize = 1;
/// Its runs have a rate limit.
pub const RATED: usize = 2;
pub const TASKS: usize = 4;

/// Runs that were never submitted.
pub const STRANGER: usize = RUNS;

pub fn task(n: usize) -> TaskId {
    match n {
        0 => TaskId::new("shop.mail", "send"),
        LIMITED => TaskId::new("shop.pay", "charge"),
        RATED => TaskId::new("shop.api", "fetch"),
        _ => TaskId::for_language(TaskLanguage::Python, "shop.report", "build"),
    }
}

pub fn task_of(run: usize) -> usize {
    [0, LIMITED, RATED, 3, LIMITED, RATED, 0, RATED][run % 8]
}

/// Most are uuids; a caller may also give an id of its own.
pub fn run(n: usize) -> InvocationId {
    if n % 6 == 5 {
        InvocationId::from_string(format!("run-{n:02}"))
    } else {
        InvocationId::from_key(&TaskId::new("shop", "run"), &n.to_string())
    }
}

pub fn run_no(id: &InvocationId) -> Option<usize> {
    (0..=STRANGER).find(|n| run(*n) == *id)
}

pub fn runner(n: usize) -> RunnerId {
    RunnerId::from_string(format!("worker-{n}"))
}

/// Times that the caller gives: long ago, and with microseconds, which come back
/// exactly.
pub fn day(n: usize) -> DateTime<Utc> {
    let seconds = 1_600_000_000 + i64::try_from(n).unwrap_or(0);
    DateTime::from_timestamp(seconds, 123_456_000).unwrap_or_default()
}

pub fn route(n: usize) -> PublicationRoute {
    PublicationRoute {
        queue: QUEUES[n % 4 % 3].to_owned(),
        priority: [0.0, 0.0, 5.0, -1.5, 5.0][n % 5],
    }
}

pub fn customer(n: usize) -> SerializedArguments {
    let mut arguments = SerializedArguments::new();
    arguments.insert("customer", format!("\"c{}\"", n % 2));
    arguments
}

/// What the concurrency limit of the run's task counts.
pub fn limited_by(run: usize) -> Option<SerializedArguments> {
    (task_of(run) == LIMITED).then(|| customer(run / 8))
}

/// Whether a worker needs a place or a turn before it may start the run.
pub fn has_limits(run: usize) -> bool {
    matches!(task_of(run), LIMITED | RATED)
}

pub fn rate_key(n: usize) -> RateKey {
    RateKey::new(task(RATED), format!("k{}", n % RATE_KEYS))
}

pub fn policy(n: usize) -> RatePolicy {
    let (limit, burst) = [("2/h", 2), ("1/h", 1)][n % 2];
    RatePolicy::new(limit.parse().unwrap(), Some(burst)).unwrap()
}

pub fn rate(run: usize) -> Option<RateRequest> {
    (task_of(run) == RATED).then(|| {
        let key = run / 8;
        let label = format!("{{customer: {key}}}");
        RateRequest::new(rate_key(key), label, policy(0), route(run))
    })
}

pub fn text(n: usize) -> String {
    match n % 6 {
        0 => "1".to_owned(),
        1 => "null".to_owned(),
        2 => format!("\"{}\"", "a".repeat(39)),
        3 => format!("\"{} {n}\"", "é".repeat(60)),
        4 => format!("[{}]", vec![n.to_string(); 900].join(",")),
        _ => format!("{{\"n\":{n}}}"),
    }
}

/// A value in its record, or the name of one in the payload store.
pub fn payload(n: usize) -> Payload {
    if n % 7 == 6 {
        Payload::Stored(stored(n % PAYLOADS).0)
    } else {
        Payload::Inline(text(n))
    }
}

pub fn stored(n: usize) -> (PayloadRef, Vec<u8>) {
    let size = [0, 1, 40, 5_000, 70_000, 1_200_000][n % PAYLOADS];
    let bytes: Vec<u8> = (0..size)
        .map(|at: usize| u8::try_from((at * 7 + n) % 251).unwrap_or(0))
        .collect();
    let meta = PayloadRef {
        digest: digest_of(&bytes),
        size: bytes.len() as u64,
        stored_size: bytes.len() as u64,
        codec: Codec::None,
    };
    (meta, bytes)
}

pub fn error(n: usize) -> TaskError {
    TaskError {
        error_type: ["Timeout", "ValueError"][n % 2].to_owned(),
        message: ["", "no answer after 3 s", "line one\nline two"][n % 3].to_owned(),
        traceback: (n % 2 == 1).then(|| "at line 1\n".repeat(n)),
    }
}

pub fn trace(n: usize) -> TraceContextCarrier {
    TraceContextCarrier {
        traceparent: Some(format!("00-{:032x}-{:016x}-01", n + 1, n + 1)),
        tracestate: None,
    }
}

/// How a submission differs from the first one of its run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum As {
    First,
    OtherQueue,
    OtherArguments,
    OtherParent,
    /// Refused whatever is stored.
    WrongCall,
    NoQueue,
}

fn arguments(n: usize) -> SerializedArguments {
    let mut arguments = limited_by(n).unwrap_or_default();
    // Some runs share their call.
    if !n.is_multiple_of(5) {
        arguments.insert("value", payload(n % 7));
    }
    arguments
}

pub fn submission(n: usize, how: As) -> SubmissionPublication {
    let id = run(n);
    let mut given = arguments(n);
    if how == As::OtherArguments {
        given.insert("other", "1");
    }
    let call = CallDTO::new(task(task_of(n)), given);
    // Every fourth run starts a workflow, and the next two belong to it.
    let root = n - n % 4;
    let workflow = match n % 4 {
        0 if n.is_multiple_of(8) => Some(WorkflowIdentity::root(id.clone(), call.task_id.clone())),
        0 => Some(WorkflowIdentity::sub_workflow(
            id.clone(),
            call.task_id.clone(),
            run(n - 4),
        )),
        3 => None,
        depth => Some(WorkflowIdentity::child(
            run(root),
            task(task_of(root)),
            run(root),
            u32::try_from(depth).unwrap_or(1),
        )),
    };
    let parent = match (how, n % 4) {
        (As::OtherParent, _) => Some(run(STRANGER)),
        (_, 1 | 2) => Some(run(root)),
        _ => None,
    };
    let mut invocation = match workflow {
        Some(workflow) => InvocationDTO::with_workflow(
            id,
            call.task_id.clone(),
            call.call_id.clone(),
            parent,
            workflow,
        ),
        None => {
            let mut plain = InvocationDTO::new(id, call.task_id.clone(), call.call_id.clone());
            plain.parent_invocation_id = parent;
            plain
        }
    };
    if n.is_multiple_of(3) {
        invocation = invocation.with_trace_context(trace(n));
    }
    if how == As::WrongCall {
        invocation.task_id = task((task_of(n) + 1) % TASKS);
    }
    let mut route = route(n);
    match how {
        As::OtherQueue => route.queue = "other".to_owned(),
        As::NoQueue => route.queue = String::new(),
        _ => {}
    }
    SubmissionPublication {
        workflow_root: n.is_multiple_of(4),
        invocation,
        call,
        runner_id: runner(n % RUNNERS),
        runner_context: (n % 4 == 1).then(|| context(n % RUNNERS, None)),
        cc_arguments: limited_by(n).filter(|_| n % 3 == 1),
        rate: rate(n).map(|mut rate| {
            rate.route = route.clone();
            rate
        }),
        route,
    }
}

pub fn context(n: usize, parent: Option<usize>) -> StoredRunnerContext {
    StoredRunnerContext {
        runner_cls: "Worker".to_owned(),
        runner_language: TaskLanguage::ALL[n % 2],
        executor_kind: ExecutorKind::default(),
        runner_id: runner(n).as_str().to_owned(),
        pid: 100 + u32::try_from(n).unwrap_or(0),
        hostname: "web-1".to_owned(),
        thread_id: 7,
        started_at: day(n),
        parent_runner_id: parent.map(|n| runner(n).as_str().to_owned()),
        parent_runner_cls: parent.map(|_| "Main".to_owned()),
    }
}

/// `at`: a higher number was parked later.
pub fn parked(n: usize, limit: u32, at: usize) -> ParkedInvocation {
    let route = route(n);
    let by = limited_by(n);
    let mut parked = ParkedInvocation::new(
        run(n),
        task(task_of(n)),
        by.as_ref(),
        limit,
        route.queue,
        route.priority,
    );
    parked.parked_at = day(at);
    parked
}

pub const DATA_KEYS: [&str; 3] = ["cart", "total", "signal:late"];
pub const SIGNALS: [&str; 2] = ["paid", "late"];

pub fn join_id(n: usize) -> JoinId {
    JoinId::from_string(run(100 + n).as_str())
}

fn join_step(n: usize) -> JoinStep {
    JoinStep {
        task_id: task(n % TASKS),
        kwargs: BTreeMap::from([("extra".to_owned(), payload(n))]),
        arg_name: "values".to_owned(),
        queue: route(n).queue,
        priority: route(n).priority,
        workflow_root: n.is_multiple_of(2),
        single_result: n % 2 == 1,
    }
}

/// Join `n` waits for the runs `n * 3` and the one or two after it, the last of
/// which the next join waits for too.
pub fn join(n: usize) -> JoinRecord {
    let members = (n * 3..=n * 3 + 1 + n % 3).map(run).collect();
    let policy = [JoinFailurePolicy::Fail, JoinFailurePolicy::Call][n % 2];
    let steps = (0..n % 3).map(join_step).collect();
    let mut join = JoinRecord::new(join_id(n), members, join_step(n), policy, steps);
    join.created_at = day(n);
    join
}

pub fn condition(n: usize) -> TriggerCondition {
    let filter = |key: &str, value: serde_json::Value| BTreeMap::from([(key.to_owned(), value)]);
    match n % CONDITIONS {
        0 => TriggerCondition::Status(StatusCondition {
            task_id: task(0),
            statuses: vec![InvocationStatus::Success],
            argument_filter: None,
        }),
        1 => TriggerCondition::Event(EventCondition {
            event_code: "paid".to_owned(),
            payload_filter: None,
        }),
        2 => TriggerCondition::Event(EventCondition {
            event_code: "paid".to_owned(),
            payload_filter: Some(filter("total", json!(10))),
        }),
        3 => TriggerCondition::Cron(CronCondition {
            cron_expression: "*/5 * * * *".to_owned(),
            min_interval_seconds: 60,
        }),
        4 => TriggerCondition::Result(ResultCondition {
            task_id: task(0),
            argument_filter: None,
            result_filter: Some(json!(1)),
        }),
        5 => TriggerCondition::Exception(ExceptionCondition {
            task_id: task(1),
            exception_types: vec!["Timeout".to_owned()],
            argument_filter: Some(filter("customer", json!("c0"))),
        }),
        6 => TriggerCondition::Composite(CompositeCondition {
            logic: CompositeLogic::And,
            children: vec![condition(0), condition(1)],
        }),
        _ => TriggerCondition::Cron(CronCondition {
            cron_expression: "0 3 * * *".to_owned(),
            min_interval_seconds: 3600,
        }),
    }
}

pub fn trigger(n: usize) -> TriggerDefinitionDTO {
    let condition_ids: Vec<_> = (n..=n + n % 3)
        .map(|n| condition(n).condition_id())
        .collect();
    let logic = [TriggerLogic::And, TriggerLogic::Or][n % 2];
    let task_id = task(n % TASKS);
    TriggerDefinitionDTO {
        trigger_id: TriggerDefinitionDTO::compute_trigger_id(&task_id, &condition_ids, logic),
        task_id,
        condition_ids,
        logic,
        argument_template: n.is_multiple_of(2).then(|| json!({ "n": n })),
        skip_if_running: n.is_multiple_of(3),
    }
}

fn condition_context(n: usize) -> ConditionContext {
    let arguments = BTreeMap::from([("value".to_owned(), payload(n))]);
    match n % 4 {
        0 => ConditionContext::Status(StatusContext {
            invocation_id: run(n),
            task_id: task(0),
            status: InvocationStatus::Success,
            arguments,
        }),
        1 => ConditionContext::Event(EventContext {
            event_id: format!("event-{n}"),
            event_code: "paid".to_owned(),
            payload: json!({ "total": n }),
        }),
        2 => ConditionContext::Result(ResultContext {
            invocation_id: run(n),
            task_id: task(0),
            result: payload(n),
            arguments,
        }),
        _ => ConditionContext::Exception(ExceptionContext {
            invocation_id: run(n),
            task_id: task(1),
            error_type: "Timeout".to_owned(),
            error_message: "late".to_owned(),
            arguments,
        }),
    }
}

pub fn valid(n: usize) -> ValidCondition {
    ValidCondition::new(condition(n).condition_id(), condition_context(n))
}

pub fn note(n: usize) -> ReportNote {
    ReportNote {
        note_id: format!("note-{n}"),
        invocation_id: run(n),
        runner_id: runner(0),
        status: InvocationStatus::Success,
        reports: vec![NotedReport {
            context: condition_context(n),
            condition_ids: vec![condition(n).condition_id()],
        }],
        // Two notes of one moment.
        noted_at: day(n / 2),
    }
}

pub fn event(n: usize) -> EventRecord {
    EventRecord {
        event_id: format!("event-{n}"),
        event_code: ["paid", "sent"][n % 2].to_owned(),
        payload: json!({ "total": n, "note": "x".repeat(n * 20) }),
        timestamp: day(n),
        matched_condition_ids: (0..n % 3).map(|n| condition(n).condition_id()).collect(),
        valid_condition_ids: vec![format!("valid-{n}")],
        triggered_invocation_ids: (0..n % 2).map(run).collect(),
        emitted_by_invocation_id: n.is_multiple_of(2).then(|| run(n % 3)),
        emitted_by_task_id: None,
        emitted_by_runner_id: Some(runner(0)),
    }
}

pub fn trigger_run_id(n: usize) -> TriggerRunId {
    format!("trigger-run-{n}").into()
}

/// `done`: its run was submitted.
pub fn trigger_run(n: usize, done: bool) -> TriggerRunRecord {
    let trigger = trigger(n % TRIGGERS);
    TriggerRunRecord {
        trigger_run_id: trigger_run_id(n),
        trigger_id: trigger.trigger_id,
        task_id: trigger.task_id,
        logic: trigger.logic,
        arguments: json!({ "n": n }),
        participants: vec![TriggerRunParticipant {
            context_type: "event".to_owned(),
            condition_id: condition(n).condition_id(),
            valid_condition_id: format!("valid-{n}"),
            event_id: n.is_multiple_of(2).then(|| format!("event-{}", n % 3)),
            source_invocation_id: (!n.is_multiple_of(3)).then(|| run(n % 3)),
            context_summary: "paid".to_owned(),
        }],
        claimed_at: day(n),
        executed_at: done.then(|| day(n + 1)),
        planned_invocation_id: (n % 5 != 4).then(|| run(50 + n)),
        triggered_invocation_id: done.then(|| run(50 + n)),
        atomic_service_run_id: None,
        atomic_service_runner_id: Some(runner(1)),
        skipped_reason: None,
    }
}

pub const HOUR: Duration = Duration::from_secs(3600);
