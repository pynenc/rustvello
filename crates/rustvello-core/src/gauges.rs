//! The state of the queues and the workers in a few numbers, to watch and to scale on.
//!
//! [`measure_app_gauges`] asks the backends. The runners send the answer to the
//! exporters ([`EventEmitter::on_app_gauges`](crate::observability::EventEmitter::on_app_gauges)),
//! and the monitor shows it at `/metrics`. A number that a backend cannot tell
//! without reading every run is `None` and is left out: it is never a false zero.

use std::time::Duration;

use chrono::{DateTime, Utc};
use rustvello_proto::config::AppConfig;

use crate::broker::Broker;
use crate::error::RustvelloResult;
use crate::observability::StoreSource;
use crate::orchestrator::InvocationControlBackend;
use crate::store_story::{Footing, Risk};

/// Gauge of the runs a worker could take now. Attributes: `rustvello.app.id` and
/// `rustvello.queue`.
pub const QUEUE_WAITING_METRIC: &str = "rustvello.queue.waiting";

/// Gauge, in seconds, of how long the oldest of them waits. Same attributes.
pub const QUEUE_OLDEST_WAITING_METRIC: &str = "rustvello.queue.oldest_waiting.age";

/// Gauge of the runs that are running. Its only attribute is `rustvello.app.id`.
pub const RUNS_RUNNING_METRIC: &str = "rustvello.runs.running";

/// Gauge of the runners that are alive. Its only attribute is `rustvello.app.id`.
pub const ACTIVE_RUNNERS_METRIC: &str = "rustvello.runners.active";

/// Gauge of what the answers of a keeper stand on: 0 its disk, 1 its memory while
/// the disk catches up, 2 only its memory. Attribute of this and the next ones:
/// `rustvello.store.keeper`.
pub const STORE_FOOTING_METRIC: &str = "rustvello.store.footing";

/// Gauge, in bytes, of what only the memory of its machine has.
pub const STORE_REFUGE_METRIC: &str = "rustvello.store.refuge.bytes";

/// Gauge, in seconds, of the mean time to bring changes to the disk since the last
/// measurement. Missing when nothing was brought there.
pub const STORE_FLUSH_METRIC: &str = "rustvello.store.flush.duration";

/// Gauge of how near the store is to losing something: 0 not, 1 one more fault can
/// lose something or stop it, 2 something is lost or on one machine's memory only.
pub const STORE_RISK_METRIC: &str = "rustvello.store.risk";

/// One keeper of a store that looks after itself, at the moment of a measurement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreGauges {
    pub source: StoreSource,
    pub measured_at: DateTime<Utc>,
    pub footing: Footing,
    pub risk: Risk,
    pub refuge_bytes: u64,
    /// The mean time of a flush since the last measurement.
    pub flush: Option<Duration>,
}

/// The value of [`STORE_FOOTING_METRIC`]; `None`: the keeper holds nothing.
pub fn footing_level(footing: Footing) -> Option<u8> {
    match footing {
        Footing::Disk => Some(0),
        Footing::CatchingUp => Some(1),
        Footing::Memory => Some(2),
        Footing::Nothing => None,
    }
}

/// The value of [`STORE_RISK_METRIC`].
pub fn risk_level(risk: Risk) -> u8 {
    match risk {
        Risk::None => 0,
        Risk::Watch => 1,
        Risk::High => 2,
    }
}

/// One queue at the moment of a measurement.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct QueueGauges {
    pub queue: String,
    /// Runs a worker could take now. Those that wait for a retry delay or in the line
    /// of a rate limit are not among them, except the few called for the next start.
    pub waiting: usize,
    /// How long the oldest of them waits, zero without one.
    pub oldest_waiting: Option<Duration>,
}

impl QueueGauges {
    pub fn new(queue: impl Into<String>, waiting: usize) -> Self {
        Self {
            queue: queue.into(),
            waiting,
            oldest_waiting: None,
        }
    }
}

/// One application at the moment of a measurement.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct AppGauges {
    pub app_id: String,
    pub measured_at: DateTime<Utc>,
    /// The declared queues, in the order of the configuration.
    pub queues: Vec<QueueGauges>,
    /// Runs in the status `Running`.
    pub running: Option<usize>,
    /// Runners with a recent heartbeat, not the workers inside them. One that
    /// stops in order says goodbye and is not counted from then on; one that was
    /// killed counts until `runner_dead_after_seconds` are over.
    pub active_runners: Option<usize>,
}

impl AppGauges {
    /// Without any number yet, measured now.
    pub fn new(app_id: impl Into<String>) -> Self {
        Self {
            app_id: app_id.into(),
            measured_at: Utc::now(),
            queues: Vec::new(),
            running: None,
            active_runners: None,
        }
    }
}

/// Ask the backends for the numbers of one application: at most two short
/// questions for each declared queue, and two more.
///
/// The number of waiting runs is the one of `/api/queues`. Most databases count
/// the entries of the queue for it, so a caller does not ask in every moment.
pub async fn measure_app_gauges(
    app_id: &str,
    config: &AppConfig,
    broker: &dyn Broker,
    orchestrator: &dyn InvocationControlBackend,
) -> RustvelloResult<AppGauges> {
    let mut gauges = AppGauges::new(app_id);
    for queue in &config.broker_queues {
        let waiting = broker
            .count_invocations_in_queues(std::slice::from_ref(queue), None)
            .await?;
        let mut measured = QueueGauges::new(queue, waiting);
        measured.oldest_waiting = broker.oldest_waiting(queue).await?;
        gauges.queues.push(measured);
    }
    gauges.running = orchestrator.count_running().await?;
    gauges.active_runners = orchestrator
        .count_active_runners(config.runner_dead_after_seconds)
        .await?;
    Ok(gauges)
}
