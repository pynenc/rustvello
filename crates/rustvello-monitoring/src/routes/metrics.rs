//! `/metrics`: the state of the queues and the workers in the text format that
//! Prometheus reads (a program that collects numbers over HTTP).
//!
//! It works without any worker, so an autoscaler can start the first one from it.

use std::str::FromStr;
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::header;
use axum::response::{IntoResponse, Response};
use axum::Router;
use chrono::{DateTime, Utc};
use croner::Cron;
use futures_util::future::join_all;
use rustvello_core::error::RustvelloResult;
use rustvello_core::gauges::{measure_app_gauges, AppGauges};
use rustvello_core::prometheus::{PrometheusText, CONTENT_TYPE};
use rustvello_core::trigger::{cron_slot_due, TriggerStore};
use rustvello_proto::trigger::TriggerCondition;

use crate::health::within;
use crate::state::AppState;
use crate::AppInstance;

/// A younger answer is given again, so that many readers cost no more than one. The
/// backends count the waiting runs one by one for it; Prometheus and autoscalers ask
/// every 15 to 60 s.
const FRESH: Duration = Duration::from_secs(15);

/// How long one application may take. Prometheus gives up after 10 s, and one that is
/// away must not hide the others.
const PATIENCE: Duration = Duration::from_secs(3);

/// Cron conditions looked at; with more of them the number of due ones is left out.
const MOST_CRON_CONDITIONS: usize = 500;

/// The last answer. Its lock is held while the backends are asked: readers that
/// come meanwhile wait for that answer instead of asking again.
pub(crate) type MetricsCache = tokio::sync::Mutex<Option<(Instant, String)>>;

pub fn router() -> Router<AppState> {
    Router::new().route("/metrics", axum::routing::get(metrics))
}

/// One application in the answer.
struct Measured {
    app_id: String,
    /// None: its backends did not answer.
    gauges: Option<AppGauges>,
    triggers_due: Option<usize>,
}

/// Every application of this monitor, whichever is shown in the pages. The answer is
/// 200 also when none of them answers: `rustvello_up` tells it, for each one.
async fn metrics(State(state): State<AppState>) -> Response {
    let mut cache = state.metrics_cache().lock().await;
    let fresh = cache.as_ref().filter(|(at, _)| at.elapsed() < FRESH);
    let text = if let Some((_, text)) = fresh {
        text.clone()
    } else {
        let text = render(&join_all(state.apps().map(measure)).await);
        *cache = Some((Instant::now(), text.clone()));
        text
    };
    drop(cache);
    ([(header::CONTENT_TYPE, CONTENT_TYPE)], text).into_response()
}

async fn measure(app: &AppInstance) -> Measured {
    let gauges = measure_app_gauges(
        &app.app_id,
        &app.config,
        app.broker.as_ref(),
        app.orchestrator.as_ref(),
    );
    let due = async {
        match &app.trigger_store {
            Some(store) => triggers_due(store.as_ref(), Utc::now()).await,
            None => Ok(None),
        }
    };
    let (gauges, due) = tokio::join!(within(PATIENCE, gauges), within(PATIENCE, due));
    for error in [gauges.as_ref().err(), due.as_ref().err()]
        .into_iter()
        .flatten()
    {
        tracing::warn!(app_id = %app.app_id, %error, "/metrics: a backend does not answer");
    }
    Measured {
        app_id: app.app_id.clone(),
        gauges: gauges.ok(),
        triggers_due: due.ok().flatten(),
    }
}

/// Cron conditions whose time has come and that no runner has started: the only sign
/// of work in an application whose runners were all stopped.
async fn triggers_due(
    store: &dyn TriggerStore,
    now: DateTime<Utc>,
) -> RustvelloResult<Option<usize>> {
    let conditions = store.get_cron_conditions().await?;
    if conditions.len() > MOST_CRON_CONDITIONS {
        return Ok(None);
    }
    let mut due = 0;
    for (id, condition) in &conditions {
        let TriggerCondition::Cron(cron) = condition else {
            continue;
        };
        // The runners report a schedule that nobody can read.
        let Ok(schedule) = Cron::from_str(&cron.cron_expression) else {
            continue;
        };
        let is_due = |last| matches!(cron_slot_due(&schedule, now, last), Ok(Some(_)));
        // Most schedules had no slot lately: no need to ask for their last start.
        if !is_due(None) {
            continue;
        }
        let last = store.get_last_cron_execution(id).await?;
        let pause = i64::try_from(cron.min_interval_seconds).unwrap_or(i64::MAX);
        if is_due(last) && last.is_none_or(|last| (now - last).num_seconds() >= pause) {
            due += 1;
        }
    }
    Ok(Some(due))
}

/// An application whose backends do not answer has `rustvello_up` 0 and no other
/// number of theirs.
fn render(apps: &[Measured]) -> String {
    let mut text = PrometheusText::new();
    app_gauge(
        &mut text,
        "rustvello_up",
        "Whether the backends of the application answered (1) or not (0).",
        apps.iter().map(|app| {
            let up = f64::from(u8::from(app.gauges.is_some()));
            (app.app_id.as_str(), Some(up))
        }),
    );

    let known = || apps.iter().filter_map(|app| app.gauges.as_ref());
    let queues = || {
        known().flat_map(|app| {
            app.queues
                .iter()
                .map(move |queue| (app.app_id.as_str(), queue))
        })
    };
    queue_gauge(
        &mut text,
        "rustvello_queue_waiting",
        "Runs in the queue that a worker could take now.",
        queues().map(|(app, queue)| (app, queue.queue.as_str(), Some(queue.waiting as f64))),
    );
    queue_gauge(
        &mut text,
        "rustvello_queue_oldest_waiting_age_seconds",
        "How long the oldest of the waiting runs waits.",
        queues().map(|(app, queue)| {
            let oldest = queue.oldest_waiting.map(|age| age.as_secs_f64());
            (app, queue.queue.as_str(), oldest)
        }),
    );
    app_gauge(
        &mut text,
        "rustvello_runs_running",
        "Runs that are running.",
        known().map(|app| (app.app_id.as_str(), app.running.map(|runs| runs as f64))),
    );
    app_gauge(
        &mut text,
        "rustvello_active_runners",
        "Runners with a recent heartbeat, not the workers inside them.",
        known().map(|app| {
            let runners = app.active_runners.map(|runners| runners as f64);
            (app.app_id.as_str(), runners)
        }),
    );
    app_gauge(
        &mut text,
        "rustvello_triggers_due",
        "Cron conditions whose time has come and that no runner has started.",
        apps.iter()
            .map(|app| (app.app_id.as_str(), app.triggers_due.map(|due| due as f64))),
    );
    text.finish()
}

/// One sample for each application that knows the number.
fn app_gauge<'a>(
    text: &mut PrometheusText,
    name: &str,
    help: &str,
    values: impl Iterator<Item = (&'a str, Option<f64>)>,
) {
    let known: Vec<_> = values
        .filter_map(|(app, value)| Some(([("app_id", app)], value?)))
        .collect();
    let samples: Vec<_> = known
        .iter()
        .map(|(labels, value)| (labels.as_slice(), *value))
        .collect();
    text.gauge(name, help, &samples);
}

/// One sample for each queue of which the number is known.
fn queue_gauge<'a>(
    text: &mut PrometheusText,
    name: &str,
    help: &str,
    values: impl Iterator<Item = (&'a str, &'a str, Option<f64>)>,
) {
    let known: Vec<_> = values
        .filter_map(|(app, queue, value)| Some(([("app_id", app), ("queue", queue)], value?)))
        .collect();
    let samples: Vec<_> = known
        .iter()
        .map(|(labels, value)| (labels.as_slice(), *value))
        .collect();
    text.gauge(name, help, &samples);
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustvello_core::gauges::QueueGauges;
    use rustvello_mem::trigger::MemTriggerStore;
    use rustvello_proto::trigger::CronCondition;

    #[tokio::test]
    async fn a_schedule_is_due_until_a_runner_starts_it() {
        let store = MemTriggerStore::new();
        // 10 s after a quarter past noon.
        let now = DateTime::from_timestamp(1_767_269_710, 0).unwrap();
        let mut ids = Vec::new();
        for schedule in ["* * * * *", "0 3 * * *", "nobody can read this"] {
            let condition = TriggerCondition::Cron(CronCondition {
                cron_expression: schedule.to_owned(),
                min_interval_seconds: 50,
            });
            ids.push(store.register_condition(&condition).await.unwrap());
        }
        assert_eq!(triggers_due(&store, now).await.unwrap(), Some(1));
        let started = store.store_cron_execution(&ids[0], now, None).await;
        assert!(started.unwrap());
        assert_eq!(triggers_due(&store, now).await.unwrap(), Some(0));
    }

    #[test]
    fn unknown_numbers_and_silent_applications_are_left_out() {
        let mut shop = AppGauges::new("shop");
        shop.queues = vec![QueueGauges::new("default", 3), QueueGauges::new("mail", 0)];
        shop.queues[0].oldest_waiting = Some(Duration::from_millis(2_500));
        shop.active_runners = Some(2);
        let apps = [
            Measured {
                app_id: "shop".to_owned(),
                gauges: Some(shop),
                triggers_due: Some(1),
            },
            Measured {
                app_id: "away".to_owned(),
                gauges: None,
                triggers_due: None,
            },
        ];
        let text = render(&apps);
        let samples: Vec<_> = text.lines().filter(|line| !line.starts_with('#')).collect();
        assert_eq!(
            samples,
            [
                "rustvello_up{app_id=\"shop\"} 1",
                "rustvello_up{app_id=\"away\"} 0",
                "rustvello_queue_waiting{app_id=\"shop\",queue=\"default\"} 3",
                "rustvello_queue_waiting{app_id=\"shop\",queue=\"mail\"} 0",
                "rustvello_queue_oldest_waiting_age_seconds{app_id=\"shop\",queue=\"default\"} 2.5",
                "rustvello_active_runners{app_id=\"shop\"} 2",
                "rustvello_triggers_due{app_id=\"shop\"} 1",
            ]
        );
        assert!(!text.contains("rustvello_runs_running"));
        assert!(text.contains("# TYPE rustvello_queue_waiting gauge\n"));
    }
}
