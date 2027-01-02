//! Lists for Python: one page, and where the next one begins.
//!
//! Every method that lists what can be long takes `limit` (1 to 1,000 lines, whatever
//! was asked for) and `after`, and returns `(lines, next)`. Pass `next` as `after` for
//! the next page; `None` says that this was the last one. See [`rustvello_core::page`].

use std::fmt::Display;
use std::str::FromStr;
use std::time::Duration;

use chrono::{DateTime, Utc};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use rustvello_core::page::{Count, Order, Page, RunFilter};
use rustvello_proto::identifiers::CallId;
use rustvello_proto::status::InvocationStatus;

use crate::orchestrator::parse_status;
use crate::utils::optional_task_id;

/// `(lines, next)`.
pub(crate) type PyPage<T> = (Vec<T>, Option<String>);

pub(crate) fn value_error(error: impl Display) -> PyErr {
    PyValueError::new_err(error.to_string())
}

/// The place that an earlier page gave as `next`.
pub(crate) fn place<C>(after: Option<&str>) -> PyResult<Option<C>>
where
    C: FromStr,
    C::Err: Display,
{
    after
        .map(|text| text.parse::<C>().map_err(value_error))
        .transpose()
}

pub(crate) fn page<T, C: Display, U>(
    page: Page<T, C>,
    line: impl Fn(&T) -> PyResult<U>,
) -> PyResult<PyPage<U>> {
    let lines = page.items.iter().map(line).collect::<PyResult<Vec<U>>>()?;
    Ok((lines, page.next.map(|next| next.to_string())))
}

/// A line that Python reads as JSON.
pub(crate) fn json(text: serde_json::Result<String>) -> PyResult<String> {
    text.map_err(value_error)
}

pub(crate) fn order(newest_first: bool) -> Order {
    if newest_first {
        Order::NewestFirst
    } else {
        Order::OldestFirst
    }
}

/// The number, and whether it is exact: `(10_000, False)` reads "10,000 or more".
pub(crate) fn count(count: Count) -> (u64, bool) {
    (count.number(), matches!(count, Count::Exact(_)))
}

pub(crate) fn statuses(names: &[String]) -> PyResult<Vec<InvocationStatus>> {
    names.iter().map(|name| parse_status(name)).collect()
}

/// Which runs; what is not given does not filter.
pub(crate) fn run_filter(
    task_module: Option<&str>,
    task_name: Option<&str>,
    names: Option<&[String]>,
    call_id: Option<&str>,
) -> PyResult<RunFilter> {
    Ok(RunFilter {
        task: optional_task_id("python", task_module, task_name)?,
        call: place::<CallId>(call_id)?,
        statuses: statuses(names.unwrap_or_default())?,
    })
}

pub(crate) fn seconds(seconds: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(seconds)
        .map_err(|error| value_error(format!("{seconds} is no number of seconds: {error}")))
}

/// From seconds since 1970, to the microsecond: a float holds no more.
pub(crate) fn moment(seconds: f64) -> PyResult<DateTime<Utc>> {
    let micros = (seconds * 1e6).round();
    micros
        .is_finite()
        .then(|| DateTime::from_timestamp_micros(micros as i64))
        .flatten()
        .ok_or_else(|| value_error(format!("{seconds} is no time in seconds since 1970")))
}

/// Seconds since 1970.
pub(crate) fn epoch(at: DateTime<Utc>) -> f64 {
    at.timestamp() as f64 + f64::from(at.timestamp_subsec_nanos()) / 1e9
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_time_from_python_is_the_same_again() {
        let at = DateTime::from_timestamp_micros(1_800_000_000_123_456).unwrap();
        assert_eq!(moment(epoch(at)).unwrap(), at);
        for wrong in [f64::NAN, f64::INFINITY, 1e300] {
            assert!(moment(wrong).is_err(), "{wrong}");
        }
        assert!(seconds(-1.0).is_err());
    }
}
