//! What a line shows of a run and its history does not have: its arguments and its
//! error. Both are read for all lines of a page at once, never line by line.

use std::collections::{HashMap, HashSet};

use rustvello_core::error::{RustvelloResult, TaskError};
use rustvello_core::page::MAX_BATCH_IDS;
use rustvello_proto::identifiers::{CallId, InvocationId};

use super::overview::{self, Arguments};
use super::{Run, RunState};
use crate::AppInstance;

#[derive(Default)]
pub struct Texts {
    pub arguments: Arguments,
    /// The stored error of a failed run, or why it could not be read.
    pub error: Option<String>,
}

/// The arguments of these runs and the errors of those that failed, by run id.
pub async fn read_texts(app: &AppInstance, runs: &[&Run]) -> HashMap<String, Texts> {
    let calls = runs
        .iter()
        .map(|run| run.identity.call_id.clone())
        .collect();
    let (arguments, mut errors) = tokio::join!(read_arguments(app, calls), error_texts(app, runs));
    let of_call = |call_id: &str| match arguments.get(call_id) {
        Some(Ok(arguments)) => arguments.clone(),
        Some(Err(reason)) => not_readable(reason),
        None => not_readable("the call is not stored"),
    };
    runs.iter()
        .map(|run| {
            let texts = Texts {
                arguments: of_call(&run.identity.call_id),
                error: errors.remove(&run.id),
            };
            (run.id.clone(), texts)
        })
        .collect()
}

fn not_readable(reason: &str) -> Arguments {
    Arguments {
        short: "not readable".to_owned(),
        full: format!("The arguments could not be read: {reason}"),
        values: Vec::new(),
    }
}

/// The arguments by the id of their call, or why they could not be read. A call that is
/// not stored is not in the answer.
pub async fn read_arguments(
    app: &AppInstance,
    call_ids: HashSet<String>,
) -> HashMap<String, Result<Arguments, String>> {
    let mut found = HashMap::with_capacity(call_ids.len());
    let mut ids: Vec<CallId> = Vec::with_capacity(call_ids.len());
    for text in call_ids {
        match text.parse::<CallId>() {
            Ok(id) => ids.push(id),
            Err(error) => {
                found.insert(text, Err(error.to_string()));
            }
        }
    }
    let mode = app.config.argument_print_mode;
    let length = app.config.truncate_arguments_length;
    for ids in ids.chunks(MAX_BATCH_IDS) {
        match app.state_backend.get_calls(ids).await {
            Ok(calls) => found.extend(calls.iter().map(|call| {
                let arguments = overview::arguments(&call.serialized_arguments, mode, length);
                (call.call_id.to_string(), Ok(arguments))
            })),
            Err(error) => found.extend(
                ids.iter()
                    .map(|id| (id.to_string(), Err(error.to_string()))),
            ),
        }
    }
    found
}

/// The stored errors by run id. A run without one is not in the answer.
pub async fn read_errors(
    app: &AppInstance,
    ids: &[InvocationId],
) -> RustvelloResult<HashMap<String, TaskError>> {
    let mut errors = HashMap::new();
    for ids in ids.chunks(MAX_BATCH_IDS) {
        let found = app.state_backend.get_errors(ids).await?;
        errors.extend(found.into_iter().map(|(id, error)| (id.to_string(), error)));
    }
    Ok(errors)
}

/// The errors of the failed ones of these runs as text, or why they could not be read.
pub async fn error_texts(app: &AppInstance, runs: &[&Run]) -> HashMap<String, String> {
    let failed: Vec<InvocationId> = runs
        .iter()
        .filter(|run| run.state == RunState::Failed)
        .map(|run| InvocationId::from(run.id.as_str()))
        .collect();
    match read_errors(app, &failed).await {
        Ok(errors) => errors
            .into_iter()
            .map(|(id, error)| (id, error.to_string()))
            .collect(),
        Err(error) => failed
            .iter()
            .map(|id| {
                let text = format!("The error could not be read: {error}");
                (id.to_string(), text)
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::super::shared::tests::app;
    use super::*;

    #[tokio::test]
    async fn a_call_that_is_no_call_does_not_hide_the_others() {
        let ids = ["nonsense", "python::shop.pay:abc"].map(str::to_owned);
        let found = read_arguments(&app("shop"), HashSet::from(ids)).await;
        assert!(found["nonsense"].is_err(), "it says why");
        assert!(!found.contains_key("python::shop.pay:abc"), "not stored");
    }
}
