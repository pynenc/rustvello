//! Who wrote the entries of a history.

use std::collections::{HashMap, HashSet};

use rustvello_core::page::MAX_BATCH_IDS;
use rustvello_core::state_backend::StoredRunnerContext;
use rustvello_proto::invocation::InvocationHistory;

use crate::AppInstance;

/// The worker or the caller that wrote an entry.
pub fn runner_of(entry: &InvocationHistory) -> Option<String> {
    entry
        .runner_id
        .as_ref()
        .or(entry.status_record.runner_id.as_ref())
        .map(ToString::to_string)
}

/// The stored context of each of `ids` that has one. A page is shown without those that
/// cannot be read.
pub async fn load_contexts(
    app: &AppInstance,
    ids: HashSet<String>,
) -> HashMap<String, StoredRunnerContext> {
    let ids: Vec<String> = ids.into_iter().collect();
    let mut contexts = HashMap::with_capacity(ids.len());
    for ids in ids.chunks(MAX_BATCH_IDS) {
        match app.state_backend.get_runner_contexts(ids).await {
            Ok(found) => contexts.extend(
                found
                    .into_iter()
                    .map(|context| (context.runner_id.clone(), context)),
            ),
            Err(error) => tracing::warn!(%error, "cannot read the contexts of workers"),
        }
    }
    contexts
}
