use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;

use rustvello_core::error::RustvelloResult;
use rustvello_core::orchestrator::{OrchestratorConcurrency, ParkedInvocation};
use rustvello_core::page::{Order, Page, PageSize, SinceCursor};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::config::TaskConfig;
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::identifiers::TaskId;
use rustvello_proto::status::{ConcurrencyControlType, InvocationStatus};

use super::{MemOrchestrator, OrchestratorState};

/// Reservations of `(task_key, pairs)` held by runs other than `invocation_id`.
fn reserved_by_others(
    state: &OrchestratorState,
    task_key: &str,
    pairs: &[(String, String)],
    invocation_id: &str,
) -> usize {
    let mut intersection: Option<HashSet<Arc<str>>> = None;
    for (key, value) in pairs {
        let indexed = state
            .cc_index
            .get(&(task_key.to_owned(), key.clone(), value.clone()))
            .cloned()
            .unwrap_or_default();
        intersection = Some(match intersection {
            Some(previous) => previous.intersection(&indexed).cloned().collect(),
            None => indexed,
        });
    }
    intersection.map_or(0, |members| {
        members
            .iter()
            .filter(|member| member.as_ref() != invocation_id)
            .count()
    })
}

/// Index `invocation_id` under every pair (reserve its place).
fn reserve(
    state: &mut OrchestratorState,
    task_key: &str,
    pairs: Vec<(String, String)>,
    invocation_id: &InvocationId,
) {
    let mut triples = Vec::with_capacity(pairs.len());
    for (key, value) in pairs {
        let triple = (task_key.to_owned(), key, value);
        state
            .cc_index
            .entry(triple.clone())
            .or_default()
            .insert(Arc::from(invocation_id.as_str()));
        triples.push(triple);
    }
    let reverse = state
        .cc_reverse
        .entry(Arc::from(invocation_id.as_str()))
        .or_default();
    for triple in triples {
        if !reverse.contains(&triple) {
            reverse.push(triple);
        }
    }
}

#[async_trait]
impl OrchestratorConcurrency for MemOrchestrator {
    async fn check_running_concurrency(
        &self,
        task_id: &TaskId,
        task_config: &TaskConfig,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<bool> {
        if task_config.concurrency_control == ConcurrencyControlType::Unlimited {
            return Ok(true);
        }

        let state = self.state.lock().await;
        let task_key = task_id.to_string();

        // Collect candidates by intersecting per-arg-pair sets
        let candidates: HashSet<&Arc<str>> = match cc_args {
            Some(args) => {
                // Arg-level CC: per-pair index of digests (sentinel for empty args)
                let pairs: Vec<(String, String)> = args.cc_arg_pairs();
                let mut iter = pairs.iter();
                let Some((k, v)) = iter.next() else {
                    return Ok(true);
                };
                let key = (task_key.clone(), k.clone(), v.clone());
                let mut result: HashSet<&Arc<str>> = state
                    .cc_index
                    .get(&key)
                    .map(|s| s.iter().collect())
                    .unwrap_or_default();
                for (k, v) in iter {
                    let key = (task_key.clone(), k.clone(), v.clone());
                    let next_set = state
                        .cc_index
                        .get(&key)
                        .map(|s| s.iter().collect::<HashSet<_>>())
                        .unwrap_or_default();
                    result.retain(|id| next_set.contains(id));
                    if result.is_empty() {
                        break;
                    }
                }
                result
            }
            None => {
                // Task-level CC: all invocations for this task
                state
                    .task_invocations
                    .get(&task_key)
                    .map(|s| s.iter().collect())
                    .unwrap_or_default()
            }
        };

        // Count only non-terminal invocations (Pending or Running)
        let count = candidates
            .iter()
            .filter(|id| {
                state.status_records.get(**id).is_some_and(|r| {
                    matches!(
                        r.status,
                        InvocationStatus::Pending | InvocationStatus::Running
                    )
                })
            })
            .count();

        let limit = task_config.running_concurrency.unwrap_or(1) as usize;
        Ok(count < limit)
    }

    async fn index_for_concurrency_control(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        let task_key = task_id.to_string();

        // Index each argument pair individually (matching pynenc's per-pair design)
        // For Some(empty_args), use a sentinel pair to allow removal from cc_index
        let pairs: Vec<(String, String)> = match cc_args {
            Some(args) => args.cc_arg_pairs(),
            None => vec![],
        };
        let mut triples = Vec::with_capacity(pairs.len());
        for (k, v) in &pairs {
            let key = (task_key.clone(), (*k).clone(), (*v).clone());
            state
                .cc_index
                .entry(key.clone())
                .or_default()
                .insert(Arc::from(invocation_id.as_str()));
            triples.push(key);
        }
        if !triples.is_empty() {
            state
                .cc_reverse
                .entry(Arc::from(invocation_id.as_str()))
                .or_default()
                .extend(triples);
        }

        Ok(())
    }

    async fn try_acquire_concurrency_slot(
        &self,
        invocation_id: &InvocationId,
        task_id: &TaskId,
        task_config: &TaskConfig,
        cc_args: Option<&SerializedArguments>,
    ) -> RustvelloResult<bool> {
        if task_config.concurrency_control == ConcurrencyControlType::Unlimited {
            return Ok(true);
        }

        let mut state = self.state.lock().await;
        let task_key = task_id.to_string();
        let pairs = cc_args.cloned().unwrap_or_default().cc_arg_pairs();
        // Count only other invocations: an entry left by this invocation's own
        // earlier attempt (rerouted by recovery) must not block it.
        let reserved = reserved_by_others(&state, &task_key, &pairs, invocation_id.as_str());
        let limit = task_config.running_concurrency.unwrap_or(1) as usize;
        if reserved >= limit {
            return Ok(false);
        }
        reserve(&mut state, &task_key, pairs, invocation_id);
        Ok(true)
    }

    async fn remove_from_concurrency_index(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;

        if let Some(triples) = state.cc_reverse.remove(invocation_id.as_str()) {
            for key in &triples {
                if let Some(inv_set) = state.cc_index.get_mut(key) {
                    inv_set.remove(invocation_id.as_str());
                    if inv_set.is_empty() {
                        state.cc_index.remove(key);
                    }
                }
            }
        }

        Ok(())
    }

    async fn park_invocation(&self, parked: &ParkedInvocation) -> RustvelloResult<()> {
        let mut state = self.state.lock().await;
        let id: Arc<str> = Arc::from(parked.invocation_id.as_str());
        if state.parked_by_id.contains_key(&id) {
            return Ok(());
        }
        let key = (parked.task_id.clone(), parked.cc_key.clone());
        let entries = state.parked.entry(key.clone()).or_default();
        // Stable: equal timestamps keep their arrival order.
        let position = entries.partition_point(|p| p.parked_at <= parked.parked_at);
        entries.insert(position, parked.clone());
        state.parked_by_id.insert(id, key);
        Ok(())
    }

    async fn wake_next_parked(
        &self,
        task_id: &TaskId,
        cc_key: &str,
    ) -> RustvelloResult<Option<ParkedInvocation>> {
        let mut state = self.state.lock().await;
        let key = (task_id.clone(), cc_key.to_owned());
        loop {
            let Some(candidate) = state.parked.get(&key).and_then(|e| e.first()).cloned() else {
                return Ok(None);
            };
            let waiting = state
                .status_records
                .get(candidate.invocation_id.as_str())
                .is_some_and(|r| r.status == InvocationStatus::ConcurrencyControlled);
            if !waiting {
                state.unpark(candidate.invocation_id.as_str());
                continue;
            }
            let task_key = task_id.to_string();
            let pairs = candidate.cc_args.cc_arg_pairs();
            let reserved =
                reserved_by_others(&state, &task_key, &pairs, candidate.invocation_id.as_str());
            if reserved >= candidate.limit as usize {
                return Ok(None);
            }
            reserve(&mut state, &task_key, pairs, &candidate.invocation_id);
            state.unpark(candidate.invocation_id.as_str());
            return Ok(Some(candidate));
        }
    }

    async fn parked_keys(
        &self,
        task_id: Option<&TaskId>,
        after: Option<&(TaskId, String)>,
        size: PageSize,
    ) -> RustvelloResult<Page<(TaskId, String), (TaskId, String)>> {
        let place = |(task, key): &(TaskId, String)| (task.to_string(), key.clone());
        let after = after.map(place);
        let state = self.state.lock().await;
        let keys = state.parked.keys();
        let keys = keys.filter(|(task, _)| task_id.is_none_or(|id| id == task));
        let page = Page::pick(
            keys.cloned(),
            after.as_ref(),
            size,
            Order::OldestFirst,
            place,
        );
        let next = page.next.and_then(|_| page.items.last().cloned());
        Ok(Page {
            items: page.items,
            next,
        })
    }

    async fn has_parked(&self, task_id: &TaskId) -> RustvelloResult<bool> {
        let state = self.state.lock().await;
        let parked = state.parked.keys().any(|(task, _)| task == task_id);
        Ok(parked)
    }

    async fn oldest_parked(
        &self,
        task_id: &TaskId,
        cc_key: &str,
    ) -> RustvelloResult<Option<ParkedInvocation>> {
        let state = self.state.lock().await;
        let key = (task_id.clone(), cc_key.to_owned());
        Ok(state.parked.get(&key).and_then(|e| e.first()).cloned())
    }

    async fn list_parked(
        &self,
        task_id: &TaskId,
        cc_key: &str,
        after: Option<&SinceCursor>,
        size: PageSize,
    ) -> RustvelloResult<Page<ParkedInvocation, SinceCursor>> {
        let state = self.state.lock().await;
        let key = (task_id.clone(), cc_key.to_owned());
        let parked = state.parked.get(&key).into_iter().flatten();
        let place = |run: &&ParkedInvocation| run.cursor();
        let page = Page::pick(parked, after, size, Order::OldestFirst, place);
        Ok(page.map(ParkedInvocation::clone))
    }

    async fn parked_among(&self, ids: &[InvocationId]) -> RustvelloResult<Vec<InvocationId>> {
        let state = self.state.lock().await;
        let is_parked = |id: &&InvocationId| state.parked_by_id.contains_key(id.as_str());
        Ok(ids.iter().filter(is_parked).cloned().collect())
    }

    async fn raise_parked_limit(
        &self,
        task_id: &TaskId,
        cc_key: &str,
        limit: u32,
        most: usize,
    ) -> RustvelloResult<usize> {
        let mut state = self.state.lock().await;
        let key = (task_id.clone(), cc_key.to_owned());
        let oldest = state.parked.get_mut(&key).into_iter().flatten().take(most);
        let mut raised = 0;
        for run in oldest.filter(|run| run.limit < limit) {
            run.limit = limit;
            raised += 1;
        }
        Ok(raised)
    }

    async fn remove_parked_invocation(
        &self,
        invocation_id: &InvocationId,
    ) -> RustvelloResult<bool> {
        let mut state = self.state.lock().await;
        Ok(state.unpark(invocation_id.as_str()))
    }
}
