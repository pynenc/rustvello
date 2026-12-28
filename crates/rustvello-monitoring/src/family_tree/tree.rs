//! Which runs the family tree shows: the root, its children, and the way to the run
//! that is looked at. The rest is counted, and loaded when somebody asks for it.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use futures_util::{stream, StreamExt};
use rustvello_core::orchestrator::InvocationControlBackend;
use rustvello_core::state_backend::StateBackend;
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::invocation::InvocationDTO;
use rustvello_proto::status::InvocationStatus;

/// A run in the family tree.
#[derive(Debug, Clone)]
pub struct FamilyTreeNode {
    pub invocation_id: String,
    pub task_module: String,
    pub task_func: String,
    pub status: InvocationStatus,
    pub created_at: DateTime<Utc>,
    pub elapsed_secs: f64,
    pub children: Vec<FamilyTreeNode>,
    /// Children that are not in the tree.
    pub hidden: usize,
}

/// Levels that are open without being asked for.
const OPEN_LEVELS: usize = 2;
/// Children of one run that are shown at first, and that one "more" adds.
const PAGE: usize = 20;
/// Runs of a tree nobody opened further, and of any tree.
const FIRST_NODES: usize = 60;
const MAX_NODES: usize = 600;
/// Parents above a run. A longer way is a circle in the data.
const MAX_ANCESTORS: usize = 200;
/// Reads at the same time.
const PARALLEL: usize = 32;

/// The tree around a run, from the first run of its family down. An id in `expand_ids`
/// adds [`PAGE`] children to that run, once for each time it is there.
pub async fn build_family_tree(
    invocation_id: &InvocationId,
    orchestrator: &Arc<dyn InvocationControlBackend>,
    state_backend: &Arc<dyn StateBackend>,
    expand_ids: &[String],
) -> Option<FamilyTreeNode> {
    let path = path_from_root(invocation_id, state_backend).await;
    let root = path.first()?.clone();
    let on_path: HashSet<String> = path.iter().map(ToString::to_string).collect();
    let mut pages: HashMap<&str, usize> = HashMap::new();
    for id in expand_ids {
        *pages.entry(id.as_str()).or_default() += 1;
    }
    let room = room(on_path.len(), pages.values().sum());

    let mut found: HashMap<String, Found> = HashMap::new();
    let mut seen = HashSet::from([root.clone()]);
    let mut level = vec![root.clone()];
    let mut depth = 0_usize;
    while !level.is_empty() {
        let read: Vec<Option<(String, Found)>> = stream::iter(level)
            .map(|id| read_run(id, orchestrator, state_backend))
            .buffered(PARALLEL)
            .collect()
            .await;
        let mut next = Vec::new();
        for (id, mut run) in read.into_iter().flatten() {
            let asked = pages.get(id.as_str()).copied().unwrap_or(0);
            let most = (usize::from(depth < OPEN_LEVELS) + asked) * PAGE;
            // A run that is already in the tree is a circle in the data.
            run.children.retain(|child| !seen.contains(child));
            let left = room.saturating_sub(seen.len());
            let shown = choose(&run.children, &on_path, most, left);
            seen.extend(shown.iter().cloned());
            run.hidden = run.children.len() - shown.len();
            next.extend(shown.iter().cloned());
            run.children = shown;
            found.insert(id, run);
        }
        level = next;
        depth += 1;
    }
    assemble(root.as_str(), &mut found)
}

/// How many runs fit: more when somebody asks for more, never less than the way down.
fn room(path: usize, pages: usize) -> usize {
    (FIRST_NODES.max(path + PAGE) + pages * PAGE).min(MAX_NODES.max(path))
}

/// The children to show, in their order: `most` of them and what the room allows, but
/// always the one that leads to the run that is looked at.
fn choose(
    children: &[InvocationId],
    on_path: &HashSet<String>,
    most: usize,
    room: usize,
) -> Vec<InvocationId> {
    let most = most.min(room);
    let mut shown: Vec<InvocationId> = children.iter().take(most).cloned().collect();
    let leads = children
        .iter()
        .position(|child| on_path.contains(child.as_str()));
    if let Some(index) = leads.filter(|index| *index >= most) {
        if most > 0 {
            shown.pop();
        }
        shown.push(children[index].clone());
    }
    shown
}

/// The run and its ancestors, the oldest first.
async fn path_from_root(
    invocation_id: &InvocationId,
    state_backend: &Arc<dyn StateBackend>,
) -> Vec<InvocationId> {
    let mut path = vec![invocation_id.clone()];
    let mut current = invocation_id.clone();
    while path.len() < MAX_ANCESTORS {
        let Ok(run) = state_backend.get_invocation(&current).await else {
            break;
        };
        match run.parent_invocation_id {
            Some(parent) if !path.contains(&parent) => {
                path.push(parent.clone());
                current = parent;
            }
            _ => break,
        }
    }
    path.reverse();
    // A parent that is not stored any more cannot be the root of a picture.
    if path.len() > 1 && state_backend.get_invocation(&path[0]).await.is_err() {
        path.remove(0);
    }
    path
}

struct Found {
    run: InvocationDTO,
    status: InvocationStatus,
    until: DateTime<Utc>,
    children: Vec<InvocationId>,
    hidden: usize,
}

async fn read_run(
    id: InvocationId,
    orchestrator: &Arc<dyn InvocationControlBackend>,
    state_backend: &Arc<dyn StateBackend>,
) -> Option<(String, Found)> {
    let run = state_backend.get_invocation(&id).await.ok()?;
    // How long it took, or how long ago it was submitted when it has not ended.
    let (status, until) = match orchestrator.get_invocation_status(&id).await {
        Ok(record) if record.status.is_terminal() => (record.status, record.timestamp),
        Ok(record) => (record.status, Utc::now()),
        Err(error) => {
            tracing::warn!(invocation_id = %id, %error, "no status for a run of the family tree");
            (InvocationStatus::Registered, Utc::now())
        }
    };
    let children = state_backend
        .get_child_invocations(&id)
        .await
        .unwrap_or_default();
    let found = Found {
        run,
        status,
        until,
        children,
        hidden: 0,
    };
    Some((id.to_string(), found))
}

/// Takes the runs out of `found`, so a circle in the data ends.
fn assemble(id: &str, found: &mut HashMap<String, Found>) -> Option<FamilyTreeNode> {
    let Found {
        run,
        status,
        until,
        children,
        hidden,
    } = found.remove(id)?;
    let mut children: Vec<FamilyTreeNode> = children
        .iter()
        .filter_map(|child| assemble(child.as_str(), found))
        .collect();
    children
        .sort_by(|a, b| (a.created_at, &a.invocation_id).cmp(&(b.created_at, &b.invocation_id)));
    Some(FamilyTreeNode {
        invocation_id: id.to_owned(),
        task_module: format!("{}::{}", run.task_id.language(), run.task_id.module()),
        task_func: run.task_id.name().to_owned(),
        status,
        created_at: run.created_at,
        elapsed_secs: (until - run.created_at).num_milliseconds().max(0) as f64 / 1000.0,
        children,
        hidden,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(count: usize) -> Vec<InvocationId> {
        (0..count)
            .map(|n| InvocationId::from_string(format!("run-{n}")))
            .collect()
    }

    #[test]
    fn the_way_to_the_run_is_always_shown() {
        let children = ids(50);
        let none = HashSet::new();
        assert_eq!(choose(&children, &none, 20, 100).len(), 20);
        assert_eq!(choose(&children, &none, 20, 5).len(), 5);
        let far = HashSet::from(["run-40".to_owned()]);
        let shown = choose(&children, &far, 20, 100);
        assert_eq!(shown.len(), 20);
        assert_eq!(shown[19].as_str(), "run-40");
        assert_eq!(choose(&children, &far, 0, 0).len(), 1);
        let near = HashSet::from(["run-3".to_owned()]);
        assert_eq!(choose(&children, &near, 20, 100), children[..20]);
    }

    #[test]
    fn asking_for_more_makes_room() {
        assert_eq!(room(1, 0), FIRST_NODES);
        assert_eq!(room(1, 2), FIRST_NODES + 2 * PAGE);
        assert_eq!(room(1, 1_000), MAX_NODES);
        assert_eq!(room(150, 0), 150 + PAGE);
    }
}
