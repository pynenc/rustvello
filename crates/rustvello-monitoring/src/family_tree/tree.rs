//! Which runs the family tree shows: the root, its children, and the way to the run
//! that is looked at. The rest is counted, and loaded when somebody asks for it.
//!
//! The runs of one level are read together. Only the question for the children is asked
//! once for each run of the tree, so [`MAX_NODES`] also limits the reads.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use futures_util::{stream, StreamExt};
use rustvello_core::error::RustvelloResult;
use rustvello_core::page::{Count, Page, PageSize, RunsOf, COUNT_MOST, MAX_BATCH_IDS};
use rustvello_core::state_backend::StateBackend;
use rustvello_proto::identifiers::InvocationId;
use rustvello_proto::invocation::InvocationDTO;
use rustvello_proto::status::{InvocationStatus, InvocationStatusRecord};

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
    pub hidden: Count,
}

/// Levels that are open without being asked for.
const OPEN_LEVELS: usize = 2;
/// Children of one run that are shown at first, and that one "more" adds. The last
/// submitted ones.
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
    state_backend: &Arc<dyn StateBackend>,
    expand_ids: &[String],
) -> Option<FamilyTreeNode> {
    let path = path_from_root(invocation_id, state_backend).await;
    let root = path.first()?.clone();
    // The child of each run on the way that leads to the run that is looked at.
    let leads: HashMap<InvocationId, InvocationDTO> = path
        .windows(2)
        .map(|pair| (pair[0].invocation_id.clone(), pair[1].clone()))
        .collect();
    let mut pages: HashMap<&str, usize> = HashMap::new();
    for id in expand_ids {
        *pages.entry(id.as_str()).or_default() += 1;
    }
    let room = room(path.len(), pages.values().sum());

    let root_id = root.invocation_id.clone();
    let mut found: HashMap<InvocationId, Found> = HashMap::new();
    let mut seen = HashSet::from([root_id.clone()]);
    let mut level = vec![root];
    let mut depth = 0_usize;
    while !level.is_empty() {
        let ids: Vec<InvocationId> = level.iter().map(|run| run.invocation_id.clone()).collect();
        let wanted: Vec<(InvocationId, usize)> = ids
            .iter()
            .map(|id| {
                let asked = pages.get(id.as_str()).copied().unwrap_or(0);
                let most = (usize::from(depth < OPEN_LEVELS) + asked) * PAGE;
                (id.clone(), most.min(room))
            })
            .collect();
        let children = stream::iter(wanted)
            .map(|(id, most)| read_children(state_backend, id, most))
            .buffered(PARALLEL)
            .collect::<Vec<Children>>();
        let (mut states, children) = tokio::join!(read_states(state_backend, &ids), children);

        let mut next = Vec::new();
        for (run, Children { mut listed, total }) in level.into_iter().zip(children) {
            let id = run.invocation_id.clone();
            // A run that is already in the tree is a circle in the data.
            let all = listed.len();
            listed.retain(|child| !seen.contains(&child.invocation_id));
            let circles = all - listed.len();
            let lead = leads
                .get(&id)
                .filter(|child| !seen.contains(&child.invocation_id));
            let shown = choose(listed, lead, room.saturating_sub(seen.len()));
            let children: Vec<InvocationId> = shown
                .iter()
                .map(|child| child.invocation_id.clone())
                .collect();
            seen.extend(children.iter().cloned());
            next.extend(shown);
            let state = states.remove(&id);
            let hidden = without(total, circles + children.len());
            found.insert(id, Found::new(run, state, children, hidden));
        }
        level = next;
        depth += 1;
    }
    assemble(&root_id, &mut found)
}

/// How many runs fit: more when somebody asks for more, never less than the way down.
fn room(path: usize, pages: usize) -> usize {
    (FIRST_NODES.max(path + PAGE) + pages * PAGE).min(MAX_NODES.max(path))
}

/// The children to show: as many as the room allows, but always the one that leads to
/// the run that is looked at.
fn choose(
    mut children: Vec<InvocationDTO>,
    lead: Option<&InvocationDTO>,
    room: usize,
) -> Vec<InvocationDTO> {
    children.truncate(room);
    if let Some(lead) = lead {
        let is_shown = |child: &InvocationDTO| child.invocation_id == lead.invocation_id;
        if !children.iter().any(is_shown) {
            if children.len() == room {
                children.pop();
            }
            children.push(lead.clone());
        }
    }
    children
}

/// What is left of a count when `shown` of them are on the page.
fn without(total: Count, shown: usize) -> Count {
    let shown = shown as u64;
    match total {
        Count::Exact(all) => Count::Exact(all.saturating_sub(shown)),
        Count::AtLeast(all) => Count::AtLeast(all.saturating_sub(shown)),
    }
}

/// The run and its ancestors, the oldest first; empty when the run is not stored. An
/// ancestor that is not stored any more is not in it, and what was above it neither.
async fn path_from_root(
    invocation_id: &InvocationId,
    state_backend: &Arc<dyn StateBackend>,
) -> Vec<InvocationDTO> {
    let mut path: Vec<InvocationDTO> = Vec::new();
    let mut next = Some(invocation_id.clone());
    while let Some(id) = next {
        if path.len() == MAX_ANCESTORS || path.iter().any(|run| run.invocation_id == id) {
            break;
        }
        let Ok(run) = state_backend.get_invocation(&id).await else {
            break;
        };
        next = run.parent_invocation_id.clone();
        path.push(run);
    }
    path.reverse();
    path
}

/// Some children of one run, and how many there are.
struct Children {
    listed: Vec<InvocationDTO>,
    total: Count,
}

async fn read_children(
    state_backend: &Arc<dyn StateBackend>,
    id: InvocationId,
    most: usize,
) -> Children {
    let of = RunsOf::Parent(id);
    let read = async {
        let page = if most == 0 {
            None
        } else {
            let size = PageSize::new(most);
            Some(state_backend.list_related(&of, None, size).await?)
        };
        let total = match &page {
            Some(page) if page.next.is_none() => Count::Exact(page.items.len() as u64),
            _ => state_backend.count_related(&of, COUNT_MOST).await?,
        };
        RustvelloResult::Ok((page, total))
    };
    let (page, total) = read.await.unwrap_or_else(|error| {
        tracing::warn!(?of, %error, "cannot read the children of a run of the family tree");
        (None, Count::Exact(0))
    });
    Children {
        listed: page.map_or_else(Vec::new, |page: Page<_, _>| page.items),
        total,
    }
}

/// The last state of each run.
async fn read_states(
    state_backend: &Arc<dyn StateBackend>,
    ids: &[InvocationId],
) -> HashMap<InvocationId, InvocationStatusRecord> {
    let mut states = HashMap::with_capacity(ids.len());
    for ids in ids.chunks(MAX_BATCH_IDS) {
        match state_backend.get_histories(ids, PageSize::new(1)).await {
            Ok(histories) => {
                states.extend(histories.into_iter().filter_map(|(id, mut history)| {
                    let last = history.pop()?;
                    Some((id, last.status_record))
                }))
            }
            Err(error) => {
                tracing::warn!(%error, "cannot read the states of the runs of the family tree");
            }
        }
    }
    states
}

struct Found {
    run: InvocationDTO,
    status: InvocationStatus,
    until: DateTime<Utc>,
    children: Vec<InvocationId>,
    hidden: Count,
}

impl Found {
    /// `state` is `None` for a run without a stored history.
    fn new(
        run: InvocationDTO,
        state: Option<InvocationStatusRecord>,
        children: Vec<InvocationId>,
        hidden: Count,
    ) -> Self {
        let (status, since) = state.map_or((run.status, run.updated_at), |state| {
            (state.status, state.timestamp)
        });
        Self {
            run,
            status,
            // How long it took, or how long ago it was submitted when it has not ended.
            until: if status.is_terminal() {
                since
            } else {
                Utc::now()
            },
            children,
            hidden,
        }
    }
}

/// Takes the runs out of `found`, so a circle in the data ends.
fn assemble(id: &InvocationId, found: &mut HashMap<InvocationId, Found>) -> Option<FamilyTreeNode> {
    let Found {
        run,
        status,
        until,
        children,
        hidden,
    } = found.remove(id)?;
    let mut children: Vec<FamilyTreeNode> = children
        .iter()
        .filter_map(|child| assemble(child, found))
        .collect();
    children
        .sort_by(|a, b| (a.created_at, &a.invocation_id).cmp(&(b.created_at, &b.invocation_id)));
    Some(FamilyTreeNode {
        invocation_id: id.to_string(),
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
    use rustvello_core::state_backend::{StateBackendCore, StateBackendQuery};
    use rustvello_mem::state_backend::MemStateBackend;
    use rustvello_proto::call::{CallDTO, SerializedArguments};
    use rustvello_proto::identifiers::TaskId;

    use super::*;

    fn run(id: &str, parent: Option<&str>) -> InvocationDTO {
        let task = TaskId::new("shop", "pay");
        let call = CallDTO::new(task.clone(), SerializedArguments::new());
        let mut run = InvocationDTO::new(InvocationId::from(id), task, call.call_id);
        run.parent_invocation_id = parent.map(InvocationId::from);
        run
    }

    #[test]
    fn the_way_to_the_run_is_always_shown() {
        let children: Vec<InvocationDTO> =
            (0..20).map(|n| run(&format!("run-{n}"), None)).collect();
        let ids = |lead: Option<&InvocationDTO>, room: usize| -> Vec<String> {
            choose(children.clone(), lead, room)
                .iter()
                .map(|child| child.invocation_id.to_string())
                .collect()
        };
        assert_eq!(ids(None, 100).len(), 20);
        assert_eq!(ids(None, 5).len(), 5);
        assert_eq!(ids(Some(&run("run-3", None)), 100).len(), 20);
        let far = run("run-40", None);
        assert_eq!(ids(Some(&far), 100).last().unwrap(), "run-40");
        let tight = ids(Some(&far), 5);
        assert_eq!((tight.len(), tight[4].as_str()), (5, "run-40"));
        assert_eq!(ids(Some(&far), 0), ["run-40"]);
    }

    #[test]
    fn asking_for_more_makes_room() {
        assert_eq!(room(1, 0), FIRST_NODES);
        assert_eq!(room(1, 2), FIRST_NODES + 2 * PAGE);
        assert_eq!(room(1, 1_000), MAX_NODES);
        assert_eq!(room(150, 0), 150 + PAGE);
    }

    /// Thirty children, of which twenty are shown, the first one among them because it is
    /// looked at. Two runs that are the parent of each other end the way and the tree.
    #[tokio::test]
    async fn what_is_not_shown_is_counted_and_a_circle_ends() {
        let store = Arc::new(MemStateBackend::new());
        let call = CallDTO::new(TaskId::new("shop", "pay"), SerializedArguments::new());
        let first = Utc::now();
        let mut runs = vec![run("root", None)];
        runs.extend((0..30).map(|n| run(&format!("child-{n:02}"), Some("root"))));
        runs.extend([run("one", Some("other")), run("other", Some("one"))]);
        for (n, run) in runs.iter_mut().enumerate() {
            run.created_at = first + chrono::Duration::milliseconds(n as i64);
            store.upsert_invocation(run, &call).await.unwrap();
        }
        let of = RunsOf::Parent(InvocationId::from("root"));
        assert_eq!(
            store.count_related(&of, COUNT_MOST).await.unwrap(),
            Count::Exact(30)
        );

        let store: Arc<dyn StateBackend> = store;
        let tree = build_family_tree(&InvocationId::from("child-00"), &store, &[])
            .await
            .unwrap();
        assert_eq!(tree.invocation_id, "root");
        assert_eq!(tree.children.len(), 21);
        assert_eq!(tree.children[0].invocation_id, "child-00");
        assert_eq!(tree.children[1].invocation_id, "child-10");
        assert_eq!(tree.hidden, Count::Exact(9));
        assert_eq!(tree.children[1].hidden, Count::Exact(0));
        let (root, open) = (InvocationId::from("root"), ["root".to_owned()]);
        let more = build_family_tree(&root, &store, &open);
        assert_eq!(more.await.unwrap().children.len(), 30);

        let circle = build_family_tree(&InvocationId::from("one"), &store, &[])
            .await
            .unwrap();
        assert_eq!(circle.invocation_id, "other");
        assert_eq!(circle.children.len(), 1);
        assert!(circle.children[0].children.is_empty());
        assert_eq!(circle.children[0].hidden, Count::Exact(0));
    }
}
