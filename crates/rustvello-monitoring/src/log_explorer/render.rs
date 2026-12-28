//! The message of a log line as HTML: links for its references, colours for the
//! statuses in it. Everything that comes from the log or the store is escaped here.

use std::fmt::Write as _;
use std::str::FromStr;
use std::sync::OnceLock;

use regex::Regex;
use rustvello_proto::status::{InvocationStatus, ALL_STATUSES};

use super::refs::{self, Target, Token};
use super::resolve::{Known, KnownRun};
use crate::navigation::{MonitoringDestination, MonitoringLink, MonitoringScope};
use crate::runs::words;
use crate::util::escape::xml_escape;

/// What the page says about an id that the store does not have.
pub const NOT_STORED: &str = "not stored here";

fn status_token_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"\b(?:(?:from_status|to_status|status|current|from|to)[:=]|InvocationStatus(?:\.|::))([A-Za-z_]+)")
            .expect("valid regex")
    })
}

/// The timeline of one run, with the run open.
pub fn timeline_link(id: &str) -> String {
    MonitoringLink::new(MonitoringDestination::Timeline)
        .with_scope(MonitoringScope::default().with_invocation(id))
        .with_selected_invocation(id)
        .href()
}

/// The message of a line. `own_run` is the run of the line itself: its status and task
/// already stand at the left.
pub fn message_html(message: &str, known: &Known, own_run: Option<&str>) -> String {
    let mut html = String::with_capacity(message.len() * 2);
    let mut at = 0;
    let mut told: Vec<String> = own_run.map(str::to_owned).into_iter().collect();
    for token in refs::tokens(message) {
        push_text(&mut html, &message[at..token.start]);
        push_reference(
            &mut html,
            &message[token.start..token.end],
            &token,
            known,
            &mut told,
        );
        at = token.end;
    }
    push_text(&mut html, &message[at..]);
    html
}

/// The CSS class of a status word, for marks that know only the word.
pub fn status_class(word: &str) -> &'static str {
    ALL_STATUSES
        .iter()
        .find(|status| words::status(**status) == word)
        .map_or("s-off", |status| words::status_class(*status))
}

/// Plain text, with each status in it in the colour of the status.
fn push_text(html: &mut String, text: &str) {
    let mut at = 0;
    for found in status_token_re().captures_iter(text) {
        let (Some(whole), Some(name)) = (found.get(0), found.get(1)) else {
            continue;
        };
        let Ok(status) = InvocationStatus::from_str(name.as_str()) else {
            continue;
        };
        html.push_str(&xml_escape(&text[at..whole.start()]));
        let _ = write!(
            html,
            r#"<span class="status-token {}">{}</span>"#,
            words::status_class(status),
            xml_escape(whole.as_str()),
        );
        at = whole.end();
    }
    html.push_str(&xml_escape(&text[at..]));
}

fn push_reference(
    html: &mut String,
    shown: &str,
    token: &Token,
    known: &Known,
    told: &mut Vec<String>,
) {
    let shown = xml_escape(shown);
    let kind = if token.kind == refs::BARE {
        // Neither a run nor a runner: it stays the text it was.
        let Some(kind) = known.kind_of(&token.value) else {
            html.push_str(&shown);
            return;
        };
        kind
    } else {
        token.kind.as_str()
    };
    let target = Target::of(kind);
    if known.is_missing(target, &token.value) {
        let _ = write!(
            html,
            r#"<span class="lx-none"{} title="{}: {NOT_STORED}">{shown}</span> <span class="lx-tag">{NOT_STORED}</span>"#,
            data_attribute(target, &token.value),
            xml_escape(kind),
        );
        return;
    }
    // The page and the marks use the whole id, also where the log has a short one.
    let runner = (target == Target::Runner)
        .then(|| known.runner(&token.value))
        .flatten();
    let id = runner.map_or(token.value.as_str(), |runner| runner.runner_id.as_str());
    let run = known.run(id);
    let title = if let Some(runner) = runner {
        format!("{} on {}: {id}", runner.runner_cls, runner.hostname)
    } else if let Some(run) = run.filter(|_| target == Target::Run) {
        format!("{}, {}: {id}", run.task, words::status(run.status))
    } else {
        format!("{kind}: {id}")
    };
    let data = data_attribute(target, id);
    let title = xml_escape(&title);
    let Some(url) = page_of(kind, id, known) else {
        let _ = write!(
            html,
            r#"<span class="lx-name" title="{title}">{shown}</span>"#
        );
        return;
    };
    let opens = if target == Target::Run {
        " lx-open"
    } else {
        ""
    };
    let _ = write!(
        html,
        r#"<a href="{}" class="log-entity-link{opens}"{data} title="{title}">{shown}</a>"#,
        xml_escape(&url),
    );
    let new = target == Target::Run && !told.iter().any(|told| told == id);
    if let Some(run) = run.filter(|_| new) {
        told.push(id.to_owned());
        push_chip(html, run);
    }
}

/// Status and task of a run, right after its id.
fn push_chip(html: &mut String, run: &KnownRun) {
    let task = run.task.to_string();
    let _ = write!(
        html,
        r#" <span class="lx-chip st {class}" title="Status now, and task: {task}"><i></i>{word} <span class="q">{short}</span></span>"#,
        task = xml_escape(&task),
        class = words::status_class(run.status),
        word = words::status(run.status),
        short = xml_escape(words::task(&task)),
    );
}

/// The page of a reference. A workflow has one only when its run is known.
pub fn page_of(kind: &str, id: &str, known: &Known) -> Option<String> {
    if Target::of(kind) == Target::Workflow {
        let workflow = known.run(id).and_then(|run| run.workflow.clone());
        if let Some((workflow_type, workflow_id)) = workflow.filter(|(_, root)| root == id) {
            return Some(
                MonitoringLink::new(MonitoringDestination::WorkflowRun {
                    workflow_type,
                    workflow_id,
                })
                .href(),
            );
        }
    }
    refs::page_of(kind, id)
}

/// What the marks of the page go by: the same thing is marked everywhere at once.
fn data_attribute(target: Target, id: &str) -> String {
    let name = match target {
        Target::Run | Target::Workflow => "invocation-id",
        Target::Runner => "runner-id",
        Target::Task => "task-key",
        Target::Event | Target::TriggerRun | Target::Other => return String::new(),
    };
    format!(r#" data-{name}="{}""#, xml_escape(id))
}
