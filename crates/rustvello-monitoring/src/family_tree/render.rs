//! The family tree as a picture: the first run at the left, its children at its right.
//!
//! The picture has its real size, so its text stays readable: the page scrolls, drags
//! and zooms it. Colours come from the tokens of the page.

use std::fmt::Write;

use super::tree::FamilyTreeNode;
use crate::runs::table::cut;
use crate::runs::words;
use crate::util::escape::xml_escape;
use crate::util::formatting::truncate_chars;
use crate::util::status_colors;
use crate::view::count_words;
use rustvello_core::page::Count;
use rustvello_proto::status::InvocationStatus;

const CARD_W: f64 = 236.0;
const CARD_H: f64 = 46.0;
const COL_GAP: f64 = 36.0;
const ROW_GAP: f64 = 8.0;
const PAD: f64 = 6.0;
const MORE_W: f64 = 84.0;
const MORE_H: f64 = 24.0;
/// Characters of a task name that fit beside the short id.
const NAME_CHARS: usize = 19;

const STYLE: &str = "\
#ft-svg{font:13px/1.2 var(--sans,system-ui,-apple-system,'Segoe UI',Roboto,sans-serif)}\
#ft-svg .ft-node{cursor:pointer;outline:none}\
#ft-svg .ft-bg{fill:var(--card,#fff);stroke:var(--line,#e4e4e9)}\
#ft-svg .ft-node:hover .ft-bg{stroke:var(--edge,#cfcfd8);fill:var(--band,#f4f4f6)}\
#ft-svg .ft-focus .ft-bg{fill:var(--pick,#eaf1ff);stroke:var(--sel,#2563eb);stroke-width:2}\
#ft-svg .ft-node:focus-visible .ft-bg{stroke:var(--sel,#2563eb);stroke-width:2}\
#ft-svg .ft-name{fill:var(--ink,#1d1b20);font-weight:600}\
#ft-svg .ft-id{fill:var(--quiet,#5d5a66);font:12px var(--mono,ui-monospace,Menlo,monospace)}\
#ft-svg .ft-took{fill:var(--quiet,#5d5a66);font-size:12px}\
#ft-svg .ft-state{font-size:12px;font-weight:500}\
#ft-svg .ft-edge{fill:none;stroke:var(--edge,#cfcfd8);stroke-width:1.5}\
#ft-svg .ft-load-more{cursor:pointer;outline:none}\
#ft-svg .ft-load-more rect{fill:var(--card,#fff);stroke:var(--edge,#cfcfd8)}\
#ft-svg .ft-load-more:hover rect,#ft-svg .ft-load-more:focus-visible rect\
{stroke:var(--sel,#2563eb)}\
#ft-svg .ft-load-more text{fill:var(--link,#b0441a);font-size:12px;font-weight:500}\
#ft-group.ft-hover .ft-node{opacity:.35}\
#ft-group.ft-hover .ft-node.ft-related{opacity:1}\
#ft-group.ft-hover .ft-edge.ft-related{stroke:var(--sel,#2563eb);stroke-width:2}";

/// Where a run is drawn, and what hangs from it.
struct Placed<'a> {
    node: &'a FamilyTreeNode,
    parent: Option<usize>,
    x: f64,
    y: f64,
    /// The row of its "more" button.
    more_y: Option<f64>,
}

/// A run stands on the row of its first child; every leaf takes a row of its own.
fn place(root: &FamilyTreeNode) -> (Vec<Placed<'_>>, f64) {
    let mut placed = Vec::new();
    let mut row = PAD;
    place_run(root, None, 0, &mut row, &mut placed);
    (placed, row)
}

fn place_run<'a>(
    node: &'a FamilyTreeNode,
    parent: Option<usize>,
    depth: usize,
    row: &mut f64,
    placed: &mut Vec<Placed<'a>>,
) {
    let index = placed.len();
    placed.push(Placed {
        node,
        parent,
        x: PAD + depth as f64 * (CARD_W + COL_GAP),
        y: *row,
        more_y: None,
    });
    let own_row = *row + CARD_H + ROW_GAP;
    for child in &node.children {
        place_run(child, Some(index), depth + 1, row, placed);
    }
    if node.hidden.number() > 0 {
        // Under the last child, or beside a run that shows no child.
        let beside = node.children.is_empty();
        placed[index].more_y = Some(if beside {
            *row + (CARD_H - MORE_H) / 2.0
        } else {
            *row
        });
        let tall = if beside { CARD_H } else { MORE_H };
        *row += tall + ROW_GAP;
    }
    *row = row.max(own_row);
}

/// Render the tree as SVG. `focus_id` is the run that is looked at.
pub fn render_family_tree_svg(root: &FamilyTreeNode, focus_id: Option<&str>) -> String {
    let (placed, bottom) = place(root);
    let right = placed.iter().fold(0.0_f64, |right, at| {
        let more = at.more_y.map_or(0.0, |_| COL_GAP + MORE_W);
        right.max(at.x + CARD_W + more)
    });
    let (width, height) = (right + PAD, bottom - ROW_GAP + PAD);

    let mut out = String::with_capacity(2048 + placed.len() * 900);
    let _ = write!(
        out,
        "<svg id=\"ft-svg\" xmlns=\"http://www.w3.org/2000/svg\" width=\"{width:.0}\" \
         height=\"{height:.0}\" viewBox=\"0 0 {width:.0} {height:.0}\" role=\"group\" \
         aria-label=\"Family tree\"><style>{STYLE}</style><g id=\"ft-group\">"
    );
    // The lines first, so the cards lie over them.
    for at in &placed {
        if let Some(parent) = at.parent.map(|index| &placed[index]) {
            let ids = format!(
                " data-parent-id=\"{}\" data-child-id=\"{}\"",
                xml_escape(&parent.node.invocation_id),
                xml_escape(&at.node.invocation_id)
            );
            line(&mut out, parent, at.x, at.y + CARD_H / 2.0, &ids);
        }
        if let Some(y) = at.more_y {
            line(&mut out, at, at.x + CARD_W + COL_GAP, y + MORE_H / 2.0, "");
        }
    }
    for at in &placed {
        card(
            &mut out,
            at,
            focus_id == Some(at.node.invocation_id.as_str()),
        );
        if let Some(y) = at.more_y {
            more(&mut out, at.node, at.x + CARD_W + COL_GAP, y);
        }
    }
    out.push_str("</g></svg>");
    out
}

/// From the right side of a card to `(x, y)`, with round corners.
fn line(out: &mut String, from: &Placed<'_>, x: f64, y: f64, ids: &str) {
    let (left, top) = (from.x + CARD_W, from.y + CARD_H / 2.0);
    let middle = left + COL_GAP / 2.0;
    let path = if (y - top).abs() < 1.0 {
        format!("M{left:.1},{top:.1}H{x:.1}")
    } else {
        let turn = 6.0_f64.min((y - top).abs() / 2.0);
        let down = if y > top { turn } else { -turn };
        format!(
            "M{left:.1},{top:.1}H{before:.1}Q{middle:.1},{top:.1} {middle:.1},{first:.1}\
             V{last:.1}Q{middle:.1},{y:.1} {after:.1},{y:.1}H{x:.1}",
            before = middle - turn,
            first = top + down,
            last = y - down,
            after = middle + turn,
        )
    };
    let _ = write!(out, "<path class=\"ft-edge\" d=\"{path}\"{ids}/>");
}

fn card(out: &mut String, at: &Placed<'_>, focus: bool) {
    let node = at.node;
    let (x, y) = (at.x, at.y);
    let token = words::status_class(node.status).trim_start_matches("s-");
    let color = status_colors::hex_color(&node.status);
    let state = short_state(node.status);
    let took = words::duration(node.elapsed_secs);
    let ended = node.status.is_terminal();
    let title = xml_escape(&format!(
        "{}.{}\n{}, {}{took}\nsubmitted {} UTC\n{}",
        node.task_module,
        node.task_func,
        words::status(node.status),
        if ended { "" } else { "for " },
        node.created_at.format("%Y-%m-%d %H:%M:%S"),
        node.invocation_id,
    ));
    let _ = write!(
        out,
        "<g class=\"ft-node{focus}\" data-inv-id=\"{id}\" role=\"link\" tabindex=\"0\">\
         <title>{title}</title>\
         <rect class=\"ft-bg\" x=\"{x:.1}\" y=\"{y:.1}\" width=\"{CARD_W}\" \
         height=\"{CARD_H}\" rx=\"4\"/>\
         <rect x=\"{x:.1}\" y=\"{y:.1}\" width=\"4\" height=\"{CARD_H}\" rx=\"2\" \
         style=\"fill:var(--{token},{color})\"/>\
         <text class=\"ft-name\" x=\"{left:.1}\" y=\"{first:.1}\">{name}</text>\
         <text class=\"ft-id\" x=\"{right:.1}\" y=\"{first:.1}\" text-anchor=\"end\">\
         {short}</text>\
         <text class=\"ft-state\" x=\"{left:.1}\" y=\"{second:.1}\" \
         style=\"fill:var(--{token}-ink,{color})\">{state}</text>\
         <text class=\"ft-took\" x=\"{right:.1}\" y=\"{second:.1}\" text-anchor=\"end\">\
         {took}</text></g>",
        focus = if focus { " ft-focus" } else { "" },
        id = xml_escape(&node.invocation_id),
        name = xml_escape(&cut(&node.task_func, NAME_CHARS)),
        short = xml_escape(truncate_chars(&node.invocation_id, 8)),
        took = xml_escape(&took),
        left = x + 14.0,
        right = x + CARD_W - 10.0,
        first = y + 19.0,
        second = y + 37.0,
    );
}

/// The status in a card. The longest name does not fit; the title has it.
fn short_state(status: InvocationStatus) -> &'static str {
    match status {
        InvocationStatus::ConcurrencyControlledFinal => "Refused",
        other => words::status(other),
    }
}

/// The button that loads more children.
fn more(out: &mut String, node: &FamilyTreeNode, x: f64, y: f64) {
    let count = count_words(node.hidden);
    let runs = if node.hidden == Count::Exact(1) {
        "run"
    } else {
        "runs"
    };
    let _ = write!(
        out,
        "<g class=\"ft-load-more\" data-expand-id=\"{id}\" role=\"button\" tabindex=\"0\">\
         <title>Show more of the {count} {runs} that this run started and that are not here</title>\
         <rect x=\"{x:.1}\" y=\"{y:.1}\" width=\"{MORE_W}\" height=\"{MORE_H}\" rx=\"4\"/>\
         <text x=\"{middle:.1}\" y=\"{base:.1}\" text-anchor=\"middle\">{count} more</text></g>",
        id = xml_escape(&node.invocation_id),
        middle = x + MORE_W / 2.0,
        base = y + 16.0,
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: &str, children: Vec<FamilyTreeNode>, hidden: u64) -> FamilyTreeNode {
        FamilyTreeNode {
            invocation_id: id.to_owned(),
            task_module: "rust::shop".to_owned(),
            task_func: "prepare_order".to_owned(),
            status: InvocationStatus::Success,
            created_at: "2026-10-31T08:26:00Z".parse().unwrap(),
            elapsed_secs: 1.24,
            children,
            hidden: Count::Exact(hidden),
        }
    }

    #[test]
    fn no_card_lies_over_another() {
        let root = node(
            "root",
            vec![
                node("a", vec![node("a1", vec![], 3), node("a2", vec![], 0)], 4),
                node("b", vec![], 0),
            ],
            2,
        );
        let (placed, bottom) = place(&root);
        assert_eq!(placed.len(), 5);
        assert_eq!(placed[0].y, placed[1].y, "the first child is on the row");
        for (index, one) in placed.iter().enumerate() {
            assert!(one.y + CARD_H <= bottom);
            for other in &placed[index + 1..] {
                let apart = (one.y - other.y).abs() >= CARD_H + ROW_GAP;
                assert!(one.x != other.x || apart);
            }
        }
        // The "more" of a stands in the column of its children, under the last one.
        let last = placed.iter().find(|at| at.node.invocation_id == "a2");
        assert!(placed[1].more_y.unwrap() >= last.unwrap().y + CARD_H);
    }

    #[test]
    fn the_picture_names_the_runs_and_escapes_them() {
        let mut root = node("0123456789", vec![node("child", vec![], 0)], 7);
        root.task_func = "<b>".to_owned();
        root.children[0].hidden = Count::AtLeast(10_000);
        let svg = render_family_tree_svg(&root, Some("child"));
        assert!(svg.contains("rust::shop") && svg.contains("&lt;b&gt;"));
        assert!(svg.contains(">01234567</text>") && svg.contains(">1.24 s</text>"));
        assert!(svg.contains("data-expand-id=\"0123456789\"") && svg.contains(">7 more<"));
        assert!(svg.contains(">10,000+ more<") && svg.contains("of the 10,000+ runs that"));
        assert_eq!(svg.matches("ft-node ft-focus").count(), 1);
        assert!(svg.contains("data-parent-id=\"0123456789\" data-child-id=\"child\""));
        assert!(!svg.contains("<b>"));
    }
}
