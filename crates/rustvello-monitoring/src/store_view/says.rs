//! What the keepers say of themselves: the lines of their status pages.

use rustvello_core::store_story::{KeeperPage, Risk, StateLine, StoryRole};

use super::{risk_class, words};

/// One line of a status page, with what to do about it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Said {
    /// The short name of who says it; empty where that is clear.
    pub keeper: String,
    /// `DAMAGE: ..`
    pub text: String,
    pub what_to_do: String,
    pub risk: &'static str,
    pub risk_class: &'static str,
}

/// The lines of one keeper.
pub(super) fn said(keeper: &str, lines: &[StateLine]) -> Vec<Said> {
    let lines = lines.iter().map(|line| Said {
        keeper: keeper.to_owned(),
        text: line.text.clone(),
        what_to_do: line.what_to_do.clone(),
        risk: words::risk(line.risk),
        risk_class: risk_class(line.risk),
    });
    lines.collect()
}

pub(super) fn worst(lines: &[StateLine]) -> Risk {
    lines.iter().map(|line| line.risk).max().unwrap_or_default()
}

/// The keepers of a store that does not answer: each was asked itself.
#[derive(Debug, Clone)]
pub struct Own {
    pub risk: &'static str,
    pub risk_class: &'static str,
    pub sentence: String,
    pub keepers: Vec<OwnPage>,
}

#[derive(Debug, Clone)]
pub struct OwnPage {
    /// Its address.
    pub name: String,
    pub short: String,
    pub role: &'static str,
    /// Empty: it says `OK`.
    pub says: Vec<Said>,
}

pub fn own(pages: &[KeeperPage]) -> Own {
    let names: Vec<&str> = pages.iter().map(|page| page.name.as_str()).collect();
    let shorts = words::short_names(&names);
    let heard: Vec<&KeeperPage> = pages
        .iter()
        .filter(|page| !matches!(page.role, StoryRole::Away | StoryRole::Stopped))
        .collect();
    let writer = pages
        .iter()
        .zip(&shorts)
        .find(|(page, _)| page.role == StoryRole::Writer);
    let sentence = match writer {
        _ if pages.is_empty() => "No keeper could be asked what it does.".to_owned(),
        Some((_, writer)) => {
            format!("{writer} says that it writes, but the store does not answer the monitor.")
        }
        None if heard.is_empty() => {
            "No keeper answers: calls to the store wait until one is back.".to_owned()
        }
        None => "Nobody writes: calls to the store wait until a keeper takes over.".to_owned(),
    };
    let lines = heard.iter().map(|page| worst(&page.lines)).max();
    let (risk, class) = match lines.unwrap_or_default() {
        _ if writer.is_none() && !pages.is_empty() => (words::risk(Risk::High), "k-high"),
        Risk::None => ("Not known", "k-unknown"),
        risk => (words::risk(risk), risk_class(risk)),
    };
    let keepers = pages.iter().zip(&shorts).map(|(page, short)| OwnPage {
        name: page.name.clone(),
        short: short.clone(),
        role: words::role(page.role),
        says: said("", &page.lines),
    });
    Own {
        risk,
        risk_class: class,
        sentence,
        keepers: keepers.collect(),
    }
}
