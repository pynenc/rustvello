//! The calls that wait to be decided: one line for each [`Importance`].
//!
//! When more calls come than the store can decide, those that end a run or begin one
//! go first. Then the work that is there gets less, and not more.

use std::collections::VecDeque;

use crate::call::{line_of, Importance, Job};

/// Every so many calls one comes from the last line, also when the others never get
/// empty.
const SHARE: u32 = 8;

pub(crate) struct Waiting {
    pub job: Box<dyn Job>,
    /// A read that a copy may answer.
    pub near: bool,
    /// When it came, steady microseconds.
    pub since: u64,
}

#[derive(Default)]
pub(crate) struct Lines {
    lines: [VecDeque<Waiting>; 3],
    taken: u32,
}

impl Lines {
    pub fn push(&mut self, waiting: Waiting) {
        let line = line_of(waiting.job.name());
        self.lines[line as usize].push_back(waiting);
    }

    /// The next one. `strict`: the last line gets no share.
    pub fn pop(&mut self, strict: bool) -> Option<Waiting> {
        self.taken = self.taken.wrapping_add(1);
        if !strict && self.taken.is_multiple_of(SHARE) {
            let rest = &mut self.lines[Importance::Rest as usize];
            if let Some(waiting) = rest.pop_front() {
                return Some(waiting);
            }
        }
        self.lines.iter_mut().find_map(VecDeque::pop_front)
    }

    pub fn is_empty(&self) -> bool {
        self.lines.iter().all(VecDeque::is_empty)
    }

    /// All of them, and none is left.
    pub fn drain(&mut self) -> Vec<Box<dyn Job>> {
        let all = self.lines.iter_mut().flat_map(|line| line.drain(..));
        all.map(|waiting| waiting.job).collect()
    }
}

#[cfg(test)]
mod tests {
    use rustvello_core::error::RustvelloError;

    use super::*;
    use crate::call::Kind;
    use crate::tx::Tx;

    struct Named(&'static str);

    impl Job for Named {
        fn name(&self) -> &'static str {
            self.0
        }
        fn kind(&self) -> Kind {
            Kind::Write
        }
        fn app(&self) -> Option<&str> {
            None
        }
        fn decide(&mut self, _: &mut Tx<'_>) -> bool {
            true
        }
        fn fail(&mut self, _: RustvelloError) {}
        fn finish(self: Box<Self>) -> Option<Box<dyn Job>> {
            None
        }
    }

    fn lines(names: &[&'static str]) -> Lines {
        let mut lines = Lines::default();
        for name in names {
            lines.push(Waiting {
                job: Box::new(Named(name)),
                near: false,
                since: 0,
            });
        }
        lines
    }

    fn order(lines: &mut Lines, strict: bool) -> Vec<&'static str> {
        std::iter::from_fn(|| lines.pop(strict))
            .map(|waiting| waiting.job.name())
            .collect()
    }

    #[test]
    fn ends_go_first_then_claims_then_the_rest() {
        let mut lines = lines(&["Submit", "Claim", "SetStatus", "Submit", "Start"]);
        let order = order(&mut lines, false);
        assert_eq!(order, ["SetStatus", "Start", "Claim", "Submit", "Submit"]);
        assert!(lines.is_empty());
    }

    #[test]
    fn the_last_line_gets_its_share_while_the_others_never_end() {
        let mut names = vec!["SetStatus"; 100];
        names.extend(["Submit"; 2]);
        let order_of = |strict| order(&mut lines(&names), strict);
        let first = |order: &[&str]| order.iter().position(|name| *name == "Submit");
        assert_eq!(first(&order_of(false)), Some(SHARE as usize - 1));
        assert_eq!(first(&order_of(true)), Some(100), "without a share");
    }
}
