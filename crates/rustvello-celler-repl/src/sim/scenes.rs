//! Runs that go another way than "any faults, and then none": one keeper that
//! stays broken for good, and keepers that come and go together.

use super::{letter, Checked, Event, Input, Node, Sim, Step, FAULTS, LIMIT, START, WELL_WITHIN};

/// While one keeper is ill, the others accept something at least this often. Its
/// worst case: it takes the role once, and the others wait until its time to begin
/// and its promise are over.
const GAP: u64 = 4 * START;
/// So long the others are watched.
const WATCHED: u64 = 6 * START;
/// A driver waits so long for a keeper that may not leave yet, and so long for one
/// that is the last full copy.
const EXIT_AFTER: u64 = 3 * LIMIT;
const LAST_COPY_WAITS: u64 = 10 * LIMIT;

/// What is wrong with a keeper for good.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Ill {
    SlowDisk,
    /// It hears the others, and nobody hears it.
    Dumb,
    /// The others hear it, and it hears nobody.
    Deaf,
    /// Its process dies again and again.
    Restarts,
}

impl Sim {
    // ---- one keeper stays broken ----

    /// One of them, while all is well with the others: of two that are broken at once
    /// nobody can say which one is.
    pub(super) fn live_with_ill_one(&mut self) -> Checked {
        self.wait_for("nothing else is wrong", Self::all_are_fine)?;
        let count = self.machines.len();
        let ill = self.any_below(count);
        let (kind, text) = [
            (Ill::SlowDisk, "a disk stays slow"),
            (Ill::Dumb, "nobody hears a keeper"),
            (Ill::Deaf, "a keeper hears nobody"),
            (Ill::Restarts, "a keeper dies again and again"),
        ][self.any_below(4)];
        self.count(text);
        self.note(|_| format!("---- from now on: {text}: {} ----", letter(ill)));
        self.ill = Some((ill, kind));
        for other in (0..count).filter(|other| *other != ill) {
            match kind {
                Ill::Dumb => self.cuts.insert((ill, other), u64::MAX),
                Ill::Deaf => self.cuts.insert((other, ill), u64::MAX),
                Ill::SlowDisk | Ill::Restarts => None,
            };
        }
        if kind == Ill::Restarts {
            self.at(self.now, Event::Ill);
        }
        let end = self.now + WATCHED;
        let (mut accepted, mut at) = (self.accepted.len(), self.now);
        while self.now < end {
            self.step()?;
            if self.accepted.len() != accepted {
                (accepted, at) = (self.accepted.len(), self.now);
            } else if self.now > at + GAP {
                return Err(format!(
                    "{text}, and the others accept nothing for {GAP} ms: {:?}",
                    self.record
                ));
            }
        }
        self.wait_for("the others are listed and answer", |sim| {
            sim.is_well_without(ill)
        })
    }

    pub(super) fn dies_again(&mut self) {
        let Some((ill, Ill::Restarts)) = self.ill else {
            return;
        };
        if self.machines[ill].node.is_some() {
            self.crash_for(ill, 300);
        }
        let pause = self.random.between(100, 1_500);
        self.at(self.now + pause, Event::Ill);
    }

    fn all_are_fine(&self) -> bool {
        self.machines.iter().all(|this| {
            let clock = this.clock_off_until + 2_000 <= self.now;
            let disk = this.disk_away_until == 0 && !this.fail_next_sync;
            this.node.is_some() && clock && disk && !this.retiring && this.frozen_until <= self.now
        }) && self.well()
            // A process that was to leave before may still end.
            && self.now > FAULTS + 3_100
    }

    fn is_well_without(&self, ill: usize) -> bool {
        let count = self.machines.len();
        let writer = (0..count).find(|machine| self.answers(*machine));
        writer.is_some_and(|writer| !self.machines[writer].submits_wait)
            && (0..count).all(|machine| machine == ill || self.is_listed(machine))
    }

    // ---- keepers that come and go together ----

    /// From one to six and back to one, or all stop and start again.
    pub(super) fn live_as_crowd(&mut self) -> Checked {
        self.accepts_more()?;
        for _ in 0..self.random.between(3, 5) {
            self.all_start();
            let until = self.now + self.random.between(50, 4_000);
            while self.now < until {
                self.step()?;
            }
            if self.random.chance(250) {
                self.all_stop()?;
            } else {
                self.all_but_one_stop()?;
            }
        }
        self.count("runs");
        *self.counts.entry("frames").or_default() += self.accepted.len() as u64;
        Ok(())
    }

    fn all_start(&mut self) {
        for machine in std::mem::take(&mut self.stops).into_keys() {
            let at = self.now + self.random.between(0, 1_500);
            self.at(at, Event::Start(machine));
        }
    }

    /// They come back with what they had.
    fn all_stop(&mut self) -> Checked {
        self.count("all stop together");
        self.keep_folders = true;
        for machine in 0..self.machines.len() {
            let late = self.random.between(0, 100);
            self.stop(machine, late);
        }
        self.all_are_gone()?;
        self.all_start();
        self.accepts_more()
    }

    /// The others go for good, with their folders. The one that stays has the store,
    /// or is just copying it from the writer.
    fn all_but_one_stop(&mut self) -> Checked {
        self.keep_folders = false;
        let count = self.machines.len();
        let writer = (0..count).find(|machine| self.machines[*machine].leading.is_some());
        let writer = writer.map(|writer| self.folders[self.machines[writer].folder].id);
        let copying: Vec<usize> = self
            .copying
            .iter()
            .filter(|(machine, from)| Some(**from) == writer && !self.is_listed(**machine))
            .map(|(machine, _)| *machine)
            .collect();
        let listed: Vec<usize> = (0..count)
            .filter(|machine| self.is_listed(*machine) && self.machines[*machine].node.is_some())
            .collect();
        let copies = !copying.is_empty() && self.random.chance(700);
        let among = if copies { copying } else { listed };
        if among.is_empty() {
            // Between two processes: the next round is better.
            return Ok(());
        }
        let stays = among[self.any_below(among.len())];
        self.note(|_| format!("---- only {} stays ----", letter(stays)));
        if copies {
            self.count("the one that stays still copies");
        }
        for machine in (0..count).filter(|machine| *machine != stays) {
            // A writer that goes earlier could give the role to one that goes too,
            // and that one knows nothing of the copy.
            let late = if copies {
                0
            } else {
                self.random.between(0, 500)
            };
            self.stop(machine, late);
        }
        self.all_are_gone()?;
        self.accepts_more()?;
        self.wait_for("the one that stayed answers", |sim| sim.answers(stays))
    }

    /// Somebody stops this keeper, `late` ms from now.
    fn stop(&mut self, machine: usize, late: u64) {
        self.stops.insert(machine, self.now + late);
        if self.machines[machine].node.is_none() {
            // It copies, or was about to start.
            self.goes(machine);
            return;
        }
        self.machines[machine].retiring = true;
        self.step_in(late, machine, Step::Input(Input::Retire));
        self.step_in(late + EXIT_AFTER, machine, Step::Exit);
    }

    /// Its process ends, and its folder goes with it if others go on.
    pub(super) fn goes(&mut self, machine: usize) {
        self.end_life(machine);
        if !self.keep_folders {
            self.new_folder(machine);
        }
    }

    /// The driver does not wait for ever for a keeper that may not leave yet.
    pub(super) fn waited_enough(&mut self, machine: usize) {
        let told = self.stops.get(&machine).copied().unwrap_or(0);
        let node = self.machines[machine].node.as_ref();
        if node.is_some_and(Node::is_last_copy) && self.now < told + LAST_COPY_WAITS {
            self.step_in(LIMIT / 10, machine, Step::Exit);
            return;
        }
        self.count("left without a word");
        self.goes(machine);
    }

    /// Whether somebody who goes on copies the store from this keeper, or has it and
    /// is not listed yet.
    pub(super) fn is_copied(&mut self, machine: usize) -> bool {
        let id = self.folders[self.machines[machine].folder].id;
        let mut copiers: Vec<usize> = self.copying.keys().copied().collect();
        copiers.retain(|copier| self.is_listed(*copier));
        for copier in copiers {
            self.copying.remove(&copier);
        }
        let mut copying = self.copying.iter();
        copying.any(|(copier, from)| *from == id && !self.stops.contains_key(copier))
    }

    fn is_listed(&self, machine: usize) -> bool {
        let id = self.folders[self.machines[machine].folder].id;
        let record = self.record.as_ref();
        record.is_some_and(|record| record.list.iter().any(|place| place.id == id))
    }

    fn any_below(&mut self, count: usize) -> usize {
        usize::try_from(self.random.below(count as u64)).unwrap_or(0)
    }

    fn all_are_gone(&mut self) -> Checked {
        self.wait_for("all that were told to stop are gone", |sim| {
            let mut told = sim.stops.keys();
            told.all(|machine| sim.machines[*machine].node.is_none())
        })
    }

    fn accepts_more(&mut self) -> Checked {
        let before = self.accepted.len();
        self.wait_for("three more frames are accepted", |sim| {
            sim.accepted.len() > before + 2
        })
    }

    fn wait_for(&mut self, what: &str, done: impl Fn(&Self) -> bool) -> Checked {
        let until = self.now + WELL_WITHIN;
        while !done(self) {
            if self.now > until {
                return Err(format!(
                    "after {WELL_WITHIN} ms still not: {what}: {:?}",
                    self.record
                ));
            }
            self.step()?;
        }
        Ok(())
    }
}
