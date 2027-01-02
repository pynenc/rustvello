//! The two times of a frame, guarded (rule 16). The guard reads no clock itself:
//! the caller says what its clocks show.
//!
//! Only the wall time of a store comes from wall clocks, and from those of all keepers
//! that the writer hears ([`GroupClocks`]): one wrong clock does not count against two
//! good ones. Leases, silence and promises are measured with steady clocks.

use std::collections::BTreeMap;
use std::sync::Arc;

use rustvello_celler_repl::KeeperId;

use crate::tx::Times;

/// The most that the store's time moves in one step, microseconds. A pause of
/// any length counts as this little, so no worker is taken for dead by it.
pub const STEP: i64 = 1_000_000;
/// The wall time may run ahead of the store's time by this much per step.
const ALLOWANCE: i64 = 1_000_000;
/// How far two clocks may be apart and still agree.
const AGREE: i64 = 30_000_000;
/// Without another clock, a jump is believed after it stood for so long.
const PATIENCE: u64 = 10_000_000;
/// A place that said nothing for so long does not count any more. Places answer several
/// times a second.
const LATELY: u64 = 60_000_000;

/// What the clocks of this machine show, microseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Moment {
    /// Never goes back; its zero means nothing.
    pub steady: u64,
    /// Since 1970.
    pub wall: i64,
}

/// Where a store gets the time from; a test puts its own clocks here.
pub type Clocks = Arc<dyn Fn() -> Moment + Send + Sync>;

/// The clocks of this machine.
pub fn machine_clocks() -> Clocks {
    Arc::new(moment)
}

/// What they show now.
pub(crate) fn moment() -> Moment {
    Moment {
        steady: steady(),
        wall: chrono::Utc::now().timestamp_micros(),
    }
}

/// A clock that never goes back and goes on while the machine sleeps,
/// microseconds: a sleeping keeper must not believe that no time has passed.
#[cfg(unix)]
pub(crate) fn steady() -> u64 {
    use rustix::time::{clock_gettime, ClockId};
    #[cfg(any(target_os = "linux", target_os = "android"))]
    let clock = ClockId::Boottime;
    // On macOS this one counts while the machine sleeps.
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    let clock = ClockId::Monotonic;
    let now = clock_gettime(clock);
    let seconds = u64::try_from(now.tv_sec).unwrap_or_default();
    seconds * 1_000_000 + u64::try_from(now.tv_nsec).unwrap_or_default() / 1_000
}

/// The first time is a day, as of a machine that runs for a day: a time some minutes ago
/// must be there too, and 0 says that there was none.
#[cfg(not(unix))]
pub(crate) fn steady() -> u64 {
    const FIRST: u64 = 86_400_000_000;
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    let start = START.get_or_init(std::time::Instant::now);
    u64::try_from(start.elapsed().as_micros()).map_or(u64::MAX, |passed| FIRST + passed)
}

/// What the clocks outside this machine say.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Witness {
    /// There is no other clock: this machine's own is trusted.
    None,
    /// There is one, and it has not answered yet.
    Waiting,
    /// It is not earlier than the first and not later than the second of these wall
    /// times. They are the same when a majority knows, this machine's clock included.
    /// Of two clocks nobody can say which one is right.
    Says(i64, i64),
}

/// How far `time` is outside of these two, when clocks may not differ so much.
fn apart(time: i64, from: i64, to: i64) -> Option<i64> {
    let by = time.saturating_sub(time.clamp(from, to));
    (by.unsigned_abs() > AGREE.unsigned_abs()).then_some(by)
}

/// This machine's clock, or the other time when they are too far apart.
fn near(own: i64, other: i64) -> i64 {
    if apart(own, other, other).is_some() {
        other
    } else {
        own
    }
}

/// A time for people, from microseconds.
fn span(micros: u64) -> String {
    let seconds = micros / 1_000_000;
    match seconds {
        0..=119 => format!("{seconds} s"),
        120..=7_199 => format!("{} min", seconds / 60),
        7_200..=172_799 => format!("{} h", seconds / 3_600),
        _ => format!("{} days", seconds / 86_400),
    }
}

/// "23 h ahead of ..", "5 min behind ..".
pub(crate) fn off_by(by: i64) -> String {
    let way = if by > 0 { "ahead of" } else { "behind" };
    format!("{} {way}", span(by.unsigned_abs()))
}

/// What is wrong with these clocks, and what the store does.
fn trouble(own: i64, from: i64, to: i64) -> Option<String> {
    if let Some(by) = apart(own, from, to) {
        let by = off_by(by);
        return Some(format!(
            "this machine's clock is {by} the others, and the store goes by theirs"
        ));
    }
    apart(to, from, from).map(|by| {
        let by = span(by.unsigned_abs());
        format!(
            "the clocks are {by} apart, and no majority says which ones are right: the store \
             goes by the earlier ones"
        )
    })
}

/// What a clock showed at a steady time of this machine. It went on since.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Shown {
    pub wall: i64,
    pub at: u64,
}

impl Shown {
    fn now(self, steady: u64) -> i64 {
        let since = i64::try_from(steady.saturating_sub(self.at)).unwrap_or(i64::MAX);
        self.wall.saturating_add(since)
    }
}

/// What the clock of the referee showed, if it answered, and the steady time then.
pub(crate) type Heard = (Option<i64>, u64);

/// The clock of the referee.
#[derive(Debug, Default, PartialEq, Eq)]
enum Outside {
    #[default]
    Unknown,
    /// It has none.
    None,
    At(Shown),
}

/// The clocks that a keeper hears of. Every message between keepers says what time it
/// is, so nobody has to ask and nobody waits.
#[derive(Default)]
pub(crate) struct GroupClocks {
    places: BTreeMap<KeeperId, Shown>,
    /// What the last writer that this keeper heard took for right.
    writer: Option<Shown>,
    referee: Outside,
}

impl GroupClocks {
    /// The referee answered. `None`: it has no clock. One that does not answer leaves
    /// things as they are, for without it the own clock could be believed alone.
    pub fn referee(&mut self, heard: Option<Heard>) {
        match heard {
            Some((Some(wall), at)) => self.referee = Outside::At(Shown { wall, at }),
            Some((None, _)) => {}
            None => self.referee = Outside::None,
        }
    }

    /// A writer said that this is the time.
    pub fn writer(&mut self, shown: Shown) {
        self.writer = Some(shown);
    }

    /// The clock of this place showed this.
    pub fn place(&mut self, id: KeeperId, shown: Shown) {
        self.places.insert(id, shown);
        self.places.retain(|_, one| is_recent(*one, shown.at));
    }

    fn by_referee(&self, steady: u64) -> Option<i64> {
        match &self.referee {
            Outside::At(shown) => Some(shown.now(steady)),
            _ => None,
        }
    }

    /// The middle of all clocks that are known, the own one included.
    pub fn witness(&self, own: Moment) -> Witness {
        let places = self
            .places
            .values()
            .filter(|one| is_recent(**one, own.steady));
        let places = places.map(|one| one.now(own.steady));
        let mut all: Vec<i64> = places.chain(self.by_referee(own.steady)).collect();
        if all.is_empty() {
            // The writer before this one is away. Its time still tells whether the own
            // clock is ahead, and the store cannot go back after it has followed that.
            all.extend(self.writer.map(|said| said.now(own.steady)));
        }
        if all.is_empty() {
            return match self.referee {
                Outside::Unknown => Witness::Waiting,
                _ => Witness::None,
            };
        }
        all.push(own.wall);
        all.sort_unstable();
        Witness::Says(all[(all.len() - 1) / 2], all[all.len() / 2])
    }

    /// What the writer tells the others.
    pub fn time(&self, own: Moment) -> i64 {
        match self.witness(own) {
            Witness::Says(from, _) => near(own.wall, from),
            _ => own.wall,
        }
    }

    /// How far the clock of this machine is from the time of the others, when that is
    /// too far. A copy believes its writer, and else the referee.
    pub fn own_apart(&self, own: Moment, leads: bool) -> Option<i64> {
        if let (true, Witness::Says(from, to)) = (leads, self.witness(own)) {
            return apart(own.wall, from, to);
        }
        let writer = self.writer.filter(|_| !leads);
        let right = writer.map(|said| said.now(own.steady));
        let right = right.or_else(|| self.by_referee(own.steady))?;
        apart(own.wall, right, right)
    }

    /// The places whose clocks are off, and by how much. When no majority says what is
    /// right, those that are far from this machine's clock.
    pub fn places_apart(&self, own: Moment) -> Vec<(KeeperId, i64)> {
        let Witness::Says(from, to) = self.witness(own) else {
            return Vec::new();
        };
        let (from, to) = match apart(to, from, from) {
            Some(_) => (own.wall, own.wall),
            None => (from, to),
        };
        let places = self.places.iter();
        let places = places.filter(|(_, one)| is_recent(**one, own.steady));
        places
            .filter_map(|(id, one)| Some((*id, apart(one.now(own.steady), from, to)?)))
            .collect()
    }
}

/// It was heard lately.
fn is_recent(one: Shown, steady: u64) -> bool {
    steady.saturating_sub(one.at) <= LATELY
}

pub struct Clock {
    last: Times,
    at: Option<u64>,
    ahead_since: Option<u64>,
    off: Option<String>,
    paused: bool,
}

impl Clock {
    /// Goes on after the times of the last frame.
    pub fn after(last: Times) -> Self {
        Self {
            last,
            at: None,
            ahead_since: None,
            off: None,
            paused: true,
        }
    }

    /// The times of the next frame.
    ///
    /// The wall time never goes back. When the clocks are behind it, it goes on at half
    /// speed until they have caught up: it cannot stand still, for then nothing that
    /// waits for a time would ever come.
    pub fn next(&mut self, now: Moment, witness: Witness) -> Times {
        let first = self.at.is_none();
        let passed = self.at.map_or(0, |at| {
            i64::try_from(now.steady.saturating_sub(at)).unwrap_or(i64::MAX)
        });
        self.at = Some(now.steady.max(self.at.unwrap_or_default()));
        let step = passed.min(STEP);
        self.paused = first || passed > STEP;
        let (from, to, why) = self.compare(now, passed, first, witness);
        let last = self.last.wall;
        let wall = if from >= last {
            from
        } else if to > last {
            to.min(last.saturating_add(passed))
        } else {
            last.saturating_add(passed / 2)
        };
        let ahead = wall.saturating_sub(to);
        self.off = if ahead > ALLOWANCE {
            let ahead = span(ahead.unsigned_abs());
            let slow = format!(
                "the store's time is {ahead} ahead of the clocks, and goes at half speed until \
                 they have caught up"
            );
            Some(match why {
                Some(why) => format!("{why}; {slow}"),
                None => slow,
            })
        } else {
            why
        };
        self.last = Times {
            wall,
            store: self.last.store.saturating_add(step),
        };
        self.last
    }

    /// The wall time is not before the first of these, and need not be after the second
    /// one; and what is wrong with the clocks.
    fn compare(
        &mut self,
        now: Moment,
        passed: i64,
        first: bool,
        witness: Witness,
    ) -> (i64, i64, Option<String>) {
        let own = now.wall;
        if let Witness::Says(from, to) = witness {
            self.ahead_since = None;
            return (near(own, from), near(own, to), trouble(own, from, to));
        }
        let ahead = own.saturating_sub(self.last.wall);
        // The process slept, or nobody asked for a while: both clocks of this machine
        // went on. At a start there is nothing to compare.
        let alone = witness == Witness::None
            && (first
                || ahead.saturating_sub(passed) <= AGREE
                || self
                    .ahead_since
                    .is_some_and(|since| now.steady.saturating_sub(since) >= PATIENCE));
        if alone || ahead <= passed.saturating_add(ALLOWANCE) {
            self.ahead_since = None;
            return (own, own, None);
        }
        let since = *self.ahead_since.get_or_insert(now.steady);
        // An answer of the other clock is a matter of moments. If it does not come,
        // people have to know why the time of the store is another one.
        let silent = now.steady.saturating_sub(since) >= PATIENCE;
        let why = (witness == Witness::None || silent).then(|| {
            let ahead = span(ahead.unsigned_abs());
            format!("this machine's clock jumped {ahead} ahead and nothing confirms it")
        });
        (i64::MIN, own, why)
    }

    /// The last step was cut: signs of life that wait come before anything that
    /// is due.
    pub fn paused(&self) -> bool {
        self.paused
    }

    /// CLOCK OFF, with the reason.
    pub fn off(&self) -> Option<&str> {
        self.off.as_deref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: i64 = 1_000_000;

    fn moment(steady: i64, wall: i64) -> Moment {
        Moment {
            steady: steady as u64,
            wall,
        }
    }

    fn started() -> Clock {
        let mut clock = Clock::after(Times {
            wall: 100 * S,
            store: 5 * S,
        });
        let first = clock.next(moment(0, 200 * S), Witness::None);
        assert_eq!((first.wall, first.store), (200 * S, 5 * S));
        clock
    }

    #[test]
    fn a_pause_of_any_length_moves_the_stores_time_by_one_capped_step() {
        let mut clock = started();
        assert_eq!(
            clock
                .next(moment(S / 2, 200 * S + S / 2), Witness::None)
                .store,
            5 * S + S / 2
        );
        assert!(!clock.paused());
        let after = clock.next(moment(3_600 * S, 3_800 * S), Witness::None);
        assert_eq!(after.store, 5 * S + S / 2 + STEP);
        assert_eq!(after.wall, 3_800 * S, "both clocks of the machine agree");
        assert!(clock.paused());
        assert_eq!(clock.off(), None);
    }

    #[test]
    fn the_wall_time_never_goes_back() {
        let mut clock = started();
        let back = clock.next(moment(S, 150 * S), Witness::None);
        assert_eq!(back.wall, 200 * S + S / 2, "and it does not stand still");
        assert!(clock.off().is_some());
        let right = clock.next(moment(2 * S, 202 * S), Witness::None);
        assert_eq!(right.wall, 202 * S);
        assert_eq!(clock.off(), None);
    }

    #[test]
    fn a_large_step_needs_the_other_clock_to_agree() {
        let mut clock = started();
        let jump = 9_000 * S;
        let next = clock.next(moment(S, jump), Witness::Says(201 * S, 201 * S));
        assert_eq!(next.wall, 201 * S);
        assert!(clock.off().is_some());
        let next = clock.next(moment(2 * S, jump + S), Witness::Says(jump, jump));
        assert_eq!(next.wall, jump + S);
        assert_eq!(clock.off(), None);
    }

    #[test]
    fn a_jump_without_another_clock_is_believed_after_a_while() {
        let mut clock = started();
        let jump = 9_000 * S;
        for second in 1..=10 {
            let next = clock.next(moment(second * S, jump + second * S), Witness::None);
            assert_eq!(next.wall, (200 + second) * S);
            assert!(clock.off().is_some());
        }
        let next = clock.next(moment(11 * S, jump + 11 * S), Witness::None);
        assert_eq!(next.wall, jump + 11 * S);
        assert_eq!(clock.off(), None);
    }

    #[test]
    fn a_start_waits_for_the_other_clock_before_a_large_step() {
        let mut clock = Clock::after(Times {
            wall: 100 * S,
            store: 0,
        });
        assert_eq!(
            clock.next(moment(0, 900 * S), Witness::Waiting).wall,
            100 * S
        );
        assert_eq!(clock.off(), None);
        let other = Witness::Says(900 * S, 900 * S);
        assert_eq!(clock.next(moment(S, 901 * S), other).wall, 901 * S);
    }

    #[test]
    fn a_time_that_stands_still_for_an_other_clock_that_is_silent_is_said() {
        let mut clock = Clock::after(Times {
            wall: 100 * S,
            store: 0,
        });
        clock.next(moment(0, 900 * S), Witness::Waiting);
        assert_eq!(clock.off(), None);
        clock.next(moment(60 * S, 960 * S), Witness::Waiting);
        assert!(clock.off().is_some());
        let other = Witness::Says(961 * S, 961 * S);
        clock.next(moment(61 * S, 961 * S), other);
        assert_eq!(clock.off(), None);
    }

    /// Fails if a store stands still, for a day perhaps, after one writer with a wrong
    /// clock: nothing that is planned or waits for a time would come.
    #[test]
    fn a_store_that_is_ahead_of_the_clocks_goes_on_at_half_speed() {
        const HOUR: i64 = 3_600 * S;
        let mut clock = Clock::after(Times {
            wall: 100 * S + HOUR,
            store: 5 * S,
        });
        let mut last = clock.next(moment(0, 100 * S), Witness::None);
        assert_eq!(last.wall, 100 * S + HOUR);
        for second in 1..=60 {
            let next = clock.next(moment(second * S, (100 + second) * S), Witness::None);
            assert!(next.wall > last.wall, "never back, never still");
            assert_eq!(next.store, last.store + S, "leases go on as always");
            last = next;
        }
        assert_eq!(last.wall, 100 * S + HOUR + 30 * S);
        let off = clock.off().unwrap();
        assert!(off.contains("59 min ahead"), "{off}");
        // After twice the time that it was ahead they are together again.
        let met = clock.next(moment(2 * HOUR, 100 * S + 2 * HOUR), Witness::None);
        assert_eq!((met.wall, clock.off()), (100 * S + 2 * HOUR, None));
    }

    const DAY: i64 = 86_400 * S;
    const NOW: i64 = 1_000 * DAY;

    /// The clocks of a writer that heard these places a moment ago, and its own one.
    fn group(own: i64, places: &[i64]) -> (GroupClocks, Moment) {
        let mut clocks = GroupClocks::default();
        clocks.referee(None);
        for (id, off) in (1..).zip(places) {
            let wall = NOW + off;
            clocks.place([id; 16], Shown { wall, at: 0 });
        }
        (clocks, moment(S, NOW + S + own))
    }

    /// Of a writer whose store had the right time at first, after these seconds.
    fn wall_after(seconds: i64, own: i64, places: &[i64]) -> (i64, Option<String>) {
        let (clocks, _) = group(own, places);
        let last = Times {
            wall: NOW,
            store: 0,
        };
        let mut clock = Clock::after(last);
        for second in 0..=seconds {
            let now = moment(second * S, NOW + second * S + own);
            clock.next(now, clocks.witness(now));
        }
        (clock.last.wall - NOW, clock.off.clone())
    }

    /// Fails if one wrong clock sets the time of a store although two others are right.
    #[test]
    fn a_majority_of_the_clocks_sets_the_time_of_the_store() {
        for (own, places) in [(DAY, [0, 0]), (-DAY, [0, 0]), (0, [DAY, 0]), (0, [0, -DAY])] {
            let (wall, off) = wall_after(20, own, &places);
            assert_eq!(wall, 20 * S, "{own} {places:?}");
            assert_eq!(off.is_some(), own != 0, "{off:?}");
            let (clocks, now) = group(own, &places);
            assert_eq!(clocks.time(now), NOW + S, "the writer says the right time");
            assert_eq!(clocks.own_apart(now, true), (own != 0).then_some(own));
            let wrong = places.iter().position(|off| *off != 0);
            let wrong = wrong.map(|at| ([at as u8 + 1; 16], places[at]));
            assert_eq!(clocks.places_apart(now), Vec::from_iter(wrong));
        }
        // Clocks that differ a little are all right, and the own one is taken.
        assert_eq!(wall_after(20, 9 * S, &[0, -9 * S]), (29 * S, None));
    }

    /// Of two clocks nobody knows which one is right. A store can always go forward
    /// later, and never back.
    #[test]
    fn of_two_clocks_the_earlier_one_counts() {
        for (own, other) in [(DAY, 0), (0, DAY)] {
            let (wall, off) = wall_after(20, own, &[other]);
            assert_eq!(wall, 20 * S, "{own} {other}");
            assert!(off.unwrap().contains("24 h apart"));
            let (clocks, now) = group(own, &[other]);
            assert_eq!(clocks.time(now), NOW + S);
            assert_eq!(clocks.places_apart(now), [([1; 16], other - own)]);
        }
        // One that is behind does not slow the store down.
        assert_eq!(wall_after(20, -DAY, &[0]).0, 20 * S);
        assert_eq!(wall_after(20, 0, &[-DAY]).0, 20 * S);
        // A writer whose only place is gone for long goes by its own clock again.
        let (clocks, _) = group(0, &[-DAY]);
        let later = moment(3_600 * S, NOW + 3_600 * S);
        assert_eq!(clocks.witness(later), Witness::None);
    }

    /// Fails if only a referee with a clock could tell a copy that its own one is wrong,
    /// or if that copy takes the store along when it is the last one.
    #[test]
    fn a_copy_learns_from_its_writer_that_its_clock_is_wrong() {
        let mut clocks = GroupClocks::default();
        let now = moment(S, NOW + S + DAY);
        assert_eq!(clocks.witness(now), Witness::Waiting);
        clocks.referee(None);
        assert_eq!(clocks.witness(now), Witness::None);
        assert_eq!(clocks.own_apart(now, false), None, "it hears nobody");
        clocks.writer(Shown { wall: NOW, at: 0 });
        assert_eq!(clocks.own_apart(now, false), Some(DAY));
        assert_eq!(off_by(DAY), "24 h ahead of");
        assert_eq!(off_by(-300 * S), "5 min behind");
        // The writer is lost, and this one goes on alone.
        assert_eq!(clocks.witness(now), Witness::Says(NOW + S, NOW + S + DAY));
        assert_eq!(clocks.time(now), NOW + S);
    }

    #[test]
    fn the_time_of_a_referee_that_does_not_answer_goes_on() {
        let mut clocks = GroupClocks::default();
        clocks.referee(Some((None, 5)));
        let unknown = "one lost answer says nothing";
        assert_eq!(clocks.referee, Outside::Unknown, "{unknown}");
        clocks.referee(Some((Some(1_000), 10)));
        clocks.referee(Some((None, 20)));
        assert_eq!(clocks.by_referee(20), Some(1_010), "it was heard before");
        clocks.referee(None);
        assert_eq!(clocks.referee, Outside::None, "it has no clock");
    }
}
