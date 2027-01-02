//! The list of tables, and the rows by subject.
//!
//! What the store writes is a format ([`FORMAT`]), and stores outlive programs. A test
//! (pinned.rs) has an example of the bytes of every row and fails when they change.
//! Then this is a new format N, in these steps (rule 26):
//!
//! 1. Raise [`FORMAT`] to N.
//! 2. - A row gets another field, or another type of one: copy the struct as it was
//!      (`StatV1`), with its two conversions, and name it in [`crate::row::Row::OLDER`]
//!      with a number that nobody used: `Older::of::<StatV1>(90, N - 1)`.
//!    - A new table, or another key (that is a new table too): give it
//!      `const SINCE: u32 = N`.
//!    - A new value of an enum, at its end: the call that would write it asks
//!      `tx.state().format() >= N` first.
//! 3. Add an example of the new bytes to pinned.rs. The old one stays.
//!
//! The new program then reads format N - 1 and N, and writes N - 1 until somebody runs
//! `rustvello celler finalize`. A number is never changed and never used again; an
//! older shape goes only when no store, backup or file of finished runs can have it.

mod base;
pub mod cold;
pub mod format;
#[cfg(test)]
pub(crate) mod made_up;
#[cfg(test)]
mod pinned;
pub mod queue;
pub mod state;
pub mod store;
pub mod story;
pub mod trigger;
pub mod work;

pub use base::*;

use std::borrow::Cow;

use crate::row::{in_newest_shape, in_todays_shape, InTables, Row, Table};
use crate::state::{App, Index, Unreadable};

/// The newest format that this program reads and can write.
pub const FORMAT: u32 = 1;
/// The format of a store that does not say its own ([`format::StoreFormat`]).
pub const FIRST: u32 = 1;

macro_rules! tables {
    ($($id:literal $field:ident $row:ty;)*) => {
        #[derive(Default)]
        pub struct Tables {
            $(pub(crate) $field: Table<$row>,)*
        }

        /// Number and name of every table, in the order of a snapshot.
        pub const TABLES: &[(u8, &str)] = &[$(($id, stringify!($field)),)*];

        $(impl InTables for $row {
            const TABLE: u8 = $id;
            const NAME: &'static str = stringify!($field);
            fn table(tables: &Tables) -> &Table<Self> {
                &tables.$field
            }
            fn table_mut(tables: &mut Tables) -> &mut Table<Self> {
                &mut tables.$field
            }
        })*

        /// The table that each number is about: its own, or one whose rows had this
        /// shape in an older format.
        static TABLE_OF: [u8; 256] = {
            let mut of = [0; 256];
            $({
                of = with_number(of, $id, $id);
                let older = <$row as Row>::OLDER;
                let mut n = 0;
                while n < older.len() {
                    of = with_number(of, older[n].table, $id);
                    n += 1;
                }
            })*
            of
        };

        /// Delete rows of one table of the app, as long as there is room.
        pub(crate) fn clear_table(
            tx: &mut crate::tx::Tx<'_>,
            table: u8,
            room: &mut usize,
        ) -> rustvello_core::error::RustvelloResult<()> {
            match table {
                $($id => crate::calls::store::clear::<$row>(tx, room),)*
                _ => Ok(()),
            }
        }

        /// Write old texts of one table again ([`crate::cold`]).
        pub(crate) fn rewrite_table(
            tx: &mut crate::tx::Tx<'_>,
            table: u8,
            after: Option<Vec<u8>>,
            below: u64,
            room: &mut usize,
        ) -> rustvello_core::error::RustvelloResult<Option<Vec<u8>>> {
            match table {
                $($id => crate::cold::seal::rewrite::<$row>(tx, after, below, room),)*
                _ => Ok(None),
            }
        }

        /// A row, or the key of a deleted one, as JSON for people.
        pub(crate) fn row_in_words(
            table: u8,
            put: bool,
            bytes: &[u8],
            words: crate::tools::rows::Words<'_>,
        ) -> Result<serde_json::Value, Unreadable> {
            match table_of(table) {
                $($id => {
                    let bytes = if put {
                        in_todays_shape::<$row>(table, bytes)?
                    } else {
                        Cow::Borrowed(bytes)
                    };
                    crate::tools::rows::read::<$row>(put, &bytes, words)
                })*
                _ => Err(Unreadable::Table(table)),
            }
        }

        /// Hand every text of an encoded row to `with`.
        pub(crate) fn row_bodies(
            table: u8,
            bytes: &[u8],
            with: &mut dyn FnMut(&mut crate::body::Body),
        ) -> Result<(), Unreadable> {
            match table_of(table) {
                $($id => {
                    let bytes = in_todays_shape::<$row>(table, bytes)?;
                    crate::tools::rows::bodies::<$row>(&bytes, with)
                })*
                _ => Err(Unreadable::Table(table)),
            }
        }

        /// See [`in_newest_shape`].
        pub(crate) fn newest_shape(
            table: u8,
            bytes: &[u8],
            format: u32,
        ) -> Result<Option<(u8, Vec<u8>)>, Unreadable> {
            match table_of(table) {
                $($id => in_newest_shape::<$row>(table, bytes, format),)*
                _ => Err(Unreadable::Table(table)),
            }
        }

        impl App {
            /// Apply one change from bytes: the way of copies, starts and undo. What
            /// it adds to the state hash.
            pub(crate) fn replace_bytes(
                &mut self,
                table: u8,
                put: bool,
                bytes: &[u8],
                before: &mut Vec<u8>,
            ) -> Result<u128, Unreadable> {
                match table_of(table) {
                    $($id => self.replace_encoded::<$row>(table, put, bytes, before),)*
                    _ => Err(Unreadable::Table(table)),
                }
            }

            /// The key of the row that a change would replace, and the number and the
            /// bytes of its last write.
            pub(crate) fn before(
                &self,
                table: u8,
                put: bool,
                bytes: &[u8],
            ) -> Result<(Vec<u8>, Option<(u8, Vec<u8>)>), Unreadable> {
                match table_of(table) {
                    $($id => self.before_encoded::<$row>(table, put, bytes),)*
                    _ => Err(Unreadable::Table(table)),
                }
            }

            /// The indexes as they follow from the rows.
            pub fn rebuilt_index(&self) -> Index {
                let mut index = Index::default();
                $(for mut row in self.tables.$field.all() {
                    index.change::<$row>(None, Some(&mut row));
                })*
                index
            }

            /// The number and the bytes of the last write of every row, in the order of
            /// tables and keys.
            pub fn each_row(&self, mut with: impl FnMut(u8, &[u8])) {
                $(self.tables.$field.slice(None, usize::MAX, &mut with);)*
            }

            /// The next rows of one table after the key `after`, about `limit`
            /// bytes; the key to go on with, or `None` at the end of the table.
            pub(crate) fn slice(
                &self,
                table: u8,
                after: Option<&[u8]>,
                limit: usize,
                row: &mut dyn FnMut(u8, &[u8]),
            ) -> Result<Option<Vec<u8>>, Unreadable> {
                match table {
                    $($id => self.slice_encoded::<$row>(after, limit, row),)*
                    _ => Err(Unreadable::Table(table)),
                }
            }

            /// Whether the rows and their bytes were counted right as they came and went.
            pub(crate) fn is_counted_right(&self) -> bool {
                let mut memory = 0;
                let mut right = true;
                $({
                    let table = &self.tables.$field;
                    memory += table.memory();
                    right &= table.is_counted_right();
                })*
                let stays = self.len::<Name>() + self.len::<Counters>();
                let rows: usize = self.sizes().iter().map(|(_, rows)| rows).sum();
                right && memory == self.memory && rows - stays == self.rows
            }

            /// Rows per table, for people.
            pub fn sizes(&self) -> Vec<(&'static str, usize)> {
                vec![$((stringify!($field), self.tables.$field.len()),)*]
            }
        }
    };
}

/// The table that a number is about; 0: this program does not know it.
pub fn table_of(number: u8) -> u8 {
    TABLE_OF[usize::from(number)]
}

const fn with_number(mut of: [u8; 256], number: u8, table: u8) -> [u8; 256] {
    assert!(
        number != 0 && of[number as usize] == 0,
        "a table number is used twice"
    );
    of[number as usize] = table;
    of
}

tables! {
    // Everybody's (base.rs)
    1 apps AppName;
    2 counters Counters;
    3 names Name;
    10 runs Run;
    11 stats Stat;
    12 calls Call;
    13 history Hist;
    14 results Outcome;
    15 errors Fault;
    16 carries Carry;
    17 flows FlowRun;
    18 flow_data FlowData;
    19 runner_contexts RunnerInfo;
    // Queues and rate limits (queue.rs)
    20 entries queue::Entry;
    21 rates queue::Rate;
    22 rate_starts queue::RateStarts;
    // Waits, places, parked runs, workers, ids of removed runs (work.rs)
    30 waits work::Wait;
    31 places work::Place;
    32 parked work::Parked;
    33 workers work::Worker;
    34 services work::Service;
    35 removed work::Removed;
    // Files of finished runs (cold.rs)
    60 cold_files cold::ColdFile;
    61 cold_gone cold::ColdGone;
    // Joins, app infos (state.rs)
    66 join_plans state::JoinPlan;
    69 join_parts state::JoinPart;
    70 join_ends state::JoinEnds;
    // Last, so that it goes first with an app: a join without it is not there.
    65 joins state::JoinHead;
    67 app_infos state::AppInfo;
    // Triggers (trigger.rs)
    40 conditions trigger::Condition;
    41 triggers trigger::Trigger;
    42 valid_conditions trigger::Valid;
    43 consumed_conditions trigger::Consumed;
    44 report_notes trigger::Note;
    45 cron_times trigger::CronLast;
    46 events trigger::Event;
    47 firings trigger::Firing;
    // The store (store.rs, format.rs)
    50 payloads store::Stored;
    51 payload_holds store::Hold;
    52 queue_intents store::Intent;
    53 answers store::Answer;
    55 callers store::Caller;
    54 suspects store::Suspect;
    56 turns store::Turn;
    57 canary store::Canary;
    58 store_format format::StoreFormat;
    // The diary of the store, only in app 0 (story.rs)
    71 story_keepers story::Keeper;
    72 story_events story::Event;
    73 story_spans story::Span;
    74 story_samples story::Block;
}
