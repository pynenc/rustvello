//! The step of a store to a newer format of its rows (rule 26).
//!
//! 1. Every keeper gets the new program, the copies first and the writer last. It
//!    reads the old format and the new one, and goes on to write the old one, so until
//!    here each keeper can go back to the program before.
//! 2. A person says `rustvello celler finalize`. The writer looks whether every other
//!    keeper can read the new format ([`readable`]) and raises it ([`raise`]).
//! 3. From that frame on rows are written in their new shapes. There is no way back,
//!    and an older program refuses to open the store.
//!
//! The step takes one row and no pause: nothing is written again and nothing is
//! counted again, because every row says its own shape ([`crate::row`]).

use rustvello_core::error::{RustvelloError, RustvelloResult};
use serde::{Deserialize, Serialize};

use super::FIRST;
use crate::row::{Check, Row};
use crate::state::App;
use crate::tx::Tx;

/// The format in which the store writes its rows; without this row it is [`FIRST`].
/// Only in app 0.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoreFormat {
    pub no: u32,
    /// Wall time of the step to it.
    pub at: i64,
}

impl StoreFormat {
    fn check(old: Option<&Self>, new: Option<&Self>, _: &App) -> Result<(), String> {
        let no = |row: Option<&Self>| row.map_or(FIRST, |row| row.no);
        let (old, new) = (no(old), no(new));
        if new < old {
            return Err(format!(
                "the store has rows of format {old}, {new} is older"
            ));
        }
        Ok(())
    }
}

impl Row for StoreFormat {
    type Key = ();
    type Kept = Self;
    const CHECK: Option<Check<Self>> = Some(Self::check);
    fn key(&self) {}
}

/// Whether the store may go to `format`: refused while one of the other keepers cannot
/// read it. `keepers`: where each is reached, and the newest format that it said it
/// reads; `None`: nobody heard it since this keeper writes.
pub(crate) fn readable<'a>(
    format: u32,
    keepers: impl IntoIterator<Item = (&'a str, Option<u32>)>,
) -> RustvelloResult<()> {
    let mut old = Vec::new();
    for (keeper, reads) in keepers {
        match reads {
            Some(reads) if reads >= format => {}
            Some(reads) => old.push(format!("{keeper} reads up to {reads}")),
            None => old.push(format!("{keeper} was not heard")),
        }
    }
    if old.is_empty() {
        return Ok(());
    }
    Err(RustvelloError::Configuration {
        message: format!(
            "the store stays as it is: not every keeper can read format {format} ({}). Start the \
             new version there, or take a keeper that is gone off the list, then try again",
            old.join(", ")
        ),
    })
}

/// Write rows in `format` from now on: the newest one that this program knows. Answers
/// what happened, for people.
pub(crate) fn raise(tx: &mut Tx<'_>, format: u32) -> RustvelloResult<String> {
    let old = tx.state().format();
    if old == format {
        return Ok(format!("the store writes format {format} already"));
    }
    tx.enter_store();
    tx.put(StoreFormat {
        no: format,
        at: tx.now(),
    })?;
    Ok(format!(
        "the store wrote format {old} and writes {format} now"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::MemoryStore;
    use crate::tx::Times;

    #[test]
    fn the_format_goes_up_once_and_never_down() {
        let store = MemoryStore::new();
        let mut engine = store.engine();
        engine.begin(None, Times::default());
        assert_eq!(engine.state.format(), FIRST);
        let first = engine.upkeep(|tx| raise(tx, FIRST)).unwrap();
        assert!(first.contains("already"), "{first}");
        engine.upkeep(|tx| raise(tx, 3)).unwrap();
        assert_eq!(engine.state.format(), 3);
        let hash = engine.state.hash();
        for older in [2, FIRST] {
            let error = engine.upkeep(|tx| raise(tx, older)).unwrap_err();
            assert!(error.to_string().contains("format 3"), "{error}");
        }
        engine
            .upkeep(|tx| tx.delete::<StoreFormat>(&()))
            .unwrap_err();
        assert_eq!((engine.state.format(), engine.state.hash()), (3, hash));
    }

    #[test]
    fn a_keeper_that_cannot_read_a_format_holds_it_back() {
        readable(2, []).unwrap();
        readable(2, [("a:7717", Some(2)), ("b:7717", Some(3))]).unwrap();
        for (reads, why) in [
            (Some(1), "b:7717 reads up to 1"),
            (None, "b:7717 was not heard"),
        ] {
            let error = readable(2, [("a:7717", Some(2)), ("b:7717", reads)]).unwrap_err();
            let error = error.to_string();
            assert!(error.contains(why) && !error.contains("a:7717"), "{error}");
        }
    }
}
