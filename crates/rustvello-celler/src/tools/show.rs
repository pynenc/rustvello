//! The content of a store as text: one run, the frames of the log, or all rows.

use std::io::Write;

use rustvello_core::error::RustvelloResult;
use serde_json::{json, Value};

use super::rows::{when, Words};
use super::stopped::Stopped;
use super::{refused, unwritten};
use crate::body::Files;
use crate::cold::ColdView;
use crate::id::Id;
use crate::keeper::files::from_log;
use crate::keeper::load::Loaded;
use crate::row::{encode, InTables};
use crate::rows::store::hex;
use crate::rows::{row_in_words, table_of, AppName, Call, Run, TABLES};
use crate::state::{App, Changes, State, STORE_APP};

/// The name of the table that a number is about, whatever the shape of the row.
pub(super) fn table_name(number: u8) -> &'static str {
    let table = table_of(number);
    TABLES
        .iter()
        .find(|(number, _)| *number == table)
        .map_or("unknown", |(_, name)| *name)
}

/// The name of an app; the rows of the store itself have none.
pub(super) fn app_name(state: &State, no: u32) -> Option<String> {
    let app = state.app(STORE_APP)?.get::<AppName>(&no)?;
    Some(app.name.to_string())
}

pub(super) fn app_of<'a>(state: &'a State, name: &str) -> RustvelloResult<&'a App> {
    state
        .app_no(name)
        .and_then(|no| state.app(no))
        .ok_or_else(|| {
            let known: Vec<String> = state
                .apps()
                .filter_map(|app| app_name(state, app.no))
                .collect();
            refused(format!(
                "there is no app {name:?} in this store; it has: {}",
                known.join(", ")
            ))
        })
}

fn has_text(value: &Value, text: &str) -> bool {
    match value {
        Value::String(found) => found == text,
        Value::Array(items) => items.iter().any(|item| has_text(item, text)),
        Value::Object(fields) => fields.values().any(|field| has_text(field, text)),
        _ => false,
    }
}

/// Every row that names the run, in the order of the tables, and its call.
pub fn show_run(
    stopped: &Stopped,
    loaded: &Loaded,
    app: &str,
    run: &str,
) -> RustvelloResult<Vec<Value>> {
    let app = app_of(&loaded.state, app)?;
    let files: &dyn Files = &**stopped.files();
    let places = Words {
        names: Some(app),
        files: None,
    };
    let texts = Words {
        files: Some(files),
        ..places
    };
    let mut lines = Vec::new();
    let mut add = |table: u8, bytes: &[u8], wanted: bool| -> RustvelloResult<()> {
        // Only the rows that are shown have their texts read.
        if wanted || has_text(&row_in_words(table, true, bytes, places)?, run) {
            let row = row_in_words(table, true, bytes, texts)?;
            lines.push(json!({ "table": table_name(table), "row": row }));
        }
        Ok(())
    };
    let id = Id::new(run);
    let mut read = Ok(());
    app.each_row(|table, bytes| {
        if read.is_ok() {
            read = add(table, bytes, false);
        }
    });
    read?;
    let call = app.get::<Run>(&id).map(|run| run.call);
    if let Some(call) = call.and_then(|key| app.get::<Call>(&key)) {
        add(Call::TABLE, &encode(&call), true)?;
    }
    if let Some(cold) = ColdView::of(app).run(files, &id)? {
        for (table, bytes) in &cold.rows {
            add(*table, bytes, true)?;
        }
    }
    if lines.is_empty() {
        return Err(refused(format!("no row names the run {run}")));
    }
    Ok(lines)
}

/// The frames from one position to another, each with its changes in words.
pub fn show_log(
    stopped: &Stopped,
    from: Option<u64>,
    to: Option<u64>,
    out: &mut dyn Write,
) -> RustvelloResult<()> {
    let reader = stopped.reader();
    let from = from.unwrap_or(1).max(reader.first());
    let to = to.unwrap_or(u64::MAX);
    if from > reader.end().position {
        return Ok(());
    }
    // Names are never deleted, so the last state knows those of every frame. A
    // damaged store that cannot be loaded shows numbers.
    let names = stopped
        .load(None)
        .map_or_else(|_| State::default(), |loaded| loaded.state);
    for frame in reader.frames(from) {
        let frame = frame.map_err(from_log)?;
        let head = &frame.head;
        if head.position > to {
            break;
        }
        writeln!(
            out,
            "position {}  epoch {}  {}  accepted {}  {} bytes  hash {}  state {}",
            head.position,
            head.epoch,
            when(head.wall_time),
            head.accepted,
            frame.bytes().len(),
            hex(&frame.end().hash),
            hex(&head.state),
        )
        .map_err(|error| unwritten(&error))?;
        for change in Changes(&frame.changes) {
            let change = change?;
            let words = Words {
                names: names.app(change.app),
                files: None,
            };
            let row = row_in_words(change.table, change.put, change.bytes, words)?;
            writeln!(
                out,
                "  {} {} {} {row}",
                app_name(&names, change.app).unwrap_or_else(|| format!("app {}", change.app)),
                if change.put { "put" } else { "delete" },
                table_name(change.table),
            )
            .map_err(|error| unwritten(&error))?;
        }
    }
    Ok(())
}

/// All rows as lines of JSON, first the line of the store, with arguments and
/// results in them. Large payloads are only named. Answers the number of rows.
pub fn dump(
    stopped: &Stopped,
    loaded: &Loaded,
    only: Option<&str>,
    out: &mut dyn Write,
) -> RustvelloResult<u64> {
    let state = &loaded.state;
    let files: &dyn Files = &**stopped.files();
    let facts = stopped.reader().facts();
    let mut line = |line: Value| writeln!(out, "{line}").map_err(|error| unwritten(&error));
    line(json!({
        "store": facts.store.map(|store| hex(&store)),
        "format": state.format(),
        "position": loaded.end.position,
        "state": hex(&state.hash()),
        "time": when(loaded.times.wall),
    }))?;
    if let Some(name) = only {
        app_of(state, name)?;
    }
    let mut rows = 0;
    for app in state.apps() {
        let name = app_name(state, app.no);
        if only.is_some() && only != name.as_deref() {
            continue;
        }
        let words = Words {
            names: Some(app),
            files: Some(files),
        };
        let mut add = |table: u8, bytes: &[u8]| -> RustvelloResult<()> {
            let row = row_in_words(table, true, bytes, words)?;
            rows += 1;
            line(json!({ "app": name, "table": table_name(table), "row": row }))
        };
        let mut written = Ok(());
        app.each_row(|table, bytes| {
            if written.is_ok() {
                written = add(table, bytes);
            }
        });
        written?;
        ColdView::of(app).each_run(files, &mut |run| {
            run.rows
                .iter()
                .try_for_each(|(table, bytes)| add(*table, bytes))
        })?;
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::made::{Made, RESULT};

    fn text(write: impl FnOnce(&mut Vec<u8>)) -> String {
        let mut out = Vec::new();
        write(&mut out);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn a_run_is_shown_with_its_status_its_result_and_its_arguments() {
        let made = Made::with_runs(3);
        let stopped = Stopped::open(made.path()).unwrap();
        let loaded = stopped.load(None).unwrap();
        let lines = show_run(&stopped, &loaded, "shop", "run-2").unwrap();
        let row = |table: &str| {
            let found = lines.iter().find(|line| line["table"] == table);
            &found.unwrap_or_else(|| panic!("no {table}: {lines:?}"))["row"]
        };
        assert_eq!(row("stats")["runner"], "w-1");
        assert_eq!(row("results")["result"], RESULT);
        assert_eq!(row("calls")["arguments"]["order"], "2");
        assert!(show_run(&stopped, &loaded, "shop", "run-9").is_err());
        let wrong = show_run(&stopped, &loaded, "other", "run-2").unwrap_err();
        assert!(wrong.to_string().contains("shop"), "{wrong}");
    }

    #[test]
    fn the_log_shows_the_frames_that_were_asked_for_and_no_others() {
        let made = Made::with_runs(5);
        let stopped = Stopped::open(made.path()).unwrap();
        let shown = text(|out| show_log(&stopped, Some(2), Some(3), out).unwrap());
        let positions: Vec<&str> = shown
            .lines()
            .filter(|line| line.starts_with("position"))
            .collect();
        assert_eq!(positions.len(), 2);
        assert!(positions[0].starts_with("position 2 "));
        assert!(shown.contains("shop put runs"), "{shown}");
        assert!(shown.contains("run-3") && !shown.contains("run-4"));
        assert_eq!(
            text(|out| show_log(&stopped, Some(9), None, out).unwrap()),
            ""
        );
    }

    #[test]
    fn a_dump_has_every_row_and_the_texts_of_the_log() {
        let made = Made::with_runs(4);
        let stopped = Stopped::open(made.path()).unwrap();
        let loaded = stopped.load(None).unwrap();
        let mut rows = 0;
        let dumped = text(|out| rows = dump(&stopped, &loaded, None, out).unwrap());
        let lines: Vec<Value> = dumped
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(lines.len() as u64, rows + 1);
        assert_eq!(lines[0]["position"], 4);
        let results = lines
            .iter()
            .filter(|line| line["table"] == "results" && line["row"]["result"] == RESULT);
        assert_eq!(results.count(), 4);

        let early = stopped.load(Some(2)).unwrap();
        let dumped = text(|out| rows = dump(&stopped, &early, Some("shop"), out).unwrap());
        assert!(dumped.contains("run-2") && !dumped.contains("run-3"));
        assert!(dump(&stopped, &early, Some("other"), &mut Vec::new()).is_err());
    }
}
