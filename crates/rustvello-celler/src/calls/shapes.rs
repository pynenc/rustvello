//! The bodies of messages, held for ever.
//!
//! The arguments and the answer of a call go over the network with the names of their fields
//! ([`crate::call::to_wire`]), between programs of different versions. `shapes/v1.txt` says
//! for each of them what it looks like; the program of today has to agree with it. So a field
//! or a call that is renamed or gone is seen here, and not by the worker of somebody who
//! updates one machine after the other.

mod trace;

use std::collections::BTreeMap;
use std::fmt::Write;

use rustvello_core::trigger::ReportNote;
use rustvello_proto::payload::{Codec, Payload, PayloadRef};
use rustvello_proto::trigger::{
    ConditionContext, EventRecord, TriggerCondition, TriggerDefinitionDTO, TriggerRunRecord,
};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;

pub(crate) use trace::Book;
use trace::{Field, Type};

use crate::call::{Call, Entry};
use crate::keeper::status::{KeeperStatus, Line};
use crate::link::Wants;
use crate::net::errors::WireError;
use crate::net::{AdminAsk, FolderInfo};

/// What the file says, line by line: `call GetRun` or `type Delivery`, and its shape.
type Lines = BTreeMap<String, String>;

const HELD: &str = include_str!("shapes/v1.txt");
const FILE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/src/calls/shapes/v1.txt");

const TO_WRITE: &str = "CELLER_WRITE_SHAPES=1 cargo test -p rustvello-celler --lib shapes";

const WHAT_TO_DO: &str = "\
A program of before and one of today would not understand each other. What to do:
- A new field gets `#[serde(default)]`, or is an `Option`.
- A field that has to look different stays as it is, and a new one comes beside it.
- A field, a variant or a call that is not needed any more stays too, and nobody uses it.
- Only the name of a type changed? It is not sent: change it in the file by hand.
- No program that is still allowed knows it (docs/contributing/testing/index.md)? Then change \
the file by hand.
The file is crates/rustvello-celler/src/calls/shapes/v1.txt.";

/// How an [`Entry`] tells the shape of its call.
pub(crate) type OfCall = fn(&mut Book) -> String;

/// `Read {id: Id} -> InvocationDTO`.
pub(crate) fn of_call<C: Call>(book: &mut Book) -> String {
    let fields = book.shape_alone::<C>();
    let answer = book.shape_of::<C::Answer>();
    format!("{:?} {fields} -> {answer}", C::KIND)
}

fn today() -> Lines {
    let mut book = Book::default();
    let mut calls: Vec<&Entry> = super::entries().collect();
    calls.sort_by_key(|entry| entry.name);
    let mut lines: Lines = calls
        .into_iter()
        .map(|entry| (format!("call {}", entry.name), (entry.shapes)(&mut book)))
        .collect();
    book.shape_of::<WireError>();
    book.shape_of::<Wants>();
    book.shape_of::<AdminAsk>();
    book.shape_of::<FolderInfo>();
    book.shape_of::<KeeperStatus>();
    // The calls about triggers hand these on as a text of JSON.
    book.shape_of::<TriggerCondition>();
    book.shape_of::<TriggerDefinitionDTO>();
    book.shape_of::<ConditionContext>();
    book.shape_of::<EventRecord>();
    book.shape_of::<TriggerRunRecord>();
    book.shape_of::<ReportNote>();
    lines.extend(book.lines());
    lines
}

// --- Types that are told by examples ---

/// A type that reads all there is before it decides what it is asks for nothing by name.
struct Hidden {
    types: Vec<(String, Type)>,
    /// To go on reading with.
    example: Value,
}

fn hidden(name: &str) -> Option<Hidden> {
    match name {
        "Line" => Some(Hidden::by_examples(name, state_lines())),
        "Payload" => {
            let stored = PayloadRef {
                digest: "a".to_owned(),
                size: 1,
                stored_size: 1,
                codec: Codec::Zstd,
            };
            let all = vec![
                ("inline".to_owned(), Payload::Inline("a".to_owned())),
                ("stored".to_owned(), Payload::Stored(stored)),
            ];
            Some(Hidden::by_examples(name, all))
        }
        "Value" => Some(Hidden {
            types: vec![(name.to_owned(), Type::Same("anything".to_owned()))],
            example: Value::Null,
        }),
        _ => None,
    }
}

impl Hidden {
    /// An example of each kind, with the name of that kind.
    fn by_examples<T: Serialize + DeserializeOwned>(of: &str, all: Vec<(String, T)>) -> Self {
        let mut types = Vec::new();
        let mut first = None;
        for (kind, example) in all {
            let value = serde_json::to_value(example).unwrap();
            let known = match &value {
                Value::Object(fields) => {
                    let without = |name: &String| {
                        let mut rest = fields.clone();
                        rest.remove(name);
                        serde_json::from_value::<T>(Value::Object(rest)).is_ok()
                    };
                    let fields = fields.iter().map(|(name, value)| Field {
                        name: name.clone(),
                        shape: Some(shape_of_json(value)),
                        may_miss: Some(without(name)),
                    });
                    Type::Fields(fields.collect())
                }
                other => Type::Same(shape_of_json(other)),
            };
            types.push((format!("{of}::{kind}"), known));
            if first.is_none() {
                first = Some(value);
            }
        }
        Self {
            types,
            example: first.unwrap_or_default(),
        }
    }
}

fn shape_of_json(value: &Value) -> String {
    match value {
        Value::Null => "nothing".to_owned(),
        Value::Bool(_) => "bool".to_owned(),
        Value::Number(_) => "number".to_owned(),
        Value::String(_) => "str".to_owned(),
        Value::Array(all) => {
            let one = all.first().map(shape_of_json);
            format!("[{}]", one.unwrap_or_default())
        }
        Value::Object(_) => "object".to_owned(),
    }
}

/// One of each kind, by the name that is sent for it.
fn state_lines() -> Vec<(String, Line)> {
    let text = || "a".to_owned();
    let all = vec![
        Line::Ok,
        Line::OneCopy,
        Line::WaitingFor {
            places: vec![text()],
        },
        Line::RefereeAway,
        Line::StoreFullMemory,
        Line::StoreFullDisk,
        Line::SetAside { calls: 1 },
        Line::Damage { what: text() },
        Line::HashDifference { what: text() },
        Line::ClockOff { why: text() },
        Line::CannotServe { why: text() },
        Line::InMemory {
            bytes: 1,
            why: text(),
        },
        Line::LostMemory { what: text() },
        Line::Slowed {
            submits_per_second: 1,
        },
        Line::Stopped { why: text() },
        Line::Starting,
        Line::NotAnswering { seconds: 1 },
        Line::NothingGetsThrough {
            seconds: 1,
            why: text(),
        },
        Line::OwnWorkFails {
            work: text(),
            why: text(),
        },
        Line::SlowCopy {
            address: text(),
            takes_ms: 1,
            others_ms: 1,
            listed: true,
        },
        Line::SeatLost { what: text() },
        Line::NotReached { why: text() },
    ];
    let named = |line: Line| {
        let sent = serde_json::to_value(&line).unwrap();
        let name = sent["state"].as_str().map(str::to_owned);
        (name.unwrap(), line)
    };
    all.into_iter().map(named).collect()
}

// --- The file ---

fn read(text: &str) -> Lines {
    text.lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(|line| {
            let (name, shape) = line
                .split_once(": ")
                .unwrap_or_else(|| panic!("this is no line of {FILE}: {line}"));
            (name.to_owned(), shape.to_owned())
        })
        .collect()
}

/// The file with these lines. What it says at its top stays.
fn write(lines: &Lines) -> String {
    let mut text = String::new();
    for line in HELD.lines().filter(|line| line.starts_with('#')) {
        text.push_str(line);
        text.push('\n');
    }
    for (name, shape) in lines {
        writeln!(text, "{name}: {shape}").unwrap();
    }
    text
}

/// The fields of `{note?: str, runs: [Id]}` by name: whether each may be missing, and its
/// shape.
fn fields(shape: &str) -> Option<BTreeMap<&str, (bool, &str)>> {
    let all = shape.strip_prefix('{')?.strip_suffix('}')?;
    let mut depth = 0_i32;
    let parts = all.split(|letter: char| {
        match letter {
            '<' | '(' | '[' | '{' => depth += 1,
            '>' | ')' | ']' | '}' => depth -= 1,
            _ => {}
        }
        letter == ',' && depth == 0
    });
    let parts = parts.map(str::trim).filter(|part| !part.is_empty());
    parts
        .map(|part| {
            let (name, shape) = part.split_once(": ")?;
            let may_miss = name.ends_with('?');
            Some((name.trim_end_matches('?'), (may_miss, shape)))
        })
        .collect()
}

/// The kind, the fields and the answer of a call.
fn parts_of_call(line: &str) -> (&str, &str, &str) {
    let (kind, rest) = line.split_once(' ').unwrap_or((line, ""));
    let (fields, answer) = rest.rsplit_once(" -> ").unwrap_or((rest, ""));
    (kind, fields, answer)
}

// --- What changed ---

#[derive(Default)]
struct Changes {
    /// Two programs do not understand each other.
    broken: Vec<String>,
    /// They do, and the file does not say it yet.
    new: Vec<String>,
}

impl Changes {
    fn between(held: &Lines, now: &Lines) -> Self {
        let mut changes = Self::default();
        for (name, was) in held {
            let Some(is) = now.get(name) else {
                changes.broken.push(format!("{name} is gone"));
                continue;
            };
            if name.starts_with("call ") {
                let (was_kind, was_fields, was_answer) = parts_of_call(was);
                let (kind, fields, answer) = parts_of_call(is);
                changes.same(&format!("the kind of {name}"), was_kind, kind);
                changes.fields(name, was_fields, fields);
                changes.same(&format!("the answer of {name}"), was_answer, answer);
            } else {
                changes.fields(name, was, is);
            }
        }
        for name in now.keys().filter(|name| !held.contains_key(*name)) {
            let more = match name.rsplit_once("::") {
                Some((of, _)) if held.keys().any(|known| is_variant_of(known, of)) => {
                    ": an older program cannot read this variant, so it must never get one"
                }
                _ => "",
            };
            changes.new.push(format!("{name}{more}"));
        }
        changes
    }

    fn same(&mut self, what: &str, was: &str, is: &str) {
        if was != is {
            self.broken
                .push(format!("{what} was `{was}` and is `{is}`"));
        }
    }

    fn fields(&mut self, of: &str, was: &str, is: &str) {
        let (Some(before), Some(now)) = (fields(was), fields(is)) else {
            self.same(of, was, is);
            return;
        };
        for (name, (could_miss, shape)) in &before {
            let Some((may_miss, shape_now)) = now.get(name) else {
                self.broken
                    .push(format!("{of}: the field `{name}` is gone"));
                continue;
            };
            self.same(&format!("{of}: the field `{name}`"), shape, shape_now);
            match (*could_miss, *may_miss) {
                (true, false) => self.broken.push(format!(
                    "{of}: the field `{name}` could be missing, and now it has to be there"
                )),
                (false, true) => {
                    let text = format!("{of}: the field `{name}` may be missing now");
                    self.new.push(text);
                }
                _ => {}
            }
        }
        for (name, (may_miss, _)) in &now {
            if before.contains_key(name) {
                continue;
            }
            if *may_miss {
                self.new.push(format!("{of}: the field `{name}`"));
            } else {
                self.broken.push(format!(
                    "{of}: the new field `{name}` has to be there, and an older program does not \
                     send it"
                ));
            }
        }
    }
}

/// `type Count::Exact` is one of `type Count`.
fn is_variant_of(name: &str, of: &str) -> bool {
    name.strip_prefix(of)
        .is_some_and(|rest| rest.starts_with("::"))
}

/// Not all of them: the file is empty once, and then there are hundreds.
fn listed(all: &[String]) -> String {
    const SHOWN: usize = 30;
    let mut text = String::new();
    for one in all.iter().take(SHOWN) {
        writeln!(text, "- {one}").unwrap();
    }
    if all.len() > SHOWN {
        writeln!(text, "and {} more", all.len() - SHOWN).unwrap();
    }
    text
}

mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn a_program_of_another_version_understands_every_body() {
        let now = today();
        let changes = Changes::between(&read(HELD), &now);
        assert!(
            changes.broken.is_empty(),
            "the bodies of messages changed:\n{}\n{WHAT_TO_DO}",
            listed(&changes.broken)
        );
        if std::env::var_os("CELLER_WRITE_SHAPES").is_some() {
            std::fs::write(FILE, write(&now)).unwrap();
            return;
        }
        assert!(
            changes.new.is_empty(),
            "the file of shapes does not know these yet:\n{}\nEach is fine if an older program \
             can do without it. Then write them down:\n{TO_WRITE}",
            listed(&changes.new)
        );
    }

    #[test]
    fn every_state_line_has_its_example() {
        let lines = state_lines();
        let shown: BTreeSet<&str> = lines.iter().map(|(_, line)| line.kind()).collect();
        let mut all = BTreeSet::from(Line::KINDS);
        all.insert("NOT REACHED");
        assert_eq!(shown, all);
    }

    /// Types as they were, and with one mistake or one good change each.
    #[allow(dead_code)]
    mod made_up {
        pub mod before {
            use std::collections::BTreeMap;

            use rustvello_core::error::RustvelloResult;
            use serde::{Deserialize, Serialize};

            use crate::tx::Tx;

            #[derive(Clone, Debug, Serialize, Deserialize)]
            pub struct Note {
                pub text: String,
                pub inner: Option<Box<Note>>,
                #[serde(default)]
                pub marks: BTreeMap<String, Vec<Mark>>,
                pub place: (u32, [u8; 4]),
            }

            #[derive(Clone, Debug, Serialize, Deserialize)]
            pub enum Mark {
                Plain,
                Number(u64),
                Both(i8, bool),
                Named { name: Name },
            }

            #[derive(Clone, Debug, Serialize, Deserialize)]
            pub struct Name(String);

            crate::call! {
                Read GetNote { of: Name, most: u32 } -> Option<Note> = never
            }
            fn never(_: &GetNote, _: &mut Tx<'_>) -> RustvelloResult<Option<Note>> {
                unreachable!()
            }
        }

        /// Two good changes: a field and a variant more.
        pub mod more {
            use std::collections::BTreeMap;

            use rustvello_core::error::RustvelloResult;
            use serde::{Deserialize, Serialize};

            pub use super::before::Name;
            use crate::tx::Tx;

            #[derive(Clone, Debug, Serialize, Deserialize)]
            pub struct Note {
                pub text: String,
                pub inner: Option<Box<Note>>,
                #[serde(default)]
                pub marks: BTreeMap<String, Vec<Mark>>,
                pub place: (u32, [u8; 4]),
                pub color: Option<String>,
            }

            #[derive(Clone, Debug, Serialize, Deserialize)]
            pub enum Mark {
                Plain,
                Number(u64),
                Both(i8, bool),
                Named { name: Name },
                Loud,
            }

            crate::call! {
                Read GetNote { of: Name, most: u32, #[serde(default)] old: bool }
                    -> Option<Note> = never
            }
            fn never(_: &GetNote, _: &mut Tx<'_>) -> RustvelloResult<Option<Note>> {
                unreachable!()
            }
        }

        /// One mistake in each type.
        pub mod wrong {
            use std::collections::BTreeMap;

            use rustvello_core::error::RustvelloResult;
            use serde::{Deserialize, Serialize};

            pub use super::before::Name;
            use crate::tx::Tx;

            #[derive(Clone, Debug, Serialize, Deserialize)]
            pub struct Note {
                pub words: String,
                pub inner: Option<Box<Note>>,
                pub marks: BTreeMap<String, Vec<Mark>>,
                pub place: (u64, [u8; 4]),
            }

            #[derive(Clone, Debug, Serialize, Deserialize)]
            pub enum Mark {
                Plain,
                Number(String),
                Named { name: Name, size: u8 },
            }

            crate::call! {
                Write GetNote { of: Name, most: u32, old: bool } -> Note = never
            }
            fn never(_: &GetNote, _: &mut Tx<'_>) -> RustvelloResult<Note> {
                unreachable!()
            }
        }
    }

    use made_up::{before, more, wrong};

    fn lines_of<C: Call>() -> Lines {
        let mut book = Book::default();
        let call = of_call::<C>(&mut book);
        let mut lines = book.lines();
        lines.insert(format!("call {}", C::NAME), call);
        lines
    }

    #[test]
    fn a_type_tells_all_that_it_reads() {
        let lines = lines_of::<before::GetNote>();
        let expected = "\
call GetNote: Read {most: u32, of: Name} -> Note?
type Mark::Both: (i8, bool)
type Mark::Named: {name: Name}
type Mark::Number: (u64)
type Mark::Plain: only its name
type Name: str
type Note: {inner?: Note?, marks?: [str to [Mark]], place: (u32, [u8; 4]), text: str}
";
        let text = write(&lines);
        let text: String = text
            .lines()
            .filter(|line| !line.starts_with('#'))
            .fold(String::new(), |all, line| all + line + "\n");
        assert_eq!(text, expected);
        assert_eq!(read(&text), lines);
    }

    #[test]
    fn what_an_older_program_can_do_without_is_only_new() {
        let changes =
            Changes::between(&lines_of::<before::GetNote>(), &lines_of::<more::GetNote>());
        assert_eq!(changes.broken, Vec::<String>::new());
        assert_eq!(
            changes.new,
            [
                "call GetNote: the field `old`",
                "type Note: the field `color`",
                "type Mark::Loud: an older program cannot read this variant, so it must never \
                 get one",
            ]
        );
    }

    #[test]
    fn each_mistake_is_seen() {
        let changes = Changes::between(
            &lines_of::<before::GetNote>(),
            &lines_of::<wrong::GetNote>(),
        );
        assert_eq!(
            changes.broken,
            [
                "the kind of call GetNote was `Read` and is `Write`",
                "call GetNote: the new field `old` has to be there, and an older program does \
                 not send it",
                "the answer of call GetNote was `Note?` and is `Note`",
                "type Mark::Both is gone",
                "type Mark::Named: the new field `size` has to be there, and an older program \
                 does not send it",
                "type Mark::Number was `(u64)` and is `(str)`",
                "type Note: the field `marks` could be missing, and now it has to be there",
                "type Note: the field `place` was `(u32, [u8; 4])` and is `(u64, [u8; 4])`",
                "type Note: the field `text` is gone",
                "type Note: the new field `words` has to be there, and an older program does \
                 not send it",
            ]
        );
        assert_eq!(changes.new, Vec::<String>::new());
    }

    #[test]
    fn a_call_that_is_gone_is_seen() {
        let held = lines_of::<before::GetNote>();
        let mut now = held.clone();
        now.remove("call GetNote");
        assert_eq!(
            Changes::between(&held, &now).broken,
            ["call GetNote is gone"]
        );
    }
}
