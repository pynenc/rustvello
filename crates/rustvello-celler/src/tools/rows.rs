//! Rows as JSON for people: ids as their text, names instead of numbers, times
//! as dates, and the texts that lie in the log.

use rustvello_proto::payload::Payload;
use serde::de::DeserializeOwned;
use serde::ser::{
    Error as _, Impossible, SerializeSeq, SerializeStruct, SerializeStructVariant, SerializeTuple,
    SerializeTupleStruct, SerializeTupleVariant, Serializer,
};
use serde::Serialize;
use serde_json::{Error, Map, Number, Value};

use crate::body::{decode_arguments, decode_payload, Body, Files, There};
use crate::id::{time, Id, Sym};
use crate::row::Row;
use crate::rows::queue::Prio;
use crate::rows::store::{from_hex, hex};
use crate::rows::St;
use crate::state::{App, Unreadable};

/// What helps to say a row in words.
#[derive(Clone, Copy, Default)]
pub(crate) struct Words<'a> {
    /// Knows the names of tasks and queues; without it they stay numbers.
    pub(crate) names: Option<&'a App>,
    /// Reads arguments and results; without it only their place is said.
    pub(crate) files: Option<&'a dyn Files>,
}

/// A row, or the key of a deleted one, from its bytes.
pub(crate) fn read<R: Row>(put: bool, bytes: &[u8], words: Words<'_>) -> Result<Value, Unreadable> {
    let speak = Speak {
        words,
        next: Text::Plain,
    };
    let value = if put {
        decode::<R>(bytes)
            .map_err(unreadable::<R>)?
            .serialize(speak)
    } else {
        decode::<R::Key>(bytes)
            .map_err(unreadable::<R>)?
            .serialize(speak)
    };
    value.map_err(|error| unreadable::<R>(error.to_string()))
}

/// Hand every text of a row to `with`.
pub(crate) fn bodies<R: Row>(
    bytes: &[u8],
    with: &mut dyn FnMut(&mut Body),
) -> Result<(), Unreadable> {
    let mut row: R = decode(bytes).map_err(unreadable::<R>)?;
    row.each_body(with);
    Ok(())
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, String> {
    postcard::from_bytes(bytes).map_err(|error| error.to_string())
}

fn unreadable<R: Row>(message: String) -> Unreadable {
    Unreadable::Row {
        table: R::NAME,
        message,
    }
}

/// Times lie between 2001 and 2100. A row has no other signed numbers of this size.
const TIMES: std::ops::Range<i64> = 1_000_000_000_000_000..4_102_444_800_000_000;

/// How the next text was written.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Text {
    Plain,
    /// [`crate::body::encode_arguments`]
    Arguments,
    /// [`crate::body::encode_payload`]
    Payload,
}

/// The text itself, or the name of a large payload.
fn shown(payload: &Payload) -> Value {
    let text = payload.as_inline();
    text.map_or_else(|| payload.encode_text().into(), Value::from)
}

#[derive(Clone, Copy)]
struct Speak<'a> {
    words: Words<'a>,
    next: Text,
}

impl Speak<'_> {
    fn text(self, bytes: &[u8]) -> Value {
        if self.next == Text::Arguments {
            if let Ok(arguments) = decode_arguments(bytes) {
                let pairs = arguments.0.iter();
                return pairs
                    .map(|(name, value)| (name.clone(), shown(value)))
                    .collect::<Map<_, _>>()
                    .into();
            }
        }
        if self.next == Text::Payload {
            if let Ok(payload) = decode_payload(bytes) {
                return shown(&payload);
            }
        }
        std::str::from_utf8(bytes).map_or_else(|_| Value::String(hex(bytes)), Value::from)
    }

    fn name(self, value: Value) -> Value {
        let number = value.as_u64().and_then(|number| u32::try_from(number).ok());
        let (Some(app), Some(number)) = (self.words.names, number) else {
            return value;
        };
        if let Ok(task) = app.task(Sym(number)) {
            return Value::String(task.to_string());
        }
        match app.text(Sym(number)) {
            text if text.is_empty() => value,
            text => Value::String(text.to_string()),
        }
    }

    fn body(self, value: Value) -> Result<Value, Error> {
        let Some(files) = self.words.files else {
            return Ok(value);
        };
        let at: There = serde_json::from_value(value)?;
        Ok(match files.there(&at) {
            Ok(bytes) => self.text(&bytes),
            Err(error) => serde_json::json!({ "lost": error.to_string() }),
        })
    }
}

fn number_list(value: &Value) -> Option<Vec<u8>> {
    let byte = |value: &Value| value.as_u64().and_then(|number| u8::try_from(number).ok());
    value.as_array()?.iter().map(byte).collect()
}

impl<'a> Serializer for Speak<'a> {
    type Ok = Value;
    type Error = Error;
    type SerializeSeq = List<'a>;
    type SerializeTuple = List<'a>;
    type SerializeTupleStruct = List<'a>;
    type SerializeTupleVariant = List<'a>;
    type SerializeMap = Impossible<Value, Error>;
    type SerializeStruct = Fields<'a>;
    type SerializeStructVariant = Fields<'a>;

    fn serialize_bool(self, value: bool) -> Result<Value, Error> {
        Ok(value.into())
    }
    fn serialize_i8(self, value: i8) -> Result<Value, Error> {
        Ok(value.into())
    }
    fn serialize_i16(self, value: i16) -> Result<Value, Error> {
        Ok(value.into())
    }
    fn serialize_i32(self, value: i32) -> Result<Value, Error> {
        Ok(value.into())
    }
    fn serialize_i64(self, value: i64) -> Result<Value, Error> {
        Ok(if TIMES.contains(&value) {
            when(value).into()
        } else {
            value.into()
        })
    }
    fn serialize_u8(self, value: u8) -> Result<Value, Error> {
        Ok(value.into())
    }
    fn serialize_u16(self, value: u16) -> Result<Value, Error> {
        Ok(value.into())
    }
    fn serialize_u32(self, value: u32) -> Result<Value, Error> {
        Ok(value.into())
    }
    fn serialize_u64(self, value: u64) -> Result<Value, Error> {
        Ok(value.into())
    }
    fn serialize_u128(self, value: u128) -> Result<Value, Error> {
        Ok(hex(&value.to_be_bytes()).into())
    }
    fn serialize_f32(self, value: f32) -> Result<Value, Error> {
        self.serialize_f64(f64::from(value))
    }
    fn serialize_f64(self, value: f64) -> Result<Value, Error> {
        Ok(Number::from_f64(value).map_or_else(|| value.to_string().into(), Value::Number))
    }
    fn serialize_char(self, value: char) -> Result<Value, Error> {
        Ok(value.to_string().into())
    }
    fn serialize_str(self, value: &str) -> Result<Value, Error> {
        Ok(value.into())
    }
    fn serialize_bytes(self, value: &[u8]) -> Result<Value, Error> {
        Ok(hex(value).into())
    }
    fn serialize_none(self) -> Result<Value, Error> {
        Ok(Value::Null)
    }
    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<Value, Error> {
        value.serialize(self)
    }
    fn serialize_unit(self) -> Result<Value, Error> {
        Ok(Value::Null)
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<Value, Error> {
        Ok(Value::Null)
    }
    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> Result<Value, Error> {
        Ok(variant.into())
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<Value, Error> {
        let value = value.serialize(self)?;
        Ok(match name {
            "Sym" => self.name(value),
            "St" => {
                let status = value.as_u64().and_then(|number| u8::try_from(number).ok());
                match status
                    .map(St)
                    .filter(|st| St::all().any(|known| known == *st))
                {
                    Some(status) => status.status().to_string().into(),
                    None => value,
                }
            }
            "Prio" => serde_json::from_value::<Prio>(value)?
                .value()
                .serialize(self)?,
            _ => value,
        })
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        _: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Value, Error> {
        let value = value.serialize(self)?;
        Ok(match (name, variant) {
            ("Id", "Uuid") => value
                .as_str()
                .and_then(from_hex::<16>)
                .map_or(value, |bytes| Id::Uuid(bytes).to_string().into()),
            ("Id" | "ArgsId" | "Digest", _) => value,
            ("Body", "Here") => match number_list(&value) {
                Some(bytes) => self.text(&bytes),
                None => value,
            },
            ("Body", "There") => self.body(value)?,
            _ => Value::Object(Map::from_iter([(variant.to_owned(), value)])),
        })
    }

    fn serialize_seq(self, _: Option<usize>) -> Result<List<'a>, Error> {
        Ok(List::new(self, None, false))
    }
    fn serialize_tuple(self, _: usize) -> Result<List<'a>, Error> {
        Ok(List::new(self, None, true))
    }
    fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<List<'a>, Error> {
        Ok(List::new(self, None, false))
    }
    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        _: usize,
    ) -> Result<List<'a>, Error> {
        Ok(List::new(self, Some(variant), false))
    }
    fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, Error> {
        // Rows are put in order by their keys, not by a map inside of them.
        Err(Error::custom("a row holds no map"))
    }
    fn serialize_struct(self, name: &'static str, _: usize) -> Result<Fields<'a>, Error> {
        Ok(Fields {
            speak: self,
            name,
            variant: None,
            fields: Map::new(),
        })
    }
    fn serialize_struct_variant(
        self,
        name: &'static str,
        _: u32,
        variant: &'static str,
        _: usize,
    ) -> Result<Fields<'a>, Error> {
        Ok(Fields {
            speak: self,
            name,
            variant: Some(variant),
            fields: Map::new(),
        })
    }
}

/// A time in microseconds as a date.
pub fn when(micros: i64) -> String {
    time(micros).to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
}

fn named(variant: Option<&'static str>, value: Value) -> Value {
    match variant {
        Some(variant) => Value::Object(Map::from_iter([(variant.to_owned(), value)])),
        None => value,
    }
}

struct List<'a> {
    speak: Speak<'a>,
    variant: Option<&'static str>,
    /// Many small numbers in a tuple are a hash or an id.
    tuple: bool,
    items: Vec<Value>,
}

impl<'a> List<'a> {
    fn new(speak: Speak<'a>, variant: Option<&'static str>, tuple: bool) -> Self {
        Self {
            speak,
            variant,
            tuple,
            items: Vec::new(),
        }
    }

    fn add<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        self.items.push(value.serialize(self.speak)?);
        Ok(())
    }

    fn done(self) -> Value {
        let long = self.tuple && self.items.len() >= 16;
        let value = Value::Array(self.items);
        if long {
            if let Some(bytes) = number_list(&value) {
                return hex(&bytes).into();
            }
        }
        named(self.variant, value)
    }
}

macro_rules! list {
    ($($trait:ident $add:ident;)*) => {
        $(impl $trait for List<'_> {
            type Ok = Value;
            type Error = Error;
            fn $add<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
                self.add(value)
            }
            fn end(self) -> Result<Value, Error> {
                Ok(self.done())
            }
        })*
    };
}

list! {
    SerializeSeq serialize_element;
    SerializeTuple serialize_element;
    SerializeTupleStruct serialize_field;
    SerializeTupleVariant serialize_field;
}

struct Fields<'a> {
    speak: Speak<'a>,
    name: &'static str,
    variant: Option<&'static str>,
    fields: Map<String, Value>,
}

impl Fields<'_> {
    fn add<T: Serialize + ?Sized>(&mut self, key: &'static str, value: &T) -> Result<(), Error> {
        let next = match (self.name, key) {
            ("Call", "arguments") => Text::Arguments,
            ("Outcome", "result") | ("Carry", "carry") | ("FlowData", "value") => Text::Payload,
            _ => Text::Plain,
        };
        let speak = Speak { next, ..self.speak };
        self.fields.insert(key.to_owned(), value.serialize(speak)?);
        Ok(())
    }
}

macro_rules! fields {
    ($($trait:ident)*) => {
        $(impl $trait for Fields<'_> {
            type Ok = Value;
            type Error = Error;
            fn serialize_field<T: Serialize + ?Sized>(
                &mut self,
                key: &'static str,
                value: &T,
            ) -> Result<(), Error> {
                self.add(key, value)
            }
            fn end(self) -> Result<Value, Error> {
                Ok(named(self.variant, Value::Object(self.fields)))
            }
        })*
    };
}

fields! { SerializeStruct SerializeStructVariant }

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use rustvello_core::error::{RustvelloError, RustvelloResult};
    use rustvello_proto::status::InvocationStatus;

    use super::*;
    use crate::row::encode;
    use crate::rows::{ArgsId, Call, CallKey, Name, NameKind, Outcome, Stat};
    use crate::state::Change;
    use crate::state::State;

    const RUN: &str = "6f9619ff-8b86-4d01-b42d-00cf4fc964ff";

    struct OneText;
    impl Files for OneText {
        fn there(&self, at: &There) -> RustvelloResult<Bytes> {
            if at.position == 7 {
                Ok(Bytes::from_static(b"i:\"paid\""))
            } else {
                Err(RustvelloError::payload_corrupt("gone"))
            }
        }
        fn blob(&self, _: &str) -> RustvelloResult<Option<Bytes>> {
            Ok(None)
        }
        fn has_blob(&self, _: &str) -> bool {
            false
        }
    }

    fn stat() -> Stat {
        Stat {
            id: Id::new(RUN),
            status: InvocationStatus::Running.into(),
            since: 1_767_225_600_000_000,
            runner: Some(Id::new("w-1")),
            task: Sym(1),
            call: 5,
            retries: 0,
            purge_at: None,
            held: 12,
            start: 9,
            created: 1_767_225_600_000_000,
            args: None,
        }
    }

    fn names() -> State {
        let mut state = State::default();
        let row = Name {
            sym: Sym(1),
            kind: NameKind::Task,
            text: Arc::from("python\nshop.pay"),
        };
        let mut changes = Vec::new();
        Change {
            app: 1,
            table: 3,
            put: true,
            bytes: &encode(&row),
        }
        .write(&mut changes);
        state.apply(&changes).unwrap();
        state
    }

    #[test]
    fn a_row_says_ids_statuses_times_and_names_in_words() {
        let state = names();
        let words = Words {
            names: state.app(1),
            files: None,
        };
        let row = read::<Stat>(true, &encode(&stat()), words).unwrap();
        assert_eq!(row["id"], RUN);
        assert_eq!(row["status"], InvocationStatus::Running.to_string());
        assert_eq!(row["since"], "2026-01-01T00:00:00.000000Z");
        assert_eq!(row["runner"], "w-1");
        assert_eq!(row["purge_at"], Value::Null);
        assert_eq!(row["held"], 12);
        let task = row["task"].as_str().unwrap();
        assert!(task.contains("shop") && task.contains("pay"), "{task}");
    }

    #[test]
    fn a_deleted_row_is_its_key() {
        let key = read::<Stat>(false, &encode(&Id::new(RUN)), Words::default()).unwrap();
        assert_eq!(key, RUN);
    }

    #[test]
    fn a_text_in_the_log_is_read_and_a_lost_one_says_so() {
        let row = |position| Outcome {
            run: Id::new(RUN),
            result: Body::There(There {
                position,
                offset: 0,
                length: 6,
                sum: 1,
            }),
        };
        let words = Words {
            names: None,
            files: Some(&OneText),
        };
        let found = read::<Outcome>(true, &encode(&row(7)), words).unwrap();
        assert_eq!(found["result"], "\"paid\"");
        let lost = read::<Outcome>(true, &encode(&row(8)), words).unwrap();
        assert!(lost["result"]["lost"].is_string());
        let place = read::<Outcome>(true, &encode(&row(8)), Words::default()).unwrap();
        assert_eq!(place["result"]["position"], 8);
    }

    #[test]
    fn arguments_are_named() {
        let call = Call {
            key: CallKey {
                task: Sym(1),
                args: ArgsId::Sha(Box::new([0xab; 32])),
            },
            arguments: Body::Here(encode(&[("order", "i:7")][..]).into()),
        };
        let row = read::<Call>(true, &encode(&call), Words::default()).unwrap();
        assert_eq!(row["arguments"]["order"], "7");
        assert_eq!(row["key"]["args"], "ab".repeat(32));
    }

    #[test]
    fn bytes_that_are_no_row_are_an_error() {
        assert!(read::<Stat>(true, &[9, 9], Words::default()).is_err());
    }
}
