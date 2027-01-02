//! The shape of a type: what it asks for when it is read.
//!
//! No type tells its fields. But whoever reads one is asked for them by name, so a type is
//! read here from a [`Tracer`], which has no data: it notes each question and makes up an
//! answer. One reading shows only one variant of an enum, and not which fields may be
//! missing, so a type is read again and again until all of it is known.

use std::any::type_name;
use std::collections::BTreeMap;
use std::fmt;

use serde::de::value::StrDeserializer;
use serde::de::{
    self, DeserializeOwned, DeserializeSeed, Deserializer, EnumAccess, MapAccess, SeqAccess,
    VariantAccess, Visitor,
};

use super::{hidden, Lines};

/// More readings than any type needs.
const MOST: usize = 10_000;

/// Types that do not take every text.
const TEXTS: [(&str, &str); 2] = [
    ("DateTime<Utc>", "2027-01-02T03:04:05Z"),
    ("RateLimit", "10/m"),
];

/// Nobody sees them in a message.
const WRAPS: [&str; 4] = [
    "core::option::Option<",
    "alloc::boxed::Box<",
    "alloc::sync::Arc<",
    "rustvello_celler::calls::publication::Private<",
];

/// The name of a type without what is wrapped around it.
fn inner(mut rust: &'static str) -> &'static str {
    while let Some(of) = WRAPS.iter().find_map(|wrap| rust.strip_prefix(wrap)) {
        rust = of.strip_suffix('>').unwrap_or(of);
    }
    rust
}

/// Without the modules: `Page<TaskId, String>`.
fn short(rust: &str) -> String {
    rust.split_inclusive(['<', '>', '(', ')', '[', ']', ',', ';', ' '])
        .map(|part| part.rfind("::").map_or(part, |at| &part[at + 2..]))
        .collect()
}

/// Nobody gave it a name of its own: a number, a list, a tuple.
fn is_plain(rust: &str) -> bool {
    let std = ["core::", "alloc::", "std::"];
    rust.starts_with(['(', '['])
        || !rust.contains("::")
        || std.iter().any(|of| rust.starts_with(of))
}

pub(super) struct Field {
    pub name: String,
    pub shape: Option<String>,
    /// The type is read without it too.
    pub may_miss: Option<bool>,
}

pub(super) enum Type {
    /// It is sent as this.
    Same(String),
    Fields(Vec<Field>),
    /// An enum. Each variant is a type of its own, `Name::Variant`.
    Variants {
        all: &'static [&'static str],
        /// The one for the next reading.
        next: usize,
    },
}

impl Type {
    /// For the file. An enum is told by its variants.
    fn text(&self) -> Option<String> {
        match self {
            Self::Same(shape) => Some(shape.clone()),
            Self::Fields(fields) => {
                let mut all: Vec<String> = fields.iter().map(Field::text).collect();
                all.sort();
                Some(format!("{{{}}}", all.join(", ")))
            }
            Self::Variants { .. } => None,
        }
    }
}

impl Field {
    fn new(name: &str) -> Self {
        Self {
            name: name.to_owned(),
            shape: None,
            may_miss: None,
        }
    }

    fn text(&self) -> String {
        let miss = if self.may_miss == Some(true) { "?" } else { "" };
        let shape = self.shape.as_deref().unwrap_or("unknown");
        format!("{}{miss}: {shape}", self.name)
    }
}

/// All types that were read, by their short names.
#[derive(Default)]
pub(crate) struct Book {
    types: BTreeMap<String, Type>,
    /// The short name of each type, by its whole one.
    names: BTreeMap<&'static str, String>,
    /// What is being read now, from the outside in.
    open: Vec<String>,
    /// This reading leaves out a field. Only one: an error has to be about it.
    leaves_out: bool,
}

impl Book {
    /// Read `T` until all of it is known.
    pub(super) fn shape_of<T: DeserializeOwned>(&mut self) -> String {
        let rust = type_name::<T>();
        for _ in 0..MOST {
            self.open.clear();
            self.leaves_out = false;
            let mut shape = String::new();
            let tracer = Tracer {
                book: &mut *self,
                rust,
                shape: &mut shape,
            };
            match T::deserialize(tracer) {
                Ok(_) => {
                    if self.is_whole() {
                        return shape;
                    }
                }
                Err(Error::Missing(_)) if self.leaves_out => {}
                Err(error) => panic!(
                    "{rust} cannot be read from made-up values: {error}. If a type in it takes only \
                     some texts, give it one in `TEXTS` in calls/shapes/trace.rs"
                ),
            }
        }
        panic!("{rust} is not known after {MOST} readings");
    }

    /// The shape of this type, which then is no type of the book, unless it was one before.
    pub(super) fn shape_alone<T: DeserializeOwned>(&mut self) -> String {
        let name = self.name(type_name::<T>());
        let was_there = self.types.contains_key(&name);
        self.shape_of::<T>();
        let shape = self.types.get(&name).and_then(Type::text);
        if !was_there {
            self.types.remove(&name);
        }
        shape.unwrap_or_else(|| panic!("{name} has no fields"))
    }

    pub(super) fn lines(&self) -> Lines {
        let types = self.types.iter();
        types
            .filter_map(|(name, known)| Some((format!("type {name}"), known.text()?)))
            .collect()
    }

    fn is_whole(&self) -> bool {
        self.types.iter().all(|(name, known)| match known {
            Type::Same(_) => true,
            Type::Fields(fields) => fields
                .iter()
                .all(|field| field.shape.is_some() && field.may_miss.is_some()),
            Type::Variants { all, .. } => all
                .iter()
                .all(|variant| self.types.contains_key(&format!("{name}::{variant}"))),
        })
    }

    fn name(&mut self, rust: &'static str) -> String {
        let rust = inner(rust);
        if let Some(known) = self.names.get(rust) {
            return known.clone();
        }
        let mut name = short(rust);
        if self.names.values().any(|taken| *taken == name) {
            name = rust.replace("::", ".");
        }
        self.names.insert(rust, name.clone());
        name
    }

    /// The name of a type that is being read already: it holds itself, and the made-up
    /// value has to end somewhere.
    fn is_open(&mut self, rust: &'static str) -> Option<String> {
        if is_plain(inner(rust)) {
            return None;
        }
        let name = self.name(rust);
        self.open.contains(&name).then_some(name)
    }

    /// Read a struct. When its fields are known, leave out one that was not left out yet.
    fn fields<'de, V: Visitor<'de>>(
        &mut self,
        name: &str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        let new = || Type::Fields(fields.iter().map(|field| Field::new(field)).collect());
        let known = self.types.entry(name.to_owned());
        let Type::Fields(known) = known.or_insert_with(new) else {
            return Err(Error::Other(format!(
                "{name} is a struct and something else"
            )));
        };
        let has_shapes = known.iter().all(|field| field.shape.is_some());
        let left_out = known
            .iter()
            .position(|field| field.may_miss.is_none())
            .filter(|_| has_shapes && !self.leaves_out);
        self.leaves_out |= left_out.is_some();
        let given = visitor.visit_map(Asked {
            book: &mut *self,
            name,
            fields,
            at: 0,
            left_out,
        });
        if let Some(at) = left_out {
            let may_miss = match &given {
                Ok(_) => Some(true),
                Err(Error::Missing(_)) => Some(false),
                Err(Error::Other(_)) => None,
            };
            if let Some(field) = self.field(name, at) {
                field.may_miss = may_miss;
            }
        }
        given
    }

    fn field(&mut self, name: &str, at: usize) -> Option<&mut Field> {
        match self.types.get_mut(name) {
            Some(Type::Fields(fields)) => fields.get_mut(at),
            _ => None,
        }
    }

    /// The variant for this reading: one after the other. Inside itself one that ends.
    fn variant(&mut self, name: &str, all: &'static [&'static str]) -> Result<&'static str, Error> {
        if self.open.iter().any(|open| open == name) {
            return all
                .iter()
                .find(|variant| !self.open.contains(&format!("{name}::{variant}")))
                .copied()
                .ok_or_else(|| Error::Other(format!("{name} always holds itself")));
        }
        let known = self.types.entry(name.to_owned());
        let Type::Variants { next, .. } = known.or_insert(Type::Variants { all, next: 0 }) else {
            return Err(Error::Other(format!(
                "{name} is an enum and something else"
            )));
        };
        let now = if *next < all.len() { *next } else { 0 };
        *next = now + 1;
        all.get(now)
            .copied()
            .ok_or_else(|| Error::Other(format!("{name} has no variants")))
    }
}

#[derive(Debug)]
pub(super) enum Error {
    /// This field was left out and is needed.
    Missing(&'static str),
    Other(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing(field) => write!(f, "the field `{field}` is missing"),
            Self::Other(what) => f.write_str(what),
        }
    }
}

impl std::error::Error for Error {}

impl de::Error for Error {
    fn custom<T: fmt::Display>(what: T) -> Self {
        Self::Other(what.to_string())
    }

    fn missing_field(field: &'static str) -> Self {
        Self::Missing(field)
    }
}

/// Where a type reads itself from.
struct Tracer<'a> {
    book: &'a mut Book,
    /// What Rust calls the type.
    rust: &'static str,
    /// To be filled in.
    shape: &'a mut String,
}

impl Tracer<'_> {
    /// It is sent as this. A type with a name of its own gets a line for that.
    fn is(self, shape: &str) {
        if is_plain(inner(self.rust)) {
            self.shape.push_str(shape);
            return;
        }
        let name = self.book.name(self.rust);
        self.shape.push_str(&name);
        self.book.types.insert(name, Type::Same(shape.to_owned()));
    }

    /// A tuple, or an array.
    fn tuple<'de, V: Visitor<'de>>(self, len: usize, visitor: V) -> Result<V::Value, Error> {
        let mut parts = Parts::new(&mut *self.book, len);
        let given = visitor.visit_seq(&mut parts)?;
        let shape = match parts.shapes.first() {
            Some(of) if inner(self.rust).starts_with('[') => format!("[{of}; {len}]"),
            _ => format!("({})", parts.shapes.join(", ")),
        };
        self.is(&shape);
        Ok(given)
    }
}

macro_rules! plain {
    ($($ask:ident: $shape:literal = $visit:ident($value:expr),)*) => {$(
        fn $ask<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
            self.is($shape);
            visitor.$visit($value)
        }
    )*};
}

impl<'de> Deserializer<'de> for Tracer<'_> {
    type Error = Error;

    plain! {
        deserialize_bool: "bool" = visit_bool(false),
        deserialize_i8: "i8" = visit_i8(0),
        deserialize_i16: "i16" = visit_i16(0),
        deserialize_i32: "i32" = visit_i32(0),
        deserialize_i64: "i64" = visit_i64(0),
        deserialize_i128: "i128" = visit_i128(0),
        deserialize_u8: "u8" = visit_u8(0),
        deserialize_u16: "u16" = visit_u16(0),
        deserialize_u32: "u32" = visit_u32(0),
        deserialize_u64: "u64" = visit_u64(0),
        deserialize_u128: "u128" = visit_u128(0),
        deserialize_f32: "f32" = visit_f32(0.0),
        deserialize_f64: "f64" = visit_f64(0.0),
        deserialize_char: "char" = visit_char('a'),
        deserialize_bytes: "bytes" = visit_bytes(b"a"),
        deserialize_byte_buf: "bytes" = visit_bytes(b"a"),
    }

    /// As on the wire.
    fn is_human_readable(&self) -> bool {
        false
    }

    /// Who asks like this reads all there is before it decides what it is.
    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let name = self.book.name(self.rust);
        let hidden = hidden(&name).ok_or_else(|| {
            Error::Other(format!(
                "{name} does not say what it is: give examples of it in `hidden` in calls/shapes.rs"
            ))
        })?;
        self.book.types.extend(hidden.types);
        self.shape.push_str(&name);
        hidden
            .example
            .deserialize_any(visitor)
            .map_err(|error| Error::Other(error.to_string()))
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let name = short(inner(self.rust));
        let text = TEXTS.iter().find(|(of, _)| *of == name);
        self.is("str");
        visitor.visit_str(text.map_or("a", |(_, text)| *text))
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_str(visitor)
    }

    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_str(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Some(name) = self.book.is_open(self.rust) {
            self.shape.push_str(&name);
            self.shape.push('?');
            return visitor.visit_none();
        }
        let given = visitor.visit_some(Tracer {
            book: &mut *self.book,
            rust: self.rust,
            shape: &mut *self.shape,
        })?;
        self.shape.push('?');
        Ok(given)
    }

    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.is("nothing");
        visitor.visit_unit()
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        visitor: V,
    ) -> Result<V::Value, Error> {
        self.deserialize_unit(visitor)
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_unit(visitor)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        visitor: V,
    ) -> Result<V::Value, Error> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let mut parts = Parts::new(&mut *self.book, 1);
        let given = visitor.visit_seq(&mut parts)?;
        let shape = format!("[{}]", parts.shapes.join(", "));
        self.is(&shape);
        Ok(given)
    }

    fn deserialize_tuple<V: Visitor<'de>>(self, len: usize, visitor: V) -> Result<V::Value, Error> {
        self.tuple(len, visitor)
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, Error> {
        self.tuple(len, visitor)
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let mut parts = Parts::new(&mut *self.book, 1);
        let given = visitor.visit_map(&mut parts)?;
        let shape = format!("[{}]", parts.shapes.join(" to "));
        self.is(&shape);
        Ok(given)
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        let name = self.book.name(self.rust);
        if self.book.open.contains(&name) {
            return Err(Error::Other(format!("{name} holds itself in a map")));
        }
        self.shape.push_str(&name);
        self.book.open.push(name.clone());
        let given = self.book.fields(&name, fields, visitor);
        self.book.open.pop();
        given
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        let name = self.book.name(self.rust);
        let variant = self.book.variant(&name, variants)?;
        self.shape.push_str(&name);
        let of = format!("{name}::{variant}");
        let depth = self.book.open.len();
        self.book.open.extend([name, of.clone()]);
        let given = visitor.visit_enum(Variant {
            book: &mut *self.book,
            variant,
            name: of,
        });
        self.book.open.truncate(depth);
        given
    }
}

/// The fields of a struct, one after the other.
struct Asked<'a> {
    book: &'a mut Book,
    name: &'a str,
    fields: &'static [&'static str],
    /// The next one.
    at: usize,
    left_out: Option<usize>,
}

impl<'de> MapAccess<'de> for Asked<'_> {
    type Error = Error;

    fn next_key_seed<S: DeserializeSeed<'de>>(
        &mut self,
        seed: S,
    ) -> Result<Option<S::Value>, Error> {
        if self.left_out == Some(self.at) {
            self.at += 1;
        }
        let Some(name) = self.fields.get(self.at) else {
            return Ok(None);
        };
        seed.deserialize(StrDeserializer::<Error>::new(name))
            .map(Some)
    }

    fn next_value_seed<S: DeserializeSeed<'de>>(&mut self, seed: S) -> Result<S::Value, Error> {
        let (shape, given) = trace(self.book, seed)?;
        if let Some(field) = self.book.field(self.name, self.at) {
            field.shape = Some(shape);
        }
        self.at += 1;
        Ok(given)
    }
}

/// Read one value: its shape, and the value.
fn trace<'de, S: DeserializeSeed<'de>>(
    book: &mut Book,
    seed: S,
) -> Result<(String, S::Value), Error> {
    let mut shape = String::new();
    let given = seed.deserialize(Tracer {
        book,
        rust: type_name::<S::Value>(),
        shape: &mut shape,
    })?;
    Ok((shape, given))
}

/// A list of one, the parts of a tuple, or a map of one.
struct Parts<'a> {
    book: &'a mut Book,
    left: usize,
    shapes: Vec<String>,
}

impl<'a> Parts<'a> {
    fn new(book: &'a mut Book, left: usize) -> Self {
        Self {
            book,
            left,
            shapes: Vec::new(),
        }
    }

    fn read<'de, S: DeserializeSeed<'de>>(&mut self, seed: S) -> Result<S::Value, Error> {
        let (shape, given) = trace(self.book, seed)?;
        self.shapes.push(shape);
        Ok(given)
    }
}

impl<'de> SeqAccess<'de> for Parts<'_> {
    type Error = Error;

    fn next_element_seed<S: DeserializeSeed<'de>>(
        &mut self,
        seed: S,
    ) -> Result<Option<S::Value>, Error> {
        if self.left == 0 {
            return Ok(None);
        }
        self.left -= 1;
        if let Some(name) = self.book.is_open(type_name::<S::Value>()) {
            self.left = 0;
            self.shapes.push(name);
            return Ok(None);
        }
        self.read(seed).map(Some)
    }
}

impl<'de> MapAccess<'de> for Parts<'_> {
    type Error = Error;

    fn next_key_seed<S: DeserializeSeed<'de>>(
        &mut self,
        seed: S,
    ) -> Result<Option<S::Value>, Error> {
        if self.left == 0 {
            return Ok(None);
        }
        self.left -= 1;
        self.read(seed).map(Some)
    }

    fn next_value_seed<S: DeserializeSeed<'de>>(&mut self, seed: S) -> Result<S::Value, Error> {
        self.read(seed)
    }
}

/// One variant of an enum and what it holds.
struct Variant<'a> {
    book: &'a mut Book,
    variant: &'static str,
    /// Of the line for it.
    name: String,
}

impl Variant<'_> {
    fn is(self, shape: String) {
        self.book.types.insert(self.name, Type::Same(shape));
    }
}

impl<'de> EnumAccess<'de> for Variant<'_> {
    type Error = Error;
    type Variant = Self;

    fn variant_seed<S: DeserializeSeed<'de>>(self, seed: S) -> Result<(S::Value, Self), Error> {
        let variant = seed.deserialize(StrDeserializer::<Error>::new(self.variant))?;
        Ok((variant, self))
    }
}

impl<'de> VariantAccess<'de> for Variant<'_> {
    type Error = Error;

    fn unit_variant(self) -> Result<(), Error> {
        self.is("only its name".to_owned());
        Ok(())
    }

    fn newtype_variant_seed<S: DeserializeSeed<'de>>(self, seed: S) -> Result<S::Value, Error> {
        let (shape, given) = trace(&mut *self.book, seed)?;
        self.is(format!("({shape})"));
        Ok(given)
    }

    fn tuple_variant<V: Visitor<'de>>(self, len: usize, visitor: V) -> Result<V::Value, Error> {
        let mut parts = Parts::new(&mut *self.book, len);
        let given = visitor.visit_seq(&mut parts)?;
        let shape = format!("({})", parts.shapes.join(", "));
        self.is(shape);
        Ok(given)
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        self.book.fields(&self.name, fields, visitor)
    }
}
