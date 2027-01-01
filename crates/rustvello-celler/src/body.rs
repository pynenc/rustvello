//! Texts that belong to a row but not into memory: arguments, results, errors.

use std::sync::Arc;

use bytes::Bytes;
use rustvello_celler_log::table::{Filters, Table};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::call::SerializedArguments;
use rustvello_proto::payload::Payload;
use serde::{Deserialize, Serialize};

use crate::cold;

/// Up to this size a body stays in its row: a pointer to it would be as large.
pub const HERE: usize = 40;

/// A text in its row, or in the frame that brought it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Body {
    Here(Arc<[u8]>),
    There(There),
}

/// Where a body lies in the log. The same on every keeper.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct There {
    pub position: u64,
    pub offset: u32,
    pub length: u32,
    /// Checked at every read from a file.
    pub sum: u64,
}

pub fn sum(bytes: &[u8]) -> u64 {
    xxhash_rust::xxh3::xxh3_64(bytes)
}

/// What answers may read after the door has opened, from any thread.
pub trait Files: Send + Sync {
    fn there(&self, at: &There) -> RustvelloResult<Bytes>;

    /// A large payload by its checksum; `None` when no such file is there.
    fn blob(&self, name: &str) -> RustvelloResult<Option<Bytes>>;

    fn has_blob(&self, name: &str) -> bool;

    /// A file of finished runs, open and cached; `None` when it is not there.
    fn cold(&self, name: &str) -> RustvelloResult<Option<Table>> {
        let _ = name;
        Ok(None)
    }

    /// What says whether such a file has a key. It stays in memory when the file is
    /// closed.
    fn cold_filters(&self, name: &str) -> RustvelloResult<Option<Filters>> {
        Ok(self.cold(name)?.map(|table| table.filters()))
    }

    /// The value of a key in a section of such a file that has a filter.
    fn cold_value(&self, name: &str, section: u8, key: &[u8]) -> RustvelloResult<Option<Bytes>> {
        let table = self.cold(name)?.ok_or_else(|| cold::missing(name))?;
        let value = table.get(section, key);
        value.map_err(|error| cold::from_log(name, error))
    }

    fn body(&self, body: &Body) -> RustvelloResult<Bytes> {
        match body {
            Body::Here(bytes) => Ok(Bytes::copy_from_slice(bytes)),
            Body::There(at) => self.there(at),
        }
    }

    fn payload(&self, body: &Body) -> RustvelloResult<Payload> {
        decode_payload(&self.body(body)?)
    }

    fn arguments(&self, body: &Body) -> RustvelloResult<SerializedArguments> {
        decode_arguments(&self.body(body)?)
    }
}

pub fn encode_payload(payload: &Payload) -> Vec<u8> {
    payload.encode_text().into_bytes()
}

pub fn decode_payload(bytes: &[u8]) -> RustvelloResult<Payload> {
    std::str::from_utf8(bytes)
        .map_err(|error| damaged(&error))
        .and_then(|text| Payload::decode_text(text).map_err(|error| damaged(&error)))
}

/// Pairs of name and payload text, in the order of the names.
pub fn encode_arguments(arguments: &SerializedArguments) -> Vec<u8> {
    let pairs: Vec<(&str, String)> = arguments
        .0
        .iter()
        .map(|(name, value)| (name.as_str(), value.encode_text()))
        .collect();
    crate::row::encode(&pairs)
}

pub fn decode_arguments(bytes: &[u8]) -> RustvelloResult<SerializedArguments> {
    let pairs: Vec<(String, String)> =
        postcard::from_bytes(bytes).map_err(|error| damaged(&error))?;
    let mut arguments = SerializedArguments::new();
    for (name, text) in pairs {
        let value = Payload::decode_text(&text).map_err(|error| damaged(&error))?;
        arguments.insert(name, value);
    }
    Ok(arguments)
}

fn damaged(error: &dyn std::fmt::Display) -> RustvelloError {
    RustvelloError::payload_corrupt(format!("a stored text cannot be read: {error}"))
}
