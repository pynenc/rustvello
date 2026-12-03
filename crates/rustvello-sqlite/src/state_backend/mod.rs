mod core;
mod join;
mod query;
mod runner;

#[cfg(test)]
mod tests;

use std::sync::Arc;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::payload::Payload;

use crate::db::Database;

pub(crate) use join::{JOIN_PURGE, JOIN_SCHEMA};

/// Read a payload stored with [`Payload::encode_text`].
pub(crate) fn decode_payload(text: &str) -> RustvelloResult<Payload> {
    Payload::decode_text(text).map_err(|e| RustvelloError::Serialization {
        message: e.to_string(),
    })
}

/// SQLite-backed state backend implementation.
pub struct SqliteStateBackend {
    db: Arc<Database>,
}

impl SqliteStateBackend {
    pub fn new(db: Arc<Database>) -> Self {
        Self { db }
    }
}
