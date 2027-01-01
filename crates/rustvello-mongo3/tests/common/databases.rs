//! Databases for tests that share a server.
//!
//! The collections and indexes of one database take seconds on a busy server, and each
//! database that stays makes the next one slower. So a test gets the database of a test
//! that ended, emptied. A new one is made only while all others are in use.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use futures_util::future::try_join_all;
use mongodb::bson::{doc, oid::ObjectId, Document};
use mongodb::Client;

/// Names of the databases that no test uses, by server.
static FREE: Mutex<BTreeMap<String, Vec<String>>> = Mutex::new(BTreeMap::new());

fn free() -> MutexGuard<'static, BTreeMap<String, Vec<String>>> {
    FREE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// An empty database for one test. The next test gets it when this is dropped, also
/// after a panic, so keep it as long as the pools that use it.
pub struct TestDatabase {
    pub uri: String,
    pub name: String,
}

impl TestDatabase {
    pub async fn lease(uri: &str) -> Self {
        let used = free().get_mut(uri).and_then(Vec::pop);
        let is_new = used.is_none();
        let database = Self {
            uri: uri.to_owned(),
            name: used.unwrap_or_else(|| format!("test_{}", ObjectId::new().to_hex())),
        };
        if !is_new {
            database.empty().await;
        }
        database
    }

    /// Remove every document, but no collection and no index.
    async fn empty(&self) {
        let client = Client::with_uri_str(&self.uri).await.unwrap();
        let db = client.database(&self.name);
        let names = db.list_collection_names(None).await.unwrap();
        let own = names.iter().filter(|name| !name.starts_with("system."));
        let emptied = own.map(|name| {
            let collection = db.collection::<Document>(name);
            async move { collection.delete_many(doc! {}, None).await }
        });
        try_join_all(emptied).await.unwrap();
    }
}

impl Drop for TestDatabase {
    fn drop(&mut self) {
        let name = std::mem::take(&mut self.name);
        free().entry(self.uri.clone()).or_default().push(name);
    }
}
