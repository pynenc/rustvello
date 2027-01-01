//! Questions and commands for a store that runs, through a [`Link`].

use rustvello_core::error::RustvelloResult;

pub use crate::calls::store::{AppStats, SetAside, StoreStatsAnswer};
use crate::calls::store::{DropApp, ListSetAside, Release, StoreStats};
use crate::link::Link;

/// The calls that are refused until a person releases them (rule 14).
pub async fn set_aside(link: &Link) -> RustvelloResult<Vec<SetAside>> {
    link.store_call(ListSetAside {}).await
}

/// Let a call run again. `false`: no such call is set aside.
pub async fn release(link: &Link, hash: &str) -> RustvelloResult<bool> {
    let hash = hash.to_owned();
    link.store_call(Release { hash }).await
}

/// Rows and payloads per app.
pub async fn stats(link: &Link) -> RustvelloResult<StoreStatsAnswer> {
    link.store_call(StoreStats {}).await
}

/// Delete everything of one app; how many rows that were.
pub async fn drop_app(link: &Link, app: &str) -> RustvelloResult<u64> {
    let mut rows = 0;
    loop {
        let app = app.to_owned();
        let deleted = link.store_call(DropApp { app }).await?;
        if deleted == 0 {
            return Ok(rows);
        }
        rows += deleted;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::id::Id;
    use crate::rows::Carry;
    use crate::tx::Times;
    use crate::MemoryStore;

    #[tokio::test]
    async fn a_deleted_app_leaves_the_others_alone() {
        let store = Arc::new(MemoryStore::new());
        for app in ["one", "two"] {
            let mut engine = store.engine();
            engine.begin(None, Times::default());
            engine
                .upkeep(|tx| {
                    tx.enter(app)?;
                    let carry = tx.put_body(b"kept")?;
                    let run = Id::new("run-1");
                    tx.put(Carry { run, carry })
                })
                .unwrap();
            engine.end();
        }
        let link = Link::here(store, "two");
        assert_eq!(drop_app(&link, "one").await.unwrap(), 1);
        let stats = stats(&link).await.unwrap();
        let rows = |name: &str| {
            let app = stats.apps.iter().find(|app| app.name == name);
            app.map_or(0, |app| app.rows)
        };
        assert_eq!((rows("one"), rows("two")), (0, 1), "{stats:?}");
    }

    #[tokio::test]
    async fn a_call_that_is_not_set_aside_cannot_be_released() {
        let link = Link::here(Arc::new(MemoryStore::new()), "shop");
        assert_eq!(set_aside(&link).await.unwrap(), []);
        assert!(!release(&link, &"0".repeat(32)).await.unwrap());
    }
}
