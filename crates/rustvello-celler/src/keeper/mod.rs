//! Stores with files: one process on one folder ([`FolderStore`]), and keepers
//! that agree on one log.
//!
//! - [`folder_store`]: the threads of a store that has its folder to itself.
//! - `decider`: the state thread, the same for every kind of store.
//! - `gate`: where answers wait until their frame is accepted.
//! - `lines`: the calls that wait to be decided, the important ones first.
//! - `waiters`: who waits for work or for the end of a run.
//! - [`serve`]: a keeper process around a store.
//! - `http`, `metrics`: its numbers and probes, for programs that watch it.
//! - `member`, `driver`, `peers`, `copy`: a keeper of a group: what others see
//!   of it, what it carries out, its connections, and full copies.
//! - `seats`: the seats of a referee that lives in the keepers.
//! - `bucket`: a bucket as a place of a group.
//! - `chores`: snapshots, old files, checks, budgets.
//! - `own_work`: what of that goes wrong.
//! - `canary`: a small write again and again, to see that one gets through.
//! - `flow`: where the calls are and where their time goes.
//! - `story`: what a keeper writes into the diary of the store.
//! - [`load`]: from files to a state, and the proof of a snapshot.
//! - [`clock`]: the two guarded times of a frame.

#[cfg(feature = "bucket")]
mod bucket;
#[cfg(not(feature = "bucket"))]
#[path = "no_bucket.rs"]
mod bucket;
#[cfg(all(test, feature = "bucket"))]
mod bucket_tests;
mod canary;
mod chores;
pub mod clock;
pub(crate) mod copy;
#[cfg(test)]
mod copy_tests;
pub(crate) mod decider;
mod driver;
pub mod files;
pub(crate) mod flow;
pub mod folder_store;
pub(crate) mod gate;
pub(crate) mod ground;
#[cfg(test)]
mod group_tests;
mod http;
#[cfg(test)]
mod http_tests;
mod lines;
pub mod load;
mod member;
mod metrics;
#[cfg(test)]
mod model_tests;
pub(crate) mod own_work;
mod peers;
pub(crate) mod seats;
pub mod serve;
pub mod settings;
pub mod status;
pub(crate) mod steps;
pub(crate) mod story;
#[cfg(test)]
mod tests;
pub(crate) mod waiters;

use std::path::PathBuf;
use std::sync::Arc;

use rustvello_core::error::{RustvelloError, RustvelloResult};

pub(crate) use chores::hex;
pub use copy::store_folder;
pub use folder_store::FolderStore;
pub use serve::{Keeper, KeeperHandle};
pub use settings::{KeeperSettings, StoreSettings};
pub use status::{KeeperRole, KeeperStatus, Line, PlaceStatus, StoreStatus};

use crate::auto::{self, AutoSettings};
use crate::link::Link;
use crate::memory::MemoryStore;
use crate::net::{parse_url, Client, ClientSettings, Secret};

/// What [`open`] can be told besides the address.
#[derive(Clone, Default)]
pub struct OpenOptions {
    /// For a store in a folder that this process opens.
    pub store: StoreSettings,
    /// For a store behind the network.
    pub client: ClientSettings,
    /// What clients and keepers have to know; it wins over one in the address.
    pub secret: Option<String>,
    /// For `auto:`.
    pub auto: AutoSettings,
}

impl std::fmt::Debug for OpenOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenOptions")
            .field("store", &self.store)
            .field("client", &self.client)
            .field("secret", &self.secret.as_ref().map(|_| "hidden"))
            .field("auto", &self.auto)
            .finish()
    }
}

/// The store at `url`, as the app `app` sees it.
///
/// - `memory:` a new store in memory;
/// - `file:<folder>` or a path: the store in this folder. This process has it to
///   itself; opened again in the same process it is the same store, and it
///   closes when the last [`Link`] is dropped;
/// - `auto:<folder>`: the store in this folder, for all processes of this machine:
///   the first one starts a keeper, see [`crate::auto`];
/// - `auto:<folder>?join=host:port,host:port,..`: the same for these machines;
/// - `celler://[secret@]host:port[,host:port]`: the store of these keepers, the
///   secret with `%40` for `@` and so on.
pub async fn open(url: &str, app: &str, options: OpenOptions) -> RustvelloResult<Link> {
    if url == "memory:" || url == "memory://" {
        return Ok(Link::here(Arc::new(MemoryStore::new()), app));
    }
    if url.starts_with("celler://") {
        let (addresses, in_url) = parse_url(url)?;
        let secret = options.secret.as_deref().map_or(in_url, Secret::new);
        let client = Client::connect(addresses, secret, options.client).await?;
        return Ok(Link::there(client, app));
    }
    if url.starts_with("auto:") {
        return Ok(Link::there(auto::open(url, options).await?, app));
    }
    let folder = match url.split_once(':') {
        Some(("file", folder)) => folder.strip_prefix("//").unwrap_or(folder),
        // One letter is a drive, not a scheme.
        Some((scheme, _)) if scheme.len() > 1 && !scheme.contains(['/', '\\', '.']) => {
            return Err(RustvelloError::Configuration {
                message: format!(
                    "{scheme}: is no address of a Celler store: use memory:, file:<folder>, \
                     auto:<folder>, or celler://host:port"
                ),
            })
        }
        _ => url,
    };
    if folder.is_empty() {
        return Err(RustvelloError::Configuration {
            message: "the address of the store names no folder".into(),
        });
    }
    // One that was in a group may have its store in a folder inside.
    let folder = store_folder(&PathBuf::from(folder));
    let store =
        folder_store::blocking(move || FolderStore::shared(&folder, options.store)).await??;
    Ok(Link::in_folder(store, app))
}
