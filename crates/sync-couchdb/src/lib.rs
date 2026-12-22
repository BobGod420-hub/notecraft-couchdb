//! Optional CouchDB sync for local notebooks.

#![cfg(all(feature = "couchdb", any(target_os = "windows", target_os = "linux", target_os = "macos", target_os = "android")))]

mod config;
mod http;
mod live;
mod paths;
mod reconcile;
mod state;

pub use config::Profile as CouchDbProfile;
#[cfg(target_os = "android")]
pub use config::init_couchdb_storage;
pub use live::{LiveEvent, LiveSync};
pub use reconcile::{Direction, Sync, TransferProgress};
