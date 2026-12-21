//! Optional CouchDB sync for local notebooks.

#![cfg(all(feature = "couchdb", any(target_os = "windows", target_os = "linux", target_os = "macos")))]

mod config;
mod http;
mod paths;
mod reconcile;
mod state;

pub use config::Profile as CouchDbProfile;
pub use reconcile::{Direction, Sync};
