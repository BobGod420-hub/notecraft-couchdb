//! Durable state for one root and CouchDB database.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tempfile::NamedTempFile;

use crate::http::Manifest;
use crate::paths::io_error;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct State {
    version: u8,
    pub since: Value,
    pub remote: BTreeMap<String, Manifest>,
    pub baseline: BTreeMap<String, Baseline>,
    pub seen_leaves: BTreeMap<String, BTreeSet<String>>,
    pub conflicts: BTreeSet<Conflict>,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Baseline {
    pub hash: Option<String>,
    pub rev: String,
}

#[derive(Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(crate) struct Conflict {
    pub path: String,
    pub revision: String,
    pub kind: ConflictKind,
    pub copy: Option<String>,
}

#[derive(Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ConflictKind {
    ConcurrentEdits,
    DeleteVersusEdit,
    RemoteLeaf,
    NeedsPull,
}

impl Default for State {
    fn default() -> Self {
        Self {
            version: 1,
            since: json!(0),
            remote: BTreeMap::new(),
            baseline: BTreeMap::new(),
            seen_leaves: BTreeMap::new(),
            conflicts: BTreeSet::new(),
        }
    }
}

impl State {
    pub(crate) fn load(path: &Path) -> Result<Self, String> {
        let text = match fs::read(path) {
            Ok(text) => text,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(error) => return Err(io_error(path, &error)),
        };
        let state: Self = serde_json::from_slice(&text).map_err(|_| "invalid local CouchDB checkpoint")?;
        if state.version != 1 || !(state.since.is_string() || state.since.is_number()) {
            return Err("unsupported local CouchDB checkpoint".into());
        }
        for (id, manifest) in &state.remote {
            manifest.check(id)?;
        }
        Ok(state)
    }

    pub(crate) fn save(&self, path: &Path) -> Result<(), String> {
        let mut temp = stage_beside(path)?;
        serde_json::to_writer(temp.as_file_mut(), self).map_err(|_| "cannot write CouchDB checkpoint")?;
        install(temp, path)
    }
}

pub(crate) const LOCK_BUSY: &str = "CouchDB sync is already running for this notebooks folder or its lock is unavailable";
const LOCK_WAIT_POLL: Duration = Duration::from_millis(250);

fn lock_file(dir: &Path, root_id: &str) -> Result<File, String> {
    fs::create_dir_all(dir).map_err(|e| io_error(dir, &e))?;
    let path = dir.join(format!("{root_id}.lock"));
    OpenOptions::new().read(true).write(true).create(true).truncate(false).open(&path).map_err(|e| io_error(&path, &e))
}

pub(crate) fn lock(dir: &Path, root_id: &str) -> Result<File, String> {
    let file = lock_file(dir, root_id)?;
    file.try_lock().map_err(|_| LOCK_BUSY)?;
    Ok(file)
}

/// Waits for the root lock instead of failing on first contention.
///
/// Manual syncs use this so a live reconcile already in flight finishes
/// first. The live worker keeps the immediate `lock` above and retries on
/// its own schedule.
pub(crate) fn lock_wait(dir: &Path, root_id: &str, timeout: Duration) -> Result<File, String> {
    let file = lock_file(dir, root_id)?;
    let deadline = Instant::now() + timeout;
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(file),
            Err(std::fs::TryLockError::WouldBlock) => {
                let now = Instant::now();
                if now >= deadline {
                    return Err("CouchDB sync is still running for this notebooks folder; wait for it to finish and try again".into());
                }
                std::thread::sleep(LOCK_WAIT_POLL.min(deadline - now));
            }
            Err(std::fs::TryLockError::Error(_)) => return Err(LOCK_BUSY.into()),
        }
    }
}

pub(crate) fn stage_beside(path: &Path) -> Result<NamedTempFile, String> {
    let parent = path.parent().ok_or("sync destination needs a parent folder")?;
    fs::create_dir_all(parent).map_err(|e| io_error(parent, &e))?;
    tempfile::Builder::new().prefix(".partial-couchdb-").tempfile_in(parent).map_err(|e| io_error(parent, &e))
}

pub(crate) fn install(mut temp: NamedTempFile, path: &Path) -> Result<(), String> {
    temp.flush().map_err(|e| io_error(path, &e))?;
    temp.as_file().sync_all().map_err(|e| io_error(path, &e))?;
    temp.persist(path).map_err(|e| io_error(path, &e.error))?;
    sync_parent(path)
}

pub(crate) fn sync_parent(path: &Path) -> Result<(), String> {
    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        File::open(parent).and_then(|dir| dir.sync_all()).map_err(|e| io_error(parent, &e))?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

pub(crate) fn state_path(dir: &Path, scope: &str) -> PathBuf {
    dir.join(format!("{scope}.json"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use notecraft_store::testing::TempDir;

    #[test]
    fn interrupted_checkpoint_write_leaves_the_last_durable_sequence() {
        let temp = TempDir::new("couchdb-checkpoint");
        let path = state_path(temp.path(), "scope");
        let mut state = State { since: json!("21-g1opaque"), ..State::default() };
        state.save(&path).expect("commit checkpoint");
        {
            let mut staged = stage_beside(&path).expect("stage checkpoint");
            staged.write_all(b"{\"since\":").expect("partial write");
        }
        assert_eq!(State::load(&path).expect("last good checkpoint").since, "21-g1opaque");
        state.since = json!("22-g1other");
        state.save(&path).expect("retry checkpoint");
        assert_eq!(State::load(&path).expect("read retry").since, "22-g1other");
    }

    #[test]
    fn only_one_sync_holds_the_root_lock() {
        let temp = TempDir::new("couchdb-lock");
        let first = lock(temp.path(), "same-root").expect("first lock");
        assert!(lock(temp.path(), "same-root").is_err());
        assert!(lock(temp.path(), "other-root").is_ok());
        drop(first);
        assert!(lock(temp.path(), "same-root").is_ok());
    }

    #[test]
    fn lock_wait_waits_out_a_briefly_held_lock() {
        let temp = TempDir::new("couchdb-lock-wait");
        let held = lock(temp.path(), "same-root").expect("held lock");
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            drop(held);
        });
        let started = Instant::now();
        let acquired = lock_wait(temp.path(), "same-root", Duration::from_secs(5)).expect("waited lock");
        assert!(started.elapsed() >= Duration::from_millis(250), "lock_wait returned before the holder released");
        drop(acquired);
        releaser.join().expect("releaser thread");
    }

    #[test]
    fn lock_wait_gives_up_after_the_timeout() {
        let temp = TempDir::new("couchdb-lock-timeout");
        let _held = lock(temp.path(), "same-root").expect("held lock");
        let started = Instant::now();
        let error = lock_wait(temp.path(), "same-root", Duration::from_millis(300)).expect_err("held lock must time out");
        assert!(error.contains("still running"), "unexpected timeout message: {error}");
        assert!(started.elapsed() >= Duration::from_millis(300));
        assert!(started.elapsed() < Duration::from_secs(5));
    }
}
