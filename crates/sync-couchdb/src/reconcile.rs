//! Reconcile file revisions and durable checkpoints with short, coordinated local applies.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{self, Read, Seek};
use std::path::{Path, PathBuf};

use serde::Serialize;
use serde_json::{Value, json};
use tempfile::NamedTempFile;
use url::Url;

use crate::config::{Profile, profile_dir};
use crate::http::{Client, Manifest};
use crate::paths::{self, FILE_PREFIX};
use crate::state::{self, Baseline, Conflict, ConflictKind, State};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Push,
    Pull,
    Both,
}

/// Progress of a manual sync. File counts cover the paths inspected by the transfer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TransferProgress {
    #[default]
    Waiting,
    Discovering,
    Files {
        checked: usize,
        total: usize,
    },
    SavingCheckpoint,
}

/// One configured notebooks root and its dedicated CouchDB database.
pub struct Sync {
    root: PathBuf,
    name: String,
    profile: Profile,
    db: Url,
    state_dir: PathBuf,
    state_file: PathBuf,
    root_id: String,
}

#[derive(Default, Serialize)]
struct Counts {
    pushed: usize,
    pulled: usize,
    deleted_local: usize,
    deleted_remote: usize,
    retry: Vec<String>,
    skipped_protected: BTreeSet<String>,
}

#[derive(Debug, PartialEq, Eq)]
enum Action {
    InSync,
    Push,
    Pull { conflict: bool },
    NeedsPull,
    Defer,
}

impl Sync {
    pub fn open(root: &Path, settings: &Path, name: &str) -> Result<Self, String> {
        let config_dir = profile_dir(settings);
        let name = crate::config::validate_name(name)?;
        let (profile, db) = Profile::load(config_dir, name)?;
        let root = root.canonicalize().map_err(|e| paths::io_error(root, &e))?;
        let root_text = root.to_str().ok_or("notebooks root must be UTF-8")?;
        let root_id = paths::digest(root_text.as_bytes());
        let scope = paths::digest(format!("{root_text}\n{}", db.as_str()).as_bytes());
        let state_dir = config_dir.join("couchdb-state");
        let state_file = state::state_path(&state_dir, &scope);
        Ok(Self { root, name: name.into(), profile, db, state_dir, state_file, root_id })
    }

    pub fn status(&self) -> Result<Value, String> {
        let state = State::load(&self.state_file)?;
        Ok(json!({
            "profile": self.name,
            "database": self.profile.database,
            "live_sync": self.profile.live_sync,
            "checkpoint": state.since,
            "tracked_files": state.baseline.values().filter(|entry| entry.hash.is_some()).count(),
            "conflict_count": state.conflicts.len(),
        }))
    }

    pub fn conflicts(&self) -> Result<Value, String> {
        let state = State::load(&self.state_file)?;
        Ok(json!({"profile": self.name, "conflicts": state.conflicts}))
    }

    /// Checks access to the configured database without reading or writing notebook files.
    pub fn test_connection(&self) -> Result<Value, String> {
        let client = Client::new(&self.profile, &self.name, self.db.clone())?;
        client.test_connection(&self.profile.database)?;
        Ok(json!({"profile": self.name, "database": self.profile.database}))
    }

    /// Longpolls for remote changes after the durable checkpoint. Some(seq)
    /// means the database moved; the next transfer replays from the checkpoint.
    pub(crate) fn wait_remote(&self, timeout: std::time::Duration) -> Result<Option<Value>, String> {
        let state = State::load(&self.state_file)?;
        let client = Client::new(&self.profile, &self.name, self.db.clone())?;
        client.wait_changes(&state.since, timeout)
    }

    /// Metadata fingerprint of the managed local files, for live sync.
    pub(crate) fn local_fingerprint(&self) -> Result<std::collections::BTreeMap<String, (u64, i64, u32)>, String> {
        paths::fingerprint(&self.root, self.profile.sync_pens, self.profile.sync_templates)
    }

    pub fn transfer(&self, direction: Direction) -> Result<Value, String> {
        let _sync_lock = state::lock(&self.state_dir, &self.root_id)?;
        self.transfer_with_lock(direction, &mut |_| {})
    }

    /// Manual transfer entry point: waits for an in-flight live reconcile
    /// to release the root lock instead of failing on contention.
    pub fn transfer_wait(
        &self,
        direction: Direction,
        timeout: std::time::Duration,
        report: &mut dyn FnMut(TransferProgress),
    ) -> Result<Value, String> {
        report(TransferProgress::Waiting);
        let _sync_lock = state::lock_wait(&self.state_dir, &self.root_id, timeout)?;
        self.transfer_with_lock(direction, report)
    }

    fn transfer_with_lock(&self, direction: Direction, report: &mut dyn FnMut(TransferProgress)) -> Result<Value, String> {
        report(TransferProgress::Discovering);
        let mut state = State::load(&self.state_file)?;
        let client = Client::new(&self.profile, &self.name, self.db.clone())?;
        let mut scan = paths::scan(&self.root, self.profile.sync_pens, self.profile.sync_templates)?;
        let names = scan.files.iter().chain(state.baseline.keys()).map(|path| (paths::document_id(path), path.clone())).collect();
        let checkpoint = self.discover(&client, &mut state, &names)?;
        let remote_protected = self.remote_protected(&client, &state)?;
        scan.skipped.extend(remote_protected);
        let mut files = scan.files;
        files.extend(state.baseline.keys().cloned());
        files.extend(state.remote.values().filter(|doc| doc.blob.is_some()).map(|doc| doc.path.clone()));
        let pages: BTreeSet<_> =
            files.iter().filter_map(|path| path.strip_suffix("/index.html").or_else(|| path.strip_suffix("/index.md"))).map(str::to_owned).collect();
        files.retain(|path| paths::asset_owner(path).is_none_or(|owner| pages.contains(owner)));
        paths::reject_case_collisions(files.iter().map(String::as_str))?;
        let mut counts = Counts { skipped_protected: scan.skipped, ..Counts::default() };
        let total = files.len();
        report(TransferProgress::Files { checked: 0, total });
        for (index, path) in files.into_iter().enumerate() {
            if self.managed(&path)? && !is_under(&counts.skipped_protected, &path) {
                self.transfer_file(&client, &mut state, direction, &path, &mut counts)?;
                state.save(&self.state_file)?;
            }
            report(TransferProgress::Files { checked: index + 1, total });
        }
        report(TransferProgress::SavingCheckpoint);
        // A push can leave remote work pending. Keep its old cursor so the next pull can
        // replay changes. A pull commits the cursor only after all its installs are durable.
        if direction != Direction::Push && counts.retry.is_empty() {
            state.since = checkpoint;
        }
        state.save(&self.state_file)?;
        Ok(json!({"profile": self.name, "transfers": counts, "conflicts": state.conflicts}))
    }

    fn discover(&self, client: &Client, state: &mut State, names: &BTreeMap<String, String>) -> Result<Value, String> {
        let mut since = state.since.clone();
        loop {
            let changes = client.changes(&since)?;
            for change in changes.results {
                if !change.id.strip_prefix(FILE_PREFIX).is_some_and(paths::valid_hash) {
                    continue;
                }
                let doc = change.doc.ok_or("CouchDB changes item is missing its document")?;
                let rev =
                    doc.get("_rev").and_then(Value::as_str).filter(|rev| !rev.is_empty()).ok_or("CouchDB changes item is missing its revision")?;
                if change.deleted {
                    let path = state.remote.get(&change.id).map(|manifest| &manifest.path).or_else(|| names.get(&change.id));
                    if let Some(path) = path {
                        let manifest =
                            Manifest { id: change.id.clone(), rev: rev.into(), path: path.clone(), version: 1, blob: None, conflicts: Vec::new() };
                        state.remote.insert(change.id, manifest);
                    }
                    continue;
                }
                let mut manifest: Manifest = serde_json::from_value(doc).map_err(|_| "invalid NoteCraft CouchDB manifest")?;
                manifest.check(&change.id)?;
                if !paths::managed(&manifest.path, true, true)? {
                    continue;
                }
                // all_docs also exposes deleted former conflicts. Fetch these leaves by rev
                // and ignore tombstones. An explicit _conflicts leaf must still be readable.
                let mut leaves = manifest.conflicts;
                leaves.extend(change.changes.into_iter().map(|leaf| leaf.rev).filter(|rev| *rev != manifest.rev));
                leaves.sort();
                leaves.dedup();
                manifest.conflicts = leaves;
                state.remote.insert(change.id, manifest);
            }
            if !(changes.last_seq.is_string() || changes.last_seq.is_number()) {
                return Err("invalid CouchDB changes checkpoint".into());
            }
            if changes.pending == 0 {
                return Ok(changes.last_seq);
            }
            if since == changes.last_seq {
                return Err("CouchDB changes checkpoint did not advance".into());
            }
            since = changes.last_seq;
        }
    }

    fn managed(&self, path: &str) -> Result<bool, String> {
        paths::managed(path, self.profile.sync_pens, self.profile.sync_templates)
    }

    fn remote_protected(&self, client: &Client, state: &State) -> Result<BTreeSet<String>, String> {
        let mut result = BTreeSet::new();
        for manifest in state.remote.values() {
            if let Some(dir) = manifest.path.strip_suffix("/_node.toml")
                && self.managed(&manifest.path)?
                && !dir.split('/').any(|part| part == "assets")
                && !is_under(&result, dir)
            {
                if self.has_protection_marker(client, manifest)? {
                    result.insert(dir.into());
                    continue;
                }
                for rev in &manifest.conflicts {
                    if let Some(leaf) = client.revision(&manifest.id, rev)?
                        && self.has_protection_marker(client, &leaf)?
                    {
                        result.insert(dir.into());
                        break;
                    }
                }
            }
        }
        Ok(result)
    }

    fn has_protection_marker(&self, client: &Client, doc: &Manifest) -> Result<bool, String> {
        if doc.blob.is_none() {
            return Ok(false);
        }
        let file = self.download(client, doc)?;
        let bytes = fs::read(file.path()).map_err(|e| paths::io_error(file.path(), &e))?;
        Ok(paths::protected_metadata(&bytes))
    }

    fn transfer_file(&self, client: &Client, state: &mut State, direction: Direction, relative: &str, counts: &mut Counts) -> Result<(), String> {
        let id = paths::document_id(relative);
        let local = self.with_path(relative, |path| local_hash(path, paths::size_limit(relative)))?;
        let Some(local) = local else {
            counts.skipped_protected.insert(relative.into());
            return Ok(());
        };
        // Clone metadata so a durable result can be recorded without overlapping borrows.
        let remote = state.remote.get(&id).cloned();
        let action = decide(direction, local.as_deref(), remote.as_ref(), state.baseline.get(relative));
        if let Some(doc) = &remote
            && direction != Direction::Push
        {
            self.save_remote_leaves(client, state, doc, counts)?;
            if is_under(&counts.skipped_protected, relative) {
                return Ok(());
            }
        }
        match action {
            Action::Defer => {}
            Action::Push => {
                let snapshot = match local.as_deref() {
                    Some(expected) => {
                        let source = self.with_path(relative, |path| self.snapshot(path, relative, expected))?;
                        let Some(source) = source else {
                            counts.skipped_protected.insert(relative.into());
                            return Ok(());
                        };
                        Some(source)
                    }
                    None => None,
                };
                let mut snapshot = snapshot;
                let source = snapshot.as_mut().zip(local.as_deref()).map(|((temp, length), hash)| (temp.as_file_mut(), hash, *length));
                let expected = remote.as_ref().map(|doc| doc.rev.as_str());
                let Some(rev) = client.upload(relative, expected, source, self.profile.chunk_bytes)? else {
                    counts.retry.push(relative.into());
                    return Ok(());
                };
                if local.is_some() {
                    counts.pushed += 1;
                } else {
                    counts.deleted_remote += 1;
                }
                // The old cursor will pick up the acknowledged revision next time.
                state.baseline.insert(relative.into(), Baseline { hash: local, rev });
                clear_pending(state, relative);
            }
            Action::NeedsPull => {
                if let Some(doc) = remote {
                    state.conflicts.insert(Conflict { path: relative.into(), revision: doc.rev, kind: ConflictKind::NeedsPull, copy: None });
                }
            }
            Action::Pull { conflict } => {
                let doc = remote.ok_or("CouchDB revision is unavailable for pull")?;
                let mut incoming = doc.blob.as_ref().map(|_| self.download(client, &doc)).transpose()?;
                let applied = self.with_path(relative, |path| {
                    if local_hash(path, paths::size_limit(relative))? != local {
                        return Ok(false);
                    }
                    if conflict {
                        let copy = local.as_ref().map(|hash| self.copy_local(path, relative, hash)).transpose()?;
                        let kind = if local.is_some() && incoming.is_some() { ConflictKind::ConcurrentEdits } else { ConflictKind::DeleteVersusEdit };
                        state.conflicts.insert(Conflict { path: relative.into(), revision: doc.rev.clone(), kind, copy });
                        state.save(&self.state_file)?;
                    }
                    if let Some(ready) = &mut incoming {
                        install_download(ready.as_file_mut(), path)?;
                        counts.pulled += 1;
                    } else if local.is_some() {
                        fs::remove_file(path).map_err(|e| paths::io_error(path, &e))?;
                        state::sync_parent(path)?;
                        for dir in path.parent().into_iter().flat_map(Path::ancestors).take_while(|dir| *dir != self.root) {
                            if fs::remove_dir(dir).is_err() {
                                break;
                            }
                            state::sync_parent(dir)?;
                        }
                        counts.deleted_local += 1;
                    }
                    Ok(true)
                })?;
                match applied {
                    Some(true) => {
                        state.baseline.insert(relative.into(), baseline(&doc));
                        clear_pending(state, relative);
                    }
                    Some(false) => counts.retry.push(relative.into()),
                    None => {
                        counts.skipped_protected.insert(relative.into());
                    }
                }
            }
            Action::InSync => {
                if let Some(doc) = remote {
                    state.baseline.insert(relative.into(), baseline(&doc));
                    clear_pending(state, relative);
                }
            }
        }
        Ok(())
    }

    fn save_remote_leaves(&self, client: &Client, state: &mut State, doc: &Manifest, counts: &mut Counts) -> Result<(), String> {
        let seen = state.seen_leaves.entry(doc.path.clone()).or_default();
        for rev in &doc.conflicts {
            if seen.contains(rev) {
                continue;
            }
            let Some(leaf) = client.revision(&doc.id, rev)? else { continue };
            if !self.managed(&leaf.path)? {
                return Err("CouchDB conflict leaf has an unmanaged path".into());
            }
            let Some(blob) = &leaf.blob else { continue };
            let mut download = self.download(client, &leaf)?;
            if doc.path.ends_with("/_node.toml") {
                let bytes = fs::read(download.path()).map_err(|e| paths::io_error(download.path(), &e))?;
                if paths::protected_metadata(&bytes) {
                    counts.skipped_protected.insert(doc.path.trim_end_matches("/_node.toml").into());
                    continue;
                }
            }
            let copy = paths::conflict_path(&doc.path, &blob.sha256);
            let installed = self.with_path(&doc.path, |_| self.install_copy(download.as_file_mut(), &copy, &blob.sha256))?;
            if installed.is_some() {
                seen.insert(rev.clone());
                state.conflicts.insert(Conflict { path: doc.path.clone(), revision: rev.clone(), kind: ConflictKind::RemoteLeaf, copy: Some(copy) });
            }
        }
        Ok(())
    }

    fn download(&self, client: &Client, doc: &Manifest) -> Result<NamedTempFile, String> {
        let mut file = NamedTempFile::new_in(&self.state_dir).map_err(|e| paths::io_error(&self.state_dir, &e))?;
        client.download(doc, file.as_file_mut())?;
        let source = file.as_file_mut();
        source.rewind().map_err(|e| e.to_string())?;
        let (hash, length) = paths::hash(source, paths::size_limit(&doc.path))?;
        if !doc.blob.as_ref().is_some_and(|blob| blob.sha256 == hash && blob.length == length) {
            return Err("downloaded CouchDB file has a different length or digest".into());
        }
        Ok(file)
    }

    fn snapshot(&self, path: &Path, relative: &str, expected: &str) -> Result<(NamedTempFile, u64), String> {
        let limit = paths::size_limit(relative);
        let (source, _) = paths::open(path, limit)?.ok_or("local sync file went away; retry")?;
        let mut file = NamedTempFile::new_in(&self.state_dir).map_err(|e| paths::io_error(&self.state_dir, &e))?;
        let temp = file.as_file_mut();
        io::copy(&mut source.take(limit + 1), temp).map_err(|e| paths::io_error(path, &e))?;
        temp.rewind().map_err(|e| e.to_string())?;
        let (hash, length) = paths::hash(temp, limit)?;
        if hash != expected {
            return Err("local sync file changed during the scan; retry".into());
        }
        temp.rewind().map_err(|e| e.to_string())?;
        Ok((file, length))
    }

    fn copy_local(&self, path: &Path, relative: &str, hash: &str) -> Result<String, String> {
        let copy = paths::conflict_path(relative, hash);
        let (mut original, _) = paths::open(path, paths::size_limit(relative))?.ok_or("local conflict disappeared; retry")?;
        self.install_copy(&mut original, &copy, hash)?;
        Ok(copy)
    }

    fn install_copy(&self, source: &mut File, copy: &str, hash: &str) -> Result<(), String> {
        let target = paths::checked_path(&self.root, copy)?;
        let limit = paths::size_limit(copy);
        if let Some(installed) = local_hash(&target, limit)? {
            return if installed == hash { Ok(()) } else { Err(format!("conflict copy already contains different bytes: {copy}")) };
        }
        source.rewind().map_err(|e| e.to_string())?;
        let mut temp = state::stage_beside(&target)?;
        let file = temp.as_file_mut();
        io::copy(&mut source.take(limit + 1), file).map_err(|e| paths::io_error(&target, &e))?;
        file.rewind().map_err(|e| e.to_string())?;
        if paths::hash(file, limit)?.0 != hash {
            return Err("conflict bytes changed during the copy; retry".into());
        }
        file.sync_all().map_err(|e| paths::io_error(&target, &e))?;
        temp.persist_noclobber(&target).map_err(|e| paths::io_error(&target, &e.error))?;
        state::sync_parent(&target)
    }

    fn with_writer<T>(&self, action: impl FnOnce() -> Result<T, String>) -> Result<T, String> {
        let writer = notecraft_store::coordination::writer(&self.root).map_err(|e| e.to_string())?;
        let _guard = writer.lock().map_err(|_| "the notebook writer is unavailable")?;
        action()
    }

    fn with_path<T>(&self, relative: &str, action: impl FnOnce(&Path) -> Result<T, String>) -> Result<Option<T>, String> {
        self.with_writer(|| {
            let path = paths::checked_path(&self.root, relative)?;
            if paths::protected_ancestor(&self.root, &path) {
                return Ok(None);
            }
            let page = paths::asset_owner(relative).or_else(|| relative.rsplit_once('/').map(|(dir, _)| dir)).ok_or("invalid path for sync")?;
            // A first pull installs into page folders that do not exist yet.
            // No editor can hold such a page open, and the root writer above
            // still serializes against page creation, so proceed without the
            // page lock when the folder is absent.
            let page_dir = self.root.join(page);
            let writer = match notecraft_store::coordination::page_writer(&page_dir) {
                Ok(writer) => Some(writer),
                Err(_) if !page_dir.is_dir() => None,
                Err(error) => return Err(error.to_string()),
            };
            let _guard = writer.as_ref().map(|writer| writer.lock()).transpose().map_err(|_| "the page writer is unavailable")?;
            action(&path).map(Some)
        })
    }
}

fn decide(direction: Direction, local: Option<&str>, remote: Option<&Manifest>, shared: Option<&Baseline>) -> Action {
    let remote_hash = remote.and_then(|doc| doc.blob.as_ref().map(|blob| blob.sha256.as_str()));
    if local == remote_hash {
        return Action::InSync;
    }
    let local_changed = local != shared.and_then(|base| base.hash.as_deref());
    let remote_changed = remote.is_some_and(|doc| shared.is_none_or(|base| base.rev != doc.rev));
    if remote_changed && direction != Direction::Push {
        return Action::Pull { conflict: local_changed };
    }
    if remote_changed && local_changed {
        return Action::NeedsPull;
    }
    if local_changed && direction != Direction::Pull {
        return Action::Push;
    }
    Action::Defer
}

fn baseline(doc: &Manifest) -> Baseline {
    Baseline { hash: doc.blob.as_ref().map(|blob| blob.sha256.clone()), rev: doc.rev.clone() }
}

fn clear_pending(state: &mut State, path: &str) {
    state.conflicts.retain(|entry| entry.path != path || entry.kind != ConflictKind::NeedsPull);
}

fn local_hash(path: &Path, limit: u64) -> Result<Option<String>, String> {
    paths::open(path, limit)?.map(|(mut file, _)| paths::hash(&mut file, limit).map(|(hash, _)| hash)).transpose()
}

fn is_under(skipped: &BTreeSet<String>, path: &str) -> bool {
    skipped.contains(".") || skipped.contains(path) || path.match_indices('/').any(|(index, _)| skipped.contains(&path[..index]))
}

fn install_download(source: &mut File, target: &Path) -> Result<(), String> {
    source.rewind().map_err(|e| e.to_string())?;
    let mut temp = state::stage_beside(target)?;
    io::copy(source, temp.as_file_mut()).map_err(|e| paths::io_error(target, &e))?;
    state::install(temp, target)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::Blob;

    fn remote(rev: &str, hash: Option<&str>) -> Manifest {
        let path = "nb/page/index.html";
        let blob = hash.map(|sha256| serde_json::from_value::<Blob>(json!({"sha256": sha256, "length": 1})).expect("blob"));
        Manifest { version: 1, id: paths::document_id(path), path: path.into(), rev: rev.into(), blob, conflicts: Vec::new() }
    }

    #[test]
    fn reconciles_both_delete_versus_edit_directions() {
        let base = Baseline { hash: Some("first".into()), rev: "1-a".into() };
        let deleted = remote("2-a", None);
        let edited = remote("2-b", Some("remote-change"));
        assert_eq!(decide(Direction::Both, Some("local-change"), Some(&deleted), Some(&base)), Action::Pull { conflict: true });
        assert_eq!(decide(Direction::Both, None, Some(&edited), Some(&base)), Action::Pull { conflict: true });
        assert_eq!(decide(Direction::Push, None, Some(&edited), Some(&base)), Action::NeedsPull);
        assert_eq!(decide(Direction::Pull, Some("first"), Some(&deleted), Some(&base)), Action::Pull { conflict: false });
    }

    #[test]
    fn manual_transfer_waits_for_a_live_reconcile_lock() {
        use std::time::{Duration, Instant};

        use notecraft_store::testing::TempDir;

        let temp = TempDir::new("couchdb-manual-wait");
        let root = temp.path().join("notebooks");
        fs::create_dir_all(&root).expect("notebooks root");
        let state_dir = temp.path().join("couchdb-state");
        let sync = Sync {
            root,
            name: "integration".into(),
            profile: Profile { url: "http://127.0.0.1:9".into(), database: "notecraft-test".into(), username: "admin".into(), ..Profile::default() },
            db: Url::parse("http://127.0.0.1:9/notecraft-test").expect("db url"),
            state_file: state::state_path(&state_dir, "scope"),
            state_dir: state_dir.clone(),
            root_id: "same-root".into(),
        };
        // A live reconcile holds the root lock: the immediate path fails...
        let held = state::lock(&state_dir, "same-root").expect("held lock");
        let immediate = sync.transfer(Direction::Both).expect_err("immediate transfer must see the lock");
        assert!(immediate.contains("already running"), "unexpected immediate error: {immediate}");
        // ...while the manual path waits for the holder to finish, then
        // proceeds past the lock (it fails later, on credentials/network,
        // against the deliberately unreachable server).
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            drop(held);
        });
        let started = Instant::now();
        let mut stages = Vec::new();
        let waited = sync.transfer_wait(Direction::Both, Duration::from_secs(5), &mut |stage| stages.push(stage));
        assert_eq!(stages, [TransferProgress::Waiting, TransferProgress::Discovering]);
        assert!(started.elapsed() >= Duration::from_millis(250), "manual transfer did not wait for the lock");
        if let Err(error) = &waited {
            assert!(!error.contains("already running") && !error.contains("still running"), "manual transfer still failed on the lock: {error}");
        }
        releaser.join().expect("releaser thread");
    }

    #[test]
    fn replay_recognizes_an_install_before_its_checkpoint() {
        let base = Baseline { hash: Some("first".into()), rev: "1-a".into() };
        let edited = remote("2-b", Some("remote-change"));
        assert_eq!(decide(Direction::Both, Some("remote-change"), Some(&edited), Some(&base)), Action::InSync);
    }
}
