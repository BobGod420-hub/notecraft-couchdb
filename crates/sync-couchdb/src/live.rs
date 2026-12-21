//! Live sync: keep one profile reconciled while the app is open.
//!
//! A worker thread longpolls the CouchDB changes feed and watches the local
//! notebooks folder with a cheap metadata fingerprint. Either signal runs the
//! same reconcile a manual sync runs, so checkpoints, tombstones, and conflict
//! copies behave identically. Local edits are debounced until the folder is
//! quiet; failures back off and retry, and stopping joins the worker.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::reconcile::{Direction, Sync};

/// What the live worker reports to its owner.
pub enum LiveEvent {
    /// A reconcile finished; the value is the transfer report.
    Synced(Value),
    /// A reconcile or poll failed; the worker keeps retrying with backoff.
    Failed(String),
}

/// A running live-sync worker for one profile. Dropping it stops the worker.
pub struct LiveSync {
    stop: Arc<AtomicBool>,
    worker: Option<std::thread::JoinHandle<()>>,
}

const POLL_SLICE: Duration = Duration::from_secs(2);
const DEBOUNCE: Duration = Duration::from_millis(500);
const BACKOFF_START: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(60);
const LOCK_RETRY: Duration = Duration::from_millis(500);
/// Floor between live reconciles, so metadata churn cannot keep transfers
/// near-continuous and starve manual syncs of the root lock.
const MIN_RECONCILE_INTERVAL: Duration = Duration::from_secs(5);

type Fingerprint = BTreeMap<String, (u64, i64, u32)>;

impl LiveSync {
    /// Starts live sync for an opened profile. The worker reconciles once at
    /// startup, then reacts to remote changes and local edits until stopped.
    pub fn start(sync: Sync, events: Sender<LiveEvent>) -> Result<Self, String> {
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        let worker = std::thread::Builder::new()
            .name("notecraft-couchdb-live".into())
            .spawn(move || run(sync, &flag, &events))
            .map_err(|e| format!("cannot start live sync: {e}"))?;
        Ok(Self { stop, worker: Some(worker) })
    }

    /// Stops the worker and waits for it to finish its current step.
    pub fn stop(mut self) {
        self.shutdown();
    }

    /// Ask the worker to stop after its current step, without waiting for it.
    pub fn request_stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
    }

    fn shutdown(&mut self) {
        self.request_stop();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

impl Drop for LiveSync {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Turns fingerprint observations into "sync now" decisions: a change starts
/// the debounce window, further changes restart it, and a fingerprint that
/// stays put for the whole window is ready.
struct Debouncer {
    synced: Fingerprint,
    pending: Option<(Fingerprint, Duration)>,
}

impl Debouncer {
    fn new(synced: Fingerprint) -> Self {
        Self { synced, pending: None }
    }

    fn observe(&mut self, current: Fingerprint, now: Duration) -> bool {
        if current == self.synced {
            self.pending = None;
            return false;
        }
        match &self.pending {
            Some((seen, since)) if *seen == current => now.saturating_sub(*since) >= DEBOUNCE,
            _ => {
                self.pending = Some((current, now));
                false
            }
        }
    }

    fn mark_synced(&mut self, current: Fingerprint) {
        self.synced = current;
        self.pending = None;
    }
}

fn run(sync: Sync, stop: &AtomicBool, events: &Sender<LiveEvent>) {
    let started = Instant::now();
    let mut backoff = BACKOFF_START;
    // The synced baseline is the fingerprint from before a reconcile, never
    // after it: an edit landing during the reconcile must still look new.
    // A pull then costs one extra no-op reconcile before the baseline settles.
    let before = sync.local_fingerprint().unwrap_or_default();
    let mut debouncer = match reconcile(&sync, events) {
        Ok(()) => Debouncer::new(before),
        Err(()) => Debouncer::new(Fingerprint::new()),
    };
    let mut last_reconcile_end = started.elapsed();
    while !stop.load(Ordering::SeqCst) {
        let step = poll_once(&sync, &mut debouncer, started.elapsed());
        match step {
            Ok(true) => {
                // Bound reconcile churn: hold off until the minimum interval
                // since the last reconcile has passed, then poll again so the
                // signal is re-observed rather than acted on stale.
                if let Some(wait) = reconcile_wait(last_reconcile_end, started.elapsed()) {
                    if !sleep_unless_stopped(stop, wait) {
                        return;
                    }
                    continue;
                }
                let before = sync.local_fingerprint().unwrap_or_default();
                let reconciled = reconcile(&sync, events).is_ok();
                last_reconcile_end = started.elapsed();
                if reconciled {
                    backoff = BACKOFF_START;
                    debouncer.mark_synced(before);
                } else if !sleep_unless_stopped(stop, backoff) {
                    return;
                } else {
                    backoff = (backoff * 2).min(BACKOFF_MAX);
                }
            }
            Ok(false) => {}
            Err(error) if error.contains("already running") => {
                if !sleep_unless_stopped(stop, LOCK_RETRY) {
                    return;
                }
            }
            Err(error) => {
                let _ = events.send(LiveEvent::Failed(error));
                if !sleep_unless_stopped(stop, backoff) {
                    return;
                }
                backoff = (backoff * 2).min(BACKOFF_MAX);
            }
        }
    }
}

/// How long to wait before the next reconcile may start, if the minimum
/// interval since the last one ended has not passed yet.
fn reconcile_wait(last_reconcile_end: Duration, now: Duration) -> Option<Duration> {
    let elapsed = now.saturating_sub(last_reconcile_end);
    (elapsed < MIN_RECONCILE_INTERVAL).then(|| MIN_RECONCILE_INTERVAL - elapsed)
}

/// One poll slice. Returns true when a reconcile should run now.
fn poll_once(sync: &Sync, debouncer: &mut Debouncer, now: Duration) -> Result<bool, String> {
    if sync.wait_remote(POLL_SLICE)?.is_some() {
        return Ok(true);
    }
    let current = sync.local_fingerprint()?;
    Ok(debouncer.observe(current, now))
}

fn reconcile(sync: &Sync, events: &Sender<LiveEvent>) -> Result<(), ()> {
    match sync.transfer(Direction::Both) {
        Ok(report) => {
            let _ = events.send(LiveEvent::Synced(report));
            Ok(())
        }
        Err(error) => {
            let _ = events.send(LiveEvent::Failed(error));
            Err(())
        }
    }
}

/// Sleeps in short slices so stopping stays responsive. False means stop now.
fn sleep_unless_stopped(stop: &AtomicBool, total: Duration) -> bool {
    let deadline = Instant::now() + total;
    while Instant::now() < deadline {
        if stop.load(Ordering::SeqCst) {
            return false;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    !stop.load(Ordering::SeqCst)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn marks(entries: &[(&str, u64)]) -> Fingerprint {
        entries.iter().map(|(path, len)| (path.to_string(), (*len, 1, 0))).collect()
    }

    #[test]
    fn reconciles_respect_the_minimum_interval() {
        let end = Duration::from_secs(10);
        assert_eq!(reconcile_wait(end, end), Some(MIN_RECONCILE_INTERVAL), "immediately after a reconcile, the full interval remains");
        assert_eq!(reconcile_wait(end, end + Duration::from_secs(2)), Some(Duration::from_secs(3)));
        assert_eq!(reconcile_wait(end, end + MIN_RECONCILE_INTERVAL), None, "interval elapsed, reconcile may run");
        assert_eq!(reconcile_wait(end, end + Duration::from_secs(60)), None);
    }

    #[test]
    fn debouncer_waits_for_a_quiet_folder() {
        let base = marks(&[("nb/page/index.md", 10)]);
        let edited = marks(&[("nb/page/index.md", 12)]);
        let edited_again = marks(&[("nb/page/index.md", 13)]);
        let mut debouncer = Debouncer::new(base.clone());
        let t0 = Duration::from_secs(10);
        assert!(!debouncer.observe(base.clone(), t0), "no change, no sync");
        assert!(!debouncer.observe(edited.clone(), t0), "change starts the window");
        assert!(!debouncer.observe(edited.clone(), t0 + Duration::from_millis(499)), "still inside the window");
        assert!(debouncer.observe(edited.clone(), t0 + DEBOUNCE), "quiet for the whole window");
        debouncer.mark_synced(edited.clone());
        assert!(!debouncer.observe(edited.clone(), t0 + Duration::from_secs(5)), "synced state stays quiet");
        assert!(!debouncer.observe(edited_again.clone(), t0 + Duration::from_secs(6)), "a new edit restarts the window");
        assert!(!debouncer.observe(edited_again.clone(), t0 + Duration::from_secs(6) + Duration::from_millis(100)));
        assert!(debouncer.observe(edited_again, t0 + Duration::from_secs(6) + DEBOUNCE));
    }

    use std::fs;
    use std::path::Path;
    use std::sync::mpsc;

    use notecraft_store::testing::TempDir;
    use ureq::http::{Method, StatusCode};

    use crate::config::Profile;
    use crate::http::Client;
    use crate::paths::digest;

    fn fixture(home: &Path, url: &str, database: &str, username: &str) -> Sync {
        let root = home.join("notebooks");
        fs::create_dir_all(&root).expect("notebooks root");
        let profile = format!(
            "[profiles.integration]\nurl = {}\ndatabase = \"{database}\"\nusername = {}\nchunk_bytes = 65536\nsync_pens = true\nlive_sync = true\n",
            serde_json::json!(url),
            serde_json::json!(username)
        );
        fs::write(home.join("couchdb.toml"), profile).expect("profile");
        Sync::open(&root, &home.join("settings.toml"), "integration").expect("sync profile")
    }

    fn wait_synced(events: &mpsc::Receiver<LiveEvent>, what: &str) -> Value {
        match events.recv_timeout(Duration::from_secs(60)) {
            Ok(LiveEvent::Synced(report)) => report,
            Ok(LiveEvent::Failed(error)) => panic!("live sync failed while waiting for {what}: {error}"),
            Err(mpsc::RecvTimeoutError::Timeout) => panic!("timed out waiting for live sync: {what}"),
            Err(mpsc::RecvTimeoutError::Disconnected) => panic!("live sync worker stopped while waiting for {what}"),
        }
    }

    fn wait_until(events: &mpsc::Receiver<LiveEvent>, what: &str, mut done: impl FnMut(&Value) -> bool) -> Value {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let report = wait_synced(events, what);
            if done(&report) {
                return report;
            }
            assert!(Instant::now() < deadline, "live sync never reached: {what}");
        }
    }

    #[test]
    fn live_sync_round_trip() {
        let Ok(url) = std::env::var("NOTECRAFT_TEST_COUCHDB_URL") else {
            eprintln!("NOTECRAFT_TEST_COUCHDB_URL is unset; skipping live CouchDB round trip");
            return;
        };
        let username = std::env::var("NOTECRAFT_TEST_COUCHDB_USER").expect("set the test server's username");
        let a = TempDir::new("couchdb-live-a");
        let b = TempDir::new("couchdb-live-b");
        let database = format!("notecraft-test-live-{}", &digest(a.path().to_string_lossy().as_bytes())[..20]);
        let a_sync = fixture(a.path(), &url, &database, &username);
        let (profile, db) = Profile::load(a.path(), "integration").expect("load config");
        let client = Client::new(&profile, "integration", db.clone()).expect("authenticated client");
        let response = client.request(Method::PUT, &db, None, &[]).expect("create disposable database");
        assert_eq!(response.status(), StatusCode::CREATED);
        struct Cleanup(Client, url::Url);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = self.0.request(Method::DELETE, &self.1, None, &[]);
            }
        }
        let _cleanup = Cleanup(client, db);

        let page = "notebook/section/page/index.md";
        let asset = "notebook/section/page/assets/data.bin";
        let pens = ".notecraft/pens.txt";
        let pens_text = "notecraft-pens 1\npen:#202020:30\npen:#FF0000:20:dashed\npen:#00FF00:15:dotted\n";
        let left = a.path().join("notebooks");
        let right = b.path().join("notebooks");
        fs::create_dir_all(left.join(asset).parent().expect("asset folder")).expect("assets");
        fs::create_dir_all(left.join(".notecraft")).expect("pens folder");
        fs::write(left.join(page), "# Initial").expect("page");
        fs::write(left.join(asset), b"asset bytes").expect("asset");
        fs::write(left.join(pens), pens_text).expect("pens");
        a_sync.transfer(Direction::Push).expect("push");

        // B converges on startup, pens included byte for byte.
        let (send, events) = mpsc::channel();
        let b_sync = fixture(b.path(), &url, &database, &username);
        let live = LiveSync::start(b_sync, send).expect("start live sync");
        wait_synced(&events, "initial convergence");
        assert_eq!(fs::read(right.join(page)).expect("page"), b"# Initial");
        assert_eq!(fs::read_to_string(right.join(pens)).expect("pens"), pens_text, "dashed and dotted pens survive the round trip");

        // A remote edit appears on B with no manual sync.
        fs::write(left.join(page), "# Remote edit").expect("remote edit");
        a_sync.transfer(Direction::Push).expect("push remote edit");
        wait_until(&events, "remote edit pulled", |report| report["transfers"]["pulled"].as_u64().unwrap_or_default() >= 1);
        assert_eq!(fs::read(right.join(page)).expect("page"), b"# Remote edit");

        // A local edit on B is debounced and pushed by live sync alone.
        fs::write(right.join(page), "# Local live edit").expect("local edit");
        wait_until(&events, "local edit pushed", |report| report["transfers"]["pushed"].as_u64().unwrap_or_default() >= 1);
        a_sync.transfer(Direction::Pull).expect("pull local edit");
        assert_eq!(fs::read(left.join(page)).expect("page"), b"# Local live edit");

        // A deletion propagates and the stale side does not resurrect it.
        fs::remove_file(left.join(asset)).expect("delete asset");
        a_sync.transfer(Direction::Push).expect("push deletion");
        wait_until(&events, "deletion pulled", |report| report["transfers"]["deleted_local"].as_u64().unwrap_or_default() >= 1);
        assert!(!right.join(asset).exists());
        live.stop();
        let b_sync = fixture(b.path(), &url, &database, &username);
        let settled = b_sync.transfer(Direction::Both).expect("settle after deletion");
        assert_eq!(settled["transfers"]["pushed"], 0, "the deleted asset must not come back");
        a_sync.transfer(Direction::Pull).expect("confirm deletion stuck");
        assert!(!left.join(asset).exists());

        // Checkpoint resume: edits made while live sync was stopped converge
        // on restart, and a same-page conflict keeps both texts.
        fs::write(left.join(page), "# Edited while B was off").expect("offline remote edit");
        fs::write(right.join(page), "# B edited the same page").expect("offline local edit");
        a_sync.transfer(Direction::Push).expect("push offline edit");
        let (send, events) = mpsc::channel();
        let b_sync = fixture(b.path(), &url, &database, &username);
        let live = LiveSync::start(b_sync, send).expect("restart live sync");
        let report = wait_until(&events, "conflict surfaced", |report| report["conflicts"].as_array().is_some_and(|conflicts| !conflicts.is_empty()));
        assert_eq!(fs::read(right.join(page)).expect("winner"), b"# Edited while B was off");
        let copy = report["conflicts"][0]["copy"].as_str().expect("conflict copy path");
        assert_eq!(fs::read(right.join(copy)).expect("preserved edit"), b"# B edited the same page");
        let b_sync = fixture(b.path(), &url, &database, &username);
        assert_ne!(b_sync.status().expect("status")["checkpoint"], serde_json::json!(0), "checkpoint advanced past zero");
        live.stop();
    }

    #[test]
    fn debouncer_sees_deletions_and_reverts() {
        let base = marks(&[("nb/page/index.md", 10), ("nb/page/assets/a.png", 5)]);
        let deleted = marks(&[("nb/page/index.md", 10)]);
        let mut debouncer = Debouncer::new(base.clone());
        let t0 = Duration::from_secs(3);
        assert!(!debouncer.observe(deleted.clone(), t0));
        assert!(debouncer.observe(deleted, t0 + DEBOUNCE), "a deletion is a change");
        assert!(!debouncer.observe(base, t0 + Duration::from_secs(2)), "reverting to the synced state cancels the pending sync");
    }
}
