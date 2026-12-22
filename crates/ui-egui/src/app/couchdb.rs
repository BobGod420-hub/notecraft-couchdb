//! Background dispatch for sync requests from the authenticated control channel.

use std::sync::mpsc::{self, Receiver, TryRecvError};
use std::sync::{Arc, Mutex};

use egui::Context;
use notecraft_engine::{CouchDbLiveEvent, CouchDbLiveSync, CouchDbProgress, EngineError, Session, output_json, params_from_json};
use serde_json::Value;

use crate::control::ControlRequest;

use super::NoteCraftApp;
use super::couchdb_options::{LiveView, Operation};

pub(super) struct Job {
    reply: Reply,
    changes_tree: bool,
    result: Receiver<Result<Value, String>>,
    progress: Option<Arc<Mutex<CouchDbProgress>>>,
}

impl Job {
    pub(super) fn progress(&self) -> Option<CouchDbProgress> {
        self.progress.as_ref().and_then(|progress| progress.lock().ok().map(|stage| *stage))
    }
}

/// One running live-sync worker and the last state it reported.
pub(super) struct Live {
    handle: Option<CouchDbLiveSync>,
    events: Receiver<CouchDbLiveEvent>,
    failed: Option<String>,
    conflicts: usize,
}

impl Live {
    pub(super) fn view(&self) -> LiveView {
        LiveView { failed: self.failed.clone(), conflicts: self.conflicts }
    }
}

enum Reply {
    Control(ControlRequest),
    Options(Operation),
}

impl NoteCraftApp {
    /// Stop polling on surface loss. Join in the background so a slow request
    /// cannot stall NativeActivity's UI thread. The sync lock serializes re-entry.
    #[cfg(target_os = "android")]
    pub fn suspend_couchdb(&mut self, suspended: bool) {
        if suspended {
            let workers = std::mem::take(&mut self.couchdb_live);
            for live in workers.values() {
                if let Some(handle) = &live.handle {
                    handle.request_stop();
                }
            }
            if !workers.is_empty() {
                let _ = std::thread::Builder::new().name("couchdb-stop".into()).spawn(move || drop(workers));
            }
        } else {
            self.pending_tree_refresh = true;
            self.changes_checked_at = None;
            self.start_couchdb_live_profiles();
        }
    }

    pub(super) fn start_couchdb(&mut self, ctx: &Context, request: ControlRequest, id: String) {
        let params = params_from_json(request.params.get("params"));
        let changes_tree = matches!(id.as_str(), "sync.pull" | "sync.run");
        let pause_live = changes_tree || id == "sync.push";
        self.launch_couchdb(ctx, Reply::Control(request), pause_live, changes_tree, move |session, _| Ok(output_json(&session.run(&id, &params)?)));
    }

    pub(super) fn start_couchdb_option(
        &mut self,
        ctx: &Context,
        operation: Operation,
        action: impl FnOnce(&mut Session, &mut dyn FnMut(CouchDbProgress)) -> Result<Value, EngineError> + Send + 'static,
    ) {
        let sync = matches!(operation, Operation::Sync);
        self.launch_couchdb(ctx, Reply::Options(operation), sync, sync, action);
    }

    fn launch_couchdb(
        &mut self,
        ctx: &Context,
        reply: Reply,
        pause_live: bool,
        changes_tree: bool,
        action: impl FnOnce(&mut Session, &mut dyn FnMut(CouchDbProgress)) -> Result<Value, EngineError> + Send + 'static,
    ) {
        if self.couchdb_job.is_some() {
            self.reply_couchdb(reply, Err("CouchDB sync is already running in this window".into()));
            return;
        }
        let progress = matches!(reply, Reply::Options(Operation::Sync)).then(|| Arc::new(Mutex::new(CouchDbProgress::Waiting)));
        let worker_progress = progress.clone();
        let (send, result) = mpsc::channel();
        let (handoff, workers) = mpsc::channel::<Vec<CouchDbLiveSync>>();
        let root = self.session.root().to_path_buf();
        let settings = self.session.settings.clone();
        let wake = ctx.clone();
        let worker = std::thread::Builder::new().name("notecraft-couchdb".into()).spawn(move || {
            let Ok(workers) = workers.recv() else { return };
            for worker in &workers {
                worker.request_stop();
            }
            drop(workers);
            let mut report = |stage| {
                if let Some(progress) = &worker_progress
                    && let Ok(mut previous) = progress.lock()
                    && *previous != stage
                {
                    *previous = stage;
                    wake.request_repaint();
                }
            };
            let result = Session::new(&root, settings).and_then(|mut session| action(&mut session, &mut report));
            let _ = send.send(result.map_err(|e| e.to_string()));
            wake.request_repaint();
        });
        if let Err(error) = worker {
            self.reply_couchdb(reply, Err(format!("cannot start CouchDB sync: {error}")));
        } else {
            // The workers share the notebooks lock. Join them on the manual
            // worker so a slow live transfer cannot time out the button or block the window.
            let workers = if pause_live { self.couchdb_live.values_mut().filter_map(|live| live.handle.take()).collect() } else { Vec::new() };
            let _ = handoff.send(workers);
            self.couchdb_job = Some(Job { reply, changes_tree, result, progress });
        }
    }

    fn reply_couchdb(&mut self, reply: Reply, result: Result<Value, String>) {
        match reply {
            Reply::Control(request) => request.respond(result),
            Reply::Options(operation) => self.couchdb_options.complete(operation, result),
        }
    }

    /// Starts live sync for every saved profile that asks for it. Called once
    /// at startup; a profile that fails to start is reported in Options.
    pub(super) fn start_couchdb_live_profiles(&mut self) {
        let Ok(profiles) = self.session.couchdb_profiles() else { return };
        for (name, profile) in profiles {
            if profile.live_sync {
                self.set_couchdb_live(&name, true);
            }
        }
    }

    /// Starts or stops live sync for one profile, matching its saved setting.
    pub(super) fn set_couchdb_live(&mut self, name: &str, on: bool) {
        if !on {
            self.couchdb_live.remove(name);
            return;
        }
        if self.couchdb_live.contains_key(name) {
            return;
        }
        let (send, events) = mpsc::channel();
        match self.session.start_couchdb_live(name, send) {
            Ok(handle) => {
                self.couchdb_live.insert(name.into(), Live { handle: Some(handle), events, failed: None, conflicts: 0 });
            }
            Err(error) => {
                self.couchdb_options.note_live_failure(name, &error.to_string());
            }
        }
    }

    /// Drains live-sync events: tree refreshes for applied pulls, status for
    /// the Options panel, and a periodic repaint while any worker runs.
    pub(super) fn poll_couchdb_live(&mut self, ctx: &Context) {
        if self.couchdb_live.is_empty() {
            return;
        }
        ctx.request_repaint_after(std::time::Duration::from_secs(2));
        let mut refresh = false;
        for live in self.couchdb_live.values_mut() {
            while let Ok(event) = live.events.try_recv() {
                match event {
                    CouchDbLiveEvent::Synced(report) => {
                        live.failed = None;
                        live.conflicts = report["conflicts"].as_array().map_or(0, Vec::len);
                        let pulled = report["transfers"]["pulled"].as_u64().unwrap_or_default();
                        let deleted = report["transfers"]["deleted_local"].as_u64().unwrap_or_default();
                        refresh |= pulled + deleted > 0;
                    }
                    CouchDbLiveEvent::Failed(error) => live.failed = Some(error),
                }
            }
        }
        if refresh {
            self.pending_tree_refresh = true;
            self.changes_checked_at = None;
            ctx.request_repaint();
        }
    }

    pub(super) fn finish_couchdb(&mut self, ctx: &Context) {
        let Some(job) = &self.couchdb_job else { return };
        let result = match job.result.try_recv() {
            Ok(result) => result,
            Err(TryRecvError::Empty) => return,
            Err(TryRecvError::Disconnected) => Err("CouchDB sync worker ended before answering".into()),
        };
        if let Some(job) = self.couchdb_job.take() {
            self.reply_couchdb(job.reply, result);
            // Handle partial applies through the regular editor recovery path too.
            if job.changes_tree {
                self.pending_tree_refresh = true;
                self.changes_checked_at = None;
            }
            self.poll_couchdb_live(ctx);
            let paused: Vec<String> = self.couchdb_live.extract_if(.., |_, live| live.handle.is_none()).map(|(name, _)| name).collect();
            for name in paused {
                self.set_couchdb_live(&name, true);
            }
        }
        ctx.request_repaint();
    }
}
