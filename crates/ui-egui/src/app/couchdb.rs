//! Background dispatch for sync requests from the authenticated control channel.

use std::sync::mpsc::{self, Receiver, TryRecvError};

use egui::Context;
use notecraft_engine::{EngineError, Session, output_json, params_from_json};
use serde_json::Value;

use crate::control::ControlRequest;

use super::NoteCraftApp;
use super::couchdb_options::Operation;

pub(super) struct Job {
    reply: Reply,
    changes_tree: bool,
    result: Receiver<Result<Value, String>>,
}

enum Reply {
    Control(ControlRequest),
    Options(Operation),
}

impl NoteCraftApp {
    pub(super) fn start_couchdb(&mut self, ctx: &Context, request: ControlRequest, id: String) {
        let params = params_from_json(request.params.get("params"));
        let changes_tree = matches!(id.as_str(), "sync.pull" | "sync.run");
        self.launch_couchdb(ctx, Reply::Control(request), changes_tree, move |session| Ok(output_json(&session.run(&id, &params)?)));
    }

    pub(super) fn start_couchdb_option(
        &mut self,
        ctx: &Context,
        operation: Operation,
        action: impl FnOnce(&mut Session) -> Result<Value, EngineError> + Send + 'static,
    ) {
        self.launch_couchdb(ctx, Reply::Options(operation), matches!(operation, Operation::Sync), action);
    }

    fn launch_couchdb(
        &mut self,
        ctx: &Context,
        reply: Reply,
        changes_tree: bool,
        action: impl FnOnce(&mut Session) -> Result<Value, EngineError> + Send + 'static,
    ) {
        if self.couchdb_job.is_some() {
            self.reply_couchdb(reply, Err("CouchDB sync is already running in this window".into()));
            return;
        }
        let (send, result) = mpsc::channel();
        let root = self.session.root().to_path_buf();
        let settings = self.session.settings.clone();
        let wake = ctx.clone();
        let worker = std::thread::Builder::new().name("notecraft-couchdb".into()).spawn(move || {
            let result = Session::new(&root, settings).and_then(|mut session| action(&mut session));
            let _ = send.send(result.map_err(|e| e.to_string()));
            wake.request_repaint();
        });
        if let Err(error) = worker {
            self.reply_couchdb(reply, Err(format!("cannot start CouchDB sync: {error}")));
        } else {
            self.couchdb_job = Some(Job { reply, changes_tree, result });
        }
    }

    fn reply_couchdb(&mut self, reply: Reply, result: Result<Value, String>) {
        match reply {
            Reply::Control(request) => request.respond(result),
            Reply::Options(operation) => self.couchdb_options.complete(operation, result),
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
        }
        ctx.request_repaint();
    }
}
