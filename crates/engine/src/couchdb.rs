use crate::{EngineError, Output, Params, Session};

pub(crate) const PROFILE_PARAM: &str = "profile (required): local CouchDB profile name";

#[derive(Clone, Copy)]
enum Action {
    Status,
    Push,
    Pull,
    Reconcile,
    Conflicts,
    TestConnection,
    SaveProfile,
}

/// Whether executing this command can make a network request.
pub fn is_couchdb_transfer(id: &str) -> bool {
    matches!(id, "sync.push" | "sync.pull" | "sync.run" | "sync.connection.test")
}

/// Whether this command operates on the on-disk sync profile rather than the open editor.
pub fn is_couchdb_command(id: &str) -> bool {
    is_couchdb_transfer(id) || matches!(id, "sync.status" | "sync.conflicts.list" | "sync.profile.save")
}

pub(crate) fn status(session: &mut Session, params: &Params) -> Result<Output, EngineError> {
    execute(session, params, Action::Status)
}

pub(crate) fn push(session: &mut Session, params: &Params) -> Result<Output, EngineError> {
    execute(session, params, Action::Push)
}

pub(crate) fn pull(session: &mut Session, params: &Params) -> Result<Output, EngineError> {
    execute(session, params, Action::Pull)
}

pub(crate) fn run(session: &mut Session, params: &Params) -> Result<Output, EngineError> {
    execute(session, params, Action::Reconcile)
}

pub(crate) fn conflicts(session: &mut Session, params: &Params) -> Result<Output, EngineError> {
    execute(session, params, Action::Conflicts)
}

pub(crate) fn test_connection(session: &mut Session, params: &Params) -> Result<Output, EngineError> {
    execute(session, params, Action::TestConnection)
}

pub(crate) fn save_profile(session: &mut Session, params: &Params) -> Result<Output, EngineError> {
    execute(session, params, Action::SaveProfile)
}

#[cfg(all(feature = "couchdb", any(target_os = "windows", target_os = "linux", target_os = "macos", target_os = "android")))]
impl Session {
    /// Settings drafts never include passwords.
    pub fn couchdb_profiles(&self) -> Result<std::collections::BTreeMap<String, crate::CouchDbProfile>, EngineError> {
        crate::CouchDbProfile::list(self.settings.path()).map_err(EngineError::BadParam)
    }

    /// Native settings boundary. Secrets stay out of command parameters and serialized results.
    pub fn store_couchdb_password(&self, name: &str, password: &str) -> Result<(), EngineError> {
        crate::CouchDbProfile::store_password(self.settings.path(), name, password).map_err(EngineError::BadParam)
    }

    /// Runs the same manual reconcile as sync.run, with progress for the desktop Options panel.
    pub fn sync_couchdb_with_progress(&self, name: String, report: &mut dyn FnMut(crate::CouchDbProgress)) -> Result<serde_json::Value, EngineError> {
        let params = Params::from([("profile".into(), name)]);
        execute_with_progress(self, &params, Action::Reconcile, report).map(|output| crate::output_json(&output))
    }

    /// Starts live sync for a saved profile. The returned handle owns the
    /// worker; dropping it stops live sync. Events arrive on the channel.
    pub fn start_couchdb_live(
        &self,
        name: &str,
        events: std::sync::mpsc::Sender<crate::CouchDbLiveEvent>,
    ) -> Result<crate::CouchDbLiveSync, EngineError> {
        let sync = notecraft_sync_couchdb::Sync::open(self.root(), self.settings.path(), name).map_err(EngineError::BadParam)?;
        crate::CouchDbLiveSync::start(sync, events).map_err(EngineError::BadParam)
    }
}

#[cfg(all(feature = "couchdb", any(target_os = "windows", target_os = "linux", target_os = "macos", target_os = "android")))]
fn save_local_profile(session: &Session, params: &Params) -> Result<Output, EngineError> {
    use crate::{CouchDbProfile, InvocationOrigin};

    if session.invocation_origin != InvocationOrigin::LocalUi {
        return Err(EngineError::BadParam("CouchDB profiles can be edited in the local NoteCraft settings".into()));
    }
    if params.keys().any(|key| {
        !matches!(key.as_str(), "profile" | "url" | "database" | "username" | "chunk_bytes" | "sync_pens" | "sync_templates" | "live_sync")
    }) {
        return Err(EngineError::BadParam("unexpected CouchDB profile parameter".into()));
    }
    let field = |key| params.get(key).map(String::as_str).ok_or(EngineError::MissingParam(key));
    let flag =
        |key| params.get(key).map_or(Ok(false), |v| v.parse::<bool>().map_err(|_| EngineError::BadParam(format!("{key} must be true or false"))));
    let profile = CouchDbProfile {
        url: field("url")?.to_owned(),
        database: field("database")?.to_owned(),
        username: field("username")?.to_owned(),
        chunk_bytes: params.get("chunk_bytes").map_or(Ok(CouchDbProfile::default().chunk_bytes), |v| {
            v.parse().map_err(|_| EngineError::BadParam("chunk_bytes must be a whole number".into()))
        })?,
        sync_pens: flag("sync_pens")?,
        sync_templates: flag("sync_templates")?,
        live_sync: flag("live_sync")?,
    };
    profile.save(session.settings.path(), field("profile")?).map_err(EngineError::BadParam)?;
    Ok(Output::None)
}

#[cfg(all(feature = "couchdb", any(target_os = "windows", target_os = "linux", target_os = "macos", target_os = "android")))]
fn execute(session: &Session, params: &Params, action: Action) -> Result<Output, EngineError> {
    execute_with_progress(session, params, action, &mut |_| {})
}

#[cfg(all(feature = "couchdb", any(target_os = "windows", target_os = "linux", target_os = "macos", target_os = "android")))]
fn execute_with_progress(
    session: &Session,
    params: &Params,
    action: Action,
    report: &mut dyn FnMut(crate::CouchDbProgress),
) -> Result<Output, EngineError> {
    use notecraft_sync_couchdb::{Direction, Sync};

    if let Action::SaveProfile = action {
        return save_local_profile(session, params);
    }
    if params.keys().any(|key| key != "profile") {
        return Err(EngineError::BadParam("unexpected parameter; only profile is accepted".into()));
    }
    let profile = params.get("profile").ok_or_else(|| EngineError::BadParam("profile is required".into()))?;
    let sync = Sync::open(session.root(), session.settings.path(), profile).map_err(EngineError::BadParam)?;
    let result = match action {
        Action::Status => sync.status(),
        Action::Conflicts => sync.conflicts(),
        // Manual transfers wait out an in-flight live reconcile instead of
        // failing on the root lock; the live worker keeps the immediate path.
        Action::Push => sync.transfer_wait(Direction::Push, std::time::Duration::from_secs(30), report),
        Action::Pull => sync.transfer_wait(Direction::Pull, std::time::Duration::from_secs(30), report),
        Action::Reconcile => sync.transfer_wait(Direction::Both, std::time::Duration::from_secs(30), report),
        Action::TestConnection => sync.test_connection(),
        Action::SaveProfile => return Err(EngineError::BadParam("invalid CouchDB transfer action".into())),
    };
    result.map(Output::Json).map_err(EngineError::BadParam)
}

#[cfg(not(all(feature = "couchdb", any(target_os = "windows", target_os = "linux", target_os = "macos", target_os = "android"))))]
fn execute(_session: &Session, _params: &Params, _action: Action) -> Result<Output, EngineError> {
    Err(EngineError::BadParam("CouchDB sync requires a Windows, macOS or Linux build with the couchdb feature".into()))
}
