//! Profiles contain connection metadata only. Passwords come from the OS or environment.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};
use url::Url;
use zeroize::Zeroizing;

use crate::state;

pub(crate) const MAX_CHUNK: usize = 16 * 1024 * 1024;
const DEFAULT_CHUNK: usize = 4 * 1024 * 1024;
const MIN_CHUNK: usize = 64 * 1024;
#[cfg(not(target_os = "android"))]
const PASSWORD_ENV: &str = "NOTECRAFT_COUCHDB_PASSWORD";

#[cfg(target_os = "android")]
static PRIVATE_DIR: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();

/// Bind credentials to NativeActivity internal storage, independent of notebook locations.
#[cfg(target_os = "android")]
pub fn init_couchdb_storage(dir: &Path) -> Result<(), String> {
    if !dir.is_absolute() || PRIVATE_DIR.get_or_init(|| dir.to_owned()) != dir {
        return Err("invalid Android internal storage".into());
    }
    Ok(())
}

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Config {
    profiles: BTreeMap<String, Profile>,
}

/// The non-secret fields of an existing or new sync profile.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub url: String,
    pub database: String,
    pub username: String,
    #[serde(default = "default_chunk")]
    pub chunk_bytes: usize,
    #[serde(default)]
    pub sync_pens: bool,
    #[serde(default)]
    pub sync_templates: bool,
    #[serde(default)]
    pub live_sync: bool,
}

fn default_chunk() -> usize {
    DEFAULT_CHUNK
}

pub(crate) fn profile_dir(settings: &Path) -> &Path {
    settings.parent().filter(|dir| !dir.as_os_str().is_empty()).unwrap_or(Path::new("."))
}

/// A profile name is a display label and a couchdb.toml map key, never a path.
/// Spaces are fine; only blank, overlong, or control-character names are refused.
/// Returns the trimmed name so every caller stores and looks up the same string.
pub(crate) fn validate_name(name: &str) -> Result<&str, String> {
    let name = name.trim();
    if name.is_empty() || name.chars().count() > 63 || name.chars().any(char::is_control) {
        return Err("invalid CouchDB profile name: use 1 to 63 characters without control characters".into());
    }
    Ok(name)
}

fn read(dir: &Path, allow_missing: bool) -> Result<Config, String> {
    let text = match fs::read_to_string(dir.join("couchdb.toml")) {
        Ok(text) => text,
        Err(e) if allow_missing && e.kind() == std::io::ErrorKind::NotFound => return Ok(Config::default()),
        Err(e) => return Err(format!("cannot read couchdb.toml: {}", e.kind())),
    };
    // A parse error can quote a line containing a misplaced secret.
    toml::from_str(&text).map_err(|_| "invalid couchdb.toml; check the CouchDB profile schema".into())
}

impl Default for Profile {
    fn default() -> Self {
        Self {
            url: String::new(),
            database: String::new(),
            username: String::new(),
            chunk_bytes: DEFAULT_CHUNK,
            sync_pens: false,
            sync_templates: false,
            live_sync: false,
        }
    }
}

impl Profile {
    pub(crate) fn load(dir: &Path, name: &str) -> Result<(Self, Url), String> {
        let name = validate_name(name)?;
        let profile = read(dir, false)?.profiles.remove(name).ok_or("unknown CouchDB profile")?;
        let url = profile.database_url()?;
        Ok((profile, url))
    }

    /// Reads the saved profiles for the active settings location.
    pub fn list(settings: &Path) -> Result<BTreeMap<String, Self>, String> {
        Ok(read(profile_dir(settings), true)?.profiles)
    }

    /// Validates and atomically saves a single profile, preserving the other profiles.
    pub fn save(self, settings: &Path, name: &str) -> Result<(), String> {
        use std::io::Write;

        let name = validate_name(name)?;
        self.database_url()?;
        let dir = profile_dir(settings);
        let _lock =
            state::lock(&dir.join("couchdb-state"), "profiles").map_err(|_| "CouchDB profiles are busy or the settings folder is unavailable")?;
        let mut config = read(dir, true)?;
        config.profiles.insert(name.into(), self);
        let path = dir.join("couchdb.toml");
        let mut staged = state::stage_beside(&path)?;
        let text = toml::to_string_pretty(&config).map_err(|_| "cannot encode CouchDB profiles")?;
        staged.write_all(text.as_bytes()).map_err(|_| "cannot write CouchDB profiles")?;
        state::install(staged, &path)
    }

    /// Stores a password for a saved profile using the same native credential entry as sync.
    pub fn store_password(settings: &Path, name: &str, password: &str) -> Result<(), String> {
        if password.is_empty() {
            return Err("CouchDB password is empty".into());
        }
        let name = validate_name(name)?;
        let (profile, _) = Self::load(profile_dir(settings), name)?;
        #[cfg(target_os = "android")]
        {
            let path = profile.secret_path(name)?;
            // NamedTempFile creates a private (0600) sibling before the atomic rename.
            let mut staged = state::stage_beside(&path)?;
            std::io::Write::write_all(&mut staged, password.as_bytes()).map_err(|_| "cannot write private CouchDB password")?;
            state::install(staged, &path)
        }
        #[cfg(not(target_os = "android"))]
        profile
            .entry(name)
            .and_then(|entry| entry.set_password(password))
            .map_err(|_| "cannot save the CouchDB password in the OS credential store".into())
    }

    fn database_url(&self) -> Result<Url, String> {
        let mut url = Url::parse(&self.url).map_err(|_| "invalid CouchDB server URL")?;
        let loopback = match url.host() {
            Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
            Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
            Some(url::Host::Domain(domain)) => domain == "localhost",
            None => false,
        };
        if url.host().is_none()
            || !(url.scheme() == "https" || url.scheme() == "http" && loopback)
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err("CouchDB URL requires HTTPS (HTTP is allowed on loopback), without credentials, query, or fragment".into());
        }
        if !self.database.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
            || !self.database.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
            || self.database.len() > 238
        {
            return Err("invalid CouchDB database name".into());
        }
        if self.username.is_empty() || self.username.contains(':') || self.username.chars().any(char::is_control) {
            return Err("invalid CouchDB username".into());
        }
        if !(MIN_CHUNK..=MAX_CHUNK).contains(&self.chunk_bytes) {
            return Err(format!("chunk_bytes must be between {MIN_CHUNK} and {MAX_CHUNK}"));
        }
        url.path_segments_mut().map_err(|()| "invalid CouchDB server URL")?.pop_if_empty().push(&self.database);
        Ok(url)
    }

    #[cfg(target_os = "android")]
    fn secret_path(&self, name: &str) -> Result<std::path::PathBuf, String> {
        let dir = PRIVATE_DIR.get().ok_or("Android private storage unavailable")?;
        let key = crate::paths::digest(format!("{name}\n{}\n{}", self.username, self.database_url()?).as_bytes());
        Ok(dir.join("couchdb-secrets").join(key))
    }

    #[cfg(target_os = "android")]
    pub(crate) fn password(&self, name: &str) -> Result<Zeroizing<String>, String> {
        let mut password = Zeroizing::new(String::new());
        fs::File::open(self.secret_path(name)?)
            .and_then(|mut file| std::io::Read::read_to_string(&mut file, &mut password))
            .map_err(|_| "CouchDB password unavailable in private storage")?;
        if password.is_empty() {
            return Err("CouchDB password is empty".into());
        }
        Ok(password)
    }

    #[cfg(not(target_os = "android"))]
    fn entry(&self, name: &str) -> keyring::Result<keyring::Entry> {
        keyring::Entry::new(&format!("NoteCraft CouchDB {name}"), &self.username)
    }

    #[cfg(not(target_os = "android"))]
    pub(crate) fn password(&self, name: &str) -> Result<Zeroizing<String>, String> {
        let password = match std::env::var(PASSWORD_ENV) {
            Ok(value) => value,
            Err(std::env::VarError::NotPresent) => self
                .entry(name)
                .and_then(|entry| entry.get_password())
                .map_err(|_| format!("CouchDB password unavailable in the OS credential store; set {PASSWORD_ENV} for headless use"))?,
            Err(std::env::VarError::NotUnicode(_)) => return Err(format!("{PASSWORD_ENV} must be UTF-8")),
        };
        if password.is_empty() {
            return Err("CouchDB password is empty".into());
        }
        Ok(Zeroizing::new(password))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use notecraft_store::testing::TempDir;

    #[test]
    fn saves_one_profile_and_does_not_replace_a_valid_config_on_error() {
        let temp = TempDir::new("couchdb-profiles");
        let settings = temp.path().join("settings.toml");
        let office =
            Profile { url: "https://office.example.invalid".into(), database: "notes".into(), username: "alice".into(), ..Profile::default() };
        let travel = Profile { database: "travel".into(), sync_pens: true, ..office.clone() };
        office.clone().save(&settings, "office").expect("save office");
        travel.clone().save(&settings, "travel").expect("save travel");
        let invalid = Profile { url: "https://alice:fixture-secret@office.example.invalid".into(), ..office.clone() };
        assert!(invalid.save(&settings, "office").is_err());
        assert_eq!(Profile::list(&settings).expect("profiles"), BTreeMap::from([("office".into(), office), ("travel".into(), travel)]));
        assert!(!fs::read_to_string(temp.path().join("couchdb.toml")).expect("config").contains("fixture-secret"));
    }

    #[test]
    fn profile_names_may_contain_spaces_and_are_trimmed() {
        let temp = TempDir::new("couchdb-spaced-names");
        let settings = temp.path().join("settings.toml");
        let home = Profile { url: "https://home.example.invalid".into(), database: "notecraft".into(), username: "ivo".into(), ..Profile::default() };
        home.clone().save(&settings, "  CouchDB Home  ").expect("save spaced name");
        let profiles = Profile::list(&settings).expect("profiles");
        assert_eq!(profiles.keys().collect::<Vec<_>>(), ["CouchDB Home"]);
        let (loaded, _) = Profile::load(temp.path(), "CouchDB Home").expect("load spaced name");
        assert_eq!(loaded, home);
        assert!(home.clone().save(&settings, "bad\nname").is_err());
        assert!(home.clone().save(&settings, "   ").is_err());
        assert!(home.save(&settings, &"x".repeat(64)).is_err());
    }

    #[test]
    fn a_v38_profile_file_loads_and_survives_a_save_round_trip() {
        let temp = TempDir::new("couchdb-v38-round-trip");
        let settings = temp.path().join("settings.toml");
        // The exact shape a v0.0.38 build wrote: no live_sync key anywhere.
        fs::write(
            temp.path().join("couchdb.toml"),
            "[profiles.home]\nurl = \"https://home.example.invalid\"\ndatabase = \"notecraft\"\nusername = \"ivo\"\nchunk_bytes = 4194304\nsync_pens = true\nsync_templates = false\n",
        )
        .expect("v38 fixture");
        let profiles = Profile::list(&settings).expect("load v38 profiles");
        let home = profiles.get("home").expect("home profile");
        assert!(home.sync_pens && !home.live_sync);
        let updated = Profile { live_sync: true, ..home.clone() };
        updated.clone().save(&settings, "home").expect("save round trip");
        assert_eq!(Profile::list(&settings).expect("reload"), BTreeMap::from([("home".into(), updated)]));
    }

    #[test]
    fn saving_refuses_to_replace_a_malformed_existing_config() {
        let temp = TempDir::new("couchdb-malformed-profiles");
        let config = temp.path().join("couchdb.toml");
        fs::write(&config, "[profiles.office").expect("fixture");
        let profile = Profile { url: "https://example.invalid".into(), database: "notes".into(), username: "alice".into(), ..Profile::default() };
        assert!(profile.save(&temp.path().join("settings.toml"), "office").is_err());
        assert_eq!(fs::read_to_string(config).expect("preserved file"), "[profiles.office");
    }
}
