//! CouchDB wire format. A file revision contains an attachment or immutable chunk references.

use std::fs::File;
use std::io::{Read, Write};
use std::time::Duration;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use ureq::http::{HeaderValue, Method, Response, StatusCode};
use url::Url;
use zeroize::Zeroizing;

use crate::config::{MAX_CHUNK, Profile};
use crate::paths::{digest, document_id, size_limit, valid_hash};

const CHUNK_PREFIX: &str = "nc-chunk-v1-";
const BLOB: &str = "data";
const CONTENT_TYPE: &str = "application/octet-stream";
const JSON_LIMIT: u64 = 16 * 1024 * 1024;

pub(crate) struct Client {
    agent: ureq::Agent,
    db: Url,
    authorization: Zeroizing<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct Blob {
    pub sha256: String,
    pub length: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    chunks: Vec<Chunk>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Chunk {
    sha256: String,
    length: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct Manifest {
    #[serde(rename = "_id")]
    pub id: String,
    #[serde(rename = "_rev")]
    pub rev: String,
    pub path: String,
    pub version: u8,
    pub blob: Option<Blob>,
    #[serde(rename = "_conflicts", default, skip_serializing_if = "Vec::is_empty")]
    pub conflicts: Vec<String>,
}

#[derive(Deserialize)]
pub(crate) struct Changes {
    pub results: Vec<Change>,
    pub last_seq: Value,
    pub pending: u64,
}

#[derive(Deserialize)]
pub(crate) struct Change {
    pub id: String,
    pub doc: Option<Value>,
    #[serde(default)]
    pub deleted: bool,
    pub changes: Vec<Leaf>,
}

#[derive(Deserialize)]
pub(crate) struct Leaf {
    pub rev: String,
}

impl Manifest {
    pub(crate) fn check(&self, id: &str) -> Result<(), String> {
        if self.version != 1 || self.id != id || document_id(&self.path) != id || self.rev.is_empty() {
            return Err("CouchDB manifest has an invalid version, path or revision".into());
        }
        if let Some(blob) = &self.blob
            && (!valid_hash(&blob.sha256)
                || blob.length > size_limit(&self.path)
                || (blob.chunks.is_empty() && blob.length > MAX_CHUNK as u64)
                || (!blob.chunks.is_empty()
                    && (blob.chunks.len() > 8192
                        || blob.chunks.iter().any(|chunk| !valid_hash(&chunk.sha256) || chunk.length == 0 || chunk.length > MAX_CHUNK as u64)
                        || blob.chunks.iter().map(|chunk| chunk.length).sum::<u64>() != blob.length)))
        {
            return Err(format!("CouchDB manifest has invalid content metadata: {}", self.path));
        }
        Ok(())
    }
}

impl Client {
    pub(crate) fn new(profile: &Profile, name: &str, db: Url) -> Result<Self, String> {
        let password = profile.password(name)?;
        let credentials = Zeroizing::new(format!("{}:{}", profile.username, password.as_str()));
        let encoded = Zeroizing::new(STANDARD.encode(credentials.as_bytes()));
        let mut agent = ureq::Agent::config_builder()
            .max_redirects(0)
            .http_status_as_error(false)
            .timeout_connect(Some(Duration::from_secs(8)))
            .timeout_global(Some(Duration::from_secs(60)))
            .tls_config(ureq::tls::TlsConfig::builder().root_certs(ureq::tls::RootCerts::PlatformVerifier).build());
        // Plain HTTP is permitted only on loopback. Keep that request on the loopback
        // interface even when the process has inherited a machine-wide HTTP proxy.
        if db.scheme() == "http" {
            agent = agent.proxy(None);
        }
        Ok(Self { db, authorization: Zeroizing::new(format!("Basic {}", encoded.as_str())), agent: agent.build().new_agent() })
    }

    pub(crate) fn test_connection(&self, database: &str) -> Result<(), String> {
        let response = self.request(Method::GET, &self.db, None, &[])?;
        let info: Value = parse_json(response)?;
        if info.get("db_name").and_then(Value::as_str) != Some(database) {
            return Err("server did not return the configured CouchDB database".into());
        }
        Ok(())
    }

    pub(crate) fn changes(&self, since: &Value) -> Result<Changes, String> {
        let mut url = self.endpoint(&["_changes"])?;
        let token = since.as_str().map_or_else(|| since.to_string(), str::to_string);
        url.query_pairs_mut().extend_pairs([
            ("since", token.as_str()),
            ("style", "all_docs"),
            ("include_docs", "true"),
            ("conflicts", "true"),
            ("limit", "16"),
        ]);
        let response = self.request(Method::GET, &url, None, &[])?;
        parse_json(response)
    }

    /// Longpolls the changes feed. Returns the new sequence when anything changed
    /// after `since`, or None when the wait timed out with no changes. The caller
    /// re-runs a full reconcile on Some; documents are not fetched here.
    pub(crate) fn wait_changes(&self, since: &Value, timeout: Duration) -> Result<Option<Value>, String> {
        let mut url = self.endpoint(&["_changes"])?;
        let token = since.as_str().map_or_else(|| since.to_string(), str::to_string);
        let millis = timeout.as_millis().to_string();
        url.query_pairs_mut().extend_pairs([
            ("feed", "longpoll"),
            ("since", token.as_str()),
            ("timeout", millis.as_str()),
            ("limit", "1"),
            ("include_docs", "false"),
        ]);
        let response = self.request(Method::GET, &url, None, &[])?;
        let changes: Changes = parse_json(response)?;
        if !(changes.last_seq.is_string() || changes.last_seq.is_number()) {
            return Err("invalid CouchDB changes checkpoint".into());
        }
        Ok((!changes.results.is_empty()).then_some(changes.last_seq))
    }

    pub(crate) fn revision(&self, id: &str, rev: &str) -> Result<Option<Manifest>, String> {
        let mut url = self.endpoint(&[id])?;
        url.query_pairs_mut().append_pair("rev", rev);
        let response = self.request(Method::GET, &url, None, &[])?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let value: Value = parse_json(response)?;
        if value.get("_deleted") == Some(&Value::Bool(true)) {
            return Ok(None);
        }
        let manifest: Manifest = serde_json::from_value(value).map_err(|_| "invalid CouchDB conflict revision")?;
        manifest.check(id)?;
        if manifest.rev != rev {
            return Err("CouchDB returned a different conflict revision".into());
        }
        Ok(Some(manifest))
    }

    pub(crate) fn download(&self, manifest: &Manifest, target: &mut File) -> Result<(), String> {
        let blob = manifest.blob.as_ref().ok_or("deleted document has no attachment")?;
        if blob.chunks.is_empty() {
            let bytes = self.attachment(&manifest.id, Some(&manifest.rev), blob.length, &blob.sha256)?;
            target.write_all(&bytes).map_err(|e| e.to_string())?;
        } else {
            for chunk in &blob.chunks {
                let id = format!("{CHUNK_PREFIX}{}", chunk.sha256);
                let bytes = self.attachment(&id, None, chunk.length, &chunk.sha256)?;
                target.write_all(&bytes).map_err(|e| e.to_string())?;
            }
        }
        Ok(())
    }

    pub(crate) fn upload(
        &self,
        path: &str,
        expected: Option<&str>,
        source: Option<(&mut File, &str, u64)>,
        chunk_bytes: usize,
    ) -> Result<Option<String>, String> {
        let id = document_id(path);
        let mut doc = json!({"_id": id, "version": 1, "path": path, "blob": null});
        if let Some(rev) = expected {
            doc["_rev"] = json!(rev);
        }
        let body = if let Some((file, sha256, length)) = source {
            let mut chunks = Vec::new();
            if length > chunk_bytes as u64 {
                let mut remaining = length;
                let mut buffer = vec![0; chunk_bytes];
                while remaining > 0 {
                    let size = remaining.min(chunk_bytes as u64) as usize;
                    file.read_exact(&mut buffer[..size]).map_err(|e| e.to_string())?;
                    let bytes = &buffer[..size];
                    let sha256 = digest(bytes);
                    let chunk_id = format!("{CHUNK_PREFIX}{sha256}");
                    let length = size as u64;
                    if self.put_multipart(&chunk_id, json!({"_id": chunk_id}), bytes, &sha256)?.is_none() {
                        self.attachment(&chunk_id, None, length, &sha256)?;
                    }
                    chunks.push(Chunk { sha256, length });
                    remaining -= length;
                }
            }
            let ordinary = chunks.is_empty();
            doc["blob"] = json!(Blob { sha256: sha256.into(), length, chunks });
            if ordinary {
                let mut bytes = vec![0; length as usize];
                file.read_exact(&mut bytes).map_err(|e| e.to_string())?;
                return self.put_multipart(&id, doc, &bytes, sha256);
            }
            doc
        } else {
            doc
        };
        let url = self.endpoint(&[&id])?;
        let response = self.request(Method::PUT, &url, Some("application/json"), body.to_string().as_bytes())?;
        revision_written(response)
    }

    fn endpoint(&self, segments: &[&str]) -> Result<Url, String> {
        let mut url = self.db.clone();
        url.path_segments_mut().map_err(|()| "invalid CouchDB URL")?.extend(segments.iter().copied());
        Ok(url)
    }

    fn attachment(&self, id: &str, rev: Option<&str>, length: u64, sha256: &str) -> Result<Vec<u8>, String> {
        let mut url = self.endpoint(&[id, BLOB])?;
        if let Some(rev) = rev {
            url.query_pairs_mut().append_pair("rev", rev);
        }
        let mut response = self.request(Method::GET, &url, None, &[])?;
        check_status(&response)?;
        let mut bytes = Vec::new();
        response.body_mut().as_reader().take(length + 1).read_to_end(&mut bytes).map_err(|_| "cannot read CouchDB attachment")?;
        if bytes.len() as u64 != length || digest(&bytes) != sha256 {
            return Err("CouchDB attachment length or hash mismatch".into());
        }
        Ok(bytes)
    }

    fn put_multipart(&self, id: &str, mut doc: Value, bytes: &[u8], sha256: &str) -> Result<Option<String>, String> {
        // A content digest keeps the boundary distinct from user-supplied attachment bytes.
        let boundary = format!("nc_{sha256}");
        doc["_attachments"] = json!({BLOB: {"follows": true, "length": bytes.len(), "content_type": CONTENT_TYPE}});
        let mut body = format!(
            "--{boundary}\r\nContent-Type: application/json\r\n\r\n{doc}\r\n--{boundary}\r\nContent-Type: {CONTENT_TYPE}\r\nContent-Disposition: attachment; filename=\"{BLOB}\"\r\nContent-Length: {}\r\n\r\n",
            bytes.len()
        )
        .into_bytes();
        body.extend_from_slice(bytes);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        let url = self.endpoint(&[id])?;
        let response = self.request(Method::PUT, &url, Some(&format!("multipart/related; boundary=\"{boundary}\"")), &body)?;
        revision_written(response)
    }

    pub(crate) fn request(&self, method: Method, url: &Url, content_type: Option<&str>, body: &[u8]) -> Result<Response<ureq::Body>, String> {
        let mut authorization = HeaderValue::from_str(&self.authorization).map_err(|_| "invalid CouchDB authorization header")?;
        authorization.set_sensitive(true);
        let mut builder = ureq::http::Request::builder().method(method).uri(url.as_str()).header("Authorization", authorization);
        if let Some(content_type) = content_type {
            builder = builder.header("Content-Type", content_type);
        }
        let request = builder.body(body).map_err(|_| "invalid CouchDB request")?;
        self.agent.run(request).map_err(|_| "CouchDB request failed; check the connection, proxy and TLS configuration".into())
    }
}

fn revision_written(response: Response<ureq::Body>) -> Result<Option<String>, String> {
    if response.status() == StatusCode::CONFLICT {
        return Ok(None);
    }
    let response: Value = parse_json(response)?;
    let rev = response.get("rev").and_then(Value::as_str).filter(|r| !r.is_empty()).ok_or("CouchDB did not acknowledge a revision")?;
    Ok(Some(rev.into()))
}

fn parse_json<T: serde::de::DeserializeOwned>(mut response: Response<ureq::Body>) -> Result<T, String> {
    check_status(&response)?;
    let mut bytes = Vec::new();
    response.body_mut().as_reader().take(JSON_LIMIT + 1).read_to_end(&mut bytes).map_err(|_| "cannot read CouchDB response")?;
    if bytes.len() as u64 > JSON_LIMIT {
        return Err("CouchDB JSON response is too large".into());
    }
    serde_json::from_slice(&bytes).map_err(|_| "invalid CouchDB JSON response".into())
}

fn check_status(response: &Response<ureq::Body>) -> Result<(), String> {
    if response.status().is_success() { Ok(()) } else { Err(format!("CouchDB returned HTTP {}", response.status().as_u16())) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::Path;

    use notecraft_store::testing::TempDir;

    use crate::{Direction, Sync};

    struct Database(Client);

    impl Drop for Database {
        fn drop(&mut self) {
            let _ = self.0.request(Method::DELETE, &self.0.db, None, &[]);
        }
    }

    fn fixture(home: &Path, url: &str, database: &str, username: &str) -> Sync {
        let root = home.join("notebooks");
        fs::create_dir_all(&root).expect("notebooks root");
        let profile =
            format!("[profiles.integration]\nurl = {}\ndatabase = \"{database}\"\nusername = {}\nchunk_bytes = 65536\n", json!(url), json!(username));
        fs::write(home.join("couchdb.toml"), profile).expect("profile");
        Sync::open(&root, &home.join("settings.toml"), "integration").expect("sync profile")
    }

    #[test]
    fn couchdb_roundtrip_chunking_conflicts_and_replay() {
        let Ok(url) = std::env::var("NOTECRAFT_TEST_COUCHDB_URL") else {
            eprintln!("NOTECRAFT_TEST_COUCHDB_URL is unset; skipping live CouchDB round trip");
            return;
        };
        let username = std::env::var("NOTECRAFT_TEST_COUCHDB_USER").expect("set the test server's username");
        let a = TempDir::new("couchdb-a");
        let b = TempDir::new("couchdb-b");
        let database = format!("notecraft-test-{}", &digest(a.path().to_string_lossy().as_bytes())[..24]);
        let a_sync = fixture(a.path(), &url, &database, &username);
        let b_sync = fixture(b.path(), &url, &database, &username);
        let (profile, db) = Profile::load(a.path(), "integration").expect("load config");
        let client = Client::new(&profile, "integration", db).expect("authenticated client");
        let response = client.request(Method::PUT, &client.db, None, &[]).expect("create disposable database");
        assert_eq!(response.status(), StatusCode::CREATED);
        let database = Database(client);
        let client = &database.0;

        let page = "notebook/section/page/index.md";
        let asset = "notebook/section/page/assets/data.bin";
        let protected = "notebook/protected";
        let left = a.path().join("notebooks");
        let right = b.path().join("notebooks");
        fs::create_dir_all(left.join(asset).parent().expect("asset folder")).expect("assets");
        fs::create_dir_all(left.join(protected)).expect("protected section");
        fs::write(left.join(protected).join("_node.toml"), "protected = true").expect("protection marker");
        fs::write(left.join(protected).join("index.md"), "plain text from an unlocked section").expect("plaintext fixture");
        fs::write(left.join(page), "# Initial").expect("page");
        let data: Vec<u8> = (0..160_000).map(|i| (i % 251) as u8).collect();
        fs::write(left.join(asset), &data).expect("large asset");
        let pushed = a_sync.transfer(Direction::Push).expect("push");
        assert_eq!(pushed["transfers"]["pushed"], 2);
        assert_eq!(pushed["transfers"]["skipped_protected"], json!([protected]));
        b_sync.transfer(Direction::Pull).expect("pull");
        assert_eq!(fs::read(right.join(page)).expect("page"), b"# Initial");
        assert_eq!(fs::read(right.join(asset)).expect("asset"), data);
        assert!(!right.join(protected).exists());

        let page_id = document_id(page);
        let url = client.endpoint(&[&page_id]).expect("page manifest URL");
        let page_doc: Value = parse_json(client.request(Method::GET, &url, None, &[]).expect("read manifest")).expect("page manifest");
        assert_eq!(page_doc["_attachments"][BLOB]["stub"], true);
        assert_eq!(page_doc["blob"]["length"], 9);
        let asset_id = document_id(asset);
        let url = client.endpoint(&[&asset_id]).expect("asset manifest URL");
        let asset_doc: Value = parse_json(client.request(Method::GET, &url, None, &[]).expect("read manifest")).expect("asset manifest");
        assert_eq!(asset_doc["blob"]["chunks"].as_array().expect("chunks").len(), 3);

        fs::write(left.join(page), "# Remote edit").expect("remote edit");
        fs::write(right.join(page), "# Local edit").expect("local edit");
        a_sync.transfer(Direction::Push).expect("push remote edit");
        let initial_rev = page_doc["_rev"].as_str().expect("initial revision");
        assert!(client.upload(page, Some(initial_rev), None, 65536).expect("stale revision write").is_none());
        let pulled = b_sync.transfer(Direction::Both).expect("preserve local edit");
        assert_eq!(fs::read(right.join(page)).expect("winner"), b"# Remote edit");
        let copy = pulled["conflicts"][0]["copy"].as_str().expect("conflict copy path");
        assert_eq!(fs::read(right.join(copy)).expect("preserved edit"), b"# Local edit");

        // A separate replication branch bypasses ordinary MVCC writes. The winning body
        // stays the same, so the transfer must explicitly discover and fetch its losing leaf.
        let branch = b"# Losing CouchDB leaf";
        let leaf = json!({
            "_id": page_id, "_rev": "1-0123456789abcdef0123456789abcdef",
            "version": 1, "path": page,
            "blob": {"sha256": digest(branch), "length": branch.len()},
            "_attachments": {BLOB: {"content_type": CONTENT_TYPE, "data": STANDARD.encode(branch)}},
        });
        let mut url = client.endpoint(&[&page_id]).expect("leaf URL");
        url.query_pairs_mut().append_pair("new_edits", "false");
        let response = client.request(Method::PUT, &url, Some("application/json"), leaf.to_string().as_bytes()).expect("write fixture leaf");
        assert!(response.status().is_success());
        let report = b_sync.transfer(Direction::Pull).expect("pull remote leaf");
        let conflict = report["conflicts"].as_array().expect("conflicts").iter().find(|item| item["kind"] == "remote_leaf").expect("losing leaf");
        assert_eq!(fs::read(right.join(conflict["copy"].as_str().expect("leaf copy"))).expect("leaf bytes"), branch);

        fs::remove_file(left.join(asset)).expect("delete local asset");
        assert_eq!(a_sync.transfer(Direction::Push).expect("push deletion")["transfers"]["deleted_remote"], 1);
        assert_eq!(b_sync.transfer(Direction::Pull).expect("pull deletion")["transfers"]["deleted_local"], 1);
        assert!(!right.join(asset).exists());

        let state_dir = b.path().join("couchdb-state");
        let checkpoint = fs::read_dir(state_dir)
            .expect("state directory")
            .flatten()
            .map(|entry| entry.path())
            .find(|path| path.extension().is_some_and(|ext| ext == "json"))
            .expect("checkpoint");
        let mut state: Value = serde_json::from_slice(&fs::read(&checkpoint).expect("checkpoint")).expect("decode checkpoint");
        state["since"] = json!(0);
        fs::write(&checkpoint, state.to_string()).expect("rewind checkpoint");
        let replayed = b_sync.transfer(Direction::Both).expect("replay checkpoint");
        assert_eq!(replayed["transfers"]["pulled"], 0);
        assert_eq!(replayed["transfers"]["pushed"], 0);
        assert_eq!(replayed["conflicts"].as_array().expect("conflicts").len(), 2);
    }
}
