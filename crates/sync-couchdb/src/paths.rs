//! One path policy for local scans and remote installs.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, Metadata};
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use notecraft_model::{kv, names};
use notecraft_store::{assets::MAX_ASSET_BYTES, page::MAX_PAGE_BYTES, protect};
use sha2::{Digest, Sha256};

#[cfg(windows)]
#[path = "paths.win.rs"]
mod platform;
#[cfg(windows)]
use platform::is_link;

pub(crate) const FILE_PREFIX: &str = "nc-file-v1-";
pub(crate) const NODE: &str = "_node.toml";

pub(crate) fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub(crate) fn document_id(path: &str) -> String {
    format!("{FILE_PREFIX}{}", digest(path.as_bytes()))
}

pub(crate) fn valid_hash(hash: &str) -> bool {
    hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn validate(path: &str) -> Result<(), String> {
    if path.chars().count() >= names::MAX_PATH_FROM_ROOT {
        return Err("sync path reaches the 400 character limit".into());
    }
    for component in path.split('/') {
        names::validate_component(component).map_err(|why| format!("invalid sync path {path}: {why}"))?;
    }
    Ok(())
}

pub(crate) fn managed(path: &str, pens: bool, templates: bool) -> Result<bool, String> {
    validate(path)?;
    let parts: Vec<_> = path.split('/').collect();
    let Some((file, dirs)) = parts.split_last() else { return Ok(false) };
    if ignored_file(file) {
        return Ok(false);
    }
    let dirs = match dirs {
        [".notecraft"] => return Ok(pens && *file == "pens.txt"),
        [".notecraft", "templates", dirs @ ..] if templates => dirs,
        dirs => dirs,
    };
    if dirs.is_empty() || dirs.iter().any(|name| name.starts_with('.')) {
        return Ok(false);
    }
    if let Some(index) = dirs.iter().position(|name| *name == "assets") {
        return Ok(index > 0);
    }
    Ok(matches!(*file, NODE | "index.html" | "index.md"))
}

fn ignored_file(name: &str) -> bool {
    name.starts_with('.') || name.ends_with(".tmp-write") || name.ends_with(".tmp") || names::is_couchdb_conflict(name)
}

pub(crate) fn size_limit(path: &str) -> u64 {
    if path.rsplit_once('/').is_some_and(|(dir, name)| !dir.split('/').any(|p| p == "assets") && matches!(name, "index.md" | "index.html" | NODE)) {
        MAX_PAGE_BYTES as u64
    } else {
        MAX_ASSET_BYTES
    }
}

pub(crate) fn asset_owner(path: &str) -> Option<&str> {
    path.split_once("/assets/").map(|(owner, _)| owner)
}

pub(crate) fn protected_metadata(bytes: &[u8]) -> bool {
    std::str::from_utf8(bytes).map_or(true, |text| kv::parse(text).get("protected").is_some_and(|value| value.trim() == "true"))
}

fn protected(dir: &Path) -> bool {
    for marker in [protect::OPEN_MARK, protect::SEALED] {
        if !matches!(fs::symlink_metadata(dir.join(marker)), Err(err) if err.kind() == io::ErrorKind::NotFound) {
            return true;
        }
    }
    let node = dir.join(NODE);
    match metadata(&node) {
        Ok(Some(meta)) if meta.is_file() && meta.len() <= MAX_PAGE_BYTES as u64 => {
            let mut bytes = Vec::new();
            File::open(node)
                .and_then(|file| file.take(MAX_PAGE_BYTES as u64 + 1).read_to_end(&mut bytes))
                .map_or(true, |len| len > MAX_PAGE_BYTES || protected_metadata(&bytes))
        }
        Ok(None) => false,
        _ => true,
    }
}

pub(crate) fn protected_ancestor(root: &Path, path: &Path) -> bool {
    path.parent().into_iter().flat_map(Path::ancestors).take_while(|dir| dir.starts_with(root)).any(protected)
}

#[cfg(not(windows))]
fn is_link(meta: &Metadata) -> bool {
    meta.file_type().is_symlink()
}

fn metadata(path: &Path) -> Result<Option<Metadata>, String> {
    match fs::symlink_metadata(path) {
        Ok(meta) if is_link(&meta) => Err(format!("refusing link or junction: {}", path.display())),
        Ok(meta) => Ok(Some(meta)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(io_error(path, &err)),
    }
}

/// Validate without following links and catch aliases even on a case-insensitive volume.
pub(crate) fn checked_path(root: &Path, relative: &str) -> Result<PathBuf, String> {
    validate(relative)?;
    let result = root.join(relative);
    let display = result.to_string_lossy();
    if display.trim_start_matches(r"\\?\").chars().count() >= names::MAX_PATH_FROM_ROOT {
        return Err(format!("full sync path reaches the 400 character limit: {relative}"));
    }
    let mut path = root.to_path_buf();
    let mut parts = relative.split('/').peekable();
    while let Some(part) = parts.next() {
        if metadata(&path)?.is_some() {
            for entry in fs::read_dir(&path).map_err(|e| io_error(&path, &e))? {
                let entry = entry.map_err(|e| io_error(&path, &e))?;
                if names::collides_by_case(&entry.file_name().to_string_lossy(), part) {
                    return Err(format!("case collision at {relative}"));
                }
            }
        }
        path.push(part);
        if let Some(meta) = metadata(&path)?
            && (parts.peek().is_some() && !meta.is_dir() || parts.peek().is_none() && !meta.is_file())
        {
            return Err(format!("unexpected file type at {relative}"));
        }
    }
    Ok(result)
}

pub(crate) fn reject_case_collisions<'a>(paths: impl IntoIterator<Item = &'a str>) -> Result<(), String> {
    let mut seen = BTreeMap::new();
    for path in paths {
        for (index, _) in path.match_indices('/').chain(std::iter::once((path.len(), ""))) {
            let prefix = &path[..index];
            if let Some(previous) = seen.insert(prefix.to_lowercase(), prefix)
                && previous != prefix
            {
                return Err(format!("case collision between {previous} and {prefix}"));
            }
        }
    }
    Ok(())
}

#[derive(Default)]
pub(crate) struct Scan {
    pub files: BTreeSet<String>,
    pub skipped: BTreeSet<String>,
}

pub(crate) fn scan(root: &Path, pens: bool, templates: bool) -> Result<Scan, String> {
    let mut found = Scan::default();
    walk(root, "", pens, templates, &mut found)?;
    Ok(found)
}

/// A cheap change signal for live sync: path to (length, mtime seconds, mtime
/// nanoseconds) for every managed file. Content hashes stay with reconcile;
/// this only decides whether a reconcile is worth running.
pub(crate) fn fingerprint(root: &Path, pens: bool, templates: bool) -> Result<BTreeMap<String, (u64, i64, u32)>, String> {
    let scan = scan(root, pens, templates)?;
    let mut marks = BTreeMap::new();
    for relative in scan.files {
        let Some(meta) = metadata(&root.join(&relative))? else { continue };
        let (secs, nanos) = match meta.modified() {
            Ok(time) => match time.duration_since(std::time::UNIX_EPOCH) {
                Ok(elapsed) => (elapsed.as_secs() as i64, elapsed.subsec_nanos()),
                Err(before) => (-(before.duration().as_secs() as i64), before.duration().subsec_nanos()),
            },
            Err(_) => (0, 0),
        };
        marks.insert(relative, (meta.len(), secs, nanos));
    }
    Ok(marks)
}

fn walk(root: &Path, relative: &str, pens: bool, templates: bool, found: &mut Scan) -> Result<(), String> {
    let dir = root.join(relative);
    if protected(&dir) {
        found.skipped.insert(if relative.is_empty() { ".".into() } else { relative.into() });
        return Ok(());
    }
    for entry in fs::read_dir(&dir).map_err(|e| io_error(&dir, &e))? {
        let entry = entry.map_err(|e| io_error(&dir, &e))?;
        let name = entry.file_name().into_string().map_err(|_| "sync paths must be UTF-8")?;
        let child = if relative.is_empty() { name.clone() } else { format!("{relative}/{name}") };
        let special = matches!(child.as_str(), ".notecraft" | ".notecraft/templates") && (pens || templates);
        if (ignored_file(&name) && !special) || relative == ".notecraft" && name != "pens.txt" && name != "templates" {
            continue;
        }
        if name == "assets" && !relative.split('/').any(|part| part == "assets") && !has_page_file(&dir)? {
            continue;
        }
        let path = entry.path();
        let Some(meta) = metadata(&path)? else { return Err(format!("sync scan changed at {child}; retry")) };
        if meta.is_dir() {
            if child != ".notecraft/templates" || templates {
                walk(root, &child, pens, templates, found)?;
            }
        } else if meta.is_file() && managed(&child, pens, templates)? {
            checked_path(root, &child)?;
            if meta.len() > size_limit(&child) {
                return Err(format!("file exceeds the sync size limit: {child}"));
            }
            found.files.insert(child);
        }
    }
    Ok(())
}

fn has_page_file(dir: &Path) -> Result<bool, String> {
    for file in ["index.html", "index.md"] {
        if metadata(&dir.join(file))?.is_some_and(|meta| meta.is_file()) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) fn open(path: &Path, limit: u64) -> Result<Option<(File, u64)>, String> {
    let Some(meta) = metadata(path)? else { return Ok(None) };
    if !meta.is_file() || meta.len() > limit {
        return Err(format!("file exceeds the sync size limit or is not a regular file: {}", path.display()));
    }
    Ok(Some((File::open(path).map_err(|e| io_error(path, &e))?, meta.len())))
}

pub(crate) fn hash(reader: &mut impl Read, limit: u64) -> Result<(String, u64), String> {
    let mut hasher = Sha256::new();
    let len = io::copy(&mut reader.take(limit + 1), &mut hasher).map_err(|e| e.to_string())?;
    if len > limit {
        return Err("file exceeds the sync size limit".into());
    }
    Ok((format!("{:x}", hasher.finalize()), len))
}

pub(crate) fn conflict_path(relative: &str, digest: &str) -> String {
    let (parent, name) = relative.rsplit_once('/').unwrap_or(("", relative));
    let (stem, extension) = names::split_extension(name);
    let suffix = format!("-couchdb-{}", &digest[..16]);
    let name = names::fit_file_name(stem, extension, &suffix);
    format!("{parent}/{name}")
}

pub(crate) fn io_error(path: &Path, error: &io::Error) -> String {
    format!("{}: {error}", path.display())
}

#[cfg(test)]
mod tests {
    use super::*;
    use notecraft_store::testing::TempDir;
    use std::fs;

    #[test]
    fn document_ids_are_bounded_and_do_not_expose_path_parts() {
        let id = document_id("_notebook/_node.toml");
        assert!(id.starts_with("nc-file-v1-"));
        assert_eq!(id.len(), "nc-file-v1-".len() + 64);
        assert_eq!(id, document_id("_notebook/_node.toml"));
        assert_ne!(id, document_id("_notebook/index.html"));
        assert!(!id.contains('/'));
    }

    #[test]
    fn validates_paths_and_filters_only_managed_files() {
        for path in ["_notebook/_node.toml", "nb/section/page/index.html", "nb/section/page/index.md", "nb/page/assets/name.png"] {
            assert_eq!(managed(path, false, false), Ok(true), "{path}");
        }
        for path in [
            "nb/page/.notecraft/versions/index.md",
            "nb/.notecraft/recycle-bin/item/index.html",
            "nb/.partial-page/index.html",
            "nb/page/index.html.tmp-write",
            "nb/page/index-couchdb-0123456789abcdef.html",
            "nb/page/assets/image-couchdb-0123456789abcdef.png",
            "nb/_protected.ncsafe",
            ".notecraft/pens.txt",
            ".notecraft/templates/example/index.html",
        ] {
            assert_eq!(managed(path, false, false), Ok(false), "{path}");
        }
        assert_eq!(managed(".notecraft/pens.txt", true, false), Ok(true));
        assert_eq!(managed(".notecraft/templates/example/index.html", false, true), Ok(true));
        for path in ["../nb/index.html", "nb//index.html", "nb/./index.html", "nb/C:/index.md", "nb/CON/index.html", "/nb/index.html"] {
            assert!(managed(path, false, false).is_err(), "{path}");
        }
        let at_limit = format!("{}/{}/index.html", "x".repeat(200), "y".repeat(188));
        assert_eq!(at_limit.len(), 400);
        assert!(managed(&at_limit, false, false).is_err());
    }

    #[test]
    fn protection_is_detected_before_during_and_after_unlock() {
        let temp = TempDir::new("couchdb-protection");
        assert!(!protected(temp.path()));
        for (marker, data) in [("_node.toml", "protected = true"), ("_protected.open", "opening"), ("_protected.ncsafe", "sealed data")] {
            let path = temp.path().join(marker);
            fs::write(&path, data).expect("marker");
            assert!(protected(temp.path()), "{marker}");
            fs::remove_file(path).expect("remove marker");
        }
    }

    #[test]
    fn case_collisions_include_ancestor_folders() {
        assert!(reject_case_collisions(["Notebook/page/index.md", "notebook/_node.toml"]).is_err());
        let temp = TempDir::new("couchdb-case");
        fs::create_dir(temp.path().join("Notebook")).expect("notebook");
        assert!(checked_path(temp.path(), "notebook/page/index.md").is_err());
    }

    #[test]
    fn scan_ignores_asset_folders_that_belong_to_no_page() {
        let temp = TempDir::new("couchdb-page-assets");
        for dir in ["nb/section/assets", "nb/section/page/assets"] {
            fs::create_dir_all(temp.path().join(dir)).expect("fixture assets");
            fs::write(temp.path().join(dir).join("test.png"), b"fixture data").expect("asset");
        }
        fs::write(temp.path().join("nb/section/page/index.md"), "# Page").expect("page");
        let scan = scan(temp.path(), false, false).expect("scan");
        assert_eq!(scan.files, BTreeSet::from(["nb/section/page/index.md".into(), "nb/section/page/assets/test.png".into()]));
    }

    #[test]
    fn scan_refuses_oversized_pages_and_the_full_destination_limit() {
        let temp = TempDir::new("couchdb-limits");
        let notebook = temp.path().join("nb");
        fs::create_dir(&notebook).expect("notebook");
        File::create(notebook.join("index.md")).expect("page").set_len(MAX_PAGE_BYTES as u64 + 1).expect("oversized page");
        assert!(scan(temp.path(), false, false).is_err());
        let root = temp.path().canonicalize().expect("root");
        let remaining = 400 - root.to_string_lossy().trim_start_matches(r"\\?\").chars().count() - 1;
        let path = format!("{}/{}/index.md", "a".repeat(180), "b".repeat(remaining - 190));
        assert!(managed(&path, false, false).expect("relative path is short enough"));
        assert!(checked_path(&root, &path).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn scan_and_pull_refuse_symlink_targets() {
        let temp = TempDir::new("couchdb-links");
        let outside = TempDir::new("couchdb-outside");
        std::os::unix::fs::symlink(outside.path(), temp.path().join("linked")).expect("link");
        assert!(scan(temp.path(), false, false).is_err());
        assert!(checked_path(temp.path(), "linked/page/index.md").is_err());
    }

    #[cfg(windows)]
    #[test]
    fn scan_and_pull_refuse_windows_junctions() {
        let temp = TempDir::new("couchdb-junction");
        let outside = TempDir::new("couchdb-outside");
        let link = temp.path().join("linked");
        let status = std::process::Command::new("cmd.exe")
            .args(["/c", "mklink", "/J"])
            .arg(&link)
            .arg(outside.path())
            .output()
            .expect("create test junction")
            .status;
        assert!(status.success());
        let scan_refused = scan(temp.path(), false, false).is_err();
        let pull_refused = checked_path(temp.path(), "linked/page/index.md").is_err();
        fs::remove_dir(link).expect("remove only the test junction");
        assert!(scan_refused && pull_refused);
    }

    #[test]
    fn actual_unlocked_section_stays_out_of_the_scan() {
        use notecraft_store::{NodeKind, Settings, ops, protect};

        let temp = TempDir::new("couchdb-unlocked");
        let root = temp.path().join("notebooks");
        let settings = Settings::at(temp.path().join("settings.toml"));
        let nb = ops::create_notebook(&root, "Book", None, &settings).expect("notebook");
        let section = ops::create_node(&nb, "Protected", NodeKind::Section, None, &settings).expect("section");
        let page = ops::create_node(&section, "Page", NodeKind::Page, None, &settings).expect("page");
        protect::protect(&section, "Fixture password").expect("seal real section");
        let _key = protect::unlock(&section, "Fixture password").expect("unlock real section");
        assert!(page.join("index.html").is_file(), "the page's plaintext is present on disk");
        let scan = scan(&root, true, true).expect("scan");
        assert_eq!(scan.files, BTreeSet::from(["book/_node.toml".into()]));
        assert_eq!(scan.skipped, BTreeSet::from(["book/protected".into()]));
    }
}
