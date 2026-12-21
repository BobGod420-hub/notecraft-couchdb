use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use notecraft_mcp::{Backend, Headless};
use notecraft_store::Settings;
use notecraft_store::testing::TempDir;
use serde_json::{Value, json};

const ACTIONS: [&str; 5] = ["sync.status", "sync.push", "sync.pull", "sync.run", "sync.conflicts.list"];

fn cli(home: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_notecraft-cli"))
        .env("NOTECRAFT_SETTINGS", home.join("settings.toml"))
        .env_remove("NOTECRAFT_COUCHDB_PASSWORD")
        .arg("--notebooks")
        .arg(home.join("notebooks"))
        .args(args)
        .output()
        .expect("start notecraft-cli")
}

fn profile(home: &Path) {
    fs::create_dir(home.join("notebooks")).expect("notebook root");
    fs::write(home.join("couchdb.toml"), "[profiles.office]\nurl = \"https://example.invalid\"\ndatabase = \"notes\"\nusername = \"alice\"\n")
        .expect("profile");
}

#[test]
fn registers_every_sync_command() {
    let temp = TempDir::new("couchdb-registry");
    let output = cli(temp.path(), &["commands"]);
    assert!(output.status.success());
    let commands = String::from_utf8_lossy(&output.stdout);
    for action in ACTIONS {
        assert!(commands.lines().any(|line| line == action), "missing {action}");
    }
}

#[test]
fn all_commands_validate_profile_before_starting_a_transfer() {
    let temp = TempDir::new("couchdb-params");
    profile(temp.path());
    for action in ACTIONS {
        for (parameters, expected) in [
            (&[][..], "profile is required"),
            (&["profile=../office"][..], "invalid CouchDB profile name"),
            (&["profile=missing"][..], "unknown CouchDB profile"),
            (&["profile=office", "password=secret-example"][..], "unexpected parameter"),
        ] {
            let mut command = vec!["run", action];
            command.extend_from_slice(parameters);
            let output = cli(temp.path(), &command);
            assert!(!output.status.success(), "{command:?}");
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(stderr.contains(expected), "{action}: {stderr}");
            assert!(!stderr.contains("secret-example"), "{action}: credential in output");
        }
    }
}

#[test]
fn status_and_conflicts_are_available_without_a_connection_or_password() {
    let temp = TempDir::new("couchdb-status");
    profile(temp.path());
    for action in ["sync.status", "sync.conflicts.list"] {
        let output = cli(temp.path(), &["run", action, "profile=office"]);
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        let value: Value = serde_json::from_slice(&output.stdout).expect("JSON output");
        assert_eq!(value["profile"], "office");
        if action == "sync.status" {
            assert_eq!(value["tracked_files"], 0);
        } else {
            assert_eq!(value["conflicts"], serde_json::json!([]));
        }
    }
}

#[test]
fn headless_mcp_gets_the_same_structured_status() {
    let temp = TempDir::new("couchdb-mcp");
    profile(temp.path());
    let root = temp.path().join("notebooks");
    let mut backend = Headless::open(&root, Settings::at(temp.path().join("settings.toml"))).expect("open fixture");
    let result = backend.call("engine.execute", &json!({"command": "sync.status", "params": {"profile": "office"}})).expect("sync status");
    assert_eq!(result["profile"], "office");
    assert_eq!(result["tracked_files"], 0);
}

#[test]
fn headless_automation_cannot_edit_the_couchdb_destination() {
    let temp = TempDir::new("couchdb-profile-authority");
    profile(temp.path());
    let config = temp.path().join("couchdb.toml");
    let before = fs::read(&config).expect("original config");
    let output =
        cli(temp.path(), &["run", "sync.profile.save", "profile=office", "url=https://other.example.invalid", "database=notes", "username=alice"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("local NoteCraft settings"));
    assert_eq!(fs::read(config).expect("same config"), before);
}
