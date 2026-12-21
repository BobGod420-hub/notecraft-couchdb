# CouchDB sync

CouchDB sync is an opt-in feature for Windows, Linux and macOS. It syncs the
files within one notebooks root with a dedicated Apache CouchDB 3.x database.
Use the same database for each device that shares those notebooks.

## Set up a profile

In the desktop app, open **File > Options > CouchDB**. Select a saved
profile or choose **New profile**, then enter the server URL, database
and username. Save the profile, then enter the password and choose
**Save password** to put it in your system credential store. **Test
connection** checks access to the database. **Sync now** reconciles the
selected notebooks root in the background. The settings page uses the
same profiles as the CLI.

### Set up a headless client

1. Build the client with `cargo build -p notecraft-cli --features couchdb`
   or the desktop app with `cargo build -p notecraft --features couchdb`.
2. Create an empty, dedicated database using CouchDB's administration tools.
   Give the syncing user read and write access to this database. When
   connecting over the network, use the HTTPS URL of the server or reverse
   proxy. Plain HTTP is supported for a loopback server.
3. Create `couchdb.toml` beside the active NoteCraft `settings.toml`. Normally
   this is `local/` in a development checkout, `%APPDATA%/NoteCraft/` on
   Windows, or `$XDG_CONFIG_HOME/notecraft/` (falling back to
   `$HOME/.config/notecraft/`) on Linux and macOS. If `NOTECRAFT_SETTINGS` is
   set, use the parent directory of that path.

```toml
[profiles.office]
url = "https://notes.example.org/couchdb"
database = "office-notes"
username = "alice"
chunk_bytes = 4194304
sync_pens = false
sync_templates = false
live_sync = false
```

`url`, `database` and `username` are required. The URL is the server base
URL, including a reverse proxy path if needed. Supply credentials separately.
Profile names are display labels of 1 to 63 characters. Spaces are allowed.
Leading and trailing spaces are trimmed.
Database names start with a lowercase ASCII letter and contain lowercase
letters, digits, underscores or hyphens. The chunk size is optional, defaults
to 4 MiB and accepts 65536 through 16777216 bytes. Allow room above the chosen
size in the proxy's request limit for the multipart headers and metadata.
Both opt-ins default to false. Unknown fields cause a profile error.

Store the password in the signed-in user's OS credential store. Use the
service `NoteCraft CouchDB office` and the account `alice` for the example.

- Windows Credential Manager uses a Generic Credential with Internet or
  network address `alice.NoteCraft CouchDB office` and username `alice`.
- macOS Keychain Access uses a generic password item named
  `NoteCraft CouchDB office` with account `alice`.
- Linux Secret Service uses attributes `service=NoteCraft CouchDB office`
  and `username=alice`. With libsecret tools installed, run
  `secret-tool store --label='NoteCraft CouchDB office' service 'NoteCraft CouchDB office' username alice`
  and enter the password at the prompt.

For CI and headless use, provide `NOTECRAFT_COUCHDB_PASSWORD` through the
process environment. This overrides the OS credential for the selected
profile. Keep it out of command arguments and profile files, and use your
CI system's secret store to populate the environment.

## Run sync

```text
notecraft-cli --notebooks /path/to/notebooks run sync.status profile=office
notecraft-cli --notebooks /path/to/notebooks run sync.run profile=office
notecraft-cli --notebooks /path/to/notebooks run sync.conflicts.list profile=office
```

Use the same root when you run later commands. These command IDs are also
available through headless MCP and the authenticated desktop control channel.
`sync.push` sends local changes and tracked deletions. `sync.pull` applies
remote changes and tracked deletions. `sync.run` reconciles both. Status
and conflict listing read local state and can run offline. Remote transfers
run in response to an explicit command.

## Live sync

A profile with `live_sync = true` keeps syncing while the desktop app is
open. Turn it on with the **Live sync** switch in the profile form, or set
the field in `couchdb.toml`. Live sync starts when the app starts and when
the profile is saved with the switch on. It stops when the switch is saved
off and when the app closes.

**Sync now** waits in the background for the app's live workers to finish
their current step, runs the requested sync, and restarts the live workers.
The progress bar under **Sync now** shows the wait, discovery, files checked,
and checkpoint saving. It counts files checked, including files that are
already up to date.

The worker longpolls the CouchDB changes feed and watches the notebooks
folder for edits. Either signal runs the same reconcile as **Sync now**, so
checkpoints, deletions, and conflict copies behave the same way. Local edits
wait until the folder has been quiet for half a second, so a burst of saves
syncs once. A remote edit appears without a manual sync. A deletion travels
as a tombstone and is not resurrected by a device that still holds the file:
the stale copy is deleted, or kept as a conflict copy when that device also
edited it. Failures retry with growing delays and show in the profile form.
The durable checkpoint survives restarts, so changes made while the app was
closed converge on the next start.

When both sides edit a tracked file, pull and reconcile keep the remote
winner at the original path and save the local edit as a sibling such as
`index-couchdb-0123456789abcdef.md`. A delete paired with an edit preserves
the edited bytes and records the conflict. Push reports a pending conflict
if it needs a pull to preserve both versions. If the server changes the
revision during a push, the result lists that path under `transfers.retry`.
Run `sync.run` again to reconcile against the newer revision. Losing active
CouchDB leaves are retrieved by revision and copied alongside the winning
file. `notecraft-cli check NOTEBOOK` reports page and asset conflict copies.

The desktop file watcher handles external page changes after the current save
or ink stroke finishes. If new disk content conflicts with unsaved edits, use
the window's Keep a Copy or Reload action to resolve the conflict. After a
page is deleted, Keep a Copy can recover the editor's text and live ink in
the original container if that container still exists.

## Files and checkpoints

Sync manages `_node.toml`, `index.html`, `index.md`, and page `assets/` files
within the configured root. The optional switches include that root's
`.notecraft/pens.txt` and supported files in `.notecraft/templates/`,
respectively. History, recycle bins, temporary files, generated conflict
copies and standalone `ink.svg` drawings are outside the v1 file set.
Notebook folders opened from other locations are outside the configured root.

Sync skips protected sections and their descendants, including when a section
is unlocked. It checks `protected = true` in `_node.toml`, the sealed
`_protected.ncsafe` file, and the `_protected.open` transition marker. If a
section was synced before password protection was applied, existing revisions
and backups on the server may still hold those earlier bytes. Treat the
database and its backups as containing private notebook data.

Sync checks portable names and absolute destination paths, and refuses links,
junctions, case collisions and paths at or above 400 characters. It enforces
the store's 50 MiB page and 512 MiB attachment limits. Paths use their UTF-8
spelling. Matching NFC and NFD spellings across filesystems is an open v1 gap.

Each ordinary file is one versioned document with a native attachment.
The SHA-256 of its root-relative path gives it a stable document ID.
Larger files use content-addressed chunk attachments. The manifest is
published after the chunks are available. Orphan chunk garbage collection
is deferred beyond v1.
Deletions use a manifest revision with the same path and no live attachment.

The local `couchdb-state/` directory beside the settings file holds the
checkpoint and conflict history, scoped to the root and database. Sync
verifies downloaded length and SHA-256 before replacing a file. If a pull
is interrupted, run it again to replay work from the last durable checkpoint.
Each file is replaced atomically. Several files making up a notebook change
can become visible at different times.

## Run the real-server test

On a dedicated test CouchDB, set `NOTECRAFT_TEST_COUCHDB_URL` to the server
base URL, `NOTECRAFT_TEST_COUCHDB_USER` to a user that can create and delete
databases, and `NOTECRAFT_COUCHDB_PASSWORD` to that user's password. Run
`cargo test -p notecraft-sync-couchdb --features couchdb -- --nocapture`.
The round-trip test creates and removes its own `notecraft-test-...`
database. It reports a skip when the URL is unset.
