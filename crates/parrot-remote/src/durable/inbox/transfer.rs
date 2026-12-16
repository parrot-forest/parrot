// SPDX-License-Identifier: AGPL-3.0-only
//! Offline transfer under the existing receiver identity. Private directories
//! and the operator's seal receipt must be protected like the inbox itself.
use super::*;
use sha2::{Digest, Sha256};
use std::fs;
use uuid::Uuid;

const LOCK: &str = ".parrot-inbox.lock";
const RECEIVED: &str = "inbox.received";

fn exists(path: &Path) -> Result<bool, InboxError> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(storage(e)),
    }
}

fn bounded(path: &Path, limit: usize) -> Result<Vec<u8>, InboxError> {
    let file = open_regular(path, OpenKind::Read).map_err(InboxError::Storage)?;
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(storage)?;
    if bytes.len() > limit {
        return Err(InboxError::Capacity);
    }
    Ok(bytes)
}

fn sync(directory: &Path) -> Result<(), InboxError> {
    sync_dir(directory).map_err(InboxError::Storage)
}

fn create(path: &Path, bytes: &[u8]) -> Result<(), InboxError> {
    let parent = path
        .parent()
        .ok_or_else(|| InboxError::Invalid("missing parent".into()))?;
    let mut tmp = tempfile::NamedTempFile::new_in(parent).map_err(storage)?;
    tmp.write_all(bytes).map_err(storage)?;
    tmp.as_file().sync_all().map_err(storage)?;
    tmp.persist_noclobber(path).map_err(|e| storage(e.error))?;
    sync(parent)
}

fn existing_owner(dir: &Path) -> Result<WalOwner, InboxError> {
    // Do not initialize a new receiver when a transfer argument names the wrong directory.
    if !exists(&dir.join(LOCK))? {
        return Err(InboxError::Invalid("missing inbox owner".into()));
    }
    inbox_owner(dir, &dir.join("inbox.state"))
}

fn marker(id: Uuid) -> String {
    format!("PINBOX-RECEIVE1:{id}")
}

// A partial restore can lose the owner marker while retaining proof of an
// earlier handoff. Never create a second receiver from such a directory.
pub(super) fn require_no_transfer_history(dir: &Path) -> Result<(), InboxError> {
    if exists(&dir.join(RECEIVED))? {
        return Err(InboxError::Storage(
            "missing inbox state with a retained transfer receipt".into(),
        ));
    }
    for entry in fs::read_dir(dir).map_err(storage)? {
        let name = entry.map_err(storage)?.file_name();
        if name.as_encoded_bytes().starts_with(b"inbox.sealed-") {
            return Err(InboxError::Storage(
                "cannot initialize a sealed inbox directory".into(),
            ));
        }
    }
    Ok(())
}

/// Prepare an existing private, unused directory. The lock marker keeps old
/// and new runtimes from initializing an empty business state during transfer.
pub fn prepare(directory: &Path) -> Result<Uuid, InboxError> {
    let dir = directory.canonicalize().map_err(storage)?;
    let lock = dir.join(LOCK);
    if !exists(&lock)? {
        if exists(&dir.join("inbox.state"))? || exists(&dir.join("inbox.next"))? {
            return Err(InboxError::Invalid(
                "destination already contains inbox state".into(),
            ));
        }
        require_no_transfer_history(&dir)?;
        create(&lock, marker(Uuid::new_v4()).as_bytes())?;
    }
    let _owner = existing_owner(&dir)?;
    let data = bounded(&lock, 64)?;
    let id = std::str::from_utf8(&data)
        .ok()
        .and_then(|s| s.strip_prefix("PINBOX-RECEIVE1:"))
        .and_then(|s| Uuid::parse_str(s).ok())
        .ok_or_else(|| InboxError::Invalid("destination is not prepared for transfer".into()))?;
    sync(&dir)?;
    if let Some(parent) = dir.parent() {
        sync(parent)?;
    }
    Ok(id)
}

fn fingerprint(ticket: Uuid, data: &[u8]) -> String {
    let mut hash = Sha256::new();
    hash.update(b"parrot-inbox-handoff-v1");
    hash.update(ticket.as_bytes());
    hash.update(data);
    format!("{ticket}:{:x}", hash.finalize())
}

fn installed_revision(dir: &Path, receipt: &str) -> Result<u64, InboxError> {
    let record = bounded(&dir.join(RECEIVED), 160)?;
    std::str::from_utf8(&record)
        .ok()
        .and_then(|s| s.split_once(' '))
        .and_then(|(r, v)| (r == receipt).then(|| v.parse::<u64>().ok()).flatten())
        .ok_or_else(|| InboxError::Invalid("destination contains a different transfer".into()))
}

fn sealed_owner(dir: &Path) -> Result<WalOwner, InboxError> {
    if !fs::symlink_metadata(dir).map_err(storage)?.is_dir() {
        return Err(InboxError::Invalid("invalid sealed inbox directory".into()));
    }
    let owner = existing_owner(dir)?;
    if owner.file.metadata().map_err(storage)?.len() != 0
        || exists(&dir.join("inbox.state"))?
        || exists(&dir.join("inbox.next"))?
    {
        return Err(InboxError::Invalid("source inbox is not sealed".into()));
    }
    Ok(owner)
}

/// Inspect a previously installed group member after its next handoff.
/// Bind the directory to its original installation even after upload.
/// `None` means the export is unavailable locally, for example after upload.
/// Only a trusted external journal can supply the receipt in that case.
pub fn retained_seal_receipt(
    dir: &Path,
    ticket: Uuid,
    installed_receipt: &str,
    node: &str,
    path: &str,
    limits: InboxLimits,
) -> Result<Option<String>, InboxError> {
    limits.validate()?;
    let _owner = sealed_owner(dir)?;
    let revision = installed_revision(dir, installed_receipt)?;
    let sealed = dir.join(format!("inbox.sealed-{ticket}"));
    if !exists(&sealed)? {
        return Ok(None);
    }
    let data = bounded(&sealed, limits.max_snapshot_bytes)?;
    let (body, pending) = snapshot::read(data.as_slice(), limits)
        .map_err(|e| InboxError::Invalid(format!("invalid sealed snapshot: {e}")))?;
    let saved = snapshot::decode_state(&body, limits)?;
    if pending.is_some() || saved.node != node || saved.path != path || saved.revision < revision {
        return Err(InboxError::Invalid(
            "sealed snapshot binding or phase mismatch".into(),
        ));
    }
    Ok(Some(fingerprint(ticket, &data)))
}

/// Fence an idle source before returning a receipt. Copy the returned file
/// to the recipient after success. Retrying with the same ticket recovers a
/// rename whose directory sync or acknowledgement was interrupted.
pub fn seal(
    dir: &Path,
    ticket: Uuid,
    node: &str,
    path: &str,
    limits: InboxLimits,
) -> Result<(PathBuf, String), InboxError> {
    lock_for_seal(dir, ticket, node, path, limits)?.finish()
}

/// An idle source reserved for an offline handoff. Dropping this guard before
/// finishing leaves the committed snapshot in place.
pub struct InboxSeal {
    _owner: WalOwner,
    main: PathBuf,
    sealed: PathBuf,
    needs_rename: bool,
    receipt: String,
}

/// Reserve and validate a member without sealing it. Group coordinators can
/// acquire every member first, then close public access before sealing any.
pub fn lock_for_seal(
    dir: &Path,
    ticket: Uuid,
    node: &str,
    path: &str,
    limits: InboxLimits,
) -> Result<InboxSeal, InboxError> {
    limits.validate()?;
    let main = dir.join("inbox.state");
    let sealed = dir.join(format!("inbox.sealed-{ticket}"));
    let needs_rename = exists(&main)?;
    let owner = if needs_rename {
        let (store, pending) = Store::open(dir.into(), node.into(), path.into(), None, limits)?;
        if pending.is_some() {
            return Err(InboxError::Invalid(
                "settle the admitted message before transfer".into(),
            ));
        }
        if exists(&sealed)? {
            return Err(InboxError::Invalid(
                "seal already exists for this ticket".into(),
            ));
        }
        store.owner
    } else {
        let owner = sealed_owner(dir)?;
        if !exists(&sealed)? {
            return Err(InboxError::Invalid("no matching sealed source".into()));
        }
        owner
    };
    let source = if needs_rename { &main } else { &sealed };
    if !needs_rename {
        let file = open_regular(source, OpenKind::Read).map_err(InboxError::Storage)?;
        let (body, pending) = snapshot::read(file, limits)?;
        let saved = snapshot::decode_state(&body, limits)?;
        if pending.is_some() || saved.node != node || saved.path != path {
            return Err(InboxError::Invalid(
                "sealed receiver binding or phase mismatch".into(),
            ));
        }
    }
    let receipt = fingerprint(ticket, &bounded(source, limits.max_snapshot_bytes)?);
    Ok(InboxSeal {
        _owner: owner,
        main,
        sealed,
        needs_rename,
        receipt,
    })
}

impl InboxSeal {
    /// Make the source seal durable and return its snapshot and receipt.
    pub fn finish(self) -> Result<(PathBuf, String), InboxError> {
        if self.needs_rename {
            fs::rename(&self.main, &self.sealed).map_err(storage)?;
        }
        sync(self.sealed.parent().expect("snapshot in inbox directory"))?;
        Ok((self.sealed, self.receipt))
    }
}

/// Keep a checked, unpublished member idle until the group publication switch.
#[must_use]
pub struct StagedInbox {
    _owner: WalOwner,
    digest: [u8; 32],
}

impl StagedInbox {
    /// Digest of the validated, post-conversion committed snapshot body.
    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }
}

/// Verify a private, installed transfer without opening a fresh business
/// receiver or requiring the uploaded source snapshot to still exist.
pub fn lock_staged(
    dir: &Path,
    receipt: &str,
    node: &str,
    path: &str,
    schema: InboxStateMigration,
    limits: InboxLimits,
) -> Result<StagedInbox, InboxError> {
    limits.validate()?;
    if !fs::symlink_metadata(dir).map_err(storage)?.is_dir() {
        return Err(InboxError::Invalid("invalid staged inbox directory".into()));
    }
    let owner = existing_owner(dir)?;
    checked_member(owner, dir, receipt, node, path, schema, limits)
}

fn checked_member(
    owner: WalOwner,
    dir: &Path,
    receipt: &str,
    node: &str,
    path: &str,
    schema: InboxStateMigration,
    limits: InboxLimits,
) -> Result<StagedInbox, InboxError> {
    if owner.file.metadata().map_err(storage)?.len() != 0 {
        return Err(InboxError::Invalid("unfinished inbox transfer".into()));
    }
    let file =
        open_regular(&dir.join("inbox.state"), OpenKind::Read).map_err(InboxError::Storage)?;
    let (body, pending) = snapshot::read(file, limits)?;
    let saved = snapshot::decode_state(&body, limits)?;
    if pending.is_some() || saved.node != node || saved.path != path {
        return Err(InboxError::Invalid(
            "staged inbox binding or phase mismatch".into(),
        ));
    }
    let expected = format!("{receipt} {}", saved.revision);
    if bounded(&dir.join(RECEIVED), 160)? != expected.as_bytes() {
        return Err(InboxError::Invalid(
            "staged inbox receipt or revision mismatch".into(),
        ));
    }
    validate_received(schema, &saved.state)?;
    Ok(StagedInbox {
        _owner: owner,
        digest: Sha256::digest(&body).into(),
    })
}

fn validate_received(schema: InboxStateMigration, state: &[u8]) -> Result<(), InboxError> {
    match std::panic::catch_unwind(|| (schema.validate)(state)) {
        Ok(result) => result.map_err(InboxError::Invalid),
        Err(payload) => {
            drop_catching(payload);
            Err(InboxError::Panicked)
        }
    }
}

struct Incoming<'a> {
    dir: &'a Path,
    receipt: &'a str,
    owner: WalOwner,
    bytes: Vec<u8>,
    installed: bool,
}

fn incoming<'a>(
    dir: &'a Path,
    input: &Path,
    receipt: &'a str,
    limits: InboxLimits,
) -> Result<Incoming<'a>, InboxError> {
    limits.validate()?;
    let ticket = receipt
        .split_once(':')
        .and_then(|(t, _)| Uuid::parse_str(t).ok())
        .ok_or_else(|| InboxError::Invalid("invalid transfer receipt".into()))?;
    let bytes = bounded(input, limits.max_snapshot_bytes)?;
    if fingerprint(ticket, &bytes) != receipt {
        return Err(InboxError::Invalid("transfer digest mismatch".into()));
    }
    let owner = existing_owner(dir)?;
    let lock = bounded(&dir.join(LOCK), 64)?;
    let installed = lock.is_empty();
    if installed {
        if !exists(&dir.join("inbox.state"))? || !exists(&dir.join(RECEIVED))? {
            return Err(InboxError::Invalid(
                "destination is not awaiting this transfer".into(),
            ));
        }
    } else if lock != marker(ticket).as_bytes() {
        return Err(InboxError::Invalid(
            "transfer ticket does not match destination".into(),
        ));
    }
    Ok(Incoming {
        dir,
        receipt,
        owner,
        bytes,
        installed,
    })
}

/// Install or recheck a member of an unpublished group. Even with an empty
/// member lock, its exact post-conversion bytes must still match the upload.
/// Hold the returned guard until the group decision is durable.
pub fn receive_staged(
    dir: &Path,
    input: &Path,
    receipt: &str,
    node: &str,
    path: &str,
    schema: InboxStateMigration,
    limits: InboxLimits,
) -> Result<(u64, StagedInbox), InboxError> {
    if !fs::symlink_metadata(dir).map_err(storage)?.is_dir() {
        return Err(InboxError::Invalid("invalid staged inbox directory".into()));
    }
    let transfer = incoming(dir, input, receipt, limits)?;
    let revision = install(&transfer, node, path, schema, limits)?;
    let guard = checked_member(transfer.owner, dir, receipt, node, path, schema, limits)?;
    Ok((revision, guard))
}

/// Install a sealed snapshot into its prepared directory. A retry can observe
/// later commits, but every original watermark must still be accounted for.
/// At the original revision the converted business state must also match.
/// For a private group member, use [`receive_staged`] instead.
pub fn receive(
    dir: &Path,
    input: &Path,
    receipt: &str,
    node: &str,
    path: &str,
    schema: InboxStateMigration,
    limits: InboxLimits,
) -> Result<u64, InboxError> {
    let transfer = incoming(dir, input, receipt, limits)?;
    if !transfer.installed {
        return install(&transfer, node, path, schema, limits);
    }
    let main = dir.join("inbox.state");
    let revision = installed_revision(dir, receipt)?;
    let (body, pending) = snapshot::read(
        open_regular(&main, OpenKind::Read).map_err(InboxError::Storage)?,
        limits,
    )?;
    let saved = snapshot::decode_state(&body, limits)?;
    if saved.node != node || saved.path != path || saved.revision < revision {
        return Err(InboxError::Invalid(
            "received snapshot binding or revision mismatch".into(),
        ));
    }
    validate_received(schema, &saved.state)?;
    verify_history(&transfer.bytes, revision, &saved, schema, limits)?;
    let store = Store {
        directory: dir.into(),
        saved,
        limits,
        owner: transfer.owner,
    };
    if let Some(pending) = pending {
        store.prepare_pending(&pending.message)?;
    }
    store.owner.file.sync_all().map_err(storage)?;
    sync(dir)?;
    Ok(revision)
}

fn verify_history(
    sealed: &[u8],
    revision: u64,
    current: &Saved,
    schema: InboxStateMigration,
    limits: InboxLimits,
) -> Result<(), InboxError> {
    let (body, pending) = snapshot::read(sealed, limits)?;
    let original = snapshot::decode_state(&body, limits)?;
    if pending.is_some()
        || original.node != current.node
        || original.path != current.path
        || original.revision != revision
    {
        return Err(InboxError::Invalid(
            "installed revision or binding differs from seal".into(),
        ));
    }
    // New work can advance an active stream or retire it. A retired stream's
    // final sequence can never advance, disappear or become active again.
    for (key, through) in &original.streams {
        let now = current
            .streams
            .get(key)
            .or_else(|| current.retired.get(key));
        if !now.is_some_and(|seq| seq >= through) {
            return Err(InboxError::Invalid(
                "received stream history regressed".into(),
            ));
        }
    }
    for (key, through) in original.retired.iter() {
        if current.retired.get(key) != Some(through) {
            return Err(InboxError::Invalid(
                "received retirement history changed".into(),
            ));
        }
    }
    if current.revision == revision {
        let converted = std::panic::catch_unwind(|| schema.upgrade(&original.state, false, limits))
            .map_err(|payload| {
                drop_catching(payload);
                InboxError::Panicked
            })??;
        if converted.as_ref().unwrap_or(&original.state) != &current.state {
            return Err(InboxError::Invalid(
                "received business state differs from seal".into(),
            ));
        }
    }
    Ok(())
}

fn install(
    transfer: &Incoming<'_>,
    node: &str,
    path: &str,
    schema: InboxStateMigration,
    limits: InboxLimits,
) -> Result<u64, InboxError> {
    let dir = transfer.dir;
    let receipt = transfer.receipt;
    let main = dir.join("inbox.state");
    let received = dir.join(RECEIVED);
    let staging = tempfile::tempdir_in(dir).map_err(storage)?;
    let staged = staging.path().join("inbox.state");
    create(&staged, &transfer.bytes)?;
    let revision = schema.migrate_existing(staging.path(), node, path, limits)?;
    let record = format!("{receipt} {revision}");
    if transfer.installed || exists(&received)? {
        if bounded(&received, 160)? != record.as_bytes() {
            return Err(InboxError::Invalid("different pending transfer".into()));
        }
    } else {
        if exists(&main)? {
            return Err(InboxError::Invalid(
                "destination already contains a snapshot".into(),
            ));
        }
        create(&received, record.as_bytes())?;
    }
    if transfer.installed || exists(&main)? {
        if bounded(&main, limits.max_snapshot_bytes)?
            != bounded(&staged, limits.max_snapshot_bytes)?
        {
            return Err(InboxError::Invalid(
                "pending transfer snapshot mismatch".into(),
            ));
        }
    } else {
        fs::rename(staged, &main).map_err(storage)?;
    }
    sync(dir)?;
    // Old executables recognize an empty lock as committed. Publish it last.
    if !transfer.installed {
        transfer.owner.file.set_len(0).map_err(storage)?;
    }
    transfer.owner.file.sync_all().map_err(storage)?;
    Ok(revision)
}
