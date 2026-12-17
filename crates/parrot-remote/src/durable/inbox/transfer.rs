// SPDX-License-Identifier: AGPL-3.0-only
//! Offline transfer under the existing receiver identity. Private directories
//! and the operator's seal receipt must be protected like the inbox itself.
use super::*;
use sha2::{Digest, Sha256};
use std::fs;
use uuid::Uuid;

pub(super) mod history;

const LOCK: &str = ".parrot-inbox.lock";
const RECEIVED: &str = "inbox.received";
const SEAL_PROOF: &str = "inbox.sealed.receipt";
const SEAL_HEADER: &[u8] = b"PINBOX-SEAL1\0";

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
    if exists(&dir.join(RECEIVED))? || exists(&dir.join(history::LEGACY_HISTORY))? {
        return Err(InboxError::Storage(
            "missing inbox state with a retained transfer receipt".into(),
        ));
    }
    for entry in fs::read_dir(dir).map_err(storage)? {
        let name = entry.map_err(storage)?.file_name();
        if name.as_encoded_bytes().starts_with(b"inbox.sealed-") || name == SEAL_PROOF {
            return Err(InboxError::Storage(
                "cannot initialize a sealed inbox directory".into(),
            ));
        }
    }
    Ok(())
}

/// A live snapshot and an old sealed snapshot describe two possible owners.
/// Refuse that ambiguous layout before any handler can publish a new write.
pub(super) fn reject_mixed_source(dir: &Path, allow_seal_proof: bool) -> Result<(), InboxError> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(storage(e)),
    };
    for entry in entries {
        let name = entry.map_err(storage)?.file_name();
        if name.as_encoded_bytes().starts_with(b"inbox.sealed-")
            || (!allow_seal_proof && name == SEAL_PROOF)
        {
            let reason = if exists(&dir.join("inbox.state"))? {
                "inbox has both a live and sealed snapshot"
            } else {
                "missing committed snapshot; this inbox is sealed for transfer"
            };
            return Err(InboxError::Storage(reason.into()));
        }
    }
    Ok(())
}

fn parse_seal_proof(bytes: &[u8]) -> Result<String, InboxError> {
    let receipt = bytes
        .strip_prefix(SEAL_HEADER)
        .ok_or_else(|| InboxError::Storage("invalid inbox seal proof".into()))?;
    let receipt = std::str::from_utf8(receipt)
        .map_err(|_| InboxError::Storage("invalid inbox seal proof".into()))?;
    let (ticket, digest) = receipt
        .split_once(':')
        .ok_or_else(|| InboxError::Storage("invalid inbox seal proof".into()))?;
    if Uuid::parse_str(ticket).is_err()
        || digest.len() != 64
        || !digest
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return Err(InboxError::Storage("invalid inbox seal proof".into()));
    }
    Ok(receipt.to_owned())
}

fn read_seal_proof(dir: &Path, _limits: InboxLimits) -> Result<Option<String>, InboxError> {
    if !exists(&dir.join(SEAL_PROOF))? {
        return Ok(None);
    }
    Ok(Some(parse_seal_proof(&bounded(
        &dir.join(SEAL_PROOF),
        SEAL_HEADER.len() + 101,
    )?)?))
}

fn seal_proof_bytes(receipt: &str) -> Vec<u8> {
    [SEAL_HEADER, receipt.as_bytes()].concat()
}

fn verify_seal_proof(
    dir: &Path,
    ticket: Uuid,
    source: &Path,
    limits: InboxLimits,
) -> Result<String, InboxError> {
    let receipt = read_seal_proof(dir, limits)?
        .ok_or_else(|| InboxError::Storage("missing inbox seal proof".into()))?;
    let expected = fingerprint(ticket, &bounded(source, limits.max_snapshot_bytes)?);
    if receipt != expected {
        return Err(InboxError::Invalid("inbox seal proof mismatch".into()));
    }
    Ok(receipt)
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
    retained_receipt(dir, ticket, installed_receipt, node, path, limits, false)
}

/// Verify an export against the retained snapshot or its durable seal proof.
/// Only a legacy directory lacking both requires an external journal.
pub fn retained_export_receipt(
    dir: &Path,
    ticket: Uuid,
    installed_receipt: &str,
    node: &str,
    path: &str,
    limits: InboxLimits,
) -> Result<Option<String>, InboxError> {
    retained_receipt(dir, ticket, installed_receipt, node, path, limits, true)
}

fn retained_receipt(
    dir: &Path,
    ticket: Uuid,
    installed_receipt: &str,
    node: &str,
    path: &str,
    limits: InboxLimits,
    include_uploaded: bool,
) -> Result<Option<String>, InboxError> {
    limits.validate()?;
    let _owner = sealed_owner(dir)?;
    let proof = read_seal_proof(dir, limits)?;
    if proof.as_deref().is_some_and(|saved| {
        saved
            .split_once(':')
            .is_none_or(|(saved_ticket, _)| saved_ticket != ticket.to_string())
    }) {
        return Err(InboxError::Invalid("different sealed transfer".into()));
    }
    let installation = history::read(dir, Some(installed_receipt), limits)?;
    let sealed = dir.join(format!("inbox.sealed-{ticket}"));
    if !exists(&sealed)? {
        return Ok(if include_uploaded { proof } else { None });
    }
    let _ = verify_seal_proof(dir, ticket, &sealed, limits)?;
    let data = bounded(&sealed, limits.max_snapshot_bytes)?;
    let (body, pending) = snapshot::read(data.as_slice(), limits)
        .map_err(|e| InboxError::Invalid(format!("invalid sealed snapshot: {e}")))?;
    let saved = snapshot::decode_state(&body, limits)?;
    if pending.is_some() || saved.node != node || saved.path != path {
        return Err(InboxError::Invalid(
            "sealed snapshot binding or phase mismatch".into(),
        ));
    }
    installation.verify(&saved)?;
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
    proof: Option<String>,
    limits: InboxLimits,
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
        let proof = read_seal_proof(dir, limits)?;
        if proof.as_ref().is_some_and(|saved| {
            saved
                .split_once(':')
                .is_none_or(|(saved_ticket, _)| saved_ticket != ticket.to_string())
        }) {
            return Err(InboxError::Invalid("different interrupted seal".into()));
        }
        let (store, pending) = Store::open_for_seal(dir.into(), node.into(), path.into(), limits)?;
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
        let _ = proof;
        store.owner
    } else {
        let owner = sealed_owner(dir)?;
        if !exists(&sealed)? {
            return Err(InboxError::Invalid("no matching sealed source".into()));
        }
        verify_seal_proof(dir, ticket, &sealed, limits)?;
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
        history::validate(dir, &saved, limits, false)?;
    }
    let receipt = fingerprint(ticket, &bounded(source, limits.max_snapshot_bytes)?);
    let proof = read_seal_proof(dir, limits)?;
    if proof.as_deref().is_some_and(|saved| saved != receipt) {
        return Err(InboxError::Invalid("inbox seal proof mismatch".into()));
    }
    Ok(InboxSeal {
        _owner: owner,
        main,
        sealed,
        needs_rename,
        receipt,
        proof,
        limits,
    })
}

impl InboxSeal {
    /// Make the source seal durable and return its snapshot and receipt.
    pub fn finish(self) -> Result<(PathBuf, String), InboxError> {
        if self.needs_rename {
            if self.proof.is_none() {
                create(
                    &self
                        .main
                        .parent()
                        .expect("snapshot in inbox directory")
                        .join(SEAL_PROOF),
                    &seal_proof_bytes(&self.receipt),
                )?;
            }
            fs::rename(&self.main, &self.sealed).map_err(storage)?;
        } else {
            verify_seal_proof(
                self.sealed.parent().expect("snapshot in inbox directory"),
                Uuid::parse_str(self.receipt.split_once(':').unwrap().0).unwrap(),
                &self.sealed,
                self.limits,
            )?;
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
    reject_mixed_source(dir, false)?;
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
    let installation = history::read(dir, Some(receipt), limits)?;
    if installation.revision != saved.revision {
        return Err(InboxError::Invalid(
            "staged inbox receipt or revision mismatch".into(),
        ));
    }
    installation.verify(&saved)?;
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
    reject_mixed_source(dir, false)?;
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
    let installation =
        history::read_with_source(dir, Some(receipt), limits, Some(&transfer.bytes))?;
    let revision = installation.revision;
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
    installation.verify(&saved)?;
    let store = Store {
        directory: dir.into(),
        saved,
        limits,
        owner: transfer.owner,
    };
    if let Some(pending) = pending {
        store.prepare_pending(&pending.message)?;
    }
    installation.persist(dir)?;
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
    verify_watermarks(&original, current)?;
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

fn verify_watermarks(original: &Saved, current: &Saved) -> Result<(), InboxError> {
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
    let main = dir.join("inbox.state");
    let staging = tempfile::tempdir_in(dir).map_err(storage)?;
    let staged = staging.path().join("inbox.state");
    create(&staged, &transfer.bytes)?;
    let revision = schema.migrate_existing(staging.path(), node, path, limits)?;
    history::install(transfer, revision, limits)?;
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
