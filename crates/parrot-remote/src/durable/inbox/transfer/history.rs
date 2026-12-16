// SPDX-License-Identifier: AGPL-3.0-only
//! A single durable installation record binds the receipt to the imported
//! stream history. A business schema may change without advancing a stream.
use super::*;

const HEADER: &[u8] = b"PINBOX-RECEIVED2\0";
const HASH: usize = 32;
// Canonical ticket UUID, colon, and lowercase SHA-256.
const RECEIPT: usize = 36 + 1 + 64;

fn corrupt() -> InboxError {
    InboxError::Storage("invalid inbox installation history".into())
}

fn receipt(bytes: &[u8]) -> Result<&str, InboxError> {
    let text = std::str::from_utf8(bytes).map_err(|_| corrupt())?;
    let (ticket, hash) = text.split_once(':').ok_or_else(corrupt)?;
    if Uuid::parse_str(ticket).map_err(|_| corrupt())?.to_string() != ticket
        || hash.len() != 64
        || !hash
            .bytes()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
    {
        return Err(corrupt());
    }
    Ok(text)
}

pub(super) struct Installation {
    pub(super) revision: u64,
    original: Option<Saved>,
}

impl Installation {
    pub(super) fn verify(&self, saved: &Saved) -> Result<(), InboxError> {
        if self.revision > saved.revision {
            return Err(InboxError::Storage(
                "snapshot predates inbox installation".into(),
            ));
        }
        if let Some(original) = &self.original {
            if original.node != saved.node || original.path != saved.path {
                return Err(corrupt());
            }
            verify_watermarks(original, saved).map_err(|_| corrupt())?;
        }
        Ok(())
    }
}

pub(super) fn read(
    dir: &Path,
    expected: Option<&str>,
    limits: InboxLimits,
) -> Result<Installation, InboxError> {
    let bytes = bounded(
        &dir.join(RECEIVED),
        HEADER.len() + HASH + RECEIPT + limits.max_snapshot_bytes,
    )?;
    let (actual, installation) = if let Some(data) = bytes.strip_prefix(HEADER) {
        let (checksum, contents) = data.split_at_checked(HASH).ok_or_else(corrupt)?;
        if checksum != Sha256::digest(contents).as_slice() {
            return Err(corrupt());
        }
        let (id, body) = contents.split_at_checked(RECEIPT).ok_or_else(corrupt)?;
        // Imported active streams can now be split across both maps. A
        // reduced limit can fit both current maps but not their original union.
        let original = snapshot::decode_state(
            body,
            InboxLimits {
                max_streams: limits.max_streams.saturating_mul(2),
                max_stream_bytes: limits.max_stream_bytes.saturating_mul(2),
                ..limits
            },
        )?;
        if !original.state.is_empty() {
            return Err(corrupt());
        }
        (
            receipt(id)?,
            Installation {
                revision: original.revision,
                original: Some(original),
            },
        )
    } else {
        // Old installations only attest to the minimum revision.
        let text = std::str::from_utf8(&bytes).map_err(|_| corrupt())?;
        let (id, number) = text.split_once(' ').ok_or_else(corrupt)?;
        let revision = number.parse::<u64>().map_err(|_| corrupt())?;
        if revision.to_string() != number {
            return Err(corrupt());
        }
        (
            receipt(id.as_bytes())?,
            Installation {
                revision,
                original: None,
            },
        )
    };
    if expected.is_some_and(|id| id != actual) {
        return Err(InboxError::Invalid(
            "destination contains a different transfer".into(),
        ));
    }
    Ok(installation)
}

pub(in crate::durable::inbox) fn validate(
    dir: &Path,
    saved: &Saved,
    limits: InboxLimits,
) -> Result<(), InboxError> {
    if exists(&dir.join(RECEIVED))? {
        read(dir, None, limits)?.verify(saved)?;
    }
    Ok(())
}

// Recreate the expected bytes on every private retry. The record is published
// atomically before the snapshot. Never replace an existing receipt on retry.
pub(super) fn install(
    transfer: &Incoming<'_>,
    revision: u64,
    limits: InboxLimits,
) -> Result<(), InboxError> {
    let file = transfer.dir.join(RECEIVED);
    let (body, pending) = snapshot::read(transfer.bytes.as_slice(), limits)?;
    let mut saved = snapshot::decode_state(&body, limits)?;
    if pending.is_some() || saved.revision != revision {
        return Err(corrupt());
    }
    saved.state = Bytes::new();
    let projection = snapshot::encode_state(&saved, limits)?;
    let mut bytes = Vec::with_capacity(HEADER.len() + HASH + RECEIPT + projection.len());
    bytes.extend_from_slice(HEADER);
    bytes.extend_from_slice(&[0; HASH]);
    bytes.extend_from_slice(transfer.receipt.as_bytes());
    bytes.extend_from_slice(&projection);
    let (prefix, content) = bytes.split_at_mut(HEADER.len() + HASH);
    prefix[HEADER.len()..].copy_from_slice(&Sha256::digest(content));

    if transfer.installed || exists(&file)? {
        let existing = bounded(&file, bytes.len())?;
        if existing != bytes && existing != format!("{} {revision}", transfer.receipt).as_bytes() {
            return Err(InboxError::Invalid("different pending transfer".into()));
        }
    } else {
        if exists(&transfer.dir.join("inbox.state"))? {
            return Err(InboxError::Invalid(
                "destination already contains a snapshot".into(),
            ));
        }
        create(&file, &bytes)?;
    }
    Ok(())
}
