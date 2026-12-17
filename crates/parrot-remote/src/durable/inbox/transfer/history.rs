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

pub(super) const LEGACY_HISTORY: &str = "inbox.received.history";

pub(super) struct Installation {
    pub(super) revision: u64,
    original: Saved,
    upgrade: Option<Vec<u8>>,
}

impl Installation {
    pub(super) fn verify(&self, saved: &Saved) -> Result<(), InboxError> {
        if self.revision > saved.revision {
            return Err(InboxError::Storage(
                "snapshot predates inbox installation".into(),
            ));
        }
        if self.original.node != saved.node || self.original.path != saved.path {
            return Err(corrupt());
        }
        verify_watermarks(&self.original, saved).map_err(|_| corrupt())
    }

    // Only the exclusive owner may upgrade. Leave the old record byte-exact.
    pub(super) fn persist(&self, dir: &Path) -> Result<(), InboxError> {
        if let Some(bytes) = &self.upgrade {
            create(&dir.join(LEGACY_HISTORY), bytes)?;
        }
        Ok(())
    }
}

fn decode(data: &[u8], limits: InboxLimits) -> Result<(&str, Saved), InboxError> {
    let data = data.strip_prefix(HEADER).ok_or_else(corrupt)?;
    let (checksum, contents) = data.split_at_checked(HASH).ok_or_else(corrupt)?;
    if checksum != Sha256::digest(contents).as_slice() {
        return Err(corrupt());
    }
    let (id, body) = contents.split_at_checked(RECEIPT).ok_or_else(corrupt)?;
    // Active streams can split across the current live and retired maps.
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
    Ok((receipt(id)?, original))
}

pub(super) fn read(
    dir: &Path,
    expected: Option<&str>,
    limits: InboxLimits,
) -> Result<Installation, InboxError> {
    read_with_source(dir, expected, limits, None)
}

pub(super) fn read_with_source(
    dir: &Path,
    expected: Option<&str>,
    limits: InboxLimits,
    sealed: Option<&[u8]>,
) -> Result<Installation, InboxError> {
    let limit = (HEADER.len() + HASH + RECEIPT).saturating_add(limits.max_snapshot_bytes);
    let bytes = bounded(&dir.join(RECEIVED), limit)?;
    let history = dir.join(LEGACY_HISTORY);
    let mut upgrade = None;
    let (actual, original) = if bytes.starts_with(HEADER) {
        if exists(&history)? {
            return Err(corrupt());
        }
        decode(&bytes, limits)?
    } else {
        let text = std::str::from_utf8(&bytes).map_err(|_| corrupt())?;
        let (id, number) = text.split_once(' ').ok_or_else(corrupt)?;
        let id = receipt(id.as_bytes())?;
        let revision = number.parse::<u64>().map_err(|_| corrupt())?;
        if revision.to_string() != number {
            return Err(corrupt());
        }
        // A revision alone does not identify a stream. An unchanged snapshot
        // can prove its digest. Otherwise require the original sealed export.
        let proof = if exists(&history)? {
            bounded(&history, limit)?
        } else {
            let local;
            let source = match sealed {
                Some(source) => source,
                None => {
                    local = bounded(&dir.join("inbox.state"), limits.max_snapshot_bytes)?;
                    &local
                }
            };
            let ticket = Uuid::parse_str(id.split_once(':').ok_or_else(corrupt)?.0)
                .map_err(|_| corrupt())?;
            if fingerprint(ticket, source) != id {
                return Err(InboxError::Storage(
                    "unverified legacy inbox history; retry receive with original sealed snapshot"
                        .into(),
                ));
            }
            let proof = encode(source, id, revision, limits)?;
            upgrade = Some(proof.clone());
            proof
        };
        let (bound, original) = decode(&proof, limits)?;
        if bound != id || original.revision != revision {
            return Err(corrupt());
        }
        (id, original)
    };
    if expected.is_some_and(|id| id != actual) {
        return Err(InboxError::Invalid(
            "destination contains a different transfer".into(),
        ));
    }
    Ok(Installation {
        revision: original.revision,
        original,
        upgrade,
    })
}

pub(in crate::durable::inbox) fn validate(
    dir: &Path,
    saved: &Saved,
    limits: InboxLimits,
    persist: bool,
) -> Result<(), InboxError> {
    if exists(&dir.join(RECEIVED))? || exists(&dir.join(LEGACY_HISTORY))? {
        let installation = read(dir, None, limits)?;
        installation.verify(saved)?;
        if persist {
            installation.persist(dir)?;
        }
    }
    Ok(())
}

fn encode(
    source: &[u8],
    id: &str,
    revision: u64,
    limits: InboxLimits,
) -> Result<Vec<u8>, InboxError> {
    let (body, pending) = snapshot::read(source, limits)?;
    let mut saved = snapshot::decode_state(&body, limits)?;
    if pending.is_some() || saved.revision != revision {
        return Err(corrupt());
    }
    saved.state = Bytes::new();
    let projection = snapshot::encode_state(&saved, limits)?;
    let mut bytes = Vec::with_capacity(HEADER.len() + HASH + RECEIPT + projection.len());
    bytes.extend_from_slice(HEADER);
    bytes.extend_from_slice(&[0; HASH]);
    bytes.extend_from_slice(id.as_bytes());
    bytes.extend_from_slice(&projection);
    let (prefix, content) = bytes.split_at_mut(HEADER.len() + HASH);
    prefix[HEADER.len()..].copy_from_slice(&Sha256::digest(content));
    Ok(bytes)
}

pub(super) fn install(
    transfer: &Incoming<'_>,
    revision: u64,
    limits: InboxLimits,
) -> Result<(), InboxError> {
    let file = transfer.dir.join(RECEIVED);
    let bytes = encode(&transfer.bytes, transfer.receipt, revision, limits)?;
    if transfer.installed || exists(&file)? {
        let existing = bounded(&file, bytes.len())?;
        if existing == format!("{} {revision}", transfer.receipt).as_bytes() {
            let history = transfer.dir.join(LEGACY_HISTORY);
            if !exists(&history)? {
                return create(&history, &bytes);
            }
            if bounded(&history, bytes.len())? == bytes {
                return Ok(());
            }
        }
        if existing != bytes || exists(&transfer.dir.join(LEGACY_HISTORY))? {
            return Err(InboxError::Invalid("different pending transfer".into()));
        }
    } else {
        if exists(&transfer.dir.join("inbox.state"))? || exists(&transfer.dir.join(LEGACY_HISTORY))?
        {
            return Err(InboxError::Invalid(
                "destination already contains a snapshot or transfer history".into(),
            ));
        }
        create(&file, &bytes)?;
    }
    Ok(())
}
