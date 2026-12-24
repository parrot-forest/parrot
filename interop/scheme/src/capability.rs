use crate::{Error, Result};
use parrot_scheme_rust::{HostReference, HostType};
use std::collections::BTreeMap;
use std::sync::{
    OnceLock,
    atomic::{AtomicU64, Ordering},
};

/// Process-wide unforgeable `HostType` token for opaque Scheme `ACTOR` handles.
pub fn actor_host_type() -> &'static HostType<CapabilityHandle> {
    static TYPE: OnceLock<HostType<CapabilityHandle>> = OnceLock::new();
    TYPE.get_or_init(|| HostType::new("parrot.actor").expect("valid host type name"))
}

/// Process-wide unforgeable `HostType` token for opaque Scheme `TIMER` handles.
pub fn timer_host_type() -> &'static HostType<CapabilityHandle> {
    static TYPE: OnceLock<HostType<CapabilityHandle>> = OnceLock::new();
    TYPE.get_or_init(|| HostType::new("parrot.timer").expect("valid host type name"))
}

impl CapabilityHandle {
    /// Wrap this handle in an unforgeable `parrot_scheme_rust::HostReference`.
    pub fn into_host_reference(self) -> parrot_scheme_rust::Result<HostReference> {
        match self.kind {
            HandleKind::Actor => actor_host_type().wrap(self),
            HandleKind::Timer => timer_host_type().wrap(self),
            _ => actor_host_type().wrap(self),
        }
    }

    /// Unwrap an opaque `HostReference` using pointer-identity `HostType` validation.
    pub fn from_host_reference(
        href: &HostReference,
        expected: HandleKind,
    ) -> Result<CapabilityHandle> {
        let h = match expected {
            HandleKind::Actor => *actor_host_type()
                .unwrap(href)
                .map_err(|_| Error::InvalidValue)?,
            HandleKind::Timer => *timer_host_type()
                .unwrap(href)
                .map_err(|_| Error::InvalidValue)?,
            _ => return Err(Error::InvalidValue),
        };
        if h.kind != expected {
            return Err(Error::InvalidValue);
        }
        Ok(h)
    }
}

/// Capability handle kind exposed to Scheme via opaque typed tokens.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum HandleKind {
    Actor,
    Timer,
    Message,
    Reply,
    Resource,
}

impl HandleKind {
    pub fn tag(self) -> &'static str {
        match self {
            Self::Actor => "actor",
            Self::Timer => "timer",
            Self::Message => "message",
            Self::Reply => "reply",
            Self::Resource => "resource",
        }
    }

    pub fn from_tag(tag: &str) -> Option<Self> {
        match tag {
            "actor" => Some(Self::Actor),
            "timer" => Some(Self::Timer),
            "message" => Some(Self::Message),
            "reply" => Some(Self::Reply),
            "resource" => Some(Self::Resource),
            _ => None,
        }
    }
}

/// Unforgeable opaque capability handle serialized across the Scheme boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CapabilityHandle {
    pub kind: HandleKind,
    pub id: u64,
    pub generation: u64,
    pub owner_id: u64,
}

impl CapabilityHandle {
    /// Encode as a portable Scheme string token (`cap:<kind>:<owner>:<gen>:<id>`).
    pub fn encode(&self) -> String {
        format!(
            "cap:{}:{}:{}:{}",
            self.kind.tag(),
            self.owner_id,
            self.generation,
            self.id
        )
    }

    /// Parse an encoded capability token; rejects malformed strings deterministically.
    pub fn decode(token: &str) -> Result<Self> {
        let mut parts = token.split(':');
        let prefix = parts.next().ok_or(Error::InvalidValue)?;
        if prefix != "cap" {
            return Err(Error::InvalidValue);
        }
        let kind = HandleKind::from_tag(parts.next().ok_or(Error::InvalidValue)?)
            .ok_or(Error::InvalidValue)?;
        let owner_id = parts
            .next()
            .ok_or(Error::InvalidValue)?
            .parse::<u64>()
            .map_err(|_| Error::InvalidValue)?;
        let generation = parts
            .next()
            .ok_or(Error::InvalidValue)?
            .parse::<u64>()
            .map_err(|_| Error::InvalidValue)?;
        let id = parts
            .next()
            .ok_or(Error::InvalidValue)?
            .parse::<u64>()
            .map_err(|_| Error::InvalidValue)?;
        if parts.next().is_some() {
            return Err(Error::InvalidValue);
        }
        Ok(Self {
            kind,
            id,
            generation,
            owner_id,
        })
    }
}

/// Host payload owned by `CapabilityRegistry`; never exposed as a raw pointer to Scheme.
#[derive(Clone, Debug)]
pub enum CapabilityPayload {
    ActorPath(String),
    TimerId { name: String, periodic: bool },
    MessageId(String),
    ReplyChannel { request_id: u64, replied: bool },
    ResourceTag(String),
}

#[derive(Debug)]
struct Entry {
    kind: HandleKind,
    generation: u64,
    alive: bool,
    payload: CapabilityPayload,
}

static NEXT_OWNER_ID: AtomicU64 = AtomicU64::new(1);

/// Per-actor / per-session capability handle registry with owner, generation, and liveness checks.
/// Mirrors `parrot-scheme-jvm`'s `CapabilityRegistry` with zero raw references exposed to Scheme.
#[derive(Debug)]
pub struct CapabilityRegistry {
    owner_id: u64,
    generation: u64,
    next_id: u64,
    max_entries: usize,
    entries: BTreeMap<u64, Entry>,
}

impl Default for CapabilityRegistry {
    fn default() -> Self {
        Self::new(1024)
    }
}

impl CapabilityRegistry {
    pub fn new(max_entries: usize) -> Self {
        Self {
            owner_id: NEXT_OWNER_ID.fetch_add(1, Ordering::Relaxed),
            generation: 1,
            next_id: 1,
            max_entries: max_entries.max(1),
            entries: BTreeMap::new(),
        }
    }

    pub fn owner_id(&self) -> u64 {
        self.owner_id
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn live_count(&self) -> usize {
        self.entries.values().filter(|e| e.alive).count()
    }

    pub fn register(
        &mut self,
        kind: HandleKind,
        payload: CapabilityPayload,
    ) -> Result<CapabilityHandle> {
        if self.live_count() >= self.max_entries {
            return Err(Error::Limit);
        }
        let id = self.next_id;
        self.next_id = self.next_id.checked_add(1).ok_or(Error::Limit)?;
        let generation = self.generation;
        self.entries.insert(
            id,
            Entry {
                kind,
                generation,
                alive: true,
                payload,
            },
        );
        Ok(CapabilityHandle {
            kind,
            id,
            generation,
            owner_id: self.owner_id,
        })
    }

    /// Resolve and strictly validate owner, generation, kind, and liveness.
    pub fn resolve(
        &self,
        handle: CapabilityHandle,
        expected_kind: HandleKind,
    ) -> Result<&CapabilityPayload> {
        if handle.owner_id != self.owner_id {
            return Err(Error::Denied);
        }
        if handle.kind != expected_kind {
            return Err(Error::InvalidValue);
        }
        let entry = self.entries.get(&handle.id).ok_or(Error::Revoked)?;
        if !entry.alive || entry.generation != handle.generation || entry.kind != expected_kind {
            return Err(Error::Revoked);
        }
        Ok(&entry.payload)
    }

    pub fn resolve_mut(
        &mut self,
        handle: CapabilityHandle,
        expected_kind: HandleKind,
    ) -> Result<&mut CapabilityPayload> {
        if handle.owner_id != self.owner_id {
            return Err(Error::Denied);
        }
        if handle.kind != expected_kind {
            return Err(Error::InvalidValue);
        }
        let entry = self.entries.get_mut(&handle.id).ok_or(Error::Revoked)?;
        if !entry.alive || entry.generation != handle.generation || entry.kind != expected_kind {
            return Err(Error::Revoked);
        }
        Ok(&mut entry.payload)
    }

    /// Revoke a single handle; subsequent accesses return `Error::Revoked`.
    pub fn revoke(&mut self, handle: CapabilityHandle) -> Result<()> {
        if handle.owner_id != self.owner_id {
            return Err(Error::Denied);
        }
        let entry = self.entries.get_mut(&handle.id).ok_or(Error::Revoked)?;
        if entry.generation != handle.generation {
            return Err(Error::Revoked);
        }
        entry.alive = false;
        Ok(())
    }

    /// Retire all live handles (called on actor stop / drain / restart) and bump generation.
    pub fn retire_all(&mut self) -> usize {
        let mut retired = 0;
        for entry in self.entries.values_mut() {
            if entry.alive {
                entry.alive = false;
                retired += 1;
            }
        }
        self.entries.clear();
        self.generation = self.generation.saturating_add(1);
        retired
    }
}
