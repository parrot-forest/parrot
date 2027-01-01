use crate::{AgentValue, Metadata};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use thiserror::Error;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MediaSource {
    Inline(Vec<u8>),
    Reference { namespace: String, key: String },
    Uri { value: String, allowlisted: bool },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaRef {
    pub source: MediaSource,
    pub media_type: String,
    pub size_bytes: Option<u64>,
    pub duration_ms: Option<u64>,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub checksum: Option<[u8; 32]>,
    /// Store or producer version bound to the bytes. `None` is retained for
    /// legacy inline values that have no external lifetime.
    #[serde(default)]
    pub version: Option<String>,
    /// UTC milliseconds after which the reference must be rejected.
    #[serde(default)]
    pub expires_at_ms: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MediaLimits {
    pub max_inline_bytes: usize,
    pub max_duration_ms: u64,
    pub max_pixels: u64,
}

impl Default for MediaLimits {
    fn default() -> Self {
        Self {
            max_inline_bytes: 4 * 1024 * 1024,
            max_duration_ms: 24 * 60 * 60 * 1000,
            max_pixels: 100_000_000,
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum MediaError {
    #[error("inline media size {actual} exceeds limit {limit}")]
    InlineTooLarge { actual: usize, limit: usize },
    #[error("media URI is not allowlisted")]
    UriNotAllowlisted,
    #[error("media duration {actual} exceeds limit {limit}")]
    DurationTooLarge { actual: u64, limit: u64 },
    #[error("media pixel count {actual} exceeds limit {limit}")]
    PixelsTooLarge { actual: u64, limit: u64 },
    #[error("media type is empty")]
    EmptyMediaType,
    #[error("invalid media metadata or content digest")]
    InvalidMetadata,
    #[error("media is expired, missing or outside the tenant namespace")]
    Unavailable,
    #[error("media quota exceeded")]
    Quota,
}

impl MediaRef {
    pub fn inline(media_type: impl Into<String>, data: Vec<u8>) -> Self {
        let size_bytes = data.len() as u64;
        let checksum = checksum_bytes(&data);
        Self {
            source: MediaSource::Inline(data),
            media_type: media_type.into(),
            size_bytes: Some(size_bytes),
            duration_ms: None,
            width: None,
            height: None,
            checksum: Some(checksum),
            version: None,
            expires_at_ms: None,
        }
    }

    pub fn is_expired(&self) -> bool {
        self.expires_at_ms
            .is_some_and(|deadline| deadline <= unix_time_ms())
    }

    /// Stable string metadata sent to an authenticated URI resolver. The
    /// resolver must bind every supplied value to the returned reference.
    pub fn authorization_metadata(&self) -> BTreeMap<String, String> {
        let mut metadata = BTreeMap::new();
        if let Some(version) = &self.version {
            metadata.insert("version".into(), version.clone());
        }
        if let Some(size) = self.size_bytes {
            metadata.insert("size_bytes".into(), size.to_string());
        }
        if let Some(checksum) = self.checksum {
            metadata.insert("checksum_sha256".into(), hex_string(&checksum));
        }
        if let Some(expires_at_ms) = self.expires_at_ms {
            metadata.insert("expires_at_ms".into(), expires_at_ms.to_string());
        }
        metadata
    }

    pub fn validate(&self, limits: MediaLimits) -> Result<(), MediaError> {
        if self.media_type.trim().is_empty() {
            return Err(MediaError::EmptyMediaType);
        }
        if self
            .version
            .as_deref()
            .is_some_and(|version| version.trim().is_empty())
        {
            return Err(MediaError::InvalidMetadata);
        }
        if self.is_expired() {
            return Err(MediaError::Unavailable);
        }
        if self.width.is_some() != self.height.is_some()
            || self.width == Some(0)
            || self.height == Some(0)
        {
            return Err(MediaError::InvalidMetadata);
        }
        if let MediaSource::Inline(data) = &self.source {
            if self.size_bytes.is_some_and(|n| n != data.len() as u64)
                || self.checksum.is_some_and(|c| c != checksum_bytes(data))
            {
                return Err(MediaError::InvalidMetadata);
            }
            if data.len() > limits.max_inline_bytes {
                return Err(MediaError::InlineTooLarge {
                    actual: data.len(),
                    limit: limits.max_inline_bytes,
                });
            }
        }
        if let MediaSource::Uri {
            allowlisted: false, ..
        } = self.source
        {
            return Err(MediaError::UriNotAllowlisted);
        }
        if let Some(duration) = self.duration_ms {
            if duration > limits.max_duration_ms {
                return Err(MediaError::DurationTooLarge {
                    actual: duration,
                    limit: limits.max_duration_ms,
                });
            }
        }
        if let (Some(width), Some(height)) = (self.width, self.height) {
            let pixels = u64::from(width).saturating_mul(u64::from(height));
            if pixels > limits.max_pixels {
                return Err(MediaError::PixelsTooLarge {
                    actual: pixels,
                    limit: limits.max_pixels,
                });
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MediaReader {
    pub media: MediaRef,
    pub data: Vec<u8>,
}

#[async_trait]
pub trait MediaStore: Send + Sync {
    async fn put(&self, media_type: &str, data: Vec<u8>) -> Result<MediaRef, MediaError>;
    async fn open(&self, media: &MediaRef) -> Result<MediaReader, MediaError>;
    async fn delete(&self, media: &MediaRef) -> Result<(), MediaError>;

    /// Resolve and authorize an external URI in an authenticated tenant
    /// context. Providers must use the returned `MediaRef` instead of
    /// downloading arbitrary user supplied URLs. Stores that do not expose a
    /// URI gateway keep the conservative default and reject the request.
    async fn authorize_uri(
        &self,
        _tenant_id: &str,
        _uri: &str,
        _media_type: &str,
        _metadata: &BTreeMap<String, String>,
    ) -> Result<MediaRef, MediaError> {
        Err(MediaError::Unavailable)
    }
}

type MediaKey = (String, String);
struct StoredMedia {
    data: Vec<u8>,
    media: MediaRef,
    expires: std::time::Instant,
}
type MediaEntries = BTreeMap<MediaKey, StoredMedia>;

#[derive(Clone)]
pub struct MemoryMediaStore {
    entries: Arc<Mutex<MediaEntries>>,
    tenant: String,
    max_bytes: u64,
    ttl: std::time::Duration,
}
impl Default for MemoryMediaStore {
    fn default() -> Self {
        Self {
            entries: Default::default(),
            tenant: "memory".into(),
            max_bytes: 64 * 1024 * 1024,
            ttl: std::time::Duration::from_secs(3600),
        }
    }
}
impl MemoryMediaStore {
    /// Construct a tenant handle from the authenticated host context.
    pub fn scoped(&self, tenant: &str, max_bytes: u64, ttl: std::time::Duration) -> Self {
        Self {
            entries: self.entries.clone(),
            tenant: format!("memory:{tenant}"),
            max_bytes,
            ttl,
        }
    }
    fn key(&self, media: &MediaRef) -> Result<MediaKey, MediaError> {
        match &media.source {
            MediaSource::Reference { namespace, key } if namespace == &self.tenant => {
                Ok((namespace.clone(), key.clone()))
            }
            _ => Err(MediaError::Unavailable),
        }
    }
    pub fn purge_expired(&self) -> usize {
        let mut entries = self.entries.lock().unwrap();
        let before = entries.len();
        let now = std::time::Instant::now();
        entries.retain(|_, entry| entry.expires > now);
        before - entries.len()
    }
}

impl std::fmt::Debug for MemoryMediaStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MemoryMediaStore")
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl MediaStore for MemoryMediaStore {
    async fn put(&self, media_type: &str, data: Vec<u8>) -> Result<MediaRef, MediaError> {
        let mut checksum = Sha256::new();
        checksum.update(media_type.as_bytes());
        checksum.update([0]);
        checksum.update(&data);
        let key = format!("sha256:{}", hex_string(&checksum.finalize()));
        let media = MediaRef {
            source: MediaSource::Reference {
                namespace: self.tenant.clone(),
                key: key.clone(),
            },
            media_type: media_type.into(),
            size_bytes: Some(data.len() as u64),
            duration_ms: None,
            width: None,
            height: None,
            checksum: Some(checksum_bytes(&data)),
            version: Some(key.clone()),
            expires_at_ms: Some(
                unix_time_ms()
                    .checked_add(
                        self.ttl
                            .as_millis()
                            .try_into()
                            .map_err(|_| MediaError::InvalidMetadata)?,
                    )
                    .ok_or(MediaError::InvalidMetadata)?,
            ),
        };
        // A zero TTL is a valid store policy for a write that must be
        // immediately unavailable on read. Validate the content contract
        // independently from the generated lifetime.
        let mut content = media.clone();
        content.expires_at_ms = None;
        content.validate(MediaLimits::default())?;
        self.purge_expired();
        let mut entries = self.entries.lock().unwrap();
        let used: u64 = entries
            .iter()
            .filter(|((tenant, id), _)| tenant == &self.tenant && id != &key)
            .map(|(_, v)| v.data.len() as u64)
            .sum();
        if used.saturating_add(data.len() as u64) > self.max_bytes {
            return Err(MediaError::Quota);
        }
        let expires = std::time::Instant::now()
            .checked_add(self.ttl)
            .ok_or(MediaError::InvalidMetadata)?;
        entries.insert(
            (self.tenant.clone(), key),
            StoredMedia {
                data,
                media: media.clone(),
                expires,
            },
        );
        Ok(media)
    }
    async fn open(&self, media: &MediaRef) -> Result<MediaReader, MediaError> {
        let key = self.key(media)?;
        let mut entries = self.entries.lock().unwrap();
        let entry = entries.get(&key).ok_or(MediaError::Unavailable)?;
        if entry.expires <= std::time::Instant::now() {
            entries.remove(&key);
            return Err(MediaError::Unavailable);
        }
        if &entry.media != media {
            return Err(MediaError::InvalidMetadata);
        }
        Ok(MediaReader {
            media: media.clone(),
            data: entry.data.clone(),
        })
    }
    async fn delete(&self, media: &MediaRef) -> Result<(), MediaError> {
        self.entries.lock().unwrap().remove(&self.key(media)?);
        Ok(())
    }
}

fn checksum_bytes(data: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(data);
    digest.finalize().into()
}
fn unix_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(u128::from(u64::MAX)) as u64)
        .unwrap_or(u64::MAX)
}
fn hex_string(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ContentPart {
    Text {
        text: String,
    },
    Image {
        media: MediaRef,
        alt: Option<String>,
    },
    Audio {
        media: MediaRef,
        transcript: Option<String>,
    },
    Video {
        media: MediaRef,
        transcript: Option<String>,
    },
    File {
        media: MediaRef,
        filename: Option<String>,
    },
    Data {
        media_type: String,
        value: AgentValue,
    },
}

impl ContentPart {
    pub fn validate(&self, limits: MediaLimits) -> Result<(), MediaError> {
        match self {
            Self::Text { .. } => Ok(()),
            Self::Data { media_type, .. } if media_type.trim().is_empty() => {
                Err(MediaError::EmptyMediaType)
            }
            Self::Data { .. } => Ok(()),
            Self::Image { media, .. }
            | Self::Audio { media, .. }
            | Self::Video { media, .. }
            | Self::File { media, .. } => media.validate(limits),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MessageRole {
    System,
    User,
    Assistant,
    Tool,
    Developer,
}

pub type ToolCallId = String;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ChatMessage {
    pub role: MessageRole,
    pub parts: Vec<ContentPart>,
    pub name: Option<String>,
    pub tool_call_id: Option<ToolCallId>,
    pub metadata: Metadata,
}

impl ChatMessage {
    pub fn text(role: MessageRole, text: impl Into<String>) -> Self {
        Self {
            role,
            parts: vec![ContentPart::Text { text: text.into() }],
            name: None,
            tool_call_id: None,
            metadata: Metadata::new(),
        }
    }

    pub fn validate(&self, limits: MediaLimits) -> Result<(), MediaError> {
        self.parts.iter().try_for_each(|part| part.validate(limits))
    }
}
