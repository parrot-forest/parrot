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
        }
    }

    pub fn validate(&self, limits: MediaLimits) -> Result<(), MediaError> {
        if self.media_type.trim().is_empty() {
            return Err(MediaError::EmptyMediaType);
        }
        if let MediaSource::Inline(data) = &self.source {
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
}

type MediaKey = (String, String);
type MediaEntries = BTreeMap<MediaKey, Vec<u8>>;

#[derive(Clone, Default)]
pub struct MemoryMediaStore {
    entries: Arc<Mutex<MediaEntries>>,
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
        checksum.update(&data);
        let key = format!("sha256:{}", hex_string(&checksum.finalize()));
        let media = MediaRef {
            source: MediaSource::Reference {
                namespace: "memory".into(),
                key: key.clone(),
            },
            media_type: media_type.into(),
            size_bytes: Some(data.len() as u64),
            duration_ms: None,
            width: None,
            height: None,
            checksum: Some(checksum_bytes(&data)),
        };
        media.validate(MediaLimits::default())?;
        self.entries
            .lock()
            .expect("media store mutex poisoned")
            .insert(("memory".into(), key.clone()), data.clone());
        Ok(media)
    }
    async fn open(&self, media: &MediaRef) -> Result<MediaReader, MediaError> {
        let (namespace, key) = match &media.source {
            MediaSource::Reference { namespace, key } => (namespace.clone(), key.clone()),
            _ => return Err(MediaError::EmptyMediaType),
        };
        let data = self
            .entries
            .lock()
            .expect("media store mutex poisoned")
            .get(&(namespace, key))
            .cloned()
            .ok_or(MediaError::EmptyMediaType)?;
        Ok(MediaReader {
            media: media.clone(),
            data,
        })
    }
    async fn delete(&self, media: &MediaRef) -> Result<(), MediaError> {
        if let MediaSource::Reference { namespace, key } = &media.source {
            self.entries
                .lock()
                .expect("media store mutex poisoned")
                .remove(&(namespace.clone(), key.clone()));
        }
        Ok(())
    }
}

fn checksum_bytes(data: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(data);
    digest.finalize().into()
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
