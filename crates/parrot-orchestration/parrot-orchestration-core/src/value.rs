use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", content = "value")]
pub enum OrchestrationValue {
    Null,
    Bool(bool),
    Integer(i64),
    Number(f64),
    Text(String),
    Bytes(Vec<u8>),
    /// A media envelope keeps binary payloads and external references in one
    /// value type. The envelope is deliberately provider-neutral so Agent,
    /// Workflow and Decision applications can pass text, audio, images and
    /// video through the same graph contract.
    Media(MediaValue),
    List(Vec<Self>),
    Map(BTreeMap<String, Self>),
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct MediaValue {
    pub media_type: String,
    pub uri: Option<String>,
    pub bytes: Option<Vec<u8>>,
    /// Tenant-scoped object reference. This is distinct from a URI and must
    /// never be guessed from a string scheme.
    #[serde(default)]
    pub reference: Option<MediaReference>,
    pub metadata: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MediaReference {
    pub namespace: String,
    pub key: String,
}

pub type Metadata = BTreeMap<String, OrchestrationValue>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ValueLimits {
    pub max_depth: usize,
    pub max_nodes: usize,
    pub max_encoded_bytes: usize,
}

// Count the exact tagged encoding without allocating a second copy of an
// untrusted value. Digest calculation consumes the same bounded byte stream.
struct Encoding {
    remaining: usize,
    digest: Option<sha2::Sha256>,
}

impl std::io::Write for Encoding {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.remaining = self
            .remaining
            .checked_sub(buf.len())
            .ok_or_else(|| std::io::Error::other("value exceeds encoded byte limit"))?;
        if let Some(hash) = &mut self.digest {
            sha2::Digest::update(hash, buf);
        }
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Default for ValueLimits {
    fn default() -> Self {
        Self {
            max_depth: 64,
            max_nodes: 100_000,
            max_encoded_bytes: 8 * 1024 * 1024,
        }
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ValueError {
    #[error("value exceeds maximum depth")]
    Depth,
    #[error("value exceeds maximum node count")]
    Nodes,
    #[error("value exceeds encoded byte limit")]
    Bytes,
    #[error("number must be finite")]
    NonFiniteNumber,
    #[error("media must contain exactly one URI or inline byte payload")]
    MediaSource,
}

#[derive(Clone, Copy)]
pub(crate) enum Numeric {
    Integer(i128),
    Float(f64),
}

impl Numeric {
    pub(crate) fn from_json(value: &serde_json::Value) -> Option<Self> {
        value
            .as_i64()
            .map(|i| Self::Integer(i.into()))
            .or_else(|| value.as_u64().map(|i| Self::Integer(i.into())))
            .or_else(|| value.as_f64().filter(|v| v.is_finite()).map(Self::Float))
    }

    pub(crate) fn compare(self, other: Self) -> std::cmp::Ordering {
        use Numeric::{Float, Integer};
        match (self, other) {
            (Integer(i), Integer(j)) => i.cmp(&j),
            (Float(x), Float(y)) => x.partial_cmp(&y).expect("finite numbers"),
            // Only i64 and u64 integers enter here. Even a saturating cast of a
            // very large float to i128 remains strictly beyond their range.
            (Integer(i), Float(f)) => i
                .cmp(&(f as i128))
                .then_with(|| 0.0_f64.partial_cmp(&f.fract()).expect("finite fraction")),
            (Float(_), Integer(_)) => other.compare(self).reverse(),
        }
    }
}

impl OrchestrationValue {
    pub(crate) fn numeric(&self) -> Option<Numeric> {
        match self {
            Self::Integer(i) => Some(Numeric::Integer((*i).into())),
            Self::Number(n) if n.is_finite() => Some(Numeric::Float(*n)),
            _ => None,
        }
    }

    /// Order finite numbers without rounding large integers to f64.
    pub fn numeric_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.numeric()?.compare(other.numeric()?))
    }
    pub(crate) fn valid_pointer(path: &str) -> bool {
        if path.is_empty() {
            return true;
        }
        if !path.starts_with('/') {
            return false;
        }
        let mut bytes = path.bytes();
        while let Some(b) = bytes.next() {
            if b == b'~' && !matches!(bytes.next(), Some(b'0' | b'1')) {
                return false;
            }
        }
        true
    }

    /// RFC 6901 tokens address native maps and lists. Media and byte values
    /// remain opaque. An existing Null is distinct from a missing path.
    pub fn at_pointer(&self, path: &str) -> Option<&Self> {
        if !Self::valid_pointer(path) {
            return None;
        }
        let mut value = self;
        for token in path.split('/').skip(1) {
            value = match value {
                Self::Map(fields) if token.contains('~') => {
                    fields.get(&token.replace("~1", "/").replace("~0", "~"))?
                }
                Self::Map(fields) => fields.get(token)?,
                Self::List(items)
                    if !token.is_empty()
                        && (token == "0" || !token.starts_with('0'))
                        && token.bytes().all(|b| b.is_ascii_digit()) =>
                {
                    items.get(token.parse::<usize>().ok()?)?
                }
                _ => return None,
            };
        }
        Some(value)
    }

    pub fn text(value: impl Into<String>) -> Self {
        Self::Text(value.into())
    }

    pub fn validate(&self, limits: ValueLimits) -> Result<(), ValueError> {
        self.encode_checked(limits, None).map(drop)
    }

    /// SHA-256 over the validated, tagged value encoding for receipt comparison.
    pub fn validated_digest(&self, limits: ValueLimits) -> Result<[u8; 32], ValueError> {
        use sha2::{Digest, Sha256};
        let hash = self
            .encode_checked(limits, Some(Sha256::new()))?
            .ok_or(ValueError::Bytes)?;
        Ok(hash.finalize().into())
    }

    fn encode_checked(
        &self,
        limits: ValueLimits,
        digest: Option<sha2::Sha256>,
    ) -> Result<Option<sha2::Sha256>, ValueError> {
        let mut nodes = 0usize;
        self.validate_inner(0, &mut nodes, limits)?;
        let mut writer = Encoding {
            remaining: limits.max_encoded_bytes,
            digest,
        };
        serde_json::to_writer(&mut writer, self).map_err(|_| ValueError::Bytes)?;
        Ok(writer.digest)
    }

    fn validate_inner(
        &self,
        depth: usize,
        nodes: &mut usize,
        limits: ValueLimits,
    ) -> Result<(), ValueError> {
        if depth > limits.max_depth {
            return Err(ValueError::Depth);
        }
        *nodes = nodes.saturating_add(1);
        if *nodes > limits.max_nodes {
            return Err(ValueError::Nodes);
        }
        match self {
            Self::Number(number) if !number.is_finite() => Err(ValueError::NonFiniteNumber),
            Self::Media(media) if media.media_type.trim().is_empty() => Err(ValueError::Bytes),
            Self::Media(media)
                if media
                    .uri
                    .as_deref()
                    .is_some_and(|uri| uri.trim().is_empty()) =>
            {
                Err(ValueError::MediaSource)
            }
            Self::Media(media)
                if media.reference.as_ref().is_some_and(|reference| {
                    reference.namespace.trim().is_empty() || reference.key.trim().is_empty()
                }) =>
            {
                Err(ValueError::MediaSource)
            }
            Self::Media(media)
                if [
                    media.uri.is_some(),
                    media.bytes.is_some(),
                    media.reference.is_some(),
                ]
                .into_iter()
                .filter(|present| *present)
                .count()
                    != 1 =>
            {
                Err(ValueError::MediaSource)
            }
            Self::List(values) => values
                .iter()
                .try_for_each(|value| value.validate_inner(depth + 1, nodes, limits)),
            Self::Map(values) => values
                .values()
                .try_for_each(|value| value.validate_inner(depth + 1, nodes, limits)),
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn media_requires_one_transport_and_preserves_multimedia_types() {
        let image = OrchestrationValue::Media(MediaValue {
            media_type: "image/png".into(),
            uri: Some("https://media.example/image.png".into()),
            bytes: None,
            reference: None,
            metadata: BTreeMap::new(),
        });
        assert!(image.validate(ValueLimits::default()).is_ok());
        let invalid = OrchestrationValue::Media(MediaValue {
            media_type: "video/mp4".into(),
            uri: None,
            bytes: None,
            reference: None,
            metadata: BTreeMap::new(),
        });
        assert_eq!(
            invalid.validate(ValueLimits::default()),
            Err(ValueError::MediaSource)
        );
        let reference = OrchestrationValue::Media(MediaValue {
            media_type: "image/png".into(),
            uri: None,
            bytes: None,
            reference: Some(MediaReference {
                namespace: "tenant".into(),
                key: "object-1".into(),
            }),
            metadata: BTreeMap::new(),
        });
        assert!(reference.validate(ValueLimits::default()).is_ok());

        let empty_uri = OrchestrationValue::Media(MediaValue {
            media_type: "image/png".into(),
            uri: Some("  ".into()),
            bytes: None,
            reference: None,
            metadata: BTreeMap::new(),
        });
        assert_eq!(
            empty_uri.validate(ValueLimits::default()),
            Err(ValueError::MediaSource)
        );
        let empty_reference = OrchestrationValue::Media(MediaValue {
            media_type: "image/png".into(),
            uri: None,
            bytes: None,
            reference: Some(MediaReference {
                namespace: "tenant".into(),
                key: "".into(),
            }),
            metadata: BTreeMap::new(),
        });
        assert_eq!(
            empty_reference.validate(ValueLimits::default()),
            Err(ValueError::MediaSource)
        );
    }

    #[test]
    fn encoded_limit_counts_escaped_and_multibyte_values_and_preserves_digest() {
        use sha2::{Digest, Sha256};
        for value in [
            OrchestrationValue::Null,
            OrchestrationValue::text("λ\n\""),
            OrchestrationValue::Bytes(vec![0, 127, 255]),
            OrchestrationValue::List(vec![OrchestrationValue::Integer(-1)]),
        ] {
            let bytes = serde_json::to_vec(&value).unwrap();
            let exact = ValueLimits {
                max_encoded_bytes: bytes.len(),
                ..Default::default()
            };
            value.validate(exact).unwrap();
            let expected: [u8; 32] = Sha256::digest(&bytes).into();
            assert_eq!(value.validated_digest(exact).unwrap(), expected);
            for max_encoded_bytes in [0, bytes.len() - 1] {
                let limits = ValueLimits {
                    max_encoded_bytes,
                    ..exact
                };
                assert_eq!(value.validate(limits), Err(ValueError::Bytes));
                assert_eq!(value.validated_digest(limits), Err(ValueError::Bytes));
            }
        }
    }

    #[test]
    fn nested_values_obey_depth_and_node_limits() {
        let value = OrchestrationValue::List(vec![OrchestrationValue::text("x")]);
        assert_eq!(
            value.validate(ValueLimits {
                max_depth: 0,
                max_nodes: 10,
                max_encoded_bytes: 100,
            }),
            Err(ValueError::Depth)
        );
    }
}
