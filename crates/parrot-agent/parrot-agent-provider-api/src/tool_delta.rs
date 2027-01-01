use super::{AgentValue, ContentPart, ProviderError};

const FORMAT: &str = "application/vnd.parrot.tool-delta.v1";

/// A zero-based call index and per-call sequence. The concatenated argument
/// bytes encode one tagged AgentValue JSON projection, validated by the
/// declared tool schema. Byte boundaries need not align with UTF-8.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolCallDelta {
    pub index: u32,
    pub sequence: u32,
    pub id: String,
    pub name: String,
    pub bytes: Vec<u8>,
    pub last: bool,
}

impl ToolCallDelta {
    pub fn into_part(self) -> ContentPart {
        use AgentValue::*;
        ContentPart::Data {
            media_type: FORMAT.into(),
            value: Map([
                ("index".into(), Integer(self.index.into())),
                ("sequence".into(), Integer(self.sequence.into())),
                ("id".into(), Text(self.id)),
                ("name".into(), Text(self.name)),
                ("bytes".into(), Bytes(self.bytes)),
                ("last".into(), Bool(self.last)),
            ]
            .into()),
        }
    }

    pub fn from_part(part: &ContentPart) -> Result<Option<Self>, ProviderError> {
        use AgentValue::*;
        let ContentPart::Data { media_type, value } = part else {
            return Ok(None);
        };
        if media_type != FORMAT {
            return Ok(None);
        }
        let invalid = || ProviderError::Protocol("invalid tool delta".into());
        let Map(fields) = value else {
            return Err(invalid());
        };
        let [Some(Integer(index)), Some(Integer(sequence)), Some(Text(id)), Some(Text(name)), Some(Bytes(bytes)), Some(Bool(last))] =
            ["index", "sequence", "id", "name", "bytes", "last"].map(|k| fields.get(k))
        else {
            return Err(invalid());
        };
        if fields.len() != 6
            || [id, name]
                .iter()
                .any(|v| v.trim().is_empty() || v.len() > 1024 || v.contains('\0'))
        {
            return Err(invalid());
        }
        Ok(Some(Self {
            index: (*index).try_into().map_err(|_| invalid())?,
            sequence: (*sequence).try_into().map_err(|_| invalid())?,
            id: id.clone(),
            name: name.clone(),
            bytes: bytes.clone(),
            last: *last,
        }))
    }
}
