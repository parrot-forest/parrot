use crate::OrchestrationValue;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum SchemaSource {
    SchemeDatum(Vec<u8>),
    JsonProjection(serde_json::Value),
    Native,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum SchemaKind {
    Any,
    Null,
    Bool,
    Integer,
    Number,
    Text,
    Bytes,
    List,
    Map,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SchemaDescriptor {
    pub id: String,
    pub version: u64,
    pub source: SchemaSource,
    pub kind: SchemaKind,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum SchemaError {
    #[error("schema id must not be empty")]
    EmptyId,
    #[error("schema version must be non-zero")]
    ZeroVersion,
    #[error("value does not satisfy schema {schema}")]
    InvalidValue { schema: String },
}

impl SchemaDescriptor {
    pub fn native(
        id: impl Into<String>,
        version: u64,
        kind: SchemaKind,
    ) -> Result<Self, SchemaError> {
        let id = id.into();
        if id.trim().is_empty() {
            return Err(SchemaError::EmptyId);
        }
        if version == 0 {
            return Err(SchemaError::ZeroVersion);
        }
        Ok(Self {
            id,
            version,
            source: SchemaSource::Native,
            kind,
        })
    }

    pub fn any(id: impl Into<String>) -> Result<Self, SchemaError> {
        Self::native(id, 1, SchemaKind::Any)
    }

    pub fn validate(&self, value: &OrchestrationValue) -> Result<(), SchemaError> {
        let valid = match self.kind {
            SchemaKind::Any => true,
            SchemaKind::Null => matches!(value, OrchestrationValue::Null),
            SchemaKind::Bool => matches!(value, OrchestrationValue::Bool(_)),
            SchemaKind::Integer => matches!(value, OrchestrationValue::Integer(_)),
            SchemaKind::Number => matches!(
                value,
                OrchestrationValue::Integer(_) | OrchestrationValue::Number(_)
            ),
            SchemaKind::Text => matches!(value, OrchestrationValue::Text(_)),
            SchemaKind::Bytes => matches!(value, OrchestrationValue::Bytes(_)),
            SchemaKind::List => matches!(value, OrchestrationValue::List(_)),
            SchemaKind::Map => matches!(value, OrchestrationValue::Map(_)),
        };
        if valid {
            Ok(())
        } else {
            Err(SchemaError::InvalidValue {
                schema: self.id.clone(),
            })
        }
    }
}
