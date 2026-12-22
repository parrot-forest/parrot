use crate::AgentValue;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use thiserror::Error;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum SchemaSource {
    SchemeDatum(Vec<u8>),
    JsonSchema(serde_json::Value),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum CanonicalSchema {
    Any,
    Null,
    Boolean,
    Integer,
    Number,
    String,
    Bytes,
    Media,
    Array(Box<CanonicalSchema>),
    Object {
        properties: BTreeMap<String, CanonicalSchema>,
        required: Vec<String>,
        additional_properties: bool,
    },
    Union(Vec<CanonicalSchema>),
    Const(AgentValue),
    Ref(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SchemaCompatibility {
    Exact,
    Projection { lossy: bool, reasons: Vec<String> },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AgentSchema {
    pub schema_id: String,
    pub version: u32,
    pub source: SchemaSource,
    pub canonical: CanonicalSchema,
    pub json_projection: Option<serde_json::Value>,
    pub compatibility: SchemaCompatibility,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SchemaError {
    #[error("schema id is empty")]
    EmptyId,
    #[error("schema version must be greater than zero")]
    InvalidVersion,
    #[error("unsupported JSON Schema shape: {0}")]
    UnsupportedJson(String),
    #[error("value does not satisfy schema at {path}: {reason}")]
    Validation { path: String, reason: String },
    #[error("schema serialization failed: {0}")]
    Serialization(String),
}

impl AgentSchema {
    pub fn from_scheme_datum(
        schema_id: impl Into<String>,
        version: u32,
        datum: Vec<u8>,
        canonical: CanonicalSchema,
    ) -> Result<Self, SchemaError> {
        Self::new(
            schema_id.into(),
            version,
            SchemaSource::SchemeDatum(datum),
            canonical,
            None,
            SchemaCompatibility::Exact,
        )
    }

    pub fn from_json(
        schema_id: impl Into<String>,
        version: u32,
        value: serde_json::Value,
    ) -> Result<Self, SchemaError> {
        let canonical = CanonicalSchema::from_json(&value)?;
        Self::new(
            schema_id.into(),
            version,
            SchemaSource::JsonSchema(value.clone()),
            canonical,
            Some(value),
            SchemaCompatibility::Exact,
        )
    }

    pub fn new(
        schema_id: String,
        version: u32,
        source: SchemaSource,
        canonical: CanonicalSchema,
        json_projection: Option<serde_json::Value>,
        compatibility: SchemaCompatibility,
    ) -> Result<Self, SchemaError> {
        if schema_id.trim().is_empty() {
            return Err(SchemaError::EmptyId);
        }
        if version == 0 {
            return Err(SchemaError::InvalidVersion);
        }
        Ok(Self {
            schema_id,
            version,
            source,
            canonical,
            json_projection,
            compatibility,
        })
    }

    pub fn canonical_hash(&self) -> Result<[u8; 32], SchemaError> {
        let bytes = serde_json::to_vec(&(
            self.schema_id.as_str(),
            self.version,
            &self.source,
            &self.canonical,
        ))
        .map_err(|error| SchemaError::Serialization(error.to_string()))?;
        let mut hash = Sha256::new();
        hash.update(bytes);
        Ok(hash.finalize().into())
    }

    pub fn validate(&self, value: &AgentValue) -> Result<(), SchemaError> {
        self.canonical.validate(value, "$".into())
    }

    pub fn to_json_projection(&self) -> Result<serde_json::Value, SchemaError> {
        if let Some(value) = &self.json_projection {
            return Ok(value.clone());
        }
        self.canonical.to_json()
    }
}

impl CanonicalSchema {
    fn from_json(value: &serde_json::Value) -> Result<Self, SchemaError> {
        let object = value
            .as_object()
            .ok_or_else(|| SchemaError::UnsupportedJson("schema must be an object".into()))?;
        if let Some(reference) = object.get("$ref").and_then(|value| value.as_str()) {
            return Ok(Self::Ref(reference.into()));
        }
        if let Some(constant) = object.get("const") {
            return Ok(Self::Const(
                AgentValue::from_tagged_json(constant.clone())
                    .map_err(|error| SchemaError::UnsupportedJson(error.to_string()))?,
            ));
        }
        if let Some(union) = object.get("oneOf").or_else(|| object.get("anyOf")) {
            let values = union
                .as_array()
                .ok_or_else(|| SchemaError::UnsupportedJson("oneOf must be an array".into()))?;
            return Ok(Self::Union(
                values
                    .iter()
                    .map(Self::from_json)
                    .collect::<Result<_, _>>()?,
            ));
        }
        match object.get("type").and_then(|value| value.as_str()) {
            None => Ok(Self::Any),
            Some("null") => Ok(Self::Null),
            Some("boolean") => Ok(Self::Boolean),
            Some("integer") => Ok(Self::Integer),
            Some("number") => Ok(Self::Number),
            Some("string") => Ok(Self::String),
            Some("array") => Ok(Self::Array(Box::new(
                object
                    .get("items")
                    .map(Self::from_json)
                    .transpose()?
                    .unwrap_or(Self::Any),
            ))),
            Some("object") => {
                let mut properties = BTreeMap::new();
                if let Some(values) = object.get("properties") {
                    for (key, value) in values.as_object().ok_or_else(|| {
                        SchemaError::UnsupportedJson("properties must be an object".into())
                    })? {
                        properties.insert(key.clone(), Self::from_json(value)?);
                    }
                }
                let required_values = match object.get("required") {
                    Some(value) => value
                        .as_array()
                        .ok_or_else(|| {
                            SchemaError::UnsupportedJson("required must be an array".into())
                        })?
                        .clone(),
                    None => Vec::new(),
                };
                let required = required_values
                    .iter()
                    .map(|value| {
                        value.as_str().map(str::to_owned).ok_or_else(|| {
                            SchemaError::UnsupportedJson("required entries must be strings".into())
                        })
                    })
                    .collect::<Result<_, _>>()?;
                let additional = object
                    .get("additionalProperties")
                    .and_then(|value| value.as_bool())
                    .unwrap_or(true);
                Ok(Self::Object {
                    properties,
                    required,
                    additional_properties: additional,
                })
            }
            Some(other) => Err(SchemaError::UnsupportedJson(other.into())),
        }
    }

    fn validate(&self, value: &AgentValue, path: String) -> Result<(), SchemaError> {
        let mismatch = |reason: &str| {
            Err(SchemaError::Validation {
                path: path.clone(),
                reason: reason.into(),
            })
        };
        match self {
            Self::Any => Ok(()),
            Self::Null if matches!(value, AgentValue::Null) => Ok(()),
            Self::Boolean if matches!(value, AgentValue::Bool(_)) => Ok(()),
            Self::Integer if matches!(value, AgentValue::Integer(_)) => Ok(()),
            Self::Number if matches!(value, AgentValue::Integer(_) | AgentValue::Float(_)) => {
                Ok(())
            }
            Self::String if matches!(value, AgentValue::Text(_) | AgentValue::Symbol(_)) => Ok(()),
            Self::Bytes if matches!(value, AgentValue::Bytes(_)) => Ok(()),
            Self::Media if matches!(value, AgentValue::Media(_)) => Ok(()),
            Self::Array(item) => match value {
                AgentValue::List(values) => {
                    values.iter().enumerate().try_for_each(|(index, value)| {
                        item.validate(value, format!("{path}[{index}]"))
                    })
                }
                _ => mismatch("expected list"),
            },
            Self::Object {
                properties,
                required,
                additional_properties,
            } => match value {
                AgentValue::Map(values) => {
                    for key in required {
                        if !values.contains_key(key) {
                            return mismatch(&format!("missing required property {key}"));
                        }
                    }
                    for (key, value) in values {
                        match properties.get(key) {
                            Some(schema) => schema.validate(value, format!("{path}.{key}"))?,
                            None if !additional_properties => {
                                return mismatch(&format!("unknown property {key}"))
                            }
                            None => {}
                        }
                    }
                    Ok(())
                }
                _ => mismatch("expected object"),
            },
            Self::Union(values) => {
                if values
                    .iter()
                    .any(|schema| schema.validate(value, path.clone()).is_ok())
                {
                    Ok(())
                } else {
                    mismatch("no union branch matched")
                }
            }
            Self::Const(expected) if expected == value => Ok(()),
            Self::Ref(_) => Ok(()),
            _ => mismatch("type mismatch"),
        }
    }

    fn to_json(&self) -> Result<serde_json::Value, SchemaError> {
        use serde_json::json;
        Ok(match self {
            Self::Any => json!({}),
            Self::Null => json!({"type":"null"}),
            Self::Boolean => json!({"type":"boolean"}),
            Self::Integer => json!({"type":"integer"}),
            Self::Number => json!({"type":"number"}),
            Self::String => json!({"type":"string"}),
            Self::Bytes => json!({"type":"array","items":{"type":"integer"}}),
            Self::Media => json!({"type":"object","x-parrot-agent":"media"}),
            Self::Array(item) => json!({"type":"array","items": item.to_json()?}),
            Self::Object {
                properties,
                required,
                additional_properties,
            } => {
                json!({"type":"object","properties": properties.iter().map(|(key, value)| Ok((key.clone(), value.to_json()?))).collect::<Result<serde_json::Map<_, _>, SchemaError>>()?,"required":required,"additionalProperties":additional_properties})
            }
            Self::Union(values) => {
                json!({"oneOf": values.iter().map(Self::to_json).collect::<Result<Vec<_>, _>>()?})
            }
            Self::Const(value) => {
                json!({"const": value.to_tagged_json().map_err(|error| SchemaError::Serialization(error.to_string()))?})
            }
            Self::Ref(value) => json!({"$ref":value}),
        })
    }
}
