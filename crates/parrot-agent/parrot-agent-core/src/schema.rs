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
    Exclusive(Vec<CanonicalSchema>),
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
    #[error("schema source and canonical representation disagree")]
    SourceMismatch,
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
    /// Construct a primitive schema without evaluating Scheme code.
    ///
    /// ```
    /// use parrot_agent_core::{AgentSchema, AgentValue, CanonicalSchema};
    /// let s = AgentSchema::from_scheme_datum("age", 1, b"(integer)".to_vec(), CanonicalSchema::Integer).unwrap();
    /// assert!(s.validate(&AgentValue::Integer(12)).is_ok());
    /// assert!(s.validate(&AgentValue::Null).is_err());
    /// ```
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
        let mut compatibility = compatibility;
        match &source {
            SchemaSource::SchemeDatum(datum) => {
                let literal = std::str::from_utf8(datum)
                    .map_err(|_| SchemaError::SourceMismatch)?
                    .trim();
                let expected = match literal {
                    "(any)" => Some(CanonicalSchema::Any),
                    "(boolean)" => Some(CanonicalSchema::Boolean),
                    "(integer)" => Some(CanonicalSchema::Integer),
                    "(number)" => Some(CanonicalSchema::Number),
                    "(string)" => Some(CanonicalSchema::String),
                    "(bytes)" => Some(CanonicalSchema::Bytes),
                    "(null)" => Some(CanonicalSchema::Null),
                    "(media)" => Some(CanonicalSchema::Media),
                    "" => return Err(SchemaError::SourceMismatch),
                    _ => None,
                };
                match expected {
                    Some(schema) if schema != canonical => return Err(SchemaError::SourceMismatch),
                    None => {
                        compatibility = SchemaCompatibility::Projection {
                            lossy: true,
                            reasons: vec!["unverified external Scheme datum".into()],
                        }
                    }
                    _ => (),
                }
            }
            SchemaSource::JsonSchema(json) if CanonicalSchema::from_json(json)? != canonical => {
                return Err(SchemaError::SourceMismatch)
            }
            _ => (),
        }
        if let Some(projection) = &json_projection {
            if CanonicalSchema::from_json(projection)? != canonical {
                return Err(SchemaError::SourceMismatch);
            }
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

    /// Conservative reader compatibility. Unproven widenings require migration.
    pub fn accepts_previous(&self, old: &Self) -> bool {
        self.schema_id == old.schema_id
            && (self == old
                || (self.version > old.version && self.canonical.accepts(&old.canonical)))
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
        value
            .validate(Default::default())
            .map_err(|e| SchemaError::Validation {
                path: "$".into(),
                reason: e.to_string(),
            })?;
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
    pub fn accepts(&self, old: &Self) -> bool {
        if self == old {
            return true;
        }
        match (self, old) {
            (Self::Any, _) | (Self::Number, Self::Integer) => true,
            (Self::Array(a), Self::Array(b)) => a.accepts(b),
            (Self::Union(items), v) => items.iter().any(|s| s.accepts(v)),
            (
                Self::Object {
                    properties: new,
                    required: req,
                    additional_properties: open,
                },
                Self::Object {
                    properties: prev,
                    required: was,
                    additional_properties: extra,
                },
            ) => {
                (!extra || *open)
                    && req.iter().all(|k| was.contains(k))
                    && prev
                        .iter()
                        .all(|(k, v)| new.get(k).map_or(*open, |s| s.accepts(v)))
                    && (!extra
                        || new
                            .iter()
                            .all(|(k, v)| prev.contains_key(k) || v == &Self::Any))
            }
            _ => false,
        }
    }

    fn from_json(value: &serde_json::Value) -> Result<Self, SchemaError> {
        let object = value
            .as_object()
            .ok_or_else(|| SchemaError::UnsupportedJson("schema must be an object".into()))?;
        if object.contains_key("x-parrot-agent") {
            for kind in [Self::Media, Self::Bytes] {
                if value == &kind.to_json()? {
                    return Ok(kind);
                }
            }
            return Err(SchemaError::UnsupportedJson("invalid extension".into()));
        }
        let typ = object.get("type");
        for key in object.keys() {
            let supported = match key.as_str() {
                "title" | "description" | "$schema" => object[key].is_string(),
                "type" => object[key].is_string(),
                "const" | "oneOf" | "anyOf" => object
                    .keys()
                    .all(|k| k == key || matches!(k.as_str(), "title" | "description" | "$schema")),
                "items" => typ.and_then(|v| v.as_str()) == Some("array"),
                "required" | "properties" | "additionalProperties" => {
                    typ.and_then(|v| v.as_str()) == Some("object")
                        && (key != "additionalProperties" || object[key].is_boolean())
                }
                _ => false,
            };
            if !supported {
                return Err(SchemaError::UnsupportedJson(key.clone()));
            }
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
            if values.is_empty() {
                return Err(SchemaError::UnsupportedJson("empty union".into()));
            }
            let branches = values
                .iter()
                .map(Self::from_json)
                .collect::<Result<Vec<_>, _>>()?;
            return Ok(if object.contains_key("oneOf") {
                Self::Exclusive(branches)
            } else {
                Self::Union(branches)
            });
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
            Self::Exclusive(items) => {
                if items
                    .iter()
                    .filter(|s| s.validate(value, path.clone()).is_ok())
                    .count()
                    == 1
                {
                    Ok(())
                } else {
                    mismatch("expected exactly one matching branch")
                }
            }
            Self::Ref(_) => mismatch("unresolved schema reference"),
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
            Self::Bytes => {
                json!({"type":"array","items":{"type":"integer"},"x-parrot-agent":"bytes"})
            }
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
                json!({"anyOf": values.iter().map(Self::to_json).collect::<Result<Vec<_>, _>>()?})
            }
            Self::Exclusive(values) => {
                json!({"oneOf": values.iter().map(Self::to_json).collect::<Result<Vec<_>, _>>()?})
            }
            Self::Const(value) => {
                json!({"const": value.to_tagged_json().map_err(|error| SchemaError::Serialization(error.to_string()))?})
            }
            Self::Ref(value) => json!({"$ref":value}),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn reject_ignored_constraints_and_distinguish_union_modes() {
        for obj in [
            json!({"type":"integer","minimum":1}),
            json!({"additionalProperties":false}),
            json!({"type":["string","integer"]}),
            json!({"oneOf":[]}),
        ] {
            assert!(AgentSchema::from_json("test", 1, obj).is_err());
        }
        let branches = json!([{"type":"integer"},{"type":"number"}]);
        for (name, expected) in [("oneOf", false), ("anyOf", true)] {
            let s = AgentSchema::from_json("test", 1, json!({(name):branches})).unwrap();
            assert_eq!(s.validate(&AgentValue::Integer(1)).is_ok(), expected);
        }
    }
    #[test]
    fn version_direction_and_projection_roundtrip() {
        let a = AgentSchema::from_scheme_datum(
            "id",
            1,
            b"(integer)".to_vec(),
            CanonicalSchema::Integer,
        )
        .unwrap();
        let b =
            AgentSchema::from_scheme_datum("id", 2, b"(number)".to_vec(), CanonicalSchema::Number)
                .unwrap();
        assert!(b.accepts_previous(&a));
        assert!(!a.accepts_previous(&b));
        for kind in [
            CanonicalSchema::Integer,
            CanonicalSchema::Bytes,
            CanonicalSchema::Media,
            CanonicalSchema::Union(vec![CanonicalSchema::Null, CanonicalSchema::Number]),
        ] {
            assert_eq!(
                CanonicalSchema::from_json(&kind.to_json().unwrap()).unwrap(),
                kind
            );
        }
    }
}
