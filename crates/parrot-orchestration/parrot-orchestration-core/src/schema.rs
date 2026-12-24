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
    Media,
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

    pub fn scheme(
        id: impl Into<String>,
        version: u64,
        datum: Vec<u8>,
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
            source: SchemaSource::SchemeDatum(datum),
            kind,
        })
    }

    pub fn json_projection(
        id: impl Into<String>,
        version: u64,
        schema: serde_json::Value,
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
            source: SchemaSource::JsonProjection(schema),
            kind,
        })
    }

    pub fn validate(&self, value: &OrchestrationValue) -> Result<(), SchemaError> {
        if let SchemaSource::JsonProjection(schema) = &self.source {
            validate_json_schema(schema, value).map_err(|_| SchemaError::InvalidValue {
                schema: self.id.clone(),
            })?;
            return Ok(());
        }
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
            SchemaKind::Media => matches!(value, OrchestrationValue::Media(_)),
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

/// Validate the intentionally small JSON Schema subset used on the wire.
/// Supported keywords are `type`, `properties`, `required`, `items`,
/// `additionalProperties`, `enum`, `minimum`, `maximum` and `minLength`.
fn validate_json_schema(schema: &serde_json::Value, value: &OrchestrationValue) -> Result<(), ()> {
    let object = schema.as_object().ok_or(())?;
    if let Some(types) = object.get("type") {
        let matches = match types {
            serde_json::Value::String(kind) => json_type_matches(kind, value),
            serde_json::Value::Array(kinds) => kinds.iter().any(|kind| {
                kind.as_str()
                    .map(|kind| json_type_matches(kind, value))
                    .unwrap_or(false)
            }),
            _ => false,
        };
        if !matches {
            return Err(());
        }
    }
    if let Some(enumeration) = object.get("enum").and_then(serde_json::Value::as_array) {
        let encoded = json_projection(value)?;
        if !enumeration.iter().any(|candidate| candidate == &encoded) {
            return Err(());
        }
    }
    match value {
        OrchestrationValue::Map(map) => {
            if let Some(required) = object.get("required").and_then(serde_json::Value::as_array) {
                if required.iter().any(|key| {
                    key.as_str()
                        .map(|key| !map.contains_key(key))
                        .unwrap_or(true)
                }) {
                    return Err(());
                }
            }
            if let Some(properties) = object
                .get("properties")
                .and_then(serde_json::Value::as_object)
            {
                for (key, child_schema) in properties {
                    if let Some(child) = map.get(key) {
                        validate_json_schema(child_schema, child)?;
                    }
                }
            }
            if object
                .get("additionalProperties")
                .and_then(serde_json::Value::as_bool)
                == Some(false)
            {
                let properties = object
                    .get("properties")
                    .and_then(serde_json::Value::as_object)
                    .ok_or(())?;
                if map.keys().any(|key| !properties.contains_key(key)) {
                    return Err(());
                }
            }
        }
        OrchestrationValue::List(values) => {
            if let Some(items) = object.get("items") {
                for value in values {
                    validate_json_schema(items, value)?;
                }
            }
        }
        OrchestrationValue::Text(text) => {
            if object
                .get("minLength")
                .and_then(serde_json::Value::as_u64)
                .map(|min| text.chars().count() < min as usize)
                .unwrap_or(false)
            {
                return Err(());
            }
        }
        OrchestrationValue::Integer(number) => {
            if object
                .get("minimum")
                .and_then(serde_json::Value::as_i64)
                .map(|min| *number < min)
                .unwrap_or(false)
                || object
                    .get("maximum")
                    .and_then(serde_json::Value::as_i64)
                    .map(|max| *number > max)
                    .unwrap_or(false)
            {
                return Err(());
            }
        }
        OrchestrationValue::Number(number)
            if object
                .get("minimum")
                .and_then(serde_json::Value::as_f64)
                .map(|min| *number < min)
                .unwrap_or(false)
                || object
                    .get("maximum")
                    .and_then(serde_json::Value::as_f64)
                    .map(|max| *number > max)
                    .unwrap_or(false) =>
        {
            return Err(())
        }
        _ => {}
    }
    Ok(())
}

fn json_projection(value: &OrchestrationValue) -> Result<serde_json::Value, ()> {
    Ok(match value {
        OrchestrationValue::Null => serde_json::Value::Null,
        OrchestrationValue::Bool(v) => serde_json::Value::Bool(*v),
        OrchestrationValue::Integer(v) => serde_json::json!(v),
        OrchestrationValue::Number(v) if v.is_finite() => serde_json::json!(v),
        OrchestrationValue::Number(_) => return Err(()),
        OrchestrationValue::Text(v) => serde_json::Value::String(v.clone()),
        OrchestrationValue::Bytes(v) => {
            serde_json::Value::Array(v.iter().map(|byte| serde_json::json!(byte)).collect())
        }
        OrchestrationValue::Media(_) => return Err(()),
        OrchestrationValue::List(values) => serde_json::Value::Array(
            values
                .iter()
                .map(json_projection)
                .collect::<Result<_, _>>()?,
        ),
        OrchestrationValue::Map(values) => serde_json::Value::Object(
            values
                .iter()
                .map(|(key, value)| Ok((key.clone(), json_projection(value)?)))
                .collect::<Result<_, ()>>()?,
        ),
    })
}

fn json_type_matches(kind: &str, value: &OrchestrationValue) -> bool {
    matches!(
        (kind, value),
        ("null", OrchestrationValue::Null)
            | ("boolean", OrchestrationValue::Bool(_))
            | ("integer", OrchestrationValue::Integer(_))
            | (
                "number",
                OrchestrationValue::Integer(_) | OrchestrationValue::Number(_)
            )
            | ("string", OrchestrationValue::Text(_))
            | ("array", OrchestrationValue::List(_))
            | ("object", OrchestrationValue::Map(_))
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn validates_json_schema_subset() {
        let schema = SchemaDescriptor {
            id: "order".into(),
            version: 1,
            source: SchemaSource::JsonProjection(serde_json::json!({
                "type": "object",
                "required": ["status"],
                "properties": {"status": {"enum": ["approved", "rejected"]}},
                "additionalProperties": false
            })),
            kind: SchemaKind::Map,
        };
        let valid = OrchestrationValue::Map(BTreeMap::from([(
            "status".into(),
            OrchestrationValue::text("approved"),
        )]));
        assert!(schema.validate(&valid).is_ok());
        let invalid = OrchestrationValue::Map(BTreeMap::from([(
            "status".into(),
            OrchestrationValue::text("pending"),
        )]));
        assert!(schema.validate(&invalid).is_err());
    }
}
