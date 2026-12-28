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
    #[error("unsupported JSON Schema keyword: {0}")]
    UnsupportedJsonKeyword(String),
    #[error("invalid JSON Schema subset definition: {0}")]
    InvalidJsonDefinition(String),
    #[error("value does not satisfy schema {schema}")]
    InvalidValue { schema: String },
    #[error("scheme schema requires an admitted validator: {0}")]
    Unbound(String),
    #[error("schema registry rejected definition: {0}")]
    Registry(String),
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
        if datum.is_empty() || datum.len() > (1 << 20) - 28 || std::str::from_utf8(&datum).is_err()
        {
            return Err(SchemaError::Registry(
                "invalid Scheme source size or encoding".into(),
            ));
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
        validate_json_schema_definition(&schema)?;
        Ok(Self {
            id,
            version,
            source: SchemaSource::JsonProjection(schema),
            kind,
        })
    }

    pub fn validate_definition(&self) -> Result<(), SchemaError> {
        if self.id.trim().is_empty() {
            return Err(SchemaError::EmptyId);
        }
        if self.version == 0 {
            return Err(SchemaError::ZeroVersion);
        }
        match &self.source {
            SchemaSource::SchemeDatum(bytes)
                if bytes.is_empty()
                    || bytes.len() > (1 << 20) - 28
                    || std::str::from_utf8(bytes).is_err() =>
            {
                Err(SchemaError::Registry(
                    "invalid Scheme source size or encoding".into(),
                ))
            }
            SchemaSource::JsonProjection(schema) => validate_json_schema_definition(schema),
            _ => Ok(()),
        }
    }

    pub fn validate(&self, value: &OrchestrationValue) -> Result<(), SchemaError> {
        self.validate_definition()?;
        if matches!(self.source, SchemaSource::SchemeDatum(_)) {
            return Err(SchemaError::Unbound(self.id.clone()));
        }
        if let SchemaSource::JsonProjection(schema) = &self.source {
            validate_json_schema(schema, value).map_err(|_| SchemaError::InvalidValue {
                schema: self.id.clone(),
            })?;
            return Ok(());
        }
        self.validate_kind(value)
    }

    pub(crate) fn validate_kind(&self, value: &OrchestrationValue) -> Result<(), SchemaError> {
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
                    .and_then(serde_json::Value::as_object);
                if map.keys().any(|key| {
                    properties
                        .map(|properties| !properties.contains_key(key))
                        .unwrap_or(true)
                }) {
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
                .and_then(serde_json::Value::as_f64)
                .map(|min| (*number as f64) < min)
                .unwrap_or(false)
                || object
                    .get("maximum")
                    .and_then(serde_json::Value::as_f64)
                    .map(|max| (*number as f64) > max)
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

fn validate_json_schema_definition(schema: &serde_json::Value) -> Result<(), SchemaError> {
    let object = schema
        .as_object()
        .ok_or_else(|| SchemaError::InvalidJsonDefinition("schema must be a JSON object".into()))?;
    for key in object.keys() {
        if !matches!(
            key.as_str(),
            "type"
                | "properties"
                | "required"
                | "items"
                | "additionalProperties"
                | "enum"
                | "minimum"
                | "maximum"
                | "minLength"
        ) {
            return Err(SchemaError::UnsupportedJsonKeyword(key.clone()));
        }
    }
    if let Some(kind) = object.get("type") {
        let valid_kind = |kind: &serde_json::Value| {
            kind.as_str().is_some_and(|kind| {
                matches!(
                    kind,
                    "null" | "boolean" | "integer" | "number" | "string" | "array" | "object"
                )
            })
        };
        match kind {
            serde_json::Value::String(_) if valid_kind(kind) => {}
            serde_json::Value::Array(kinds)
                if !kinds.is_empty() && kinds.iter().all(valid_kind) => {}
            _ => {
                return Err(SchemaError::InvalidJsonDefinition(
                    "type must be a supported string or non-empty string array".into(),
                ))
            }
        }
    }
    if let Some(properties) = object.get("properties") {
        let properties = properties.as_object().ok_or_else(|| {
            SchemaError::InvalidJsonDefinition("properties must be an object".into())
        })?;
        for child in properties.values() {
            validate_json_schema_definition(child)?;
        }
    }
    if let Some(required) = object.get("required") {
        let required = required.as_array().ok_or_else(|| {
            SchemaError::InvalidJsonDefinition("required must be an array of strings".into())
        })?;
        if required.iter().any(|key| key.as_str().is_none()) {
            return Err(SchemaError::InvalidJsonDefinition(
                "required must be an array of strings".into(),
            ));
        }
        let mut names = std::collections::BTreeSet::new();
        if required
            .iter()
            .any(|key| key.as_str().map(|key| !names.insert(key)).unwrap_or(false))
        {
            return Err(SchemaError::InvalidJsonDefinition(
                "required must not contain duplicate property names".into(),
            ));
        }
    }
    if let Some(items) = object.get("items") {
        if !items.is_object() {
            return Err(SchemaError::InvalidJsonDefinition(
                "items must be a schema object".into(),
            ));
        }
        validate_json_schema_definition(items)?;
    }
    if let Some(additional) = object.get("additionalProperties") {
        if !additional.is_boolean() {
            return Err(SchemaError::InvalidJsonDefinition(
                "additionalProperties must be boolean".into(),
            ));
        }
    }
    if let Some(enumeration) = object.get("enum") {
        if !enumeration.is_array() || enumeration.as_array().is_some_and(std::vec::Vec::is_empty) {
            return Err(SchemaError::InvalidJsonDefinition(
                "enum must be a non-empty array".into(),
            ));
        }
    }
    for keyword in ["minimum", "maximum"] {
        if let Some(value) = object.get(keyword) {
            if !value.is_number() || value.as_f64().is_none() {
                return Err(SchemaError::InvalidJsonDefinition(format!(
                    "{keyword} must be a number"
                )));
            }
        }
    }
    if let (Some(minimum), Some(maximum)) = (
        object.get("minimum").and_then(serde_json::Value::as_f64),
        object.get("maximum").and_then(serde_json::Value::as_f64),
    ) {
        if minimum > maximum {
            return Err(SchemaError::InvalidJsonDefinition(
                "minimum must not exceed maximum".into(),
            ));
        }
    }
    if let Some(min_length) = object.get("minLength") {
        if min_length.as_u64().is_none() {
            return Err(SchemaError::InvalidJsonDefinition(
                "minLength must be a non-negative integer".into(),
            ));
        }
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

    #[test]
    fn rejects_unsupported_and_malformed_json_schema_definitions() {
        let unsupported = SchemaDescriptor::json_projection(
            "order",
            1,
            serde_json::json!({"type": "string", "pattern": "^ok$"}),
            SchemaKind::Text,
        );
        assert_eq!(
            unsupported,
            Err(SchemaError::UnsupportedJsonKeyword("pattern".into()))
        );

        let malformed = SchemaDescriptor::json_projection(
            "order",
            1,
            serde_json::json!({"required": ["ok", 3]}),
            SchemaKind::Map,
        );
        assert!(matches!(
            malformed,
            Err(SchemaError::InvalidJsonDefinition(message))
                if message == "required must be an array of strings"
        ));
    }

    #[test]
    fn direct_json_schema_projection_is_checked_before_value_validation() {
        let schema = SchemaDescriptor {
            id: "order".into(),
            version: 1,
            source: SchemaSource::JsonProjection(serde_json::json!({
                "type": "string",
                "pattern": "^ok$"
            })),
            kind: SchemaKind::Text,
        };
        assert_eq!(
            schema.validate(&OrchestrationValue::text("bad")),
            Err(SchemaError::UnsupportedJsonKeyword("pattern".into()))
        );
    }

    #[test]
    fn additional_properties_false_without_properties_allows_only_empty_objects() {
        let schema = SchemaDescriptor::json_projection(
            "empty-object",
            1,
            serde_json::json!({
                "type": "object",
                "additionalProperties": false
            }),
            SchemaKind::Map,
        )
        .unwrap();
        assert!(schema
            .validate(&OrchestrationValue::Map(BTreeMap::new()))
            .is_ok());
        assert!(schema
            .validate(&OrchestrationValue::Map(BTreeMap::from([(
                "unexpected".into(),
                OrchestrationValue::Bool(true),
            )])))
            .is_err());
    }

    #[test]
    fn integer_values_honor_fractional_numeric_bounds() {
        let schema = SchemaDescriptor::json_projection(
            "whole-number",
            1,
            serde_json::json!({
                "type": "integer",
                "minimum": 1.5,
                "maximum": 2.5
            }),
            SchemaKind::Integer,
        )
        .unwrap();
        assert!(schema.validate(&OrchestrationValue::Integer(1)).is_err());
        assert!(schema.validate(&OrchestrationValue::Integer(2)).is_ok());
        assert!(schema.validate(&OrchestrationValue::Integer(3)).is_err());
    }

    #[test]
    fn malformed_schema_definitions_reject_duplicate_required_empty_enum_and_reversed_bounds() {
        for definition in [
            serde_json::json!({"required": ["status", "status"]}),
            serde_json::json!({"enum": []}),
            serde_json::json!({"minimum": 4, "maximum": 3}),
        ] {
            assert!(matches!(
                SchemaDescriptor::json_projection("invalid", 1, definition, SchemaKind::Any),
                Err(SchemaError::InvalidJsonDefinition(_))
            ));
        }
    }
}
