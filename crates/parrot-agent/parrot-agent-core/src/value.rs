use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use thiserror::Error;

/// The canonical, language-neutral value model shared by Agent boundaries.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum AgentValue {
    Null,
    Bool(bool),
    Integer(i64),
    Float(f64),
    Text(String),
    Symbol(String),
    Bytes(Vec<u8>),
    Media(super::MediaRef),
    List(Vec<AgentValue>),
    Map(BTreeMap<String, AgentValue>),
    Reference { namespace: String, key: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ValueLimits {
    pub max_depth: usize,
    pub max_nodes: usize,
    pub max_encoded_bytes: usize,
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

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ValueError {
    #[error("value depth {actual} exceeds limit {limit}")]
    DepthExceeded { actual: usize, limit: usize },
    #[error("value node count {actual} exceeds limit {limit}")]
    NodesExceeded { actual: usize, limit: usize },
    #[error("value encoded size {actual} exceeds limit {limit}")]
    EncodedBytesExceeded { actual: usize, limit: usize },
    #[error("non-finite floating point value is not allowed")]
    NonFiniteFloat,
    #[error("invalid value JSON: {0}")]
    Json(String),
}

impl AgentValue {
    pub fn validate(&self, limits: ValueLimits) -> Result<(), ValueError> {
        let mut nodes = 0;
        self.validate_inner(0, &mut nodes, limits)?;
        let encoded = serde_json::to_vec(&self.to_tagged_json()?)
            .map_err(|error| ValueError::Json(error.to_string()))?;
        if encoded.len() > limits.max_encoded_bytes {
            return Err(ValueError::EncodedBytesExceeded {
                actual: encoded.len(),
                limit: limits.max_encoded_bytes,
            });
        }
        Ok(())
    }

    fn validate_inner(
        &self,
        depth: usize,
        nodes: &mut usize,
        limits: ValueLimits,
    ) -> Result<(), ValueError> {
        if depth > limits.max_depth {
            return Err(ValueError::DepthExceeded {
                actual: depth,
                limit: limits.max_depth,
            });
        }
        *nodes += 1;
        if *nodes > limits.max_nodes {
            return Err(ValueError::NodesExceeded {
                actual: *nodes,
                limit: limits.max_nodes,
            });
        }
        match self {
            Self::Float(value) if !value.is_finite() => Err(ValueError::NonFiniteFloat),
            Self::Media(media) => media
                .validate(super::MediaLimits::default())
                .map_err(|error| ValueError::Json(error.to_string())),
            Self::List(values) => values
                .iter()
                .try_for_each(|value| value.validate_inner(depth + 1, nodes, limits)),
            Self::Map(values) => values
                .values()
                .try_for_each(|value| value.validate_inner(depth + 1, nodes, limits)),
            _ => Ok(()),
        }
    }

    /// Explicit tagged JSON projection. Tags preserve values that JSON has no
    /// native representation for, instead of silently changing their meaning.
    pub fn to_tagged_json(&self) -> Result<serde_json::Value, ValueError> {
        use serde_json::{json, Map, Value};
        Ok(match self {
            Self::Null => Value::Null,
            Self::Bool(value) => json!(value),
            Self::Integer(value) => json!(value),
            Self::Float(value) if value.is_finite() => json!(value),
            Self::Float(_) => return Err(ValueError::NonFiniteFloat),
            Self::Text(value) => json!(value),
            Self::Symbol(value) => json!({ "$symbol": value }),
            Self::Bytes(value) => json!({ "$bytes": value }),
            Self::Media(value) => json!({ "$media": value }),
            Self::Reference { namespace, key } => {
                json!({ "$ref": { "namespace": namespace, "key": key } })
            }
            Self::List(values) => Value::Array(
                values
                    .iter()
                    .map(Self::to_tagged_json)
                    .collect::<Result<_, _>>()?,
            ),
            Self::Map(values) => {
                let mut map = Map::new();
                for (key, value) in values {
                    map.insert(key.clone(), value.to_tagged_json()?);
                }
                if map.keys().any(|k| k.starts_with('$')) {
                    json!({"$map":map})
                } else {
                    Value::Object(map)
                }
            }
        })
    }

    pub fn from_tagged_json(value: serde_json::Value) -> Result<Self, ValueError> {
        use serde_json::Value;
        Ok(match value {
            Value::Null => Self::Null,
            Value::Bool(value) => Self::Bool(value),
            Value::Number(value) if value.is_i64() => Self::Integer(value.as_i64().unwrap()),
            Value::Number(value) if value.is_f64() => Self::Float(value.as_f64().unwrap()),
            Value::Number(_) => return Err(ValueError::Json("unsupported JSON number".into())),
            Value::String(value) => Self::Text(value),
            Value::Array(values) => Self::List(
                values
                    .into_iter()
                    .map(Self::from_tagged_json)
                    .collect::<Result<_, _>>()?,
            ),
            Value::Object(mut values) => {
                if values.len() == 1 && values.contains_key("$map") {
                    values = values
                        .remove("$map")
                        .unwrap()
                        .as_object()
                        .cloned()
                        .ok_or_else(|| ValueError::Json("expected map".into()))?;
                } else if values.len() == 1 {
                    if let Some(value) = values.remove("$symbol") {
                        return value
                            .as_str()
                            .map(|value| Self::Symbol(value.to_owned()))
                            .ok_or_else(|| ValueError::Json("$symbol must be a string".into()));
                    }
                    if let Some(value) = values.remove("$bytes") {
                        let bytes = value
                            .as_array()
                            .ok_or_else(|| ValueError::Json("$bytes must be an array".into()))?
                            .iter()
                            .map(|value| {
                                value
                                    .as_u64()
                                    .and_then(|value| u8::try_from(value).ok())
                                    .ok_or_else(|| ValueError::Json("invalid byte".into()))
                            })
                            .collect::<Result<Vec<_>, _>>()?;
                        return Ok(Self::Bytes(bytes));
                    }
                    if let Some(value) = values.remove("$media") {
                        return serde_json::from_value(value)
                            .map(Self::Media)
                            .map_err(|error| ValueError::Json(error.to_string()));
                    }
                    if let Some(value) = values.remove("$ref") {
                        let reference: ReferenceJson = serde_json::from_value(value)
                            .map_err(|error| ValueError::Json(error.to_string()))?;
                        return Ok(Self::Reference {
                            namespace: reference.namespace,
                            key: reference.key,
                        });
                    }
                }
                Self::Map(
                    values
                        .into_iter()
                        .map(|(key, value)| Ok((key, Self::from_tagged_json(value)?)))
                        .collect::<Result<_, ValueError>>()?,
                )
            }
        })
    }
}

#[derive(Deserialize)]
struct ReferenceJson {
    namespace: String,
    key: String,
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn nested_reserved_maps_are_lossless() {
        for tag in ["$map", "$media", "$bytes", "$symbol", "$ref"] {
            let inner =
                AgentValue::Map([(tag.to_owned(), AgentValue::Text("literal".into()))].into());
            let outer = AgentValue::Map([("$map".into(), inner)].into());
            assert_eq!(
                AgentValue::from_tagged_json(outer.to_tagged_json().unwrap()).unwrap(),
                outer
            );
        }
    }
}
