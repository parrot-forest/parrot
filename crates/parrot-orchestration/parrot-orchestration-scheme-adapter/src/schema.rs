use crate::{to_datum, SchemeAdapterError};
use parrot_orchestration_core::{
    OrchestrationValue, SchemaDescriptor, SchemaError, SchemaKind, SchemaSource, SchemaValidator,
};
use parrot_scheme::{Datum, Schema};
use std::sync::Arc;

/// Compiles a data-only S-expression using the canonical host schema types.
/// The canonical source stays in the descriptor and survives serialization.
pub struct SchemeSchema {
    descriptor: SchemaDescriptor,
    shape: Constraint,
}

fn invalid() -> SchemeAdapterError {
    SchemeAdapterError::Conversion("invalid or unsupported Scheme schema".into())
}

impl SchemeSchema {
    /// Rebuild a deployment with the local portable reader. No host, VM
    /// capability, or executable validator is accepted from the sender.
    pub fn restore_registry(
        bytes: &[u8],
        trusted_digest: [u8; 32],
        scope: &str,
        revision: u64,
    ) -> Result<parrot_orchestration_core::SchemaRegistry, SchemaError> {
        parrot_orchestration_core::SchemaRegistry::restore_snapshot(
            bytes,
            trusted_digest,
            scope,
            revision,
            Self::compile_descriptor,
        )
    }

    /// Local compiler for registry restoration, including signed deployments.
    pub fn compile_descriptor(
        descriptor: &SchemaDescriptor,
    ) -> Result<Arc<dyn SchemaValidator>, SchemaError> {
        let invalid = || SchemaError::Unbound(descriptor.id.clone());
        let SchemaSource::SchemeDatum(source) = &descriptor.source else {
            return Err(invalid());
        };
        let source = std::str::from_utf8(source).map_err(|_| invalid())?;
        let compiled =
            Self::compile(&descriptor.id, descriptor.version, source).map_err(|_| invalid())?;
        if compiled.descriptor() != descriptor {
            return Err(invalid());
        }
        Ok(Arc::new(compiled))
    }

    pub fn compile(
        id: impl Into<String>,
        version: u64,
        source: &str,
    ) -> Result<Self, SchemeAdapterError> {
        let datum = parrot_scheme::parse_portable_sexpr(source).map_err(|_| invalid())?;
        Self::from_datum(id, version, &datum)
    }

    pub fn from_datum(
        id: impl Into<String>,
        version: u64,
        datum: &Datum,
    ) -> Result<Self, SchemeAdapterError> {
        let canonical = parrot_scheme::render_portable_sexpr(datum).map_err(|_| invalid())?;
        if parrot_scheme::parse_portable_sexpr(&canonical).map_err(|_| invalid())? != *datum {
            return Err(invalid());
        }
        let shape = compile_shape(datum)?;
        shape
            .host_schema()
            .validate_definition()
            .map_err(|_| invalid())?;
        let kind = match &shape {
            Constraint::Scalar(Schema::Bool) => SchemaKind::Bool,
            Constraint::Scalar(Schema::Text) => SchemaKind::Text,
            Constraint::Scalar(Schema::I64) => SchemaKind::Integer,
            Constraint::Scalar(Schema::F64) => SchemaKind::Number,
            Constraint::Scalar(Schema::Bytes) => SchemaKind::Bytes,
            Constraint::Record(_) => SchemaKind::Map,
            Constraint::List(_) => SchemaKind::List,
            Constraint::Null => SchemaKind::Null,
            Constraint::Media => SchemaKind::Media,
            _ => SchemaKind::Any,
        };
        let descriptor = SchemaDescriptor::scheme(id, version, canonical.into_bytes(), kind)
            .map_err(|e| SchemeAdapterError::Conversion(e.to_string()))?;
        Ok(Self { descriptor, shape })
    }

    pub fn descriptor(&self) -> &SchemaDescriptor {
        &self.descriptor
    }
}

fn form(datum: &Datum) -> Result<(&str, &[Datum]), SchemeAdapterError> {
    match datum {
        Datum::Symbol(name) => Ok((name, &[])),
        Datum::List(items, None) => match items.split_first() {
            Some((Datum::Symbol(name), args)) => Ok((name, args)),
            _ => Err(invalid()),
        },
        _ => Err(invalid()),
    }
}

// Maps and media use tagged lists on the wire. Keep their orchestration
// types until after matching, including inside a union or a container.
#[derive(PartialEq)]
enum Constraint {
    Scalar(Schema),
    Null,
    Media,
    List(Box<Self>),
    Record(Vec<(String, Self)>),
    OneOf(Vec<Self>),
}

impl Constraint {
    // Let parrot-scheme enforce its definition limits, field names and arity.
    fn host_schema(&self) -> Schema {
        match self {
            Self::Scalar(shape) => shape.clone(),
            Self::Null => Schema::Symbol,
            Self::Media => Schema::Portable,
            Self::List(item) => Schema::List(Box::new(item.host_schema())),
            Self::Record(fields) => Schema::Record(
                fields
                    .iter()
                    .map(|(key, child)| (key.clone(), child.host_schema()))
                    .collect(),
            ),
            Self::OneOf(branches) => {
                Schema::OneOf(branches.iter().map(Self::host_schema).collect())
            }
        }
    }
}

fn compile_shape(datum: &Datum) -> Result<Constraint, SchemeAdapterError> {
    use Constraint::*;
    Ok(match form(datum)? {
        ("any", []) => Scalar(Schema::Portable),
        ("null", []) => Null,
        ("media", []) => Media,
        ("bool", []) => Scalar(Schema::Bool),
        ("integer", []) => Scalar(Schema::I64),
        ("float", []) => Scalar(Schema::F64),
        ("number", []) => OneOf(vec![Scalar(Schema::I64), Scalar(Schema::F64)]),
        ("text", []) => Scalar(Schema::Text),
        ("bytes", []) => Scalar(Schema::Bytes),
        ("list", [inner]) => List(Box::new(compile_shape(inner)?)),
        ("one-of", branches) => OneOf(
            branches
                .iter()
                .map(compile_shape)
                .collect::<Result<_, _>>()?,
        ),
        ("record", fields) => {
            let mut compiled = Vec::with_capacity(fields.len());
            for field in fields {
                let Datum::List(pair, None) = field else {
                    return Err(invalid());
                };
                let [Datum::Symbol(key) | Datum::String(key), child] = pair.as_slice() else {
                    return Err(invalid());
                };
                compiled.push((key.clone(), compile_shape(child)?));
            }
            compiled.sort_by(|a, b| a.0.cmp(&b.0));
            Record(compiled)
        }
        _ => return Err(invalid()),
    })
}

// Never accept a user list shaped like a record or a tagged media object.
fn accepts(shape: &Constraint, value: &OrchestrationValue, datum: &Datum) -> bool {
    match (shape, value) {
        (Constraint::OneOf(branches), value) => branches.iter().any(|s| accepts(s, value, datum)),
        (Constraint::Record(fields), OrchestrationValue::Map(map)) => {
            // to_datum emits (map ("key" value) ...) in BTreeMap order.
            let Datum::List(items, None) = datum else {
                return false;
            };
            fields.len() == map.len()
                && items.len() == fields.len() + 1
                && fields.iter().zip(map).zip(&items[1..]).all(
                    |(((name, schema), (key, item)), pair)| {
                        let Datum::List(pair, None) = pair else {
                            return false;
                        };
                        name == key && pair.get(1).is_some_and(|v| accepts(schema, item, v))
                    },
                )
        }
        (Constraint::List(inner), OrchestrationValue::List(items)) => {
            let Datum::List(values, None) = datum else {
                return false;
            };
            values.len() == items.len()
                && items.iter().zip(values).all(|(v, d)| accepts(inner, v, d))
        }
        (Constraint::Null, OrchestrationValue::Null)
        | (Constraint::Media, OrchestrationValue::Media(_))
        | (Constraint::Scalar(Schema::Portable), _) => true,
        (
            Constraint::Scalar(_),
            OrchestrationValue::Media(_) | OrchestrationValue::Map(_) | OrchestrationValue::List(_),
        ) => false,
        (Constraint::Scalar(scalar), _) => scalar.check_datum(datum).is_ok(),
        _ => false,
    }
}

fn covers(target: &Constraint, source: &Constraint) -> bool {
    if matches!(target, Constraint::Scalar(Schema::Portable)) || target == source {
        return true;
    }
    match (target, source) {
        (_, Constraint::OneOf(branches)) => branches.iter().all(|s| covers(target, s)),
        (Constraint::OneOf(branches), _) => branches.iter().any(|s| covers(s, source)),
        (Constraint::List(a), Constraint::List(b)) => covers(a, b),
        (Constraint::Record(a), Constraint::Record(b)) => {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|((ka, va), (kb, vb))| ka == kb && covers(va, vb))
        }
        _ => false,
    }
}

impl SchemaValidator for SchemeSchema {
    fn descriptor(&self) -> &SchemaDescriptor {
        &self.descriptor
    }

    fn validate(&self, value: &OrchestrationValue) -> Result<(), SchemaError> {
        // Per-field checks cannot bound the aggregate wire representation.
        if to_datum(value).is_ok_and(|datum| {
            parrot_scheme::render_portable_sexpr(&datum).is_ok()
                && accepts(&self.shape, value, &datum)
        }) {
            Ok(())
        } else {
            Err(SchemaError::InvalidValue {
                schema: self.descriptor.id.clone(),
            })
        }
    }

    fn accepts_schema(&self, previous: &SchemaDescriptor) -> bool {
        let SchemaSource::SchemeDatum(source) = &previous.source else {
            return false;
        };
        let Ok(text) = std::str::from_utf8(source) else {
            return false;
        };
        let Ok(old) = Self::compile(&previous.id, previous.version, text) else {
            return false;
        };
        old.descriptor == *previous
            && (self.descriptor.kind == SchemaKind::Any || self.descriptor.kind == previous.kind)
            && covers(&self.shape, &old.shape)
    }
}
