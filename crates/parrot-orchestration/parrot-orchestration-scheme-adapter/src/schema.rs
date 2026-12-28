use crate::{to_datum, SchemeAdapterError};
use parrot_orchestration_core::{
    OrchestrationValue, SchemaDescriptor, SchemaError, SchemaKind, SchemaSource, SchemaValidator,
};
use parrot_scheme::{Datum, Schema};

/// Compiles a data-only S-expression using the canonical host schema types.
/// The canonical source stays in the descriptor and survives serialization.
pub struct SchemeSchema {
    descriptor: SchemaDescriptor,
    shape: Schema,
}

fn invalid() -> SchemeAdapterError {
    SchemeAdapterError::Conversion("invalid or unsupported Scheme schema".into())
}

impl SchemeSchema {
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
        let (kind, shape) = match form(datum)? {
            ("media", []) => (SchemaKind::Media, Schema::Portable),
            ("null", []) => (SchemaKind::Null, Schema::Portable),
            _ => {
                let shape = compile_shape(datum)?;
                let kind = match &shape {
                    Schema::Bool => SchemaKind::Bool,
                    Schema::Text => SchemaKind::Text,
                    Schema::I64 => SchemaKind::Integer,
                    Schema::F64 => SchemaKind::Number,
                    Schema::Bytes => SchemaKind::Bytes,
                    Schema::Record(_) => SchemaKind::Map,
                    Schema::List(_) => SchemaKind::List,
                    _ => SchemaKind::Any,
                };
                (kind, shape)
            }
        };
        shape.validate_definition().map_err(|_| invalid())?;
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

fn compile_shape(datum: &Datum) -> Result<Schema, SchemeAdapterError> {
    Ok(match form(datum)? {
        ("any", []) => Schema::Portable,
        ("bool", []) => Schema::Bool,
        ("integer", []) => Schema::I64,
        ("float", []) => Schema::F64,
        ("number", []) => Schema::OneOf(vec![Schema::I64, Schema::F64]),
        ("text", []) => Schema::Text,
        ("bytes", []) => Schema::Bytes,
        ("list", [inner]) => Schema::List(Box::new(compile_shape(inner)?)),
        ("one-of", branches) => Schema::OneOf(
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
            Schema::Record(compiled)
        }
        _ => return Err(invalid()),
    })
}

// Never accept a user list shaped like a record or a tagged media object.
fn accepts(shape: &Schema, value: &OrchestrationValue) -> bool {
    match (shape, value) {
        (Schema::OneOf(branches), value) => branches.iter().any(|s| accepts(s, value)),
        (Schema::Record(fields), OrchestrationValue::Map(map)) => {
            fields.len() == map.len()
                && fields
                    .iter()
                    .all(|(name, schema)| map.get(name).is_some_and(|item| accepts(schema, item)))
        }
        (Schema::List(inner), OrchestrationValue::List(items)) => {
            items.iter().all(|v| accepts(inner, v))
        }
        (Schema::Record(_) | Schema::List(_), _) => false,
        _ => to_datum(value).is_ok_and(|datum| shape.check_datum(&datum).is_ok()),
    }
}

fn covers(target: &Schema, source: &Schema) -> bool {
    if target == source {
        return true;
    }
    match (target, source) {
        (_, Schema::OneOf(branches)) => branches.iter().all(|s| covers(target, s)),
        (Schema::OneOf(branches), _) => branches.iter().any(|s| covers(s, source)),
        (Schema::List(a), Schema::List(b)) => covers(a, b),
        (Schema::Record(a), Schema::Record(b)) => {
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
        if accepts(&self.shape, value) {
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
