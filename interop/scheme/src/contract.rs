use crate::{Datum, Error, Result};
use std::collections::BTreeSet;

/// Structural constraints apply after portable-value checks and before dispatch.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Schema {
    #[default]
    Portable,
    Bool,
    I64,
    F64,
    Rational,
    Text,
    Symbol,
    Bytes,
    List(Box<Schema>),
    Vector(Box<Schema>),
    Optional(Box<Schema>),
    OneOf(Vec<Schema>),
    /// Ordered list of two-element (string, value) lists. Versioned by operation key.
    Record(Vec<(String, Schema)>),
}

impl Schema {
    /// Validate a schema once when installing a trusted component definition.
    pub fn validate_definition(&self) -> Result<()> {
        self.validate(0)
    }

    /// Validate one value without creating a VM or granting any operations.
    pub fn check_datum(&self, value: &Datum) -> Result<()> {
        self.validate_definition()?;
        crate::validate_portable_sexpr1(value)?;
        if self.accepts(value) {
            Ok(())
        } else {
            Err(Error::InvalidValue)
        }
    }

    fn validate(&self, depth: usize) -> Result<()> {
        if depth > 32 {
            return Err(Error::Limit);
        }
        match self {
            Self::List(inner) | Self::Vector(inner) | Self::Optional(inner) => {
                inner.validate(depth + 1)?
            }
            Self::OneOf(options) => {
                if options.is_empty() || options.len() > 64 {
                    return Err(Error::Limit);
                }
                for opt in options {
                    opt.validate(depth + 1)?;
                }
            }
            Self::Record(fields) => {
                let mut seen = BTreeSet::new();
                if fields.len() > 1365 {
                    return Err(Error::Limit);
                }
                for (name, field) in fields {
                    if name.is_empty() || name.len() > 128 || !seen.insert(name) {
                        return Err(Error::InvalidValue);
                    }
                    field.validate(depth + 2)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub(crate) fn accepts(&self, value: &Datum) -> bool {
        match (self, value) {
            (Self::I64, Datum::Number(n)) => n.as_integer().is_ok_and(|v| i64::try_from(v).is_ok()),
            (Self::F64, Datum::Number(crate::Number::Inexact(n))) => n.is_finite(),
            (Self::Rational, Datum::Number(crate::Number::Exact(_))) => true,
            (Self::Portable, _)
            | (Self::Text, Datum::String(_))
            | (Self::Symbol, Datum::Symbol(_))
            | (Self::Bool, Datum::Boolean(_))
            | (Self::Bytes, Datum::Bytevector(_)) => true,
            (Self::List(schema), Datum::List(items, None)) => {
                items.iter().all(|v| schema.accepts(v))
            }
            (Self::Vector(schema), Datum::Vector(items)) => items.iter().all(|v| schema.accepts(v)),
            (Self::Optional(schema), Datum::Boolean(false)) => {
                let _ = schema;
                true
            }
            (Self::Optional(schema), other) => schema.accepts(other),
            (Self::OneOf(options), other) => options.iter().any(|opt| opt.accepts(other)),
            (Self::Record(fields), Datum::List(items, None)) => {
                fields.len() == items.len()
                    && fields.iter().zip(items).all(|((name, schema), pair)| {
                        let Datum::List(pair, None) = pair else {
                            return false;
                        };
                        matches!(pair.as_slice(), [Datum::String(key), v] if key == name && schema.accepts(v))
                    })
            }
            _ => false,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Access {
    Read,
    /// Default to a potentially effectful operation.
    #[default]
    Write,
}

#[derive(Debug, Clone)]
pub struct Contract {
    pub input: Schema,
    pub output: Schema,
    pub access: Access,
    pub max_bytes: usize,
    pub max_nodes: usize,
    pub max_concurrent: usize,
}

impl Default for Contract {
    fn default() -> Self {
        Self {
            input: Schema::Portable,
            output: Schema::Portable,
            access: Access::Write,
            max_bytes: 65536,
            max_nodes: 4096,
            max_concurrent: 256,
        }
    }
}

impl Contract {
    pub(crate) fn validate(&self) -> Result<()> {
        if !(1..=65536).contains(&self.max_bytes)
            || !(1..=4096).contains(&self.max_nodes)
            || !(1..=65536).contains(&self.max_concurrent)
        {
            return Err(Error::Limit);
        }
        self.input.validate(0)?;
        self.output.validate(0)
    }

    pub(crate) fn check(
        &self,
        schema: &Schema,
        value: &Datum,
        profile: crate::ProtocolProfile,
    ) -> Result<()> {
        match profile {
            crate::ProtocolProfile::PortableV1 => {
                crate::value::bounded(value, self.max_nodes, self.max_bytes)?
            }
            crate::ProtocolProfile::PortableSExpr1 => {
                parrot_scheme_rust::verify_datum_pure(value, 32, self.max_nodes, self.max_bytes)
                    .map_err(|_| Error::Limit)?;
                if crate::render_portable_sexpr(value)?.len() > self.max_bytes {
                    return Err(Error::Limit);
                }
            }
        }
        if schema.accepts(value) {
            Ok(())
        } else {
            Err(Error::InvalidValue)
        }
    }
}

pub struct Binding<'a> {
    pub key: &'a str,
    pub contract: Contract,
}

impl<'a> Binding<'a> {
    pub fn new(key: &'a str, contract: Contract) -> Self {
        Self { key, contract }
    }
}

impl<'a> From<&'a str> for Binding<'a> {
    fn from(key: &'a str) -> Self {
        Self::new(key, Contract::default())
    }
}

impl<'a> From<&'a String> for Binding<'a> {
    fn from(key: &'a String) -> Self {
        key.as_str().into()
    }
}
