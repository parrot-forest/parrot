use crate::{
    Access, Binding, Contract, Datum, Error, Host, Mode, Number, Registry, Result, Schema,
};
use parrot_api::{
    typed::{ParrotMsgVariant, ParrotTypedDispatch},
    typed_channel::TypedActorRef,
};
use std::collections::BTreeMap;

/// Automatic Rust -> Scheme `Datum` conversion trait.
pub trait ToDatum {
    fn to_datum(&self) -> Result<Datum>;
}

/// Automatic Scheme `Datum` -> Rust conversion trait.
pub trait FromDatum: Sized {
    fn from_datum(datum: &Datum) -> Result<Self>;
}

/// Automatic `Schema` inference trait for typed actor/service bindings.
pub trait HasSchema {
    fn schema() -> Schema;
}

impl ToDatum for Datum {
    fn to_datum(&self) -> Result<Datum> {
        Ok(self.clone())
    }
}
impl FromDatum for Datum {
    fn from_datum(datum: &Datum) -> Result<Self> {
        Ok(datum.clone())
    }
}
impl HasSchema for Datum {
    fn schema() -> Schema {
        Schema::Portable
    }
}

impl ToDatum for bool {
    fn to_datum(&self) -> Result<Datum> {
        Ok(Datum::Boolean(*self))
    }
}
impl FromDatum for bool {
    fn from_datum(datum: &Datum) -> Result<Self> {
        match datum {
            Datum::Boolean(b) => Ok(*b),
            _ => Err(Error::InvalidValue),
        }
    }
}
impl HasSchema for bool {
    fn schema() -> Schema {
        Schema::Bool
    }
}

impl ToDatum for i64 {
    fn to_datum(&self) -> Result<Datum> {
        Ok(Datum::Number(Number::integer(*self)))
    }
}
impl FromDatum for i64 {
    fn from_datum(datum: &Datum) -> Result<Self> {
        match datum {
            Datum::Number(n) => {
                let int = n.as_integer().map_err(|_| Error::InvalidValue)?;
                i64::try_from(int).map_err(|_| Error::InvalidValue)
            }
            _ => Err(Error::InvalidValue),
        }
    }
}
impl HasSchema for i64 {
    fn schema() -> Schema {
        Schema::I64
    }
}

impl ToDatum for i32 {
    fn to_datum(&self) -> Result<Datum> {
        i64::from(*self).to_datum()
    }
}
impl FromDatum for i32 {
    fn from_datum(datum: &Datum) -> Result<Self> {
        i32::try_from(i64::from_datum(datum)?).map_err(|_| Error::InvalidValue)
    }
}
impl HasSchema for i32 {
    fn schema() -> Schema {
        Schema::I64
    }
}

impl ToDatum for f64 {
    fn to_datum(&self) -> Result<Datum> {
        if !self.is_finite() {
            return Err(Error::InvalidValue);
        }
        Ok(Datum::Number(Number::Inexact(*self)))
    }
}
impl FromDatum for f64 {
    fn from_datum(datum: &Datum) -> Result<Self> {
        match datum {
            Datum::Number(n) => {
                let f = n.as_f64();
                if f.is_finite() {
                    Ok(f)
                } else {
                    Err(Error::InvalidValue)
                }
            }
            _ => Err(Error::InvalidValue),
        }
    }
}
impl HasSchema for f64 {
    fn schema() -> Schema {
        Schema::F64
    }
}

impl ToDatum for String {
    fn to_datum(&self) -> Result<Datum> {
        Ok(Datum::String(self.clone()))
    }
}
impl ToDatum for &str {
    fn to_datum(&self) -> Result<Datum> {
        Ok(Datum::String((*self).to_string()))
    }
}
impl FromDatum for String {
    fn from_datum(datum: &Datum) -> Result<Self> {
        match datum {
            Datum::String(s) => Ok(s.clone()),
            _ => Err(Error::InvalidValue),
        }
    }
}
impl HasSchema for String {
    fn schema() -> Schema {
        Schema::Text
    }
}

impl ToDatum for Vec<u8> {
    fn to_datum(&self) -> Result<Datum> {
        Ok(Datum::Bytevector(self.clone()))
    }
}
impl FromDatum for Vec<u8> {
    fn from_datum(datum: &Datum) -> Result<Self> {
        match datum {
            Datum::Bytevector(b) => Ok(b.clone()),
            _ => Err(Error::InvalidValue),
        }
    }
}
impl HasSchema for Vec<u8> {
    fn schema() -> Schema {
        Schema::Bytes
    }
}

impl<T: ToDatum> ToDatum for Option<T> {
    fn to_datum(&self) -> Result<Datum> {
        match self {
            Some(v) => v.to_datum(),
            None => Ok(Datum::Boolean(false)),
        }
    }
}
impl<T: FromDatum> FromDatum for Option<T> {
    fn from_datum(datum: &Datum) -> Result<Self> {
        if matches!(datum, Datum::Boolean(false)) {
            Ok(None)
        } else {
            Ok(Some(T::from_datum(datum)?))
        }
    }
}
impl<T: HasSchema> HasSchema for Option<T> {
    fn schema() -> Schema {
        Schema::Optional(Box::new(T::schema()))
    }
}

impl<T: ToDatum> ToDatum for Vec<T> {
    fn to_datum(&self) -> Result<Datum> {
        let mut items = Vec::with_capacity(self.len());
        for item in self {
            items.push(item.to_datum()?);
        }
        Ok(Datum::List(items, None))
    }
}
impl<T: FromDatum> FromDatum for Vec<T> {
    fn from_datum(datum: &Datum) -> Result<Self> {
        let Datum::List(items, None) = datum else {
            return Err(Error::InvalidValue);
        };
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            out.push(T::from_datum(item)?);
        }
        Ok(out)
    }
}
impl<T: HasSchema> HasSchema for Vec<T> {
    fn schema() -> Schema {
        Schema::List(Box::new(T::schema()))
    }
}

impl<V: ToDatum> ToDatum for BTreeMap<String, V> {
    fn to_datum(&self) -> Result<Datum> {
        let mut rows = Vec::with_capacity(self.len());
        for (k, v) in self {
            rows.push(Datum::List(
                vec![Datum::String(k.clone()), v.to_datum()?],
                None,
            ));
        }
        Ok(Datum::List(rows, None))
    }
}

impl Registry {
    /// Zero-boilerplate typed ASK registration using `FromDatum` / `ToDatum` / `HasSchema`.
    pub fn typed_ask<A, M>(&mut self, key: &str, target: TypedActorRef<A, M>) -> Result<()>
    where
        A: ParrotTypedDispatch,
        M: ParrotMsgVariant<A> + FromDatum + HasSchema,
        M::Result: ToDatum + HasSchema,
    {
        let contract = Contract {
            input: M::schema(),
            output: M::Result::schema(),
            ..Contract::default()
        };
        self.ask(
            Binding::new(key, contract),
            target,
            |d| M::from_datum(&d),
            |r| r.to_datum(),
        )
    }

    /// Zero-boilerplate typed TELL registration using `FromDatum` / `HasSchema`.
    pub fn typed_tell<A, M>(&mut self, key: &str, target: TypedActorRef<A, M>) -> Result<()>
    where
        A: ParrotTypedDispatch,
        M: ParrotMsgVariant<A> + FromDatum + HasSchema,
    {
        let contract = Contract {
            input: M::schema(),
            output: Schema::Bool,
            access: Access::Write,
            ..Contract::default()
        };
        self.tell(Binding::new(key, contract), target, |d| M::from_datum(&d))
    }
}

impl Host {
    /// Export the registered capability & schema catalog as canonical JSON
    /// (compatible with `parrot-scheme-host-metadata` static tooling).
    pub fn export_metadata_json(&self) -> String {
        fn escape(s: &str) -> String {
            let mut out = String::with_capacity(s.len());
            for c in s.chars() {
                match c {
                    '"' => out.push_str("\\\""),
                    '\\' => out.push_str("\\\\"),
                    '\n' => out.push_str("\\n"),
                    '\r' => out.push_str("\\r"),
                    '\t' => out.push_str("\\t"),
                    other => out.push(other),
                }
            }
            out
        }
        fn schema_json(s: &Schema) -> String {
            match s {
                Schema::Portable => "\"portable\"".into(),
                Schema::Bool => "\"bool\"".into(),
                Schema::I64 => "\"i64\"".into(),
                Schema::F64 => "\"f64\"".into(),
                Schema::Rational => "\"rational\"".into(),
                Schema::Text => "\"text\"".into(),
                Schema::Symbol => "\"symbol\"".into(),
                Schema::Bytes => "\"bytes\"".into(),
                Schema::List(inner) => format!("{{\"list\":{}}}", schema_json(inner)),
                Schema::Vector(inner) => format!("{{\"vector\":{}}}", schema_json(inner)),
                Schema::Optional(inner) => format!("{{\"optional\":{}}}", schema_json(inner)),
                Schema::OneOf(opts) => {
                    let parts: Vec<_> = opts.iter().map(schema_json).collect();
                    format!("{{\"oneOf\":[{}]}}", parts.join(","))
                }
                Schema::Record(fields) => {
                    let parts: Vec<_> = fields
                        .iter()
                        .map(|(k, v)| {
                            format!(
                                "{{\"name\":\"{}\",\"schema\":{}}}",
                                escape(k),
                                schema_json(v)
                            )
                        })
                        .collect();
                    format!("{{\"record\":[{}]}}", parts.join(","))
                }
            }
        }
        let mut entries = Vec::new();
        for (key, op) in self.ops.iter() {
            let mode = match op.mode {
                Mode::Call => "call",
                Mode::Ask => "ask",
                Mode::Tell => "tell",
            };
            let access = match op.contract.access {
                Access::Read => "read",
                Access::Write => "write",
            };
            entries.push(format!(
                "{{\"key\":\"{}\",\"mode\":\"{}\",\"access\":\"{}\",\"input\":{},\"output\":{},\"maxBytes\":{},\"maxNodes\":{},\"maxConcurrent\":{}}}",
                escape(key),
                mode,
                access,
                schema_json(&op.contract.input),
                schema_json(&op.contract.output),
                op.contract.max_bytes,
                op.contract.max_nodes,
                op.contract.max_concurrent,
            ));
        }
        format!(
            "{{\"schemaVersion\":\"parrot-scheme-metadata/v1\",\"tenant\":\"{}\",\"operations\":[{}]}}",
            escape(&self.generation.tenant),
            entries.join(",")
        )
    }

    /// Export metadata for a `parrot-scheme-rust` [`NativeLibrary`] via the official
    /// `parrot-scheme-host-metadata` crate (`HostMetadata::document`).
    pub fn export_native_library_metadata(
        library: &parrot_scheme_rust::NativeLibrary,
    ) -> Result<String> {
        let doc = parrot_scheme_host_metadata::HostMetadata::document(library)
            .map_err(|e| Error::Component(e.to_string()))?;
        Ok(doc.as_json().to_string())
    }
}
