use crate::{Datum, Error, Result, datum_bridge::parse_portable_sexpr};
use parrot_scheme_rust::{EngineSecurityPolicy, Limits, Vm, VmTemplate, VmTemplateConfig};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

/// Canonical format-independent configuration value shared identically across
/// L0 `.sexp`, L1 `.ss`, and JSON/TOML loaders so `content_sha256` is format-invariant.
#[derive(Clone, Debug, PartialEq)]
pub enum CanonicalValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Array(Vec<CanonicalValue>),
    Object(BTreeMap<String, CanonicalValue>),
}

impl CanonicalValue {
    /// Deterministic canonical JSON encoding used to compute format-independent `content_sha256`.
    pub fn canonical_json(&self) -> String {
        let mut out = String::new();
        self.write_json(&mut out);
        out
    }

    pub fn content_sha256(&self) -> [u8; 32] {
        Sha256::digest(self.canonical_json().as_bytes()).into()
    }

    fn write_json(&self, out: &mut String) {
        match self {
            Self::Null => out.push_str("null"),
            Self::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            Self::Int(i) => out.push_str(&i.to_string()),
            Self::Float(f) => out.push_str(&f.to_string()),
            Self::Str(s) => {
                out.push('"');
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
                out.push('"');
            }
            Self::Array(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    item.write_json(out);
                }
                out.push(']');
            }
            Self::Object(map) => {
                out.push('{');
                for (i, (k, v)) in map.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    Self::Str(k.clone()).write_json(out);
                    out.push(':');
                    v.write_json(out);
                }
                out.push('}');
            }
        }
    }
}

/// Format-normalized loaded configuration with content hash & source level.
#[derive(Clone, Debug, PartialEq)]
pub struct LoadedConfig {
    pub value: CanonicalValue,
    pub content_sha256: [u8; 32],
    pub level: ConfigLevel,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigLevel {
    L0Sexp,
    L1Scheme,
    Json,
}

static L1_CONFIG_TEMPLATE: OnceLock<Arc<VmTemplate>> = OnceLock::new();

fn l1_config_template() -> Result<Arc<VmTemplate>> {
    if let Some(t) = L1_CONFIG_TEMPLATE.get() {
        return Ok(t.clone());
    }
    let cfg = VmTemplateConfig::with_policy(EngineSecurityPolicy::restricted_pure());
    let tpl = Arc::new(VmTemplate::try_new(cfg)?);
    let _ = L1_CONFIG_TEMPLATE.set(tpl.clone());
    Ok(L1_CONFIG_TEMPLATE.get().cloned().unwrap_or(tpl))
}

/// Unified L0 `.sexp` / L1 `.ss` / JSON configuration loader producing identical
/// `CanonicalValue` and `content_sha256` across formats.
pub struct ConfigLoader;

impl ConfigLoader {
    /// Load L0 `.sexp` static declarative configuration (zero VM evaluation).
    pub fn load_l0_sexp(source: &str) -> Result<LoadedConfig> {
        let datum = parse_portable_sexpr(source)?;
        let value = datum_to_canonical(&datum)?;
        let content_sha256 = value.content_sha256();
        Ok(LoadedConfig {
            value,
            content_sha256,
            level: ConfigLevel::L0Sexp,
        })
    }

    /// Load L1 `.ss` computable configuration DSL in an isolated `restricted_pure` (L1) sandbox.
    /// Zero filesystem/IO/network/host access; output must be pure data.
    pub fn load_l1_scheme(source: &str) -> Result<LoadedConfig> {
        let datum = Self::load_l1_datum(source)?;
        let value = datum_to_canonical(&datum)?;
        let content_sha256 = value.content_sha256();
        Ok(LoadedConfig {
            value,
            content_sha256,
            level: ConfigLevel::L1Scheme,
        })
    }

    /// Evaluate one pure configuration value, preserving alist order and
    /// duplicate keys for consumers that enforce a typed schema.
    pub fn load_l1_datum(source: &str) -> Result<Datum> {
        let tpl = l1_config_template()?;
        let mut vm = Vm::from_template(&tpl, Limits::default())?;
        let eval = vm.eval(source)?;
        if eval.objects.len() != 1 {
            return Err(Error::InvalidValue);
        }
        Ok(vm.export_value(&eval.objects[0])?)
    }

    /// Load a minimal JSON document into the exact same `CanonicalValue` representation
    /// to verify cross-format `content_sha256` isomorphism.
    pub fn load_json(source: &str) -> Result<LoadedConfig> {
        let mut p = JsonParser::new(source.as_bytes());
        let value = p.parse_value(0)?;
        p.skip_ws();
        if p.pos != p.bytes.len() {
            return Err(Error::InvalidValue);
        }
        let content_sha256 = value.content_sha256();
        Ok(LoadedConfig {
            value,
            content_sha256,
            level: ConfigLevel::Json,
        })
    }
}

/// Convert a Scheme `Datum` (supporting dotted alists `((k . v) ...)` and 2-element alists
/// `((k v) ...)`, vectors `#(...)`, lists, scalars) into a `CanonicalValue`.
pub fn datum_to_canonical(datum: &Datum) -> Result<CanonicalValue> {
    match datum {
        Datum::Boolean(b) => Ok(CanonicalValue::Bool(*b)),
        Datum::Number(n) => {
            if let Ok(i) = n.as_integer()
                && let Ok(v) = i64::try_from(i)
            {
                return Ok(CanonicalValue::Int(v));
            }
            let f = n.as_f64();
            if f.is_finite() {
                return Ok(CanonicalValue::Float(f));
            }
            Err(Error::InvalidValue)
        }
        Datum::String(s) => Ok(CanonicalValue::Str(s.clone())),
        Datum::Symbol(s) => {
            if s == "null" {
                Ok(CanonicalValue::Null)
            } else {
                Ok(CanonicalValue::Str(s.clone()))
            }
        }
        Datum::Vector(items) => {
            let mut arr = Vec::with_capacity(items.len());
            for item in items {
                arr.push(datum_to_canonical(item)?);
            }
            Ok(CanonicalValue::Array(arr))
        }
        Datum::List(items, None) => {
            if items.is_empty() {
                return Ok(CanonicalValue::Array(Vec::new()));
            }
            // In R6RS Scheme, `(tags . ("fast" "safe"))` normalizes to `(tags "fast" "safe")`.
            // Treat a list as an alist object when every entry is either `(k . v)` or `(sym e1 ...)`,
            // and at least one entry is a dotted pair or symbol-headed pair.
            let is_alist = items.iter().all(|it| match it {
                Datum::List(head, Some(_)) => {
                    head.len() == 1 && matches!(&head[0], Datum::Symbol(_) | Datum::String(_))
                }
                Datum::List(elems, None) => {
                    !elems.is_empty() && matches!(&elems[0], Datum::Symbol(_))
                }
                _ => false,
            }) && items.iter().any(|it| {
                matches!(it, Datum::List(_, Some(_)))
                    || matches!(it, Datum::List(elems, None) if !elems.is_empty() && matches!(&elems[0], Datum::Symbol(_)))
            });
            if is_alist {
                let mut map = BTreeMap::new();
                for it in items {
                    match it {
                        Datum::List(head, Some(tail)) => {
                            let key = match &head[0] {
                                Datum::Symbol(k) | Datum::String(k) => k.clone(),
                                _ => unreachable!(),
                            };
                            map.insert(key, datum_to_canonical(tail)?);
                        }
                        Datum::List(elems, None) => {
                            let key = match &elems[0] {
                                Datum::Symbol(k) | Datum::String(k) => k.clone(),
                                _ => unreachable!(),
                            };
                            let mut arr = Vec::with_capacity(elems.len().saturating_sub(1));
                            for e in &elems[1..] {
                                arr.push(datum_to_canonical(e)?);
                            }
                            map.insert(key, CanonicalValue::Array(arr));
                        }
                        _ => unreachable!(),
                    }
                }
                return Ok(CanonicalValue::Object(map));
            }
            let mut arr = Vec::with_capacity(items.len());
            for item in items {
                arr.push(datum_to_canonical(item)?);
            }
            Ok(CanonicalValue::Array(arr))
        }
        _ => Err(Error::InvalidValue),
    }
}

struct JsonParser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }
    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_whitespace() {
            self.pos += 1;
        }
    }
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }
    fn parse_value(&mut self, depth: usize) -> Result<CanonicalValue> {
        if depth > 64 {
            return Err(Error::Limit);
        }
        self.skip_ws();
        match self.peek().ok_or(Error::InvalidValue)? {
            b'{' => self.parse_object(depth + 1),
            b'[' => self.parse_array(depth + 1),
            b'"' => Ok(CanonicalValue::Str(self.parse_string()?)),
            b't' => self.expect_literal(b"true", CanonicalValue::Bool(true)),
            b'f' => self.expect_literal(b"false", CanonicalValue::Bool(false)),
            b'n' => self.expect_literal(b"null", CanonicalValue::Null),
            b'-' | b'0'..=b'9' => self.parse_number(),
            _ => Err(Error::InvalidValue),
        }
    }
    fn expect_literal(&mut self, lit: &[u8], val: CanonicalValue) -> Result<CanonicalValue> {
        if self.bytes[self.pos..].starts_with(lit) {
            self.pos += lit.len();
            Ok(val)
        } else {
            Err(Error::InvalidValue)
        }
    }
    fn parse_string(&mut self) -> Result<String> {
        if self.peek() != Some(b'"') {
            return Err(Error::InvalidValue);
        }
        self.pos += 1;
        let mut s = String::new();
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            self.pos += 1;
            match b {
                b'"' => return Ok(s),
                b'\\' => {
                    let esc = *self.bytes.get(self.pos).ok_or(Error::InvalidValue)?;
                    self.pos += 1;
                    match esc {
                        b'"' => s.push('"'),
                        b'\\' => s.push('\\'),
                        b'/' => s.push('/'),
                        b'n' => s.push('\n'),
                        b'r' => s.push('\r'),
                        b't' => s.push('\t'),
                        _ => return Err(Error::InvalidValue),
                    }
                }
                _ => {
                    let start = self.pos - 1;
                    let tail = std::str::from_utf8(&self.bytes[start..])
                        .map_err(|_| Error::InvalidValue)?;
                    let ch = tail.chars().next().ok_or(Error::InvalidValue)?;
                    s.push(ch);
                    self.pos = start + ch.len_utf8();
                }
            }
        }
        Err(Error::InvalidValue)
    }
    fn parse_number(&mut self) -> Result<CanonicalValue> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        let mut is_float = false;
        while let Some(b) = self.peek() {
            if b.is_ascii_digit() {
                self.pos += 1;
            } else if matches!(b, b'.' | b'e' | b'E' | b'+' | b'-') {
                is_float = true;
                self.pos += 1;
            } else {
                break;
            }
        }
        let raw =
            std::str::from_utf8(&self.bytes[start..self.pos]).map_err(|_| Error::InvalidValue)?;
        if is_float {
            let f: f64 = raw.parse().map_err(|_| Error::InvalidValue)?;
            if !f.is_finite() {
                return Err(Error::InvalidValue);
            }
            Ok(CanonicalValue::Float(f))
        } else {
            let i: i64 = raw.parse().map_err(|_| Error::InvalidValue)?;
            Ok(CanonicalValue::Int(i))
        }
    }
    fn parse_array(&mut self, depth: usize) -> Result<CanonicalValue> {
        self.pos += 1;
        let mut items = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(CanonicalValue::Array(items));
        }
        loop {
            items.push(self.parse_value(depth)?);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    return Ok(CanonicalValue::Array(items));
                }
                _ => return Err(Error::InvalidValue),
            }
        }
    }
    fn parse_object(&mut self, depth: usize) -> Result<CanonicalValue> {
        self.pos += 1;
        let mut map = BTreeMap::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(CanonicalValue::Object(map));
        }
        loop {
            self.skip_ws();
            let k = self.parse_string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(Error::InvalidValue);
            }
            self.pos += 1;
            let v = self.parse_value(depth)?;
            map.insert(k, v);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(CanonicalValue::Object(map));
                }
                _ => return Err(Error::InvalidValue),
            }
        }
    }
}
