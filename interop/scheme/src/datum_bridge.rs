use crate::{Datum, Error, Number, Result};
use parrot_scheme_rust::{DatumReader, Limits, verify_datum_pure};

/// Parrot S-Expr 1.0 (`+datum`) maximum wire payload budget (1 MiB - 28 B frame header).
pub const MAX_DATUM_WIRE_BYTES: usize = (1024 * 1024) - 28;
pub const MAX_DATUM_DEPTH: usize = 64;
pub const DATUM_SUFFIX: &str = "+datum";

/// Validate a `Datum` under Parrot S-Expr 1.0 (L0 `DATA_ONLY`) rules:
/// pure data only (booleans, exact/inexact finite numbers, UTF-8 strings, symbols,
/// proper/dotted lists, vectors, bytevectors), bounded depth & byte size.
pub fn validate_portable_sexpr1(datum: &Datum) -> Result<()> {
    verify_datum_pure(datum, MAX_DATUM_DEPTH, 65_536, MAX_DATUM_WIRE_BYTES)
        .map_err(|_| Error::InvalidValue)?;
    fn walk(d: &Datum, depth: usize, nodes: &mut usize, bytes: &mut usize) -> Result<()> {
        if depth > MAX_DATUM_DEPTH || *nodes == 0 {
            return Err(Error::Limit);
        }
        *nodes -= 1;
        let cost = match d {
            Datum::Boolean(_) => 2,
            Datum::Number(n) => {
                if !n.as_f64().is_finite() {
                    return Err(Error::InvalidValue);
                }
                16
            }
            Datum::String(s) | Datum::Symbol(s) => s.len() + 2,
            Datum::Bytevector(b) => b.len() * 4 + 6,
            Datum::List(items, tail) => {
                for item in items {
                    walk(item, depth + 1, nodes, bytes)?;
                }
                if let Some(t) = tail {
                    walk(t, depth + 1, nodes, bytes)?;
                }
                2
            }
            Datum::Vector(items) => {
                for item in items {
                    walk(item, depth + 1, nodes, bytes)?;
                }
                3
            }
            _ => return Err(Error::InvalidValue),
        };
        *bytes = bytes.checked_sub(cost).ok_or(Error::Limit)?;
        Ok(())
    }
    let mut nodes = 65_536usize;
    let mut bytes = MAX_DATUM_WIRE_BYTES;
    walk(datum, 0, &mut nodes, &mut bytes)
}

/// Parse a single Parrot S-Expr 1.0 (L0 `DATA_ONLY`) datum with zero VM evaluation.
pub fn parse_portable_sexpr(input: &str) -> Result<Datum> {
    if input.len() > MAX_DATUM_WIRE_BYTES {
        return Err(Error::Limit);
    }
    let limits = Limits {
        source_bytes: MAX_DATUM_WIRE_BYTES,
        syntax_depth: MAX_DATUM_DEPTH,
        syntax_nodes: 65_536,
        number_bits: 256,
        ..Default::default()
    };
    let mut reader = DatumReader::new("datum.sexp", input, limits)?;
    let forms = reader.read_all()?;
    let [single] = forms.as_slice() else {
        return Err(Error::InvalidValue);
    };
    let datum = single.value.clone();
    validate_portable_sexpr1(&datum)?;
    Ok(datum)
}

/// Render a `Datum` to canonical Parrot S-Expr 1.0 UTF-8 text (matching `parrot-remote::sexpr`).
pub fn render_portable_sexpr(datum: &Datum) -> Result<String> {
    validate_portable_sexpr1(datum)?;
    let mut out = String::new();
    render_into(datum, &mut out)?;
    if out.len() > MAX_DATUM_WIRE_BYTES {
        return Err(Error::Limit);
    }
    Ok(out)
}

fn render_into(datum: &Datum, out: &mut String) -> Result<()> {
    match datum {
        Datum::Boolean(true) => out.push_str("#t"),
        Datum::Boolean(false) => out.push_str("#f"),
        Datum::Number(n) => out.push_str(&n.write()),
        Datum::String(s) => {
            out.push('"');
            for ch in s.chars() {
                match ch {
                    '"' => out.push_str("\\\""),
                    '\\' => out.push_str("\\\\"),
                    '\n' => out.push_str("\\n"),
                    '\r' => out.push_str("\\r"),
                    '\t' => out.push_str("\\t"),
                    c => out.push(c),
                }
            }
            out.push('"');
        }
        Datum::Symbol(s) => out.push_str(s),
        Datum::List(items, tail) => {
            out.push('(');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(' ');
                }
                render_into(item, out)?;
            }
            if let Some(t) = tail {
                out.push_str(" . ");
                render_into(t, out)?;
            }
            out.push(')');
        }
        Datum::Vector(items) => {
            out.push_str("#(");
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(' ');
                }
                render_into(item, out)?;
            }
            out.push(')');
        }
        Datum::Bytevector(bytes) => {
            out.push_str("#vu8(");
            for (i, b) in bytes.iter().enumerate() {
                if i > 0 {
                    out.push(' ');
                }
                out.push_str(&b.to_string());
            }
            out.push(')');
        }
        _ => return Err(Error::InvalidValue),
    }
    Ok(())
}

/// Look up a key in a Scheme alist `((k . v) ...)` or `((k v) ...)`.
pub fn alist_get<'a>(datum: &'a Datum, key: &str) -> Option<&'a Datum> {
    let Datum::List(entries, None) = datum else {
        return None;
    };
    for entry in entries {
        match entry {
            Datum::List(head, Some(tail)) if head.len() == 1 => match &head[0] {
                Datum::Symbol(s) | Datum::String(s) if s == key => return Some(tail.as_ref()),
                _ => {}
            },
            Datum::List(pair, None) if pair.len() == 2 => match &pair[0] {
                Datum::Symbol(s) | Datum::String(s) if s == key => return Some(&pair[1]),
                _ => {}
            },
            _ => {}
        }
    }
    None
}

/// Convenience helper for building a dotted alist pair `(key . value)`.
pub fn alist_pair(key: impl Into<String>, value: Datum) -> Datum {
    Datum::List(vec![Datum::Symbol(key.into())], Some(Box::new(value)))
}

/// Helper to build an exact integer `Datum`.
pub fn datum_i64(value: i64) -> Datum {
    Datum::Number(Number::integer(value))
}
