use crate::{Datum, Error, Result};

/// The first protocol supports only exact i64, booleans, text, bytes and proper lists.
pub(crate) fn check(input: &Datum) -> Result<()> {
    bounded(input, 4096, 65536)
}

pub(crate) fn bounded(input: &Datum, mut nodes: usize, mut bytes: usize) -> Result<()> {
    fn visit(value: &Datum, depth: usize, remaining: &mut usize, bytes: &mut usize) -> Result<()> {
        if depth > 32 || *remaining == 0 {
            return Err(Error::Limit);
        }
        *remaining -= 1;
        let len = match value {
            Datum::String(s) => s.len(),
            Datum::Bytevector(b) => b.len(),
            Datum::Boolean(_) => 1,
            Datum::Number(n) => {
                i64::try_from(n.as_integer().map_err(|_| Error::InvalidValue)?)
                    .map_err(|_| Error::InvalidValue)?;
                8
            }
            Datum::List(items, None) => {
                if items.len() > *remaining {
                    return Err(Error::Limit);
                }
                for item in items {
                    visit(item, depth + 1, remaining, bytes)?;
                }
                0
            }
            _ => return Err(Error::InvalidValue),
        };
        *bytes = bytes.checked_sub(len).ok_or(Error::Limit)?;
        Ok(())
    }
    visit(input, 0, &mut nodes, &mut bytes)
}
