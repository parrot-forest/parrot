// SPDX-License-Identifier: AGPL-3.0-only
use parrot_scheme::{Binding, Contract, Datum, Error, Number, Registry, Result, Schema};
pub const TEMP: &str = "units.to-f/v1";
pub const SIZE: &str = "text.scalars/v1";
pub const REVIEW: &str = "review.run/v1";
pub const SINGLE: &str = r#"(import (rnrs) (parrot actor) (parrot component))
    (component-call "units.to-f/v1" (request))"#;
pub const NESTED: &str = r#"(import (rnrs) (parrot actor) (parrot component))
    (+ 1 (component-call "review.run/v1" (request)))"#;
const INNER: &str = r#"(import (rnrs) (parrot actor) (parrot component))
    (* 2 (component-call "text.scalars/v1" (request)))"#;

pub fn number(i: i64) -> Datum {
    Datum::Number(Number::integer(i))
}

pub fn baseline() -> Result<Registry> {
    let mut reg = Registry::new();
    reg.function(TEMP, |v| {
        let Datum::Number(x) = v else {
            return Err(Error::InvalidValue);
        };
        let i: i64 = x
            .as_integer()?
            .try_into()
            .map_err(|_| Error::InvalidValue)?;
        i.checked_mul(9)
            .and_then(|n| (n / 5).checked_add(320))
            .map(number)
            .ok_or(Error::InvalidValue)
    })?;
    Ok(reg)
}

pub fn extend(reg: &mut Registry) -> Result<()> {
    let lengths = Contract {
        input: Schema::Text,
        output: Schema::I64,
        ..Default::default()
    };
    reg.function(Binding::new(SIZE, lengths), |v| {
        let Datum::String(text) = v else {
            return Err(Error::InvalidValue);
        };
        Ok(number(text.chars().count() as i64))
    })?;
    reg.service_with(REVIEW, &[SIZE], |ctx, v| async move {
        ctx.restrict(&[SIZE])?.run("inner", INNER, v).await
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[tokio::test]
    async fn independent_service_leaves_existing_calls_unchanged() -> Result<()> {
        for extended in [false, true] {
            let mut reg = baseline()?;
            if extended {
                extend(&mut reg)?;
            }
            let host = reg.build();
            let end = Instant::now() + Duration::from_secs(10);
            let old = host.scope(&[TEMP], end)?;
            assert_eq!(old.run("old", SINGLE, number(250)).await?, number(770));
            assert!(matches!(
                old.invoke(SIZE, Datum::String("A中".into())).await,
                Err(Error::Denied)
            ));
            if extended {
                let ctx = host.scope(&[SIZE, REVIEW], end)?;
                for (s, chars, bytes) in [
                    ("", 0, 0),
                    ("A中", 2, 4),
                    ("e\u{301}", 2, 3),
                    ("\u{1f310}", 1, 4),
                ] {
                    assert_eq!(s.len(), bytes);
                    assert_eq!(
                        ctx.invoke(SIZE, Datum::String(s.into())).await?,
                        number(chars)
                    );
                }
                assert!(matches!(
                    ctx.invoke(SIZE, number(10)).await,
                    Err(Error::InvalidValue)
                ));
                assert_eq!(
                    ctx.run("outer", NESTED, Datum::String("A中".into()))
                        .await?,
                    number(5)
                );
            } else {
                assert!(host.describe(SIZE).is_none());
            }
            host.drain(end).await?;
            let usage = host.usage();
            assert_eq!((usage.calls, usage.vms, host.metrics().pending), (0, 0, 0));
            println!("FLOW_EXTENSION extended={extended} original=770");
        }
        Ok(())
    }
}
