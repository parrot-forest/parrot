use parrot_scheme::{
    Access, Binding, Contract, Datum, Error, Mode, Number, Registry, Result, Schema,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

const KEY: &str = "app.echo/v1";
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}
fn list(items: Vec<Datum>) -> Datum {
    Datum::List(items, None)
}
fn field(key: &str, value: Datum) -> Datum {
    list(vec![Datum::String(key.into()), value])
}
fn number(i: i64) -> Datum {
    Datum::Number(Number::integer(i))
}

#[tokio::test]
async fn component_contracts_honor_profile_numeric_types_and_quotas() -> Result<()> {
    use parrot_scheme::{HostOptions, ProtocolProfile, parse_portable_sexpr};
    let registry = || -> Result<Registry> {
        let mut registry = Registry::new();
        for (key, shape) in [
            ("app.int/v1", Schema::I64),
            ("app.float/v1", Schema::F64),
            ("app.rational/v1", Schema::Rational),
            ("app.data/v1", Schema::Portable),
        ] {
            let contract = Contract {
                input: shape.clone(),
                output: shape,
                max_nodes: 3,
                max_bytes: 32,
                ..Default::default()
            };
            registry.function(Binding::new(key, contract), Ok)?;
        }
        Ok(registry)
    };
    let rational = parse_portable_sexpr("1/3")?;
    let default = registry()?.build();
    let legacy = default.scope(&["app.rational/v1"], deadline())?;
    assert!(
        legacy
            .invoke("app.rational/v1", rational.clone())
            .await
            .is_err()
    );
    let host = registry()?.build_with_options(
        HostOptions::default().with_protocol_profile(ProtocolProfile::PortableSExpr1),
    )?;
    let ctx = host.scope(
        &[
            "app.int/v1",
            "app.float/v1",
            "app.rational/v1",
            "app.data/v1",
        ],
        deadline(),
    )?;
    assert_eq!(
        ctx.invoke("app.rational/v1", rational.clone()).await?,
        rational
    );
    for (key, invalid) in [
        ("app.int/v1", rational.clone()),
        ("app.int/v1", parse_portable_sexpr("9223372036854775808")?),
        ("app.float/v1", rational),
        ("app.rational/v1", Datum::Number(Number::Inexact(0.5))),
        ("app.data/v1", list(vec![number(1), number(2), number(3)])),
        ("app.data/v1", Datum::String("x".repeat(33))),
    ] {
        assert!(ctx.invoke(key, invalid).await.is_err());
    }
    Ok(())
}

#[tokio::test]
async fn records_validate_order_limits_and_return_types_across_vm() -> Result<()> {
    let mut reg = Registry::new();
    let shape = Schema::Record(vec![
        ("title".into(), Schema::Text),
        ("data".into(), Schema::Bytes),
        ("numbers".into(), Schema::List(Box::new(Schema::I64))),
        ("ok".into(), Schema::Bool),
    ]);
    let binding = Binding::new(
        KEY,
        Contract {
            input: shape.clone(),
            output: shape,
            access: Access::Read,
            max_bytes: 64,
            max_nodes: 15,
            ..Default::default()
        },
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    reg.function(binding, move |v| {
        count.fetch_add(1, Ordering::SeqCst);
        Ok(v)
    })?;
    let other = "app.echo/v2";
    reg.function(
        Binding::new(
            other,
            Contract {
                output: Schema::Bool,
                ..Default::default()
            },
        ),
        Ok,
    )?;
    let host = reg.build();
    let (mode, contract) = host.describe(KEY).unwrap();
    assert_eq!(mode, Mode::Call);
    assert_eq!(contract.access, Access::Read);
    assert!(matches!(
        host.scope(&["app.echo/v3"], deadline()),
        Err(Error::Denied)
    ));
    let ctx = host.scope(&[KEY, other], deadline())?;
    let fields = vec![
        field("title", Datum::String("A中".into())),
        field("data", Datum::Bytevector(vec![0, 255])),
        field("numbers", list(vec![number(i64::MIN), number(i64::MAX)])),
        field("ok", Datum::Boolean(false)),
    ];
    let script = r#"(import (rnrs) (parrot actor) (parrot component))
        (component-call "app.echo/v1" (request))"#;
    let valid = list(fields.clone());
    assert_eq!(ctx.run("roundtrip", script, valid.clone()).await?, valid);
    for change in 0..6 {
        let mut invalid = fields.clone();
        match change {
            0 => invalid.swap(0, 1),
            1 => invalid[1] = invalid[0].clone(),
            2 => invalid[0] = field("title", Datum::Boolean(true)),
            3 => invalid[1] = field("data", Datum::Bytevector(vec![0; 60])),
            4 => invalid[2] = field("numbers", list(vec![number(1); 3])),
            _ => {
                invalid.pop();
            }
        }
        assert!(matches!(
            ctx.run("reject", script, list(invalid)).await,
            Err(Error::InvalidValue | Error::Limit)
        ));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        ctx.invoke(other, number(1)).await,
        Err(Error::InvalidValue)
    ));
    Ok(())
}

#[tokio::test]
async fn nonportable_values_do_not_enter_the_handler() -> Result<()> {
    let mut reg = Registry::new();
    reg.function(KEY, |_| panic!("illegal dispatch"))?;
    let host = reg.build();
    let ctx = host.scope(&[KEY], deadline())?;
    for expression in [
        "9223372036854775808",
        "-9223372036854775809",
        "1.5",
        "(cons 1 2)",
        "(let ((x (list 1))) (set-cdr! x x) x)",
        "(lambda () 0)",
    ] {
        let source = format!(
            r#"(import (rnrs) (rnrs mutable-pairs) (parrot component))
                    (component-call "app.echo/v1" {expression})"#
        );
        let result = ctx.run("bad", &source, Datum::Boolean(true)).await;
        match expression {
            s if s.contains("set-cdr!") => assert!(
                matches!(&result, Err(Error::Scheme(e))
                if e.message.contains("Cyclic value")),
                "{result:?}"
            ),
            s if s.contains("lambda") => assert!(
                matches!(&result, Err(Error::Scheme(e))
                if e.message.contains("Procedure")),
                "{result:?}"
            ),
            _ => assert!(
                matches!(result, Err(Error::InvalidValue)),
                "{expression} {result:?}"
            ),
        }
    }
    let mut nested = number(1);
    for _ in 0..33 {
        nested = list(vec![nested]);
    }
    for v in [
        nested,
        list(vec![number(0); 4096]),
        Datum::String("中".repeat(22000)),
    ] {
        assert!(matches!(ctx.invoke(KEY, v).await, Err(Error::Limit)));
    }
    Ok(())
}

#[test]
fn no_partial_or_ambiguous_contracts() -> Result<()> {
    let mut reg = Registry::new();
    let invalid = Schema::Record(vec![("x".into(), Schema::Bool), ("x".into(), Schema::Bool)]);
    for contract in [
        Contract {
            input: invalid,
            ..Default::default()
        },
        Contract {
            max_concurrent: 0,
            ..Default::default()
        },
        Contract {
            max_bytes: 65537,
            ..Default::default()
        },
    ] {
        assert!(reg.function(Binding::new(KEY, contract), Ok).is_err());
    }
    reg.function(KEY, Ok)?;
    let read = Contract {
        access: Access::Read,
        ..Default::default()
    };
    assert!(matches!(
        reg.scheme(
            Binding::new("app.read/v1", read),
            &[KEY],
            "(import (rnrs)) #t"
        ),
        Err(Error::Denied)
    ));
    assert!(matches!(reg.function(KEY, Ok), Err(Error::Duplicate)));
    Ok(())
}

#[tokio::test]
async fn cancelled_waiter_releases_the_only_permit() -> Result<()> {
    let mut reg = Registry::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    reg.service(
        Binding::new(
            KEY,
            Contract {
                max_concurrent: 1,
                ..Default::default()
            },
        ),
        move |_, v| {
            let n = count.fetch_add(1, Ordering::SeqCst);
            async move {
                if n == 0 {
                    std::future::pending::<()>().await;
                }
                Ok(v)
            }
        },
    )?;
    let host = reg.build();
    let ctx = host.scope(&[KEY], deadline())?;
    let mut first = Box::pin(ctx.invoke(KEY, number(1)));
    std::future::poll_fn(|cx| {
        assert!(first.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    assert!(matches!(ctx.invoke(KEY, number(2)).await, Err(Error::Busy)));
    drop(first);
    assert_eq!(ctx.invoke(KEY, number(3)).await?, number(3));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    Ok(())
}
