use parrot_scheme::{
    AdmittedModule, Binding, Contract, Datum, Error, Number, Registry, Result, Schema,
};
use sha2::{Digest, Sha256};
use std::time::{Duration, Instant};

const SOURCE: &str = r#"(library (thermal (1))
    (export convert)
    (import (rnrs))
    (define (convert n)
      (cond ((= n -1) (error 'convert "bad unit"))
            ((= n -2) "wrong")
            (else (+ 320 (div (* n 9) 5))))))"#;
const KEY: &str = "units.convert/v1";
fn end() -> Instant {
    Instant::now() + Duration::from_secs(10)
}
fn num(n: i64) -> Datum {
    Datum::Number(Number::integer(n))
}
fn admit(source: &str) -> Result<AdmittedModule> {
    AdmittedModule::admit(
        "thermal",
        1,
        &["convert"],
        source,
        Sha256::digest(source).into(),
    )
}

#[tokio::test]
async fn integrity_version_exports_and_initialization_are_separate() -> Result<()> {
    assert!(matches!(
        AdmittedModule::admit("thermal", 1, &["convert"], SOURCE, [0; 32]),
        Err(Error::Integrity)
    ));
    for bad in [
        SOURCE.replace("(1)", "(2)"),
        SOURCE.replace("(export convert)", "(export missing)"),
        SOURCE.replace("thermal", "unknown"),
        format!("{SOURCE} #t"),
    ] {
        assert!(matches!(admit(&bad), Err(Error::InvalidModule)));
    }
    let value = "(library (thermal (1)) (export convert) (import (rnrs)) (define convert 5))";
    assert!(matches!(
        admit(value)?.initialize(end()).await,
        Err(Error::InvalidModule)
    ));
    let failed = value.replace("convert 5", "convert (error 'init \"fail\")");
    assert!(matches!(
        admit(&failed)?.initialize(end()).await,
        Err(Error::Scheme(_))
    ));
    assert!(matches!(
        admit(SOURCE)?.initialize(Instant::now()).await,
        Err(Error::Deadline)
    ));
    Ok(())
}

#[tokio::test]
async fn only_registered_procedures_are_callable_and_exceptions_are_isolated() -> Result<()> {
    let module = admit(SOURCE)?.initialize(end()).await?;
    assert_eq!(module.digest(), <[u8; 32]>::from(Sha256::digest(SOURCE)));
    let mut registry = Registry::new();
    assert!(matches!(
        registry.procedure("units.convert/v2", &module, "convert", &[]),
        Err(Error::InvalidModule)
    ));
    assert!(matches!(
        registry.procedure(KEY, &module, "private", &[]),
        Err(Error::InvalidModule)
    ));
    registry.procedure(
        Binding::new(
            KEY,
            Contract {
                input: Schema::I64,
                output: Schema::I64,
                ..Default::default()
            },
        ),
        &module,
        "convert",
        &[],
    )?;
    let host = registry.build();
    let ctx = host.scope(&[KEY], end())?;
    assert_eq!(ctx.invoke(KEY, num(250)).await?, num(770));
    assert!(matches!(
        ctx.invoke(KEY, num(-1)).await,
        Err(Error::Scheme(_))
    ));
    assert!(matches!(
        ctx.invoke(KEY, num(-2)).await,
        Err(Error::InvalidValue)
    ));
    assert_eq!(ctx.invoke(KEY, num(0)).await?, num(320));
    Ok(())
}
