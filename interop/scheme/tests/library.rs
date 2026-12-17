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

#[tokio::test]
async fn staged_upgrade_and_rollback_require_fresh_grants() -> Result<()> {
    const NEXT: &str = "units.convert/v2";
    let original = admit(SOURCE)?.initialize(end()).await?;
    let old_digest = original.digest();
    let mut registry = Registry::new();
    registry.procedure(KEY, &original, "convert", &[])?;
    let old = registry.build();
    let grant = old.issue("default", &[("convert", KEY)], end())?;
    let client = old.authorize(&grant)?;
    let source = SOURCE.replace("(1)", "(2)").replace("+ 320", "+ 321");
    let next_digest: [u8; 32] = Sha256::digest(&source).into();
    assert!(matches!(
        AdmittedModule::admit("thermal", 2, &["convert"], &source, old_digest),
        Err(Error::Integrity)
    ));
    assert_eq!(client.invoke("convert", num(250)).await?, num(770));
    let next = AdmittedModule::admit("thermal", 2, &["convert"], &source, next_digest)?
        .initialize(end())
        .await?;
    let mut dual = Registry::new();
    dual.procedure(KEY, &original, "convert", &[])?;
    dual.procedure(NEXT, &next, "convert", &[])?;
    let upgraded = dual.build();
    assert!(upgraded.authorize(&grant).is_err());
    let v2 = upgraded.issue("default", &[("convert", NEXT)], end())?;
    let new_client = upgraded.authorize(&v2)?;
    let compatibility = upgraded.scope(&[KEY], end())?;
    assert_eq!(compatibility.invoke(KEY, num(250)).await?, num(770));
    assert_eq!(new_client.invoke("convert", num(250)).await?, num(771));
    old.drain(end()).await?;
    assert!(matches!(
        client.invoke("convert", num(250)).await,
        Err(Error::Revoked)
    ));
    let restored = AdmittedModule::admit("thermal", 1, &["convert"], SOURCE, old_digest)?
        .initialize(end())
        .await?;
    let mut rollback = Registry::new();
    rollback.procedure(KEY, &restored, "convert", &[])?;
    let back = rollback.build();
    assert!(back.authorize(&grant).is_err());
    assert!(back.authorize(&v2).is_err());
    assert!(back.scope(&[NEXT], end()).is_err());
    assert_eq!(
        back.scope(&[KEY], end())?.invoke(KEY, num(250)).await?,
        num(770)
    );
    upgraded.drain(end()).await?;
    assert!(matches!(
        new_client.invoke("convert", num(250)).await,
        Err(Error::Revoked)
    ));
    back.drain(end()).await?;
    for host in [old, upgraded, back] {
        assert_eq!((host.usage().calls, host.usage().vms), (0, 0));
    }
    println!("FLOW_MODULE old=770 dual=770 new=771 restored=770 stale=denied calls=0 vms=0");
    Ok(())
}
