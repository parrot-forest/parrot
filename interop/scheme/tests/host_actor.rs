use parrot::prelude::*;
use parrot_scheme::{AdmittedModule, Context, Datum, Error, Number, Registry, Result};
use sha2::{Digest, Sha256};
use std::time::{Duration, Instant};

const KEY: &str = "rating.apply/v1";
const SOURCE: &str = r#"(library (rating (1)) (export classify) (import (rnrs))
    (define (classify n)
      (if (< n 0)
          (list (list "ok" #f) (list "reason" "negative"))
          (list (list "ok" #t) (list "value" (* 2 n))))))"#;
fn admit(source: &str) -> Result<AdmittedModule> {
    AdmittedModule::admit(
        "rating",
        1,
        &["classify"],
        source,
        Sha256::digest(source).into(),
    )
}
fn end() -> Instant {
    Instant::now() + Duration::from_secs(10)
}
fn n(i: i64) -> Datum {
    Datum::Number(Number::integer(i))
}
fn row(key: &str, v: Datum) -> Datum {
    Datum::List(vec![Datum::String(key.into()), v], None)
}

pub struct Rate(i64);
impl Message for Rate {
    type Result = Result<Datum>;
}

#[derive(ParrotTypedActor)]
#[ParrotTypedActor(msgs(Rate))]
struct Handler(Context);

impl TypedReceive<Rate> for Handler {
    fn receive_typed(&mut self, Rate(value): Rate) -> BoxedFuture<'_, ActorResult<Result<Datum>>> {
        Box::pin(async move { Ok(self.0.invoke(KEY, n(value)).await) })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actor_and_service_reuse_a_procedure_without_owning_the_host() -> Result<()> {
    let module = admit(SOURCE)?.initialize(end()).await?;
    let mut registry = Registry::new();
    registry.procedure(KEY, &module, "classify", &[])?;
    registry.service_with("api.evaluate/v1", &[KEY], |ctx, input| async move {
        ctx.invoke(KEY, input).await
    })?;
    let host = registry.build();
    let ctx = host.scope(&[KEY, "api.evaluate/v1"], end())?;
    let system = start_thread(Default::default()).unwrap();
    let addr = system
        .spawn_typed::<_, Rate>(Handler(ctx.restrict(&[KEY])?), "/rate")
        .await
        .unwrap();
    let accepted = addr.ask(Rate(4)).await.unwrap();
    let rejected = addr.ask(Rate(-1)).await.unwrap();
    addr.stop().await.unwrap();
    close_thread(&system).await.unwrap();
    assert_eq!(
        accepted?,
        Datum::List(
            vec![row("ok", Datum::Boolean(true)), row("value", n(8))],
            None
        )
    );
    let refusal = Datum::List(
        vec![
            row("ok", Datum::Boolean(false)),
            row("reason", Datum::String("negative".into())),
        ],
        None,
    );
    assert_eq!(rejected?, refusal);
    assert_eq!(ctx.invoke("api.evaluate/v1", n(-1)).await?, refusal);
    Ok(())
}

#[tokio::test]
async fn no_ambient_file_network_or_component_authority() -> Result<()> {
    let network = SOURCE.replace("(import (rnrs))", "(import (rnrs) (parrot network))");
    assert!(matches!(admit(&network), Err(Error::Denied)));
    let file = r#"(library (rating (1)) (export classify) (import (rnrs))
       (define (classify n) (open-file-input-port "Cargo.toml")))"#;
    let callback = r#"(library (rating (1)) (export classify) (import (rnrs) (parrot component))
       (define (classify n) (component-call "private.fetch/v1" n)))"#;
    for source in [file, callback] {
        let module = admit(source)?.initialize(end()).await?;
        let mut registry = Registry::new();
        registry.function("private.fetch/v1", |_| panic!("unauthorized call"))?;
        registry.procedure(KEY, &module, "classify", &[])?;
        let host = registry.build();
        let answer = host
            .scope(&[KEY, "private.fetch/v1"], end())?
            .invoke(KEY, n(1))
            .await;
        if source == file {
            assert!(
                matches!(&answer,Err(Error::Scheme(e)) if e.message.to_lowercase().contains("file")),
                "{answer:?}"
            );
        } else {
            assert!(matches!(answer, Err(Error::Denied)));
        }
    }
    Ok(())
}
