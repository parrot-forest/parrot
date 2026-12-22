//! Example 02: Rust ↔ Scheme Full Bidirectional Loop on Real Parrot Thread & Actix Engines
//!
//! - Real Rust `ParrotTypedActor` (`TaxActor`) spawned on `ThreadActorSystem`
//! - Real `ParrotSchemeActor` (`OrderOrchestrator`) spawned on `ThreadActorSystem`
//! - Rust main -> asks Scheme Actor -> Scheme Actor `actor-ask`s Rust `TaxActor` -> returns result
//! - Also demonstrates `Registry::typed_ask` + `Host::export_metadata_json()` on `ActixActorSystem`

use parrot::prelude::*;
use parrot_scheme::{
    Datum, DatumRequest, FromDatum, HasSchema, ParrotSchemeActor, ParrotSystemBackend, Registry,
    Result, SchemeActorConfig, Schema, ToDatum, datum_i64,
};
use std::time::{Duration, Instant};

#[derive(Clone, Debug)]
pub struct CalcTax(i64);
impl Message for CalcTax {
    type Result = i64;
}
impl FromDatum for CalcTax {
    fn from_datum(datum: &Datum) -> Result<Self> {
        Ok(Self(i64::from_datum(datum)?))
    }
}
impl ToDatum for CalcTax {
    fn to_datum(&self) -> Result<Datum> {
        self.0.to_datum()
    }
}
impl HasSchema for CalcTax {
    fn schema() -> Schema {
        Schema::I64
    }
}

#[derive(ParrotTypedActor)]
#[ParrotTypedActor(msgs(CalcTax))]
struct TaxActor;

impl TypedReceive<CalcTax> for TaxActor {
    fn receive_typed(&mut self, CalcTax(amount): CalcTax) -> BoxedFuture<'_, ActorResult<i64>> {
        Box::pin(async move { Ok(amount + amount / 10) })
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let system = start_thread(Default::default()).unwrap();

    // 1. Spawn real Rust TaxActor on Parrot ThreadActorSystem
    let tax_ref = system
        .spawn_typed::<_, CalcTax>(TaxActor, "/user/tax")
        .await
        .unwrap();

    // 2. Bind real Rust TypedActorRef into ParrotSystemBackend for Scheme Actor
    let backend = ParrotSystemBackend::new();
    backend.bind_typed_actor("/user/tax", tax_ref.clone());

    let orchestrator_src = r#"
        (import (rnrs) (parrot actor))
        (define (handle-message price)
          (let ((with-tax (actor-ask "/user/tax" price 1000)))
            (+ with-tax 5))) ; +5 flat shipping
    "#;
    let scheme_actor = ParrotSchemeActor::start(
        SchemeActorConfig {
            path: "/user/order-orchestrator".into(),
            ..Default::default()
        },
        backend,
        "orchestrator.ss",
        orchestrator_src,
    )
    .await?;
    let orch_ref = system
        .spawn_typed::<_, DatumRequest>(scheme_actor, "/user/order-orchestrator")
        .await
        .unwrap();

    // 3. Rust -> Scheme Actor -> Rust TaxActor -> Scheme Actor -> Rust
    let total = orch_ref
        .ask(DatumRequest::new(datum_i64(200)).with_sender("/user/checkout"))
        .await
        .unwrap()?;
    println!("[02_rust_scheme_bidirectional] ThreadActorSystem total(200) = {total:?}");
    assert_eq!(total, datum_i64(225)); // 200 + 20 tax + 5 shipping

    // 4. Also demonstrate Registry::typed_ask + JSON metadata export
    let mut reg = Registry::new();
    reg.typed_ask("billing.tax/v1", tax_ref.clone())?;
    let host = reg.build();
    println!(
        "[02_rust_scheme_bidirectional] metadata = {}",
        host.export_metadata_json()
    );
    let ctx = host.scope(&["billing.tax/v1"], Instant::now() + Duration::from_secs(5))?;
    let bridge_out = ctx
        .run(
            "quote",
            r#"(import (rnrs) (parrot actor)) (actor-ask "billing.tax/v1" 100)"#,
            Datum::Boolean(false),
        )
        .await?;
    assert_eq!(bridge_out, datum_i64(110));

    orch_ref.stop().await.unwrap();
    tax_ref.stop().await.unwrap();
    close_thread(&system).await.unwrap();
    Ok(())
}
