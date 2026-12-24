use parrot::prelude::*;
use parrot_scheme::{
    ConfigLevel, ConfigLoader, Datum, EngineSecurityPolicy, EvalRequest, EvalServiceConfig,
    FromDatum, HasSchema, ParrotEvalService, Registry, Result, Schema, ToDatum, alist_get,
    datum_i64, parse_portable_sexpr, render_portable_sexpr,
};
use sha2::{Digest, Sha256};
use std::time::{Duration, Instant};

fn end() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

#[test]
fn golden_vectors_sexpr1_roundtrip() -> Result<()> {
    let raw = std::fs::read_to_string("../golden-vectors.sexp")
        .expect("read shared parrot/interop/golden-vectors.sexp");
    let parsed = parse_portable_sexpr(&raw)?;
    assert_eq!(
        alist_get(&parsed, "spec"),
        Some(&Datum::String("parrot-sexpr-1.0".into()))
    );
    let scalars = alist_get(&parsed, "scalars").expect("scalars section");
    assert_eq!(alist_get(scalars, "bool-t"), Some(&Datum::Boolean(true)));
    assert_eq!(alist_get(scalars, "int-pos"), Some(&datum_i64(42)));
    assert_eq!(alist_get(scalars, "int-neg"), Some(&datum_i64(-1024)));
    assert_eq!(
        alist_get(scalars, "sym-val"),
        Some(&Datum::Symbol("risk-check".into()))
    );
    let collections = alist_get(&parsed, "collections").expect("collections section");
    assert_eq!(
        alist_get(collections, "bytes-val"),
        Some(&Datum::Bytevector(vec![0, 127, 255]))
    );

    // Canonical render -> re-parse round-trip must be structurally identical.
    let rendered = render_portable_sexpr(&parsed)?;
    let reparsed = parse_portable_sexpr(&rendered)?;
    assert_eq!(parsed, reparsed);
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DoubleMsg(i64);
impl Message for DoubleMsg {
    type Result = i64;
}
impl ToDatum for DoubleMsg {
    fn to_datum(&self) -> Result<Datum> {
        self.0.to_datum()
    }
}
impl FromDatum for DoubleMsg {
    fn from_datum(datum: &Datum) -> Result<Self> {
        Ok(Self(i64::from_datum(datum)?))
    }
}
impl HasSchema for DoubleMsg {
    fn schema() -> Schema {
        Schema::I64
    }
}

#[derive(ParrotTypedActor)]
#[ParrotTypedActor(msgs(DoubleMsg))]
struct Doubler;
impl TypedReceive<DoubleMsg> for Doubler {
    fn receive_typed(&mut self, DoubleMsg(v): DoubleMsg) -> BoxedFuture<'_, ActorResult<i64>> {
        Box::pin(async move { Ok(v * 2) })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_ask_and_metadata_json_export() -> Result<()> {
    let system = start_thread(Default::default()).unwrap();
    let doubler = system
        .spawn_typed::<_, DoubleMsg>(Doubler, "/doubler")
        .await
        .unwrap();

    let mut reg = Registry::new();
    reg.typed_ask("math.double/v1", doubler.clone())?;
    let host = reg.build();

    let meta = host.export_metadata_json();
    assert!(meta.contains("\"schemaVersion\":\"parrot-scheme-metadata/v1\""));
    assert!(meta.contains("\"key\":\"math.double/v1\""));
    assert!(meta.contains("\"input\":\"i64\""));
    assert!(meta.contains("\"output\":\"i64\""));

    let ctx = host.scope(&["math.double/v1"], end())?;
    let out = ctx
        .run(
            "call-doubler",
            r#"(import (rnrs) (parrot actor)) (actor-ask "math.double/v1" 21)"#,
            Datum::Boolean(false),
        )
        .await?;
    assert_eq!(out, datum_i64(42));

    doubler.stop().await.unwrap();
    close_thread(&system).await.unwrap();
    Ok(())
}

#[test]
fn config_dsl_l0_l1_and_json_produce_identical_content_sha256() -> Result<()> {
    let json_cfg = r#"{"name":"order-service","retries":3,"enabled":true,"tags":["fast","safe"]}"#;
    let l0_sexp = r#"
        ;; L0 declarative config
        ((name . "order-service")
         (retries . 3)
         (enabled . #t)
         (tags . ("fast" "safe")))
    "#;
    let l1_scheme = r#"
        (import (rnrs base))
        (let ((base-retries 1)
              (extra 2))
          `((name . "order-service")
            (retries . ,(+ base-retries extra))
            (enabled . #t)
            (tags . ("fast" "safe"))))
    "#;

    let c_json = ConfigLoader::load_json(json_cfg)?;
    let c_l0 = ConfigLoader::load_l0_sexp(l0_sexp)?;
    let c_l1 = ConfigLoader::load_l1_scheme(l1_scheme)?;

    assert_eq!(c_json.level, ConfigLevel::Json);
    assert_eq!(c_l0.level, ConfigLevel::L0Sexp);
    assert_eq!(c_l1.level, ConfigLevel::L1Scheme);
    assert_eq!(c_json.value, c_l0.value);
    assert_eq!(c_l0.value, c_l1.value);
    assert_eq!(c_json.content_sha256, c_l0.content_sha256);
    assert_eq!(c_l0.content_sha256, c_l1.content_sha256);

    // L1 config MUST reject forbidden IO / filesystem access
    let evil = r#"(import (rnrs io ports)) (open-file-input-port "/etc/passwd")"#;
    assert!(ConfigLoader::load_l1_scheme(evil).is_err());
    Ok(())
}

#[tokio::test]
async fn parrot_eval_service_enforces_security_ceiling_allowlist_and_budgets() -> Result<()> {
    let svc = ParrotEvalService::new(EvalServiceConfig::default())?;

    // 1. 200 OK in L1-COMPUTE
    let ok_resp = svc
        .evaluate(EvalRequest {
            profile: Some("L1-COMPUTE".into()),
            program: "(import (rnrs base)) (+ 20 22)".into(),
            args: vec![],
            timeout_ms: Some(500),
            max_instructions: None,
        })
        .await;
    assert_eq!(ok_resp.status_code, 200);
    assert!(ok_resp.ok);
    assert_eq!(ok_resp.result, Some(datum_i64(42)));
    assert_eq!(ok_resp.sexpr.as_deref(), Some("42"));

    // 2. 403 Forbidden when requesting privileged L3 profile or forbidden library
    let esc_resp = svc
        .evaluate(EvalRequest {
            profile: Some("L3-TRUSTED".into()),
            program: "(+ 1 2)".into(),
            args: vec![],
            timeout_ms: None,
            max_instructions: None,
        })
        .await;
    assert_eq!(esc_resp.status_code, 403);

    let io_resp = svc
        .evaluate(EvalRequest {
            profile: Some("L1-COMPUTE".into()),
            program: "(import (rnrs files)) (file-exists? \"/etc/passwd\")".into(),
            args: vec![],
            timeout_ms: None,
            max_instructions: None,
        })
        .await;
    assert_eq!(io_resp.status_code, 403);

    // 3. 429 Too Many Requests / Budget exceeded on infinite loop
    let loop_resp = svc
        .evaluate(EvalRequest {
            profile: Some("L1-COMPUTE".into()),
            program: "(import (rnrs base)) (let loop ((n 0)) (loop (+ n 1)))".into(),
            args: vec![],
            timeout_ms: Some(500),
            max_instructions: Some(5_000),
        })
        .await;
    assert_eq!(loop_resp.status_code, 429);

    // 4. 403 when script is not in SHA-256 allowlist
    let allowed_src = "(import (rnrs base)) (* 6 7)";
    let mut cfg = EvalServiceConfig {
        ceiling: EngineSecurityPolicy::restricted_pure(),
        ..Default::default()
    };
    cfg.allowed_sha256
        .insert(Sha256::digest(allowed_src.as_bytes()).into());
    let strict_svc = ParrotEvalService::new(cfg)?;
    let pass = strict_svc
        .evaluate(EvalRequest {
            profile: Some("L1-COMPUTE".into()),
            program: allowed_src.into(),
            args: vec![],
            timeout_ms: None,
            max_instructions: None,
        })
        .await;
    assert_eq!(pass.status_code, 200);
    assert_eq!(pass.result, Some(datum_i64(42)));

    let deny = strict_svc
        .evaluate(EvalRequest {
            profile: Some("L1-COMPUTE".into()),
            program: "(import (rnrs base)) (* 6 8)".into(),
            args: vec![],
            timeout_ms: None,
            max_instructions: None,
        })
        .await;
    assert_eq!(deny.status_code, 403);
    Ok(())
}

#[derive(Debug, Clone, PartialEq, parrot_scheme::SchemeValue)]
struct DerivedOrder {
    id: i64,
    sku: String,
    express: bool,
}

#[derive(Debug, Clone, PartialEq, parrot_scheme::SchemeValue)]
enum DerivedStatus {
    Pending,
    Shipped(String),
}

#[test]
fn derive_scheme_value_and_host_metadata_crate_integration() -> Result<()> {
    use parrot_scheme::{FromDatum, HasSchema, Host, NativeLibrary, Schema, ToDatum};

    let order = DerivedOrder {
        id: 1001,
        sku: "parrot-rust".into(),
        express: true,
    };
    let datum = order.to_datum()?;
    let decoded = DerivedOrder::from_datum(&datum)?;
    assert_eq!(decoded, order);
    assert!(matches!(DerivedOrder::schema(), Schema::Record(fields) if fields.len() == 3));

    let pending = DerivedStatus::Pending;
    assert_eq!(DerivedStatus::from_datum(&pending.to_datum()?)?, pending);
    let shipped = DerivedStatus::Shipped("TRK-99".into());
    assert_eq!(DerivedStatus::from_datum(&shipped.to_datum()?)?, shipped);

    // Direct `parrot-scheme-host-metadata::HostMetadata::document` wiring
    let spec = parrot_scheme_rust::host_contract::HostFunctionSpec::new(
        parrot_scheme_rust::host_contract::Declaration {
            capability: "demo.read".into(),
            effect: parrot_scheme_rust::host_contract::Effect::Pure,
            thread: parrot_scheme_rust::host_contract::ThreadPolicy::Owner,
            minimum_arguments: 1,
            arguments: vec![
                parrot_scheme_rust::host_contract::Schema::new(
                    parrot_scheme_rust::host_contract::Kind::String,
                    64,
                )
                .unwrap(),
            ],
            results: vec![
                parrot_scheme_rust::host_contract::Schema::new(
                    parrot_scheme_rust::host_contract::Kind::String,
                    64,
                )
                .unwrap(),
            ],
            cost_units: 1,
            maximum_wait: std::time::Duration::from_secs(1),
        },
    )
    .unwrap()
    .synchronous(|_, _| Ok(()), |_, args| Ok(args.to_vec()));
    let mut exports = std::collections::BTreeMap::new();
    exports.insert("echo-meta".into(), spec.unwrap());
    let lib = NativeLibrary::new("demo meta", vec![1, 0], exports).unwrap();
    let json = Host::export_native_library_metadata(&lib)?;
    assert!(json.contains("\"schemaVersion\":1"));
    assert!(json.contains("\"demo meta\""));
    assert!(json.contains("\"echo-meta\""));
    assert!(json.contains("\"demo.read\""));
    Ok(())
}
