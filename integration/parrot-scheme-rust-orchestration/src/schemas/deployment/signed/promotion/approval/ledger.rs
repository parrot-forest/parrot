//! A separate invoice process exits on either side of COMMIT, before replying.
use super::*;
use parrot_orchestration_durable::postgres::OperationReceiptKey;
use parrot_orchestration_scheme_adapter::{
    ResidentSchemeNode, RestartableSchemeNode, SchemeReceiptSource,
};
use parrot_scheme::{ActorCommand, ActorHostBackend, SchemeActor, SchemeActorConfig};
use tokio::io::AsyncWriteExt;

const URL: &str = "PARROT_INVOICE_DATABASE_URL";
const SERVICE: &str = "invoice.post/v1";

pub(super) fn enabled() -> bool {
    matches!(
        std::env::var("PARROT_SCHEMA_CASE").as_deref(),
        Ok("posted" | "unposted")
    )
}

pub(in super::super) async fn write(case: &str) {
    let (key, amount): (OperationReceiptKey, i64) =
        serde_json::from_reader(std::io::stdin()).unwrap();
    let pool = PgPool::connect(&std::env::var(URL).unwrap()).await.unwrap();
    assert!(sqlx::query_scalar::<_, bool>(
        "select current_user='invoice_writer'
        and current_database()='invoices' and not pg_is_in_recovery()
        and not has_table_privilege('postings','SELECT,UPDATE,DELETE,TRUNCATE')"
    )
    .fetch_one(&pool)
    .await
    .unwrap());
    let mut txn = pool.begin().await.unwrap();
    sqlx::query("insert into postings (identity,amount) values ($1,$2)")
        .bind(serde_json::to_value(key).unwrap())
        .bind(amount)
        .execute(&mut *txn)
        .await
        .unwrap();
    if case == "unposted" {
        std::process::exit(86);
    }
    assert_eq!(case, "posted");
    txn.commit().await.unwrap();
    std::process::exit(87);
}

pub(super) fn register(services: &mut Registry, cp: Arc<PostgresAtomicDurableStore>) {
    if mode() != "direct" {
        return;
    }
    services
        .service(SERVICE, move |_, amount| post(cp.clone(), amount, "direct"))
        .unwrap();
}

fn mode() -> String {
    std::env::var("PARROT_INVOICE_MODE").unwrap()
}

struct InvoiceBackend {
    cp: Arc<PostgresAtomicDurableStore>,
    mode: &'static str,
}

impl ActorHostBackend for InvoiceBackend {
    fn handle_command(
        &self,
        _: &str,
        command: ActorCommand,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = parrot_scheme::Result<Datum>> + Send + '_>,
    > {
        Box::pin(async move {
            match command {
                ActorCommand::Ask { target, body, .. } if target == "/user/invoice" => {
                    post(self.cp.clone(), body, self.mode).await
                }
                _ => Err(parrot_scheme::Error::Denied),
            }
        })
    }
}

async fn post(
    cp: Arc<PostgresAtomicDurableStore>,
    amount: Datum,
    kind: &str,
) -> parrot_scheme::Result<Datum> {
    assert_eq!(mode(), kind);
    assert_eq!(std::env::var("PARROT_SCHEMA_PHASE").unwrap(), "dispatch");
    let price = from_datum(&amount).unwrap();
    assert_eq!(price, OrchestrationValue::Integer(8));
    let saved = cp.load(RUN).await.unwrap().unwrap();
    assert!(matches!(saved.status, CheckpointStatus::InFlight { .. }));
    let [active] = saved.active_nodes.as_slice() else {
        panic!("expected one operation")
    };
    let ctx = &active.context;
    assert_eq!(ctx.input, OrchestrationValue::Integer(7));
    let binding = &saved.admission.as_ref().unwrap().operations[&ctx.step_id];
    binding.verify(&active.node, ctx).unwrap();
    let key = OperationReceiptKey::new(&active.node, ctx, &binding.operation_id).unwrap();
    let case = std::env::var("PARROT_SCHEMA_CASE").unwrap();
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "schemas::deployment::signed::promotion::participant",
            "--nocapture",
        ])
        .env_clear()
        .env(URL, std::env::var(URL).unwrap())
        .env("PARROT_SCHEMA_PHASE", "invoice")
        .env("PARROT_SCHEMA_CASE", &case)
        .stdin(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let OrchestrationValue::Integer(amount) = price else {
        unreachable!()
    };
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&serde_json::to_vec(&(key, amount)).unwrap())
        .await
        .unwrap();
    let code = child.wait().await.unwrap().code().unwrap();
    assert_eq!(code, if case == "posted" { 87 } else { 86 });
    println!("INVOICE_DISPATCH {kind} {code}");
    // No business response or completion checkpoint survives this point.
    std::process::exit(code);
}

struct Reader;

#[async_trait::async_trait]
impl SchemeReceiptSource for Reader {
    async fn lookup(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
    ) -> Result<Option<OrchestrationValue>, RuntimeError> {
        let key = OperationReceiptKey::new(node, ctx, operation).unwrap();
        let unavailable = || RuntimeError::Unknown {
            node: node.id.clone(),
            operation_id: operation.to_owned(),
            reason: "invoice ledger unavailable".into(),
        };
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(Duration::from_secs(2))
            .connect(&std::env::var(URL).unwrap())
            .await
            .map_err(|_| unavailable())?;
        let port = if std::env::var("PARROT_INVOICE_STORAGE").as_deref() == Ok("independent") {
            "55435"
        } else {
            "55434"
        };
        let permitted = sqlx::query_scalar::<_, bool>(
            "select current_user='invoice_reader'
            and current_database()='invoices' and not pg_is_in_recovery()
            and current_setting('port')=$1 and inet_server_addr() is null
            and not has_table_privilege('postings','INSERT,UPDATE,DELETE,TRUNCATE')",
        )
        .bind(port)
        .fetch_one(&pool)
        .await
        .map_err(|_| unavailable())?;
        if !permitted {
            return Err(RuntimeError::InvalidInput(
                "unexpected ledger connection".into(),
            ));
        }
        let result: Option<i64> =
            sqlx::query_scalar("select amount from postings where identity=$1")
                .bind(serde_json::to_value(key).unwrap())
                .fetch_optional(&pool)
                .await
                .map_err(|_| unavailable())?;
        pool.close().await;
        Ok(result.map(OrchestrationValue::Integer))
    }
}

pub(super) async fn executor(
    host: &parrot_scheme::Host,
    cp: Arc<PostgresAtomicDurableStore>,
) -> Arc<dyn NodeExecutor> {
    const SCRIPT: &str = r#"(import (rnrs) (parrot actor))
        (define (handle-message amount) (actor-ask "/user/invoice" (+ amount 1) 10000))"#;
    let backend = |mode| {
        Arc::new(InvoiceBackend {
            cp: cp.clone(),
            mode,
        })
    };
    let (kind, node): (&str, Arc<dyn NodeExecutor>) = match mode().as_str() {
        "resident" => {
            let actor = SchemeActor::start(
                SchemeActorConfig::default(),
                backend("resident"),
                "post-invoice.ss",
                SCRIPT,
            )
            .await
            .unwrap();
            (
                "resident",
                Arc::new(ResidentSchemeNode::new(actor).with_receipts(Arc::new(Reader))),
            )
        }
        "restartable" => {
            let owner = Arc::new(
                RestartableSchemeNode::start(
                    SchemeActorConfig::default(),
                    backend("restartable"),
                    "post-invoice.ss",
                    SCRIPT,
                )
                .await
                .unwrap(),
            );
            let node = owner.clone().with_shared_receipts(Arc::new(Reader));
            owner.stop().await.unwrap();
            assert!(!owner.is_running().await);
            owner.restart().await.unwrap();
            assert!(owner.is_running().await);
            ("restartable", Arc::new(node))
        }
        "direct" => {
            let scope = host
                .scope(&[SERVICE], Instant::now() + Duration::from_secs(15))
                .unwrap();
            (
                "direct",
                Arc::new(
                    SchemeNode::new(
                        scope,
                        "post-invoice.ss",
                        r#"(import (rnrs) (parrot actor) (parrot component))
           (component-call "invoice.post/v1" (+ (request) 1))"#,
                    )
                    .with_receipts(Arc::new(Reader)),
                ),
            )
        }
        _ => panic!("unexpected invoice mode"),
    };
    if matches!(
        std::env::var("PARROT_SCHEMA_PHASE").as_deref(),
        Ok("recover" | "offline")
    ) {
        println!("INVOICE_RECOVERY {kind}");
    }
    node
}

pub(in super::super) async fn dispatch((app, key, _, digest): Bootstrap) {
    assert!(enabled());
    let db = PostgresAtomicDurableStore::new(
        pool().await,
        DurableNamespace::new(&app, "consumer", "tenant-a", ""),
    );
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let trust = SchemaTrustRoot {
        public_key: key,
        minimum_epoch: 1,
        minimum_revision: REVISION,
    };
    let (release, registry) = store
        .restore_authorized(trust, SchemeSchema::compile_descriptor)
        .await
        .unwrap();
    assert_eq!(release, store.release(1, REVISION, digest));
    let a = Approval::new(db.pool().clone(), &app, registry).await;
    let waiting = a.cp.load(RUN).await.unwrap().unwrap();
    let (op, value) = a.engine.ready_resolution(&waiting).await.unwrap().unwrap();
    assert_eq!(op, TASK);
    assert_eq!(value, OrchestrationValue::Integer(7));
    store.require_authorized(trust, &release).await.unwrap();
    let result = a
        .engine
        .resume_from_checkpoint_with_resolution(
            waiting,
            op,
            value,
            &CancellationHandle::new(),
            false,
            a.cp,
        )
        .await;
    panic!("dispatch survived fault: {result:?}");
}

pub(super) async fn reconcile(a: Approval) {
    let saved = a.cp.load(RUN).await.unwrap().unwrap();
    assert!(matches!(saved.status, CheckpointStatus::InFlight { .. }));
    a.engine.validate_checkpoint(&saved).unwrap();
    let [active] = saved.active_nodes.as_slice() else {
        panic!("expected one in-flight step")
    };
    let ctx = &active.context;
    let operation = &saved.admission.as_ref().unwrap().operations[&ctx.step_id].operation_id;
    let cancel = CancellationHandle::new();
    let recover = || {
        a.engine
            .resume_from_checkpoint(saved.clone(), &cancel, false, a.cp.clone())
    };
    if std::env::var("PARROT_SCHEMA_PHASE").as_deref() == Ok("offline") {
        let result = recover().await;
        assert!(
            matches!(result,Err(RuntimeError::Unknown{operation_id, reason, ..})
            if &operation_id == operation && reason == "invoice ledger unavailable")
        );
        assert_eq!(a.cp.load(RUN).await.unwrap().unwrap(), saved);
        println!("SCHEMA_LEDGER unavailable {}", saved.checkpoint_version);
        return;
    }
    let mut changed = ctx.clone();
    changed.input = OrchestrationValue::Integer(9);
    assert_eq!(
        Reader
            .lookup(&active.node, &changed, operation)
            .await
            .unwrap(),
        None
    );
    let result = recover().await;
    let after = a.cp.load(RUN).await.unwrap().unwrap();
    if std::env::var("PARROT_SCHEMA_CASE").unwrap() == "posted" {
        let output = result.unwrap().output;
        assert_eq!(output, OrchestrationValue::Integer(8));
        assert!(after.completed && after.output == Some(output));
        assert!(recover().await.is_err());
        println!(
            "SCHEMA_LEDGER committed {} {} 8",
            saved.checkpoint_version, after.checkpoint_version
        );
    } else {
        for r in [result, recover().await] {
            assert!(
                matches!(r,Err(RuntimeError::Unknown{operation_id,..}) if &operation_id==operation)
            );
        }
        assert_eq!(after, saved);
        println!("SCHEMA_LEDGER unknown {}", saved.checkpoint_version);
    }
    assert_eq!(a.cp.load(RUN).await.unwrap().unwrap(), after);
}
