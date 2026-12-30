//! A separate invoice process exits on either side of COMMIT, before replying.
use super::*;
use parrot_orchestration_durable::postgres::OperationReceiptKey;
use parrot_orchestration_scheme_adapter::SchemeReceiptSource;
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
    services
        .service(SERVICE, move |_, amount| {
            let cp = cp.clone();
            async move {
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
                let key =
                    OperationReceiptKey::new(&active.node, ctx, &binding.operation_id).unwrap();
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
                // No business response or completion checkpoint survives this point.
                std::process::exit(code);
            }
        })
        .unwrap();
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
        let pool = PgPool::connect(&std::env::var(URL).unwrap()).await.unwrap();
        assert!(sqlx::query_scalar::<_, bool>(
            "select current_user='invoice_reader'
            and current_database()='invoices' and not pg_is_in_recovery()
            and current_setting('port')='55434' and inet_server_addr() is null
            and not has_table_privilege('postings','INSERT,UPDATE,DELETE,TRUNCATE')"
        )
        .fetch_one(&pool)
        .await
        .unwrap());
        let result: Option<i64> =
            sqlx::query_scalar("select amount from postings where identity=$1")
                .bind(serde_json::to_value(key).unwrap())
                .fetch_optional(&pool)
                .await
                .unwrap();
        pool.close().await;
        Ok(result.map(OrchestrationValue::Integer))
    }
}

pub(super) fn executor(host: &parrot_scheme::Host) -> Arc<dyn NodeExecutor> {
    let scope = host
        .scope(&[SERVICE], Instant::now() + Duration::from_secs(15))
        .unwrap();
    Arc::new(
        SchemeNode::new(
            scope,
            "post-invoice.ss",
            r#"(import (rnrs) (parrot actor) (parrot component))
           (component-call "invoice.post/v1" (+ (request) 1))"#,
        )
        .with_receipts(Arc::new(Reader)),
    )
}

pub(in super::super) async fn dispatch((app, key, _, digest): Bootstrap) {
    assert!(enabled());
    let db = PostgresAtomicDurableStore::new(
        pool().await,
        DurableNamespace::new(&app, "consumer", "tenant-a", ""),
    );
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let trust = SchemaTrust {
        public_key: key,
        epoch: 1,
        minimum_revision: REVISION,
    };
    let (release, registry) = store
        .restore(trust, SchemeSchema::compile_descriptor)
        .await
        .unwrap();
    assert_eq!(release, store.release(1, REVISION, digest));
    let a = Approval::new(db.pool().clone(), &app, registry);
    let waiting = a.cp.load(RUN).await.unwrap().unwrap();
    let (op, value) = a.engine.ready_resolution(&waiting).await.unwrap().unwrap();
    assert_eq!(op, TASK);
    assert_eq!(value, OrchestrationValue::Integer(7));
    store.require_current(trust, &release).await.unwrap();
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
    let mut changed = ctx.clone();
    changed.input = OrchestrationValue::Integer(9);
    assert_eq!(
        Reader
            .lookup(&active.node, &changed, operation)
            .await
            .unwrap(),
        None
    );
    let cancel = CancellationHandle::new();
    let recover = || {
        a.engine
            .resume_from_checkpoint(saved.clone(), &cancel, false, a.cp.clone())
    };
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
