use super::*;
use parrot_orchestration_durable::{
    service::{
        serve_tcp, DurableServiceClient, DurableServiceHandler, DurableServiceOperation,
        DurableServiceRequest, DurableServiceResponse, DurableServiceTransport,
        StoreBackedDurableService, TcpDurableServiceTransport,
    },
    FileDurableServiceStore,
};
use parrot_orchestration_runtime::{DurableError, DurableNamespace};
use parrot_orchestration_scheme_adapter::{
    replay_continuation, resolve_pending_with_store, DurableSchemeContinuationStore as Store,
    SchemeContinuationError as Error,
};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

mod federation;

const CHILD_ROOT: &str = "PARROT_SCHEME_DURABLE_CHILD";
const CRASH_AT: &str = "PARROT_SCHEME_SERVICE_CRASH_AT";

struct CrashService<H> {
    inner: H,
    fault: String,
}

#[async_trait::async_trait]
impl<H: DurableServiceHandler> DurableServiceHandler for CrashService<H> {
    async fn handle(&self, request: DurableServiceRequest) -> DurableServiceResponse {
        let target = match &request.operation {
            DurableServiceOperation::EventAppend { event } if event.run_id == "effect" => {
                "business"
            }
            DurableServiceOperation::EventAppendBatchIf {
                run_id,
                expected_sequence: 1,
                ..
            } if run_id.starts_with("scheme-continuation:v1:") => "journal",
            _ => return self.inner.handle(request).await,
        };
        if self.fault == format!("{target}-before") {
            std::process::exit(87);
        }
        let reply = self.inner.handle(request).await;
        if reply.result.is_ok() && self.fault == format!("{target}-after") {
            // The request has committed, but serve_tcp hasn't written a response.
            std::process::exit(88);
        }
        reply
    }
}

fn namespace(run: &str) -> DurableNamespace {
    DurableNamespace::new("scheme-consumer", "runtime-a", "tenant-a", run)
}

fn client(transport: impl DurableServiceTransport + 'static) -> Store {
    let remote = DurableServiceClient::new(Arc::new(transport), namespace(""));
    Store::new(Arc::new(remote), namespace("run-1")).unwrap()
}

async fn spawn(root: &tempfile::TempDir) -> (Child, String) {
    spawn_service(root, None).await
}

async fn spawn_service(root: &tempfile::TempDir, deadline: Option<u64>) -> (Child, String) {
    spawn_configured(root, deadline, None).await
}

async fn spawn_configured(
    root: &tempfile::TempDir,
    deadline: Option<u64>,
    crash: Option<&str>,
) -> (Child, String) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.env_remove(CRASH_AT);
    if let Some(point) = crash {
        command.env(CRASH_AT, point);
    }
    if let Some(deadline) = deadline {
        command.env(federation::DEADLINE, deadline.to_string());
    }
    let mut child = command
        .args([
            "--exact",
            "durable::service_restart_after_lost_ack",
            "--nocapture",
        ])
        .env(CHILD_ROOT, root.path())
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let endpoint = tokio::time::timeout(Duration::from_secs(15), async {
        while let Some(line) = lines.next_line().await.unwrap() {
            if let Some((_, endpoint)) = line.split_once("SERVICE_READY ") {
                return endpoint.to_string();
            }
        }
        panic!("service exited before listening");
    })
    .await
    .unwrap();
    (child, endpoint)
}

struct DropTerminalAck(TcpDurableServiceTransport);

#[async_trait::async_trait]
impl DurableServiceTransport for DropTerminalAck {
    async fn call(
        &self,
        request: DurableServiceRequest,
    ) -> Result<DurableServiceResponse, DurableError> {
        let terminal = matches!(
            request.operation,
            DurableServiceOperation::EventAppendBatchIf {
                expected_sequence: 1,
                ..
            }
        );
        let reply = self.0.call(request).await?;
        if terminal && reply.result.is_ok() {
            return Err(DurableError::Unknown {
                operation_id: reply.request_id,
                reason: "injected loss after commit".into(),
            });
        }
        Ok(reply)
    }
}

#[tokio::test]
async fn service_restart_after_lost_ack() {
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        let ns = namespace("");
        let backend = Arc::new(FileDurableServiceStore::new_scoped(root, &ns));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        println!("SERVICE_READY {}", listener.local_addr().unwrap());
        std::io::Write::flush(&mut std::io::stdout()).unwrap();
        if let Ok(deadline) = std::env::var(federation::DEADLINE) {
            let service = parrot_orchestration_scheme_adapter::SchemeContinuationService::new(
                Store::new(backend, namespace("run-1")).unwrap(),
                federation::request(deadline.parse().unwrap()),
            )
            .unwrap();
            serve_tcp(listener, Arc::new(service)).await.unwrap();
        } else if let Ok(fault) = std::env::var(CRASH_AT) {
            let service = CrashService {
                inner: StoreBackedDurableService::new(backend, ns),
                fault,
            };
            serve_tcp(listener, Arc::new(service)).await.unwrap();
        } else {
            serve_tcp(
                listener,
                Arc::new(StoreBackedDurableService::new(backend, ns)),
            )
            .await
            .unwrap();
        }
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let (mut service, endpoint) = spawn(&root).await;
    let pending = pending_record();
    let id = &pending.continuation_id;
    let result = OrchestrationValue::text("remote completion");
    let terminal = SchemeContinuationState::Completed {
        output: result.clone(),
    };
    let remote = client(DropTerminalAck(TcpDurableServiceTransport::new(endpoint)));
    remote.create(pending.clone()).await.unwrap();
    {
        let vm = suspended_vm();
        let token = vm.pending_operation().unwrap();
        let mut stale = pending.clone();
        stale.generation += 1;
        assert!(matches!(
            resolve_pending_with_store(&remote, &stale, &token, terminal.clone()).await,
            Err(Error::Invalid(_))
        ));
        assert_eq!(remote.load(id).await.unwrap().as_ref(), Some(&pending));
        assert!(matches!(
            resolve_pending_with_store(&remote, &pending, &token, terminal.clone()).await,
            Err(Error::Unknown { id: actual, request_id, .. }) if actual == *id && !request_id.is_empty()
        ));
        assert!(vm.pending_operation().is_some());
    }
    service.kill().await.unwrap();
    let (mut service, endpoint) = spawn(&root).await;
    let remote = client(TcpDurableServiceTransport::new(&endpoint));
    let recovered = remote.load(id).await.unwrap().unwrap();
    assert_eq!(recovered.version, 2);
    assert_eq!(recovered.state, terminal);
    assert!(matches!(
        remote
            .resolve(id, 1, SchemeContinuationState::Cancelled)
            .await,
        Err(Error::Conflict { actual: 2, .. })
    ));
    let mut vm = suspended_vm();
    let token = vm.pending_operation().unwrap();
    for version in [1, 3, u64::MAX] {
        let mut invalid = recovered.clone();
        invalid.version = version;
        assert!(replay_continuation(&invalid, &token).is_err());
        assert!(matches!(
            token.state(),
            parrot_scheme_rust::PendingState::Pending
        ));
    }
    assert!(replay_continuation(&recovered, &token).unwrap());
    assert!(!replay_continuation(&recovered, &token).unwrap());
    let RunState::Complete(done) = drive_pending(&mut vm) else {
        panic!("new VM did not accept remote result");
    };
    assert_eq!(
        from_datum(&vm.export_value(&done.objects[0]).unwrap()).unwrap(),
        result
    );
    vm.close_interaction().unwrap();
    service.kill().await.unwrap();
}

#[tokio::test]
async fn simultaneous_clients_have_one_winner_even_for_identical_values() {
    let root = tempfile::tempdir().unwrap();
    let (mut service, endpoint) = spawn(&root).await;
    let record = pending_record();
    let id = &record.continuation_id;
    let left = client(TcpDurableServiceTransport::new(&endpoint));
    let right = client(TcpDurableServiceTransport::new(&endpoint));
    let created = tokio::join!(left.create(record.clone()), right.create(record.clone()));
    assert!(matches!(
        created,
        (Ok(()), Err(Error::AlreadyExists(_))) | (Err(Error::AlreadyExists(_)), Ok(()))
    ));
    let end = SchemeContinuationState::Cancelled;
    let resolved = tokio::join!(left.resolve(id, 1, end.clone()), right.resolve(id, 1, end));
    assert!(matches!(
        resolved,
        (Ok(_), Err(Error::Conflict { actual: 2, .. }))
            | (Err(Error::Conflict { actual: 2, .. }), Ok(_))
    ));
    service.kill().await.unwrap();
}
