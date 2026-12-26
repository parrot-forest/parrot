//! External consumer and process fixture for the company Durable Service ABI.

#[cfg(test)]
mod tests {
    use parrot_orchestration_core::{EventKind, OrchestrationEvent, OrchestrationValue, RunState};
    use parrot_orchestration_durable::service::{
        DurableServiceClient, DurableServiceRequest, DurableServiceResponse,
        DurableServiceTransport, DurableServiceValue, TcpDurableServiceTransport,
        DURABLE_SERVICE_MAX_FRAME_BYTES,
    };
    use parrot_orchestration_runtime::{
        AtomicDurableStore, CheckpointStatus, CheckpointStore, DurableCommitRequest, DurableError,
        DurableNamespace, EventCursor, EventStore, IdempotencyStore, OutboxRecord, OutboxStore,
        RunCheckpoint, RunResult, TimerRecord, TimerStore,
    };
    use std::collections::{BTreeMap, BTreeSet};
    use std::process::Stdio;
    use std::sync::Arc;
    use std::time::Duration;
    use tempfile::TempDir;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
    use tokio::net::TcpListener;
    use tokio::process::{Child, Command};

    const APP: &str = "company-orchestration-fixture";
    const RUNTIME: &str = "runtime-a";
    const TENANT: &str = "tenant-a";
    const RUN: &str = "run-1";

    fn namespace() -> DurableNamespace {
        DurableNamespace::new(APP, RUNTIME, TENANT, RUN)
    }

    fn checkpoint(version: u64, fencing_token: u64) -> RunCheckpoint {
        RunCheckpoint {
            run_id: RUN.into(),
            flow_id: "flow".into(),
            flow_version: 1,
            state: RunState::new(OrchestrationValue::text("state")),
            checkpoint_version: version,
            fencing_token,
            output: None,
            steps: 1,
            completed: false,
            input: Some(OrchestrationValue::text("input")),
            pending: BTreeMap::new(),
            completed_nodes: BTreeSet::new(),
            terminal: Vec::new(),
            events: Vec::new(),
            active_nodes: Vec::new(),
            status: CheckpointStatus::InProgress,
        }
    }

    fn event(id: &str) -> OrchestrationEvent {
        OrchestrationEvent {
            event_id: id.into(),
            run_id: RUN.into(),
            step_id: Some("step".into()),
            node_id: Some("node".into()),
            kind: EventKind::NodeCompleted,
            payload: Some(OrchestrationValue::text(id)),
        }
    }

    async fn spawn_service(root: &TempDir) -> (Child, String) {
        spawn_for_run(root, RUN).await
    }

    async fn spawn_for_run(root: &TempDir, run: &str) -> (Child, String) {
        let executable = std::env::var("CARGO_BIN_EXE_durable_service").unwrap_or_else(|_| {
            let current = std::env::current_exe().expect("test executable path");
            let candidate = current
                .parent()
                .and_then(|path| path.parent())
                .expect("target directory")
                .join(format!("durable_service{}", std::env::consts::EXE_SUFFIX));
            assert!(
                candidate.is_file(),
                "build the durable_service binary before running this fixture"
            );
            candidate.to_string_lossy().into_owned()
        });
        let mut child = Command::new(executable)
            .kill_on_drop(true)
            .arg(root.path())
            .arg("127.0.0.1:0")
            .arg(APP)
            .arg(RUNTIME)
            .arg(TENANT)
            .arg(run)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn durable service");
        let stdout = child.stdout.take().expect("service stdout");
        let mut lines = BufReader::new(stdout).lines();
        let ready = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
            .await
            .expect("service ready timeout")
            .expect("service ready io")
            .expect("service ready line");
        let endpoint = ready
            .strip_prefix("READY ")
            .expect("ready endpoint")
            .to_owned();
        tokio::spawn(async move { while lines.next_line().await.ok().flatten().is_some() {} });
        (child, endpoint)
    }

    async fn client(endpoint: &str) -> DurableServiceClient<TcpDurableServiceTransport> {
        DurableServiceClient::new(
            Arc::new(
                TcpDurableServiceTransport::new(endpoint).with_timeout(Duration::from_secs(5)),
            ),
            namespace(),
        )
    }

    async fn stop(child: &mut Child) {
        let _ = child.kill().await;
        let _ = child.wait().await;
    }

    #[tokio::test]
    async fn signed_audit_survives_restart_and_rejects_key_or_record_replacement() {
        use parrot_decision_core::DecisionAuditRecord;
        use parrot_decision_runtime::{
            DecisionAuditError, DecisionAuditSigner, DurableDecisionAuditPublisher,
            HmacSha256DecisionAuditSigner as Signer, SignedDecisionAuditPublisher,
        };

        let root = tempfile::tempdir().unwrap();
        let old = Signer::new("old", b"original test key").unwrap();
        let current = Signer::new("current", b"rotated test key").unwrap();
        let keys = Arc::new(BTreeMap::from([
            (
                "old".to_owned(),
                Signer::new("old", b"original test key").unwrap(),
            ),
            (
                "current".to_owned(),
                Signer::new("current", b"rotated test key").unwrap(),
            ),
        ]));
        let connect = |endpoint: &str| {
            Arc::new(DurableServiceClient::new(
                Arc::new(TcpDurableServiceTransport::new(endpoint)),
                DurableNamespace::new(APP, RUNTIME, TENANT, ""),
            ))
        };
        let publisher = |endpoint: &str| {
            DurableDecisionAuditPublisher::new(connect(endpoint), TENANT, keys.clone()).unwrap()
        };
        let record = DecisionAuditRecord {
            tenant_id: TENANT.into(),
            trace_id: "trace".into(),
            policy_id: "policy".into(),
            policy_version: "v1".into(),
            policy_digest: "policy digest".into(),
            input_digest: "input digest".into(),
            output_digest: "output digest".into(),
            snapshot_digest: None,
            redacted_fields: vec!["email".into()],
            logical_time: 42,
        };
        let id = "decision:42";
        let signature = old.sign(id, &record).unwrap();
        let (mut child, endpoint) = spawn_for_run(&root, "").await;
        let first = publisher(&endpoint);
        let second = publisher(&endpoint);
        let (left, right) = tokio::join!(
            first.publish_signed(id, record.clone(), signature.clone()),
            second.publish_signed(id, record.clone(), signature.clone())
        );
        left.unwrap();
        right.unwrap();
        stop(&mut child).await;
        assert!(matches!(
            first.load(id).await,
            Err(DecisionAuditError::Unknown { .. })
        ));

        let (mut child, endpoint) = spawn_for_run(&root, "").await;
        let restarted = publisher(&endpoint);
        let new_signature = current.sign(id, &record).unwrap();
        assert!(restarted
            .publish_signed(id, record.clone(), new_signature)
            .await
            .is_err());
        let mut changed = record.clone();
        changed.output_digest = "different".into();
        let changed_signature = old.sign(id, &changed).unwrap();
        assert!(restarted
            .publish_signed(id, changed.clone(), changed_signature)
            .await
            .is_err());
        changed.tenant_id = "wrong".into();
        let valid_other = old.sign("other", &changed).unwrap();
        assert!(restarted
            .publish_signed("other", changed, valid_other)
            .await
            .is_err());
        assert!(restarted
            .publish_signed("other", record.clone(), signature.clone())
            .await
            .is_err());
        assert!(restarted.load("other").await.unwrap().is_none());
        assert_eq!(
            restarted.load(id).await.unwrap(),
            Some((record.clone(), signature))
        );
        let next = current.sign("new", &record).unwrap();
        restarted
            .publish_signed("new", record.clone(), next.clone())
            .await
            .unwrap();
        let revoked =
            DurableDecisionAuditPublisher::new(connect(&endpoint), TENANT, Arc::new(current))
                .unwrap();
        assert!(matches!(
            revoked.load(id).await,
            Err(DecisionAuditError::Decode(_))
        ));
        assert_eq!(revoked.load("new").await.unwrap(), Some((record, next)));
        stop(&mut child).await;
    }

    #[tokio::test]
    async fn company_service_process_preserves_atomic_replay_and_namespace_contract() {
        let root = tempfile::tempdir().expect("durable service root");
        let (mut server, endpoint) = spawn_service(&root).await;
        let store = client(&endpoint).await;
        assert_eq!(
            store.run_tenant(RUN).await.expect("tenant before bind"),
            None
        );
        store
            .bind_run_tenant(RUN, TENANT)
            .await
            .expect("bind admission tenant");
        assert_eq!(
            store.run_tenant(RUN).await.expect("tenant after bind"),
            Some(TENANT.into())
        );
        let first_event = event("event-1");
        let effect = OutboxRecord {
            outbox_id: "effect-1".into(),
            tenant_id: TENANT.into(),
            operation_id: "operation-1".into(),
            payload: OrchestrationValue::text("payload"),
            attempts: 0,
            delivered: false,
        };
        store
            .commit(DurableCommitRequest {
                checkpoint: checkpoint(0, 7),
                expected_checkpoint_version: 0,
                expected_event_sequence: 0,
                events: vec![first_event.clone(), first_event.clone()],
                effects: vec![effect.clone()],
                fencing_token: 7,
            })
            .await
            .expect("atomic service commit");
        assert_eq!(store.read(RUN).await.expect("events").len(), 1);
        assert_eq!(
            store.load(RUN).await.unwrap().unwrap().checkpoint_version,
            1
        );
        assert_eq!(
            store.pending(TENANT, 10).await.unwrap(),
            vec![effect.clone()]
        );

        let page = store.read_from(RUN, None, 1).await.expect("event page");
        assert_eq!(page.events, vec![first_event.clone()]);
        let zero = store
            .read_from(
                RUN,
                Some(&EventCursor {
                    run_id: RUN.into(),
                    offset: 0,
                }),
                0,
            )
            .await
            .expect("zero page");
        assert!(zero.events.is_empty());
        assert_eq!(zero.next.unwrap().offset, 0);

        let stale = store.compare_and_set(RUN, 0, checkpoint(2, 7)).await;
        assert!(matches!(stale, Err(DurableError::Conflict)));
        let fenced = store
            .compare_and_set_fenced(RUN, 1, 6, checkpoint(2, 6))
            .await;
        assert!(matches!(fenced, Err(DurableError::Fenced)));
        OutboxStore::nack(&store, "effect-1")
            .await
            .expect("outbox nack");
        assert_eq!(store.pending(TENANT, 10).await.unwrap()[0].attempts, 1);
        OutboxStore::ack(&store, "effect-1")
            .await
            .expect("outbox ack");
        assert!(store.pending(TENANT, 10).await.unwrap().is_empty());

        let other = DurableServiceClient::new(
            Arc::new(TcpDurableServiceTransport::new(&endpoint)),
            DurableNamespace::new(APP, RUNTIME, "tenant-b", RUN),
        );
        assert!(matches!(other.read(RUN).await, Err(DurableError::Conflict)));
        assert!(matches!(
            store.bind_run_tenant(RUN, "tenant-b").await,
            Err(DurableError::Conflict)
        ));
        stop(&mut server).await;
    }

    #[tokio::test]
    async fn lost_commit_reply_is_unknown_and_reconciled_after_process_restart() {
        let root = tempfile::tempdir().unwrap();
        let (mut server, endpoint) = spawn_service(&root).await;
        let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let store = client(&proxy.local_addr().unwrap().to_string()).await;
        let discard_ack = tokio::spawn(async move {
            let (mut downstream, _) = proxy.accept().await.unwrap();
            let len = downstream.read_u32().await.unwrap() as usize;
            assert!(len <= DURABLE_SERVICE_MAX_FRAME_BYTES);
            let mut bytes = vec![0; len];
            downstream.read_exact(&mut bytes).await.unwrap();
            let request: DurableServiceRequest = serde_json::from_slice(&bytes).unwrap();
            let id = request.request_id.clone();
            let ack: DurableServiceResponse = TcpDurableServiceTransport::new(endpoint)
                .call(request)
                .await
                .unwrap();
            assert_eq!(ack.request_id, id);
            assert_eq!(ack.result, Ok(DurableServiceValue::Unit));
            // Drop the socket only after the independent process acknowledged the write.
            drop(downstream);
            id
        });
        let effect = OutboxRecord {
            outbox_id: "effect-lost".into(),
            tenant_id: TENANT.into(),
            operation_id: "business-lost".into(),
            payload: OrchestrationValue::text("dispatch"),
            attempts: 0,
            delivered: false,
        };
        let result = store
            .commit(DurableCommitRequest {
                checkpoint: checkpoint(0, 7),
                expected_checkpoint_version: 0,
                expected_event_sequence: 0,
                events: vec![event("event-lost")],
                effects: vec![effect.clone()],
                fencing_token: 7,
            })
            .await;
        let expected_id = discard_ack.await.unwrap();
        assert!(
            matches!(result, Err(DurableError::Unknown { operation_id, .. }) if operation_id == expected_id)
        );
        stop(&mut server).await;
        let (mut restarted, endpoint) = spawn_service(&root).await;
        let recovered = client(&endpoint).await;
        assert_eq!(recovered.load(RUN).await.unwrap(), Some(checkpoint(1, 7)));
        assert_eq!(
            recovered.read(RUN).await.unwrap(),
            vec![event("event-lost")]
        );
        assert_eq!(recovered.pending(TENANT, 10).await.unwrap(), vec![effect]);
        stop(&mut restarted).await;
    }

    #[tokio::test]
    async fn company_service_reconnects_after_restart_and_fences_idempotency_and_timers() {
        let root = tempfile::tempdir().expect("durable service root");
        let (mut server, endpoint) = spawn_service(&root).await;
        let store = client(&endpoint).await;
        store
            .bind_run_tenant(RUN, TENANT)
            .await
            .expect("bind admission tenant before restart");
        store
            .append(event("event-restart"))
            .await
            .expect("append before restart");
        let lease = store
            .claim_lease("operation-restart")
            .await
            .expect("claim idempotency")
            .expect("first claim");
        let renewed = store
            .renew_lease(&lease, 60_000)
            .await
            .expect("renew claim");
        store
            .put_lease(
                &renewed,
                RunResult {
                    run_id: RUN.into(),
                    output: OrchestrationValue::text("done"),
                    state: RunState::new(OrchestrationValue::text("state")),
                    steps: 1,
                    events: Vec::new(),
                },
            )
            .await
            .expect("commit idempotency result");
        store
            .schedule(TimerRecord {
                timer_id: "timer-restart".into(),
                run_id: RUN.into(),
                due_unix_ms: 4_000_000_000_000,
            })
            .await
            .expect("schedule timer");
        stop(&mut server).await;
        assert!(matches!(
            store.read(RUN).await,
            Err(DurableError::Unknown { operation_id, .. }) if !operation_id.is_empty()
        ));

        let (mut restarted, endpoint) = spawn_service(&root).await;
        let recovered = client(&endpoint).await;
        assert_eq!(
            recovered.run_tenant(RUN).await.unwrap(),
            Some(TENANT.into())
        );
        assert_eq!(recovered.read(RUN).await.unwrap().len(), 1);
        assert!(recovered.get("operation-restart").await.unwrap().is_some());
        assert!(recovered
            .claim_lease("operation-restart")
            .await
            .unwrap()
            .is_none());
        let claim = recovered
            .claim_due(4_000_000_000_000, "worker-a".into(), 60_000)
            .await
            .unwrap()
            .pop()
            .expect("recovered timer claim");
        assert!(TimerStore::ack(&recovered, &claim).await.is_ok());
        assert!(matches!(
            TimerStore::ack(&recovered, &claim).await,
            Err(DurableError::Fenced)
        ));
        stop(&mut restarted).await;
    }
}
