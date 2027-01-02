//! External consumer and process fixture for the company Durable Service ABI.

#[cfg(test)]
mod tests {
    #[cfg(feature = "postgres-archive")]
    mod archive;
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
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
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
            admission: None,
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
        let executable = env!("CARGO_BIN_EXE_durable_service");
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

    fn audit_client(endpoint: &str) -> Arc<DurableServiceClient<TcpDurableServiceTransport>> {
        Arc::new(DurableServiceClient::new(
            Arc::new(TcpDurableServiceTransport::new(endpoint)),
            DurableNamespace::new(APP, RUNTIME, TENANT, ""),
        ))
    }

    fn audit_record() -> parrot_decision_core::DecisionAuditRecord {
        parrot_decision_core::DecisionAuditRecord {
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
        }
    }

    #[tokio::test]
    async fn company_service_health_probe_confirms_protocol_and_readiness() {
        let root = tempfile::tempdir().expect("durable service root");
        let (mut server, endpoint) = spawn_service(&root).await;
        let store = client(&endpoint).await;
        let health = store.health().await.expect("health probe");
        assert_eq!(
            health.protocol_version,
            parrot_orchestration_durable::service::DURABLE_SERVICE_PROTOCOL_VERSION
        );
        assert!(health.ready);
        assert!(store.read(RUN).await.unwrap().is_empty());
        stop(&mut server).await;
    }

    #[tokio::test]
    async fn audit_cursor_serializes_two_clients_and_recovers_lost_ack() {
        use parrot_decision_runtime::{
            DecisionAuditCursorStore, DecisionAuditError, DurableDecisionAuditCursorStore,
        };
        let root = tempfile::tempdir().unwrap();
        let (mut child, endpoint) = spawn_for_run(&root, "").await;
        let open = |addr: &str| {
            DurableDecisionAuditCursorStore::new(audit_client(addr), TENANT, "export").unwrap()
        };
        let position = |offset| {
            Some(EventCursor {
                run_id: RUN.into(),
                offset,
            })
        };
        let (a, b) = (open(&endpoint), open(&endpoint));
        let (left, right) = tokio::join!(
            a.compare_and_set(RUN, None, position(1)),
            b.compare_and_set(RUN, None, position(1))
        );
        assert!(matches!(
            (left, right),
            (Ok(()), Err(DecisionAuditError::Store(_)))
                | (Err(DecisionAuditError::Store(_)), Ok(()))
        ));
        let (proxy, lost) = lose_commit_ack(endpoint, 1).await;
        let result = open(&proxy)
            .compare_and_set(RUN, position(1), position(2))
            .await;
        let request = tokio::time::timeout(Duration::from_secs(5), lost)
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(result, Err(DecisionAuditError::Unknown { operation_id, .. }) if operation_id == request)
        );
        stop(&mut child).await;
        let (mut child, endpoint) = spawn_for_run(&root, "").await;
        let recovered = open(&endpoint);
        assert_eq!(recovered.load(RUN).await.unwrap(), position(2));
        assert!(recovered
            .compare_and_set(RUN, position(1), position(3))
            .await
            .is_err());
        recovered
            .compare_and_set(RUN, position(2), position(3))
            .await
            .unwrap();
        assert_eq!(recovered.load(RUN).await.unwrap(), position(3));
        stop(&mut child).await;
    }

    #[tokio::test]
    async fn audit_cursor_resumes_incremental_signed_export_after_restart() {
        use parrot_decision_runtime::{
            DecisionAuditCursorStore, DecisionAuditSink, DurableDecisionAuditCursorStore,
            DurableDecisionAuditPublisher, EventStoreDecisionAuditExporter,
            EventStoreDecisionAuditSink, HmacSha256DecisionAuditSigner,
            SigningDecisionAuditPublisher,
        };
        let root = tempfile::tempdir().unwrap();
        let (mut child, endpoint) = spawn_for_run(&root, "").await;
        let start = |endpoint: &str| {
            let client = audit_client(endpoint);
            let cursor =
                DurableDecisionAuditCursorStore::new(client.clone(), TENANT, "audit").unwrap();
            let key = Arc::new(HmacSha256DecisionAuditSigner::new("test", b"fixture key").unwrap());
            let publisher = Arc::new(
                DurableDecisionAuditPublisher::new(client.clone(), TENANT, key.clone()).unwrap(),
            );
            let signed = Arc::new(SigningDecisionAuditPublisher::new(publisher.clone(), key));
            let exporter = EventStoreDecisionAuditExporter::new(client.clone(), signed);
            let sink = EventStoreDecisionAuditSink::new(client, RUN, None, None);
            (cursor, publisher, exporter, sink)
        };
        let (cursor, publisher, exporter, sink) = start(&endpoint);
        audit_client(&endpoint).append(event("skip")).await.unwrap();
        sink.append(audit_record()).await.unwrap();
        let first = exporter
            .export_page_with_cursor_store(RUN, &cursor, 8)
            .await
            .unwrap();
        assert_eq!((first.exported, first.next), (1, None));
        let events = audit_client(&endpoint).read(RUN).await.unwrap();
        assert_eq!(
            publisher
                .load(&events[1].event_id)
                .await
                .unwrap()
                .unwrap()
                .0,
            audit_record()
        );
        stop(&mut child).await;
        let (mut child, endpoint) = spawn_for_run(&root, "").await;
        let (cursor, publisher, exporter, sink) = start(&endpoint);
        assert_eq!(cursor.load(RUN).await.unwrap().unwrap().offset, 2);
        assert_eq!(
            exporter
                .export_page_with_cursor_store(RUN, &cursor, 8)
                .await
                .unwrap()
                .exported,
            0
        );
        let mut next = audit_record();
        next.logical_time += 1;
        sink.append(next.clone()).await.unwrap();
        assert_eq!(
            exporter
                .export_page_with_cursor_store(RUN, &cursor, 8)
                .await
                .unwrap()
                .exported,
            1
        );
        let events = audit_client(&endpoint).read(RUN).await.unwrap();
        assert_eq!(
            publisher
                .load(&events[2].event_id)
                .await
                .unwrap()
                .unwrap()
                .0,
            next
        );
        assert_eq!(cursor.load(RUN).await.unwrap().unwrap().offset, 3);
        stop(&mut child).await;
    }

    #[tokio::test]
    async fn temporal_handoff_after_lost_commit_ack() {
        if let Ok(role) = std::env::var("PARROT_TEMPORAL_ROLE") {
            let endpoint = std::env::var("PARROT_TEMPORAL_ENDPOINT").unwrap();
            temporal_handoff(&endpoint, &role).await;
            println!("TEMPORAL_FINISHED {role}");
            return;
        }
        let root = tempfile::tempdir().unwrap();
        for role in ["apply", "recover"] {
            let (mut child, endpoint) = spawn_for_run(&root, "").await;
            temporal_handoff(&endpoint, role).await;
            stop(&mut child).await;
        }
    }

    async fn temporal_handoff(endpoint: &str, role: &str) {
        use parrot_decision_core::{
            AsyncTemporalStateStore, DecisionError, TemporalRule, TemporalState,
        };
        use parrot_decision_runtime::DurableTemporalStateStore;
        let open = |addr: &str| {
            DurableTemporalStateStore::new(audit_client(addr), TENANT, "checkout:v2").unwrap()
        };
        let key = "offer:customer-1";
        let rule = TemporalRule {
            valid_from: Some(100),
            valid_until: Some(500),
            cooldown_ms: Some(50),
            max_count: Some(2),
        };
        let mut first = TemporalState::default();
        assert!(rule.apply(&mut first, 100).unwrap());
        let store = open(endpoint);
        if role == "apply" {
            assert_eq!(store.load(key).await.unwrap(), None);
            let (proxy, lost) = lose_commit_ack(endpoint.to_owned(), 1).await;
            let result = open(&proxy).compare_and_set(key, 0, first).await;
            let request = tokio::time::timeout(Duration::from_secs(5), lost)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(result, Err(DecisionError::OutcomeUnknown {
                operation_id: Some(id), retryable: false, ..
            }) if id == request));
            return;
        }
        assert_eq!(role, "recover");
        let mut state = store.load(key).await.unwrap().unwrap();
        assert_eq!(state, first);
        assert!(!store.compare_and_set(key, 0, first.clone()).await.unwrap());
        assert!(!rule.apply(&mut state, 149).unwrap());
        assert_eq!(state, first);
        assert!(rule.apply(&mut state, 150).unwrap());
        let rival = open(endpoint);
        let (left, right) = tokio::join!(
            store.compare_and_set(key, 1, state.clone()),
            rival.compare_and_set(key, 1, state.clone())
        );
        assert_ne!(left.unwrap(), right.unwrap());
        assert_eq!(rival.load(key).await.unwrap(), Some(state.clone()));
        assert_eq!((state.sequence, state.count), (2, 2));
        assert!(!rule.admit(&state, 200).unwrap());
    }

    #[tokio::test]
    async fn signed_export_handoff_after_lost_cursor_ack() {
        const ROLE: &str = "PARROT_AUDIT_ROLE";
        if let Ok(role) = std::env::var(ROLE) {
            let endpoint = std::env::var("PARROT_AUDIT_ENDPOINT").unwrap();
            audit_handoff(&endpoint, &role).await;
            println!("AUDIT_FINISHED {role}");
            return;
        }
        let root = tempfile::tempdir().unwrap();
        for role in ["publish", "recover"] {
            let (mut child, endpoint) = spawn_for_run(&root, "").await;
            audit_handoff(&endpoint, role).await;
            stop(&mut child).await;
        }
    }

    async fn audit_handoff(endpoint: &str, role: &str) {
        use parrot_decision_runtime::{
            DecisionAuditCursorStore, DecisionAuditError, DecisionAuditSink,
            DurableDecisionAuditCursorStore, DurableDecisionAuditPublisher,
            EventStoreDecisionAuditExporter, EventStoreDecisionAuditSink,
            HmacSha256DecisionAuditSigner as Signer, SigningDecisionAuditPublisher,
        };
        let client = audit_client(endpoint);
        let open = |addr| {
            DurableDecisionAuditCursorStore::new(audit_client(addr), TENANT, "transfer").unwrap()
        };
        let cursor = open(endpoint);
        let old = || Signer::new("old", b"old fixture").unwrap();
        let new = || Signer::new("new", b"new fixture").unwrap();
        let keys = BTreeMap::from([("old".into(), old()), ("new".into(), new())]);
        let archive = Arc::new(
            DurableDecisionAuditPublisher::new(client.clone(), TENANT, Arc::new(keys)).unwrap(),
        );
        let exporter = |key| {
            EventStoreDecisionAuditExporter::new(
                client.clone(),
                Arc::new(SigningDecisionAuditPublisher::new(
                    archive.clone(),
                    Arc::new(key),
                )),
            )
        };
        let sink = EventStoreDecisionAuditSink::new(client.clone(), RUN, None, None);
        let at = |offset| {
            Some(EventCursor {
                run_id: RUN.into(),
                offset,
            })
        };
        if role == "publish" {
            let start = cursor.load_snapshot(RUN).await.unwrap();
            assert_eq!(start.position, None);
            client.append(event("skip")).await.unwrap();
            sink.append(audit_record()).await.unwrap();
            let page = exporter(old()).export_page(RUN, None, 8).await.unwrap();
            assert_eq!((page.exported, page.next), (1, None));
            let (proxy, lost) = lose_commit_ack(endpoint.into(), 1).await;
            let result = open(&proxy)
                .compare_and_set_snapshot(RUN, start, at(2))
                .await;
            let request = tokio::time::timeout(Duration::from_secs(5), lost)
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(result, Err(DecisionAuditError::Unknown { operation_id, .. }) if operation_id == request)
            );
            return;
        }
        assert_eq!(role, "recover");
        let prior = cursor.load_snapshot(RUN).await.unwrap();
        assert_eq!(prior.position, at(2));
        let first = client.read(RUN).await.unwrap()[1].event_id.clone();
        let original = archive.load(&first).await.unwrap().unwrap();
        assert_eq!(original.0, audit_record());
        assert_eq!(original.1.key_id, "old");
        assert_eq!(
            exporter(old())
                .export_page_with_cursor_store(RUN, &cursor, 8)
                .await
                .unwrap()
                .exported,
            0
        );
        cursor
            .compare_and_set_snapshot(RUN, prior.clone(), None)
            .await
            .unwrap();
        assert_eq!(
            exporter(old())
                .export_page_with_cursor_store(RUN, &cursor, 8)
                .await
                .unwrap()
                .exported,
            1
        );
        assert_eq!(archive.load(&first).await.unwrap().unwrap(), original);
        let next = cursor.load_snapshot(RUN).await.unwrap();
        assert_eq!(prior.position, next.position);
        assert_ne!(prior.version, next.version);
        assert!(matches!(
            cursor.compare_and_set_snapshot(RUN, prior, at(3)).await,
            Err(DecisionAuditError::Store(_))
        ));
        assert_eq!(cursor.load_snapshot(RUN).await.unwrap(), next);
        let mut second = audit_record();
        second.logical_time += 1;
        sink.append(second.clone()).await.unwrap();
        assert_eq!(
            exporter(new())
                .export_page_with_cursor_store(RUN, &cursor, 8)
                .await
                .unwrap()
                .exported,
            1
        );
        assert_eq!(cursor.load(RUN).await.unwrap(), at(3));
        let events = client.read(RUN).await.unwrap();
        assert_eq!(events.len(), 3);
        let revoked =
            DurableDecisionAuditPublisher::new(client.clone(), TENANT, Arc::new(new())).unwrap();
        assert!(matches!(
            revoked.load(&first).await,
            Err(DecisionAuditError::Decode(_))
        ));
        let latest = revoked.load(&events[2].event_id).await.unwrap().unwrap();
        assert_eq!(latest.0, second);
        assert_eq!(latest.1.key_id, "new");
    }

    #[tokio::test]
    async fn signed_audit_survives_restart_and_rejects_key_or_record_replacement() {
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
        let publisher = |endpoint: &str| {
            DurableDecisionAuditPublisher::new(audit_client(endpoint), TENANT, keys.clone())
                .unwrap()
        };
        let record = audit_record();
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
            DurableDecisionAuditPublisher::new(audit_client(&endpoint), TENANT, Arc::new(current))
                .unwrap();
        assert!(matches!(
            revoked.load(id).await,
            Err(DecisionAuditError::Decode(_))
        ));
        assert_eq!(revoked.load("new").await.unwrap(), Some((record, next)));
        stop(&mut child).await;
    }

    #[tokio::test]
    async fn two_services_preserve_outbox_attempts_and_concurrent_events() {
        let root = tempfile::tempdir().unwrap();
        let (mut first, address) = spawn_service(&root).await;
        let (mut second, other) = spawn_service(&root).await;
        let a = client(&address).await;
        let b = client(&other).await;
        let effect = OutboxRecord {
            outbox_id: "payment".into(),
            tenant_id: TENANT.into(),
            operation_id: "charge".into(),
            payload: OrchestrationValue::text("paid"),
            attempts: 0,
            delivered: false,
        };
        a.commit(DurableCommitRequest {
            checkpoint: checkpoint(0, 7),
            expected_checkpoint_version: 0,
            expected_event_sequence: 0,
            events: vec![],
            effects: vec![effect.clone()],
            fencing_token: 7,
        })
        .await
        .unwrap();
        for i in 0..12 {
            let (one, two) = tokio::join!(
                OutboxStore::nack(&a, "payment"),
                OutboxStore::nack(&b, "payment"),
            );
            one.unwrap();
            two.unwrap();
            let (write, retry) = tokio::join!(
                a.append(event(&format!("update-{i}"))),
                OutboxStore::nack(&b, "payment"),
            );
            write.unwrap();
            retry.unwrap();
        }
        let pending = a.pending(TENANT, 2).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].attempts, 36);
        let (confirmed, late) = tokio::join!(
            OutboxStore::ack(&a, "payment"),
            OutboxStore::nack(&b, "payment"),
        );
        confirmed.unwrap();
        late.unwrap();
        stop(&mut first).await;
        stop(&mut second).await;
        let (mut restarted, endpoint) = spawn_service(&root).await;
        let replay = client(&endpoint).await;
        replay.enqueue(effect).await.unwrap();
        assert!(replay.pending(TENANT, 1).await.unwrap().is_empty());
        assert_eq!(
            replay.read(RUN).await.unwrap(),
            (0..12)
                .map(|i| event(&format!("update-{i}")))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            replay.load(RUN).await.unwrap().unwrap().checkpoint_version,
            1
        );
        stop(&mut restarted).await;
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

    async fn lose_commit_ack(
        endpoint: String,
        reads: usize,
    ) -> (String, tokio::task::JoinHandle<String>) {
        lose_write_ack(endpoint, reads, false).await
    }

    async fn lose_write_ack(
        endpoint: String,
        reads: usize,
        outbox: bool,
    ) -> (String, tokio::task::JoinHandle<String>) {
        use parrot_orchestration_durable::service::DurableServiceOperation;
        let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = proxy.local_addr().unwrap().to_string();
        let discard_ack = tokio::spawn(async move {
            let transport = TcpDurableServiceTransport::new(endpoint);
            for index in 0..=reads {
                let (mut downstream, _) = proxy.accept().await.unwrap();
                let len = downstream.read_u32().await.unwrap() as usize;
                assert!(len <= DURABLE_SERVICE_MAX_FRAME_BYTES);
                let mut bytes = vec![0; len];
                downstream.read_exact(&mut bytes).await.unwrap();
                let request: DurableServiceRequest = serde_json::from_slice(&bytes).unwrap();
                let id = request.request_id.clone();
                if index < reads {
                    assert!(matches!(
                        request.operation,
                        DurableServiceOperation::CheckpointLoad { .. }
                            | DurableServiceOperation::EventReadFrom { .. }
                    ));
                    let response = transport.call(request).await.unwrap();
                    let bytes = serde_json::to_vec(&response).unwrap();
                    downstream
                        .write_u32(bytes.len().try_into().unwrap())
                        .await
                        .unwrap();
                    downstream.write_all(&bytes).await.unwrap();
                    continue;
                }
                if outbox {
                    assert!(matches!(
                        request.operation,
                        DurableServiceOperation::OutboxAck { .. }
                    ));
                } else {
                    assert!(matches!(
                        request.operation,
                        DurableServiceOperation::Commit(_)
                            | DurableServiceOperation::CommitWithin { .. }
                    ));
                }
                let ack: DurableServiceResponse = transport.call(request).await.unwrap();
                assert_eq!(ack.request_id, id);
                assert_eq!(ack.result, Ok(DurableServiceValue::Unit));
                // Drop the socket only after the independent process acknowledged the write.
                drop(downstream);
                return id;
            }
            unreachable!()
        });
        (address, discard_ack)
    }

    #[tokio::test]
    async fn lost_outbox_ack_after_commit_stays_delivered_across_restart() {
        let root = tempfile::tempdir().unwrap();
        let (mut service, endpoint) = spawn_service(&root).await;
        let store = client(&endpoint).await;
        let effect = OutboxRecord {
            outbox_id: "purchase".into(),
            tenant_id: TENANT.into(),
            operation_id: "order".into(),
            payload: OrchestrationValue::Null,
            attempts: 0,
            delivered: false,
        };
        store.enqueue(effect.clone()).await.unwrap();
        assert_eq!(
            store.pending(TENANT, 1).await.unwrap(),
            std::slice::from_ref(&effect)
        );
        let (address, lost) = lose_write_ack(endpoint, 0, true).await;
        let result = OutboxStore::ack(&client(&address).await, "purchase").await;
        let expected = lost.await.unwrap();
        assert!(
            matches!(result, Err(DurableError::Unknown { operation_id, .. }) if operation_id == expected)
        );
        stop(&mut service).await;
        let (mut restarted, endpoint) = spawn_service(&root).await;
        let peer = client(&endpoint).await;
        peer.enqueue(effect).await.unwrap();
        assert!(peer.pending(TENANT, 1).await.unwrap().is_empty());
        stop(&mut restarted).await;
    }

    #[tokio::test]
    async fn lost_commit_reply_is_unknown_and_reconciled_after_process_restart() {
        let root = tempfile::tempdir().unwrap();
        let (mut server, endpoint) = spawn_service(&root).await;
        let (address, discard_ack) = lose_commit_ack(endpoint, 0).await;
        let store = client(&address).await;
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
    async fn event_cursor_survives_restart_and_rejects_conflicting_append() {
        let root = tempfile::tempdir().unwrap();
        let (mut first, endpoint) = spawn_service(&root).await;
        let store = client(&endpoint).await;
        let events = vec![event("first"), event("second"), event("third")];
        store.append_batch_if(RUN, 0, events.clone()).await.unwrap();
        let page = store.read_from(RUN, None, 1).await.unwrap();
        assert_eq!(page.events, events[..1]);
        let position = page.next.unwrap();
        assert_eq!(position.offset, 1);
        stop(&mut first).await;
        let (mut second, endpoint) = spawn_service(&root).await;
        let resumed = client(&endpoint).await;
        let mut invalid = event("bad");
        invalid.node_id = Some("other".into());
        assert!(matches!(
            resumed
                .append_batch_if(RUN, 3, vec![event("bad"), invalid])
                .await,
            Err(DurableError::Conflict)
        ));
        let probe = resumed.read_from(RUN, Some(&position), 0).await.unwrap();
        assert_eq!(probe.next.as_ref(), Some(&position));
        let last = resumed.read_from(RUN, Some(&position), 2).await.unwrap();
        assert_eq!(last.events, events[1..]);
        assert!(last.next.is_none());
        assert_eq!(resumed.read(RUN).await.unwrap(), events);
        stop(&mut second).await;
    }

    #[tokio::test]
    async fn work_lease_restart_preserves_generation_and_rejects_stale_owner() {
        use parrot_orchestration_runtime::LeaseStore;
        let root = tempfile::tempdir().unwrap();
        let (mut first, endpoint) = spawn_service(&root).await;
        let store = client(&endpoint).await;
        let old = store
            .acquire("job".into(), "worker".into(), 0, 30_000)
            .await
            .unwrap();
        stop(&mut first).await;
        let (mut second, endpoint) = spawn_service(&root).await;
        let peer = client(&endpoint).await;
        assert!(matches!(
            peer.acquire("job".into(), "worker".into(), u64::MAX, 30_000)
                .await,
            Err(DurableError::Conflict)
        ));
        peer.release_fenced(&old).await.unwrap();
        stop(&mut second).await;
        let (mut third, endpoint) = spawn_service(&root).await;
        let resumed = client(&endpoint).await;
        let next = resumed
            .acquire("job".into(), "worker".into(), 0, 30_000)
            .await
            .unwrap();
        assert!(next.fencing_token > old.fencing_token);
        assert!(matches!(
            resumed.release_fenced(&old).await,
            Err(DurableError::Fenced)
        ));
        assert!(matches!(
            resumed
                .renew("job", "worker", old.fencing_token, 0, 30_000)
                .await,
            Err(DurableError::Fenced)
        ));
        resumed
            .renew("job", "worker", next.fencing_token, 0, 30_000)
            .await
            .unwrap();
        resumed.release_fenced(&next).await.unwrap();
        stop(&mut third).await;
    }

    #[tokio::test]
    async fn service_restart_keeps_token_ownership_across_legacy_calls() {
        let root = tempfile::tempdir().unwrap();
        let (mut first, endpoint) = spawn_service(&root).await;
        let key = "operation-mixed";
        let store = client(&endpoint).await;
        let held = store.claim_lease(key).await.unwrap().unwrap();
        assert!(store.claim("legacy-restart").await.unwrap());
        stop(&mut first).await;

        let (mut second, endpoint) = spawn_service(&root).await;
        let peer = client(&endpoint).await;
        let value = RunResult {
            run_id: RUN.into(),
            output: OrchestrationValue::text("completed"),
            state: RunState::new(OrchestrationValue::Null),
            steps: 1,
            events: vec![],
        };
        assert!(matches!(peer.release(key).await, Err(DurableError::Fenced)));
        assert!(matches!(
            peer.put(key.into(), value.clone()).await,
            Err(DurableError::Fenced)
        ));
        assert!(peer.get(key).await.unwrap().is_none());
        assert!(!peer.claim(key).await.unwrap());
        peer.put_lease(&held, value.clone()).await.unwrap();
        peer.put("legacy-restart".into(), value.clone())
            .await
            .unwrap();
        stop(&mut second).await;

        let (mut third, endpoint) = spawn_service(&root).await;
        let recovered = client(&endpoint).await;
        for id in [key, "legacy-restart"] {
            recovered.put(id.into(), value.clone()).await.unwrap();
            let mut other = value.clone();
            other.steps += 1;
            assert!(matches!(
                recovered.put(id.into(), other).await,
                Err(DurableError::Conflict)
            ));
            assert_eq!(recovered.get(id).await.unwrap(), Some(value.clone()));
        }
        stop(&mut third).await;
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
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        assert!(claim.expires_unix_ms <= now + 60_000);
        stop(&mut restarted).await;
        let (mut reopened, endpoint) = spawn_service(&root).await;
        let other = client(&endpoint).await;
        assert!(other
            .claim_due(4_000_000_100_000, "worker-b".into(), 60_000)
            .await
            .unwrap()
            .is_empty());
        assert!(TimerStore::ack(&other, &claim).await.is_ok());
        assert!(matches!(
            TimerStore::ack(&other, &claim).await,
            Err(DurableError::Fenced)
        ));
        stop(&mut reopened).await;
    }
}
