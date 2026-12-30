use async_trait::async_trait;
use parrot_orchestration_core::OrchestrationValue;
use parrot_orchestration_runtime::{
    DurableError, OutboxDrainer, OutboxPublisher, OutboxRecord, OutboxStore,
};
use std::sync::{Arc, Mutex};

fn row(id: &str) -> OutboxRecord {
    OutboxRecord {
        tenant_id: "shop".into(),
        outbox_id: id.into(),
        operation_id: format!("charge-{id}"),
        payload: OrchestrationValue::Null,
        attempts: 0,
        delivered: false,
    }
}

#[derive(Default)]
struct Store {
    pending: Vec<OutboxRecord>,
    fail_ack: bool,
    acks: Mutex<Vec<String>>,
}

#[async_trait]
impl OutboxStore for Store {
    async fn enqueue(&self, _: OutboxRecord) -> Result<(), DurableError> {
        unreachable!()
    }
    async fn pending(&self, _: &str, _: usize) -> Result<Vec<OutboxRecord>, DurableError> {
        Ok(self.pending.clone())
    }
    async fn ack(&self, id: &str) -> Result<(), DurableError> {
        self.acks.lock().unwrap().push(id.into());
        if self.fail_ack {
            Err(DurableError::Conflict)
        } else {
            Ok(())
        }
    }
}

#[derive(Default)]
struct Publisher {
    uncertain: bool,
    calls: Mutex<Vec<String>>,
}

#[async_trait]
impl OutboxPublisher for Publisher {
    async fn publish(&self, record: &OutboxRecord) -> Result<(), DurableError> {
        self.calls.lock().unwrap().push(record.operation_id.clone());
        if self.uncertain {
            return Err(DurableError::Unknown {
                operation_id: record.operation_id.clone(),
                reason: "missing reply".into(),
            });
        }
        Ok(())
    }
}

#[tokio::test]
async fn reject_entire_batch_before_the_first_publish() {
    for (bad, limit) in [
        (
            OutboxRecord {
                tenant_id: "other".into(),
                ..row("b")
            },
            2,
        ),
        (
            OutboxRecord {
                delivered: true,
                ..row("b")
            },
            2,
        ),
        (
            OutboxRecord {
                operation_id: " ".into(),
                ..row("b")
            },
            2,
        ),
        (row(""), 2),
        (row("a"), 2),
        (row("b"), 1),
    ] {
        let store = Arc::new(Store {
            pending: vec![row("a"), bad],
            ..Store::default()
        });
        let publisher = Arc::new(Publisher::default());
        let result = OutboxDrainer::new(store.clone(), publisher.clone())
            .drain_once("shop", limit)
            .await;
        assert!(matches!(result, Err(DurableError::Conflict)), "{result:?}");
        assert!(publisher.calls.lock().unwrap().is_empty());
        assert!(store.acks.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn successful_publish_with_failed_ack_requires_receipt_reconciliation() {
    let store = Arc::new(Store {
        pending: vec![row("a"), row("b")],
        fail_ack: true,
        ..Store::default()
    });
    let publisher = Arc::new(Publisher::default());
    let result = OutboxDrainer::new(store.clone(), publisher.clone())
        .drain_once("shop", 2)
        .await;
    assert!(
        matches!(result,Err(DurableError::Unknown {operation_id,..}) if operation_id=="charge-a")
    );
    assert_eq!(*publisher.calls.lock().unwrap(), ["charge-a"]);
    assert_eq!(*store.acks.lock().unwrap(), ["a"]);
}

#[tokio::test]
async fn missing_retry_accounting_never_reports_success() {
    assert!(Store::default().nack("a").await.is_err());
}

#[tokio::test]
async fn uncertain_publish_survives_failed_retry_accounting() {
    let store = Arc::new(Store {
        pending: vec![row("a")],
        ..Store::default()
    });
    let publisher = Arc::new(Publisher {
        uncertain: true,
        ..Publisher::default()
    });
    let result = OutboxDrainer::new(store.clone(), publisher)
        .drain_once("shop", 1)
        .await;
    assert!(
        matches!(result,Err(DurableError::Unknown {operation_id,..}) if operation_id=="charge-a")
    );
    assert!(store.acks.lock().unwrap().is_empty());
}
