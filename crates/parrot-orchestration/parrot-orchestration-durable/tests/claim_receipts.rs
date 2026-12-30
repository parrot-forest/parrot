use async_trait::async_trait;
use parrot_orchestration_durable::service::{
    DurableServiceClient, DurableServiceRequest, DurableServiceResponse, DurableServiceTransport,
    DurableServiceValue,
};
use parrot_orchestration_runtime::{
    DurableError, DurableNamespace, IdempotencyLease, IdempotencyStore, Lease, LeaseStore,
    TimerClaim, TimerRecord, TimerStore,
};
use std::sync::{Arc, Mutex};

struct Reply {
    value: DurableServiceValue,
    id: Mutex<Option<String>>,
}

#[async_trait]
impl DurableServiceTransport for Reply {
    async fn call(
        &self,
        request: DurableServiceRequest,
    ) -> Result<DurableServiceResponse, DurableError> {
        let previous = self.id.lock().unwrap().replace(request.request_id.clone());
        assert!(
            previous.is_none(),
            "unexpected follow-up on an ambiguous claim"
        );
        Ok(DurableServiceResponse {
            version: request.version,
            request_id: request.request_id,
            result: Ok(self.value.clone()),
        })
    }
}

fn client(value: DurableServiceValue) -> (DurableServiceClient<Reply>, Arc<Reply>) {
    let wire = Arc::new(Reply {
        value,
        id: Mutex::new(None),
    });
    let ns = DurableNamespace::new("app", "runtime", "tenant", "run");
    (DurableServiceClient::new(wire.clone(), ns), wire)
}

fn unknown<T: std::fmt::Debug>(wire: &Reply, result: Result<T, DurableError>) {
    let Err(DurableError::Unknown { operation_id, .. }) = result else {
        panic!("expected unknown for {:?}, got {result:?}", wire.value)
    };
    assert_eq!(Some(operation_id), *wire.id.lock().unwrap());
}

fn grant(key: &str) -> Lease {
    Lease {
        key: key.into(),
        owner: "owner".into(),
        fencing_token: 7,
        expires_unix_ms: u64::MAX,
    }
}

#[tokio::test]
async fn work_receipts_must_match_the_issued_grant() {
    for lease in [
        grant("other"),
        Lease {
            owner: "other".into(),
            ..grant("job")
        },
        Lease {
            expires_unix_ms: 1,
            ..grant("job")
        },
        Lease {
            fencing_token: 0,
            ..grant("job")
        },
    ] {
        let (c, wire) = client(DurableServiceValue::Lease(lease));
        unknown(
            &wire,
            c.acquire("job".into(), "owner".into(), 0, 1000).await,
        );
    }
    let (c, wire) = client(DurableServiceValue::Lease(grant("job")));
    unknown(&wire, c.renew("job", "owner", 6, 0, 1000).await);
}

#[tokio::test]
async fn run_receipts_require_the_exact_reserved_key_and_live_grant() {
    let run = "parrot:run-lease:v1:run";
    for lease in [
        grant("job"),
        grant("parrot:run-lease:v1:other"),
        Lease {
            expires_unix_ms: 1,
            ..grant(run)
        },
    ] {
        let (c, wire) = client(DurableServiceValue::Lease(lease));
        unknown(&wire, c.acquire_run_lease("run", "owner", 1000).await);
    }
    let (c, _) = client(DurableServiceValue::Lease(grant(run)));
    assert_eq!(
        c.acquire_run_lease("run", "owner", 1000).await.unwrap(),
        grant(run)
    );
}

#[tokio::test]
async fn idempotency_receipts_must_preserve_key_and_token() {
    let held = IdempotencyLease {
        key: "job".into(),
        token: "token".into(),
        expires_unix_ms: u64::MAX,
    };
    for lease in [
        IdempotencyLease {
            key: "other".into(),
            ..held.clone()
        },
        IdempotencyLease {
            token: " ".into(),
            ..held.clone()
        },
        IdempotencyLease {
            expires_unix_ms: 1,
            ..held.clone()
        },
    ] {
        let (c, wire) = client(DurableServiceValue::IdempotencyLease(Some(lease)));
        unknown(&wire, c.claim_lease("job").await);
    }
    let (c, wire) = client(DurableServiceValue::IdempotencyLease(Some(
        IdempotencyLease {
            token: "other".into(),
            ..held.clone()
        },
    )));
    unknown(&wire, c.renew_lease(&held, 1000).await);
    let (c, _) = client(DurableServiceValue::IdempotencyLease(None));
    assert_eq!(c.claim_lease("job").await.unwrap(), None);
}

fn timer(id: &str) -> TimerClaim {
    TimerClaim {
        timer: TimerRecord {
            timer_id: id.into(),
            run_id: "run".into(),
            due_unix_ms: 10,
        },
        claim_id: format!("claim-{id}"),
        owner: "owner".into(),
        expires_unix_ms: u64::MAX,
        fencing_token: 1,
    }
}

#[derive(Default)]
struct LegacyTimers(Mutex<Vec<TimerRecord>>);

#[async_trait]
impl TimerStore for LegacyTimers {
    async fn schedule(&self, timer: TimerRecord) -> Result<(), DurableError> {
        self.0.lock().unwrap().push(timer);
        Ok(())
    }

    async fn due(&self, _: u64) -> Result<Vec<TimerRecord>, DurableError> {
        Ok(std::mem::take(&mut *self.0.lock().unwrap()))
    }
}

#[tokio::test]
async fn legacy_claim_cannot_consume_the_timer_before_ack() {
    let timers = LegacyTimers::default();
    let row = timer("first").timer;
    timers.schedule(row.clone()).await.unwrap();
    let result = timers.claim_due(10, "worker".into(), 1000).await;
    assert_eq!(*timers.0.lock().unwrap(), [row]);
    assert!(result.is_err());
}

#[tokio::test]
async fn legacy_ack_cannot_confirm_an_unowned_claim() {
    let timers = LegacyTimers::default();
    assert!(timers.ack(&timer("foreign")).await.is_err());
}

#[tokio::test]
async fn legacy_nack_cannot_schedule_an_unowned_timer() {
    let timers = LegacyTimers::default();
    let result = timers.nack(&timer("foreign"), 30).await;
    assert!(timers.0.lock().unwrap().is_empty());
    assert!(result.is_err());
}

#[tokio::test]
async fn timer_receipts_reject_the_entire_batch_on_one_bad_grant() {
    for bad in [
        timer("a"),
        timer(""),
        TimerClaim {
            claim_id: timer("a").claim_id,
            ..timer("b")
        },
        TimerClaim {
            owner: "other".into(),
            ..timer("b")
        },
        TimerClaim {
            claim_id: " ".into(),
            ..timer("b")
        },
        TimerClaim {
            expires_unix_ms: 1,
            ..timer("b")
        },
        TimerClaim {
            fencing_token: 0,
            ..timer("b")
        },
        TimerClaim {
            timer: TimerRecord {
                run_id: "other".into(),
                ..timer("b").timer
            },
            ..timer("b")
        },
        TimerClaim {
            timer: TimerRecord {
                due_unix_ms: 11,
                ..timer("b").timer
            },
            ..timer("b")
        },
    ] {
        let (c, wire) = client(DurableServiceValue::TimerClaims(vec![timer("a"), bad]));
        unknown(&wire, c.claim_due(10, "owner".into(), 1000).await);
    }
    let claims = vec![timer("a"), timer("b")];
    let (c, _) = client(DurableServiceValue::TimerClaims(claims.clone()));
    assert_eq!(c.claim_due(10, "owner".into(), 1000).await.unwrap(), claims);
}
