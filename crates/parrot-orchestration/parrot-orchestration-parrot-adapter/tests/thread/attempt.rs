use super::stream::{now, open};
use super::*;
use parrot_orchestration_parrot_adapter::{
    ActorAttemptCommand::{self as Command, *},
    ActorAttemptId,
    ActorAttemptReply::{self as Reply, *},
    ActorAttemptResult as ResultOfAttempt, ActorAttemptServer as Server,
    ActorAttemptStatus::*,
    ActorAttemptTicket as Ticket, ActorStreamCommand,
};
use std::num::NonZeroUsize;

#[path = "attempt/client.rs"]
mod client;

fn request() -> ActorNodeRequest {
    let ActorStreamCommand::Open { request, .. } = open(now() + 3000) else {
        unreachable!()
    };
    *request
}
fn server(capacity: usize) -> Server {
    Server::new(
        "tenant",
        "app",
        NonZeroUsize::new(capacity).unwrap(),
        Duration::from_secs(4),
    )
}
async fn control(s: &Server, caller: &str, cmd: Command) -> Reply {
    s.handle(caller, cmd, |_, _| async {
        panic!("unexpected business execution")
    })
    .await
}
async fn reserve(s: &Server, r: &ActorNodeRequest) -> Ticket {
    let id = ActorAttemptId::for_request(r).unwrap();
    let Prepared(ticket) = control(s, "caller", Prepare(id)).await else {
        panic!("reservation failed")
    };
    ticket
}

#[tokio::test]
async fn cancel_before_start_is_sticky_and_cannot_cross_tenants_or_callers() {
    let s = server(1);
    let r = request();
    let t = reserve(&s, &r).await;
    for caller in ["", "other", "bad\ncaller"] {
        assert!(matches!(
            control(&s, caller, Cancel(t.clone())).await,
            Rejected
        ));
    }
    for field in [
        "tenant", "app", "run", "node", "step", "attempt", "deadline",
    ] {
        let mut wrong = t.clone();
        match field {
            "tenant" => wrong.id.tenant_id.push('x'),
            "app" => wrong.id.application_id.push('x'),
            "run" => wrong.id.run_id.push('x'),
            "node" => wrong.id.node_id.push('x'),
            "step" => wrong.id.step_id.push('x'),
            "attempt" => wrong.id.attempt += 1,
            _ => wrong.id.deadline_unix_ms += 1,
        }
        assert!(matches!(
            control(&s, "caller", Prepare(wrong.id.clone())).await,
            Rejected
        ));
        assert!(matches!(
            control(&s, "caller", Cancel(wrong)).await,
            Rejected
        ));
    }
    assert!(matches!(
        control(&s, "caller", Lookup(t.clone())).await,
        Status(_, Queued)
    ));
    for _ in 0..2 {
        assert!(matches!(
            control(&s, "caller", Cancel(t.clone())).await,
            Status(_, NotStarted)
        ));
        assert!(
            matches!(control(&s,"caller",Prepare(t.id.clone())).await,Prepared(same) if same==t)
        );
        assert!(matches!(
            control(&s, "caller", Start(t.clone(), Box::new(r.clone()))).await,
            Status(_, NotStarted)
        ));
    }
}

#[tokio::test]
async fn start_is_bound_to_reserved_input_and_scope() {
    let s = server(1);
    let r = request();
    let t = reserve(&s, &r).await;
    for field in ["operation", "attempt", "key", "metadata", "input"] {
        let mut other = r.clone();
        match field {
            "operation" => other.operation_id.push('x'),
            "attempt" => other.attempt += 1,
            "key" => other.idempotency_key.push('x'),
            "metadata" => {
                other.metadata.insert("k".into(), OrchestrationValue::Null);
            }
            _ => other.input = OrchestrationValue::Null,
        }
        assert!(
            matches!(
                control(&s, "caller", Start(t.clone(), Box::new(other))).await,
                Rejected
            ),
            "{field}"
        );
    }
    assert!(matches!(
        control(&s, "caller", Lookup(t)).await,
        Status(_, Queued)
    ));
}

#[tokio::test]
async fn cancel_is_scoped_to_attempt_and_terminal_status_is_monotone() {
    let s = server(2);
    let mut r = request();
    let first = reserve(&s, &r).await;
    let start = Start(first.clone(), Box::new(r.clone()));
    let (tx, rx) = tokio::sync::oneshot::channel();
    let mut running = Box::pin(s.handle("caller", start.clone(), |_, c| async move {
        assert!(tx.send(c.clone()).is_ok());
        c.cancelled().await;
        ResultOfAttempt::Stopped { effects: false }
    }));
    assert!(futures::poll!(running.as_mut()).is_pending());
    let signal = rx.await.unwrap();
    assert!(matches!(
        control(&s, "caller", start).await,
        Status(_, Running)
    ));
    r.attempt += 1;
    let second = reserve(&s, &r).await;
    assert!(matches!(
        control(&s, "caller", Cancel(first.clone())).await,
        Status(_, Requested)
    ));
    assert!(signal.is_cancelled());
    assert!(matches!(
        control(&s, "caller", Lookup(first.clone())).await,
        Status(_, Requested)
    ));
    assert!(matches!(
        running.await,
        Status(_, Stopped { effects: false })
    ));
    let cmd = Start(second.clone(), Box::new(r));
    let target = &s;
    let result = s
        .handle("caller", cmd.clone(), |r, c| async move {
            assert!(matches!(
                control(target, "caller", Cancel(first)).await,
                Status(_, Stopped { effects: false })
            ));
            assert!(!c.is_cancelled());
            ResultOfAttempt::Completed(ActorNodeResponse { output: r.input })
        })
        .await;
    assert!(matches!(result, Completed(..)));
    for command in [cmd, Cancel(second.clone()), Lookup(second)] {
        assert!(matches!(
            control(&s, "caller", command).await,
            Status(_, AlreadyCompleted)
        ));
    }
}

#[tokio::test]
async fn dropped_execution_signals_children_and_restart_invalidates_old_ticket() {
    let s = server(1);
    let r = request();
    let t = reserve(&s, &r).await;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let cmd = Start(t.clone(), Box::new(r));
    let mut job = Box::pin(s.handle("caller", cmd.clone(), |_, signal| async move {
        assert!(tx.send(signal).is_ok());
        std::future::pending().await
    }));
    assert!(futures::poll!(job.as_mut()).is_pending());
    let child = rx.await.unwrap();
    drop(job);
    assert!(child.is_cancelled());
    assert!(matches!(
        control(&s, "caller", cmd.clone()).await,
        Status(_, Unknown)
    ));
    let next = server(1);
    assert!(matches!(
        control(&next, "caller", cmd.clone()).await,
        Status(_, Unknown)
    ));
    let Prepared(new) = control(&next, "caller", Prepare(t.id.clone())).await else {
        panic!()
    };
    assert_ne!(new, t);
    assert!(matches!(control(&next, "caller", cmd).await, Rejected));
    assert!(matches!(
        control(&next, "caller", Cancel(t)).await,
        Rejected
    ));
    assert!(matches!(
        control(&next, "caller", Lookup(new)).await,
        Status(_, Queued)
    ));
}

#[tokio::test]
async fn expiry_reclaims_capacity_without_replaying_old_requests() {
    let s = server(1);
    let mut r = request();
    for deadline in [None, Some(now()), Some(now() + 60_000)] {
        r.deadline_unix_ms = deadline;
        let id = ActorAttemptId::for_request(&r).unwrap();
        assert!(matches!(control(&s, "caller", Prepare(id)).await, Rejected));
    }
    r.deadline_unix_ms = Some(now() + 100);
    let t = reserve(&s, &r).await;
    let id = ActorAttemptId::for_request(&request()).unwrap();
    assert!(matches!(
        control(&s, "caller", Prepare(id.clone())).await,
        Busy
    ));
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(matches!(
        control(&s, "caller", Prepare(id)).await,
        Prepared(_)
    ));
    assert!(matches!(
        control(&s, "caller", Start(t, Box::new(r))).await,
        Status(_, Unknown)
    ));
}

#[tokio::test]
async fn exhausted_budget_never_polls_business_logic() {
    let s = server(1);
    let mut r = request();
    r.budget = parrot_orchestration_core::BudgetSnapshot::new(1, 0);
    let t = reserve(&s, &r).await;
    assert!(matches!(
        control(&s, "caller", Start(t, Box::new(r))).await,
        Status(_, Unknown)
    ));
}
