use parrot_api::{
    address::{ActorRef, ActorRefExt, ExecutionOutcome, ReplaySafety, RequestStage, RetryPlan},
    errors::ActorError,
    message::{BackoffStrategy, Message},
    types::{ActorResult, BoxedActorRef, BoxedFuture, BoxedMessage},
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;

#[derive(Clone)]
struct Write(String);
impl Message for Write {
    type Result = u64;
}
#[derive(Debug, Clone, Default)]
struct Receiver {
    accepted: Arc<Mutex<Vec<String>>>,
    committed: Arc<Mutex<std::collections::HashSet<String>>>,
    reply_at: usize,
    bad_reply: bool,
}
impl ActorRef for Receiver {
    fn send<'a>(&'a self, msg: BoxedMessage) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let Write(key) = *msg.downcast::<Write>().unwrap();
            let mut attempts = self.accepted.lock().unwrap();
            attempts.push(key.clone());
            self.committed.lock().unwrap().insert(key);
            if self.bad_reply {
                return Ok(Box::new(()) as BoxedMessage);
            }
            if attempts.len() == self.reply_at {
                return Ok(Box::new(1u64) as BoxedMessage);
            }
            Err(ActorError::Timeout)
        })
    }
    fn send_with_timeout<'a>(
        &'a self,
        msg: BoxedMessage,
        _: Option<Duration>,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        self.send(msg)
    }
    fn deliver<'a>(&'a self, _: BoxedMessage) -> BoxedFuture<'a, ActorResult<()>> {
        unreachable!()
    }
    fn stop<'a>(&'a self) -> BoxedFuture<'a, ActorResult<()>> {
        unreachable!()
    }
    fn is_alive<'a>(&'a self) -> BoxedFuture<'a, bool> {
        unreachable!()
    }
    fn clone_boxed(&self) -> BoxedActorRef {
        Box::new(self.clone())
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn path(&self) -> String {
        "/write".into()
    }
}
fn plan() -> RetryPlan<Write> {
    RetryPlan {
        total_attempts: 3.try_into().unwrap(),
        deadline: Instant::now() + Duration::from_secs(2),
        per_attempt: Duration::from_millis(200),
        retry_interval: Duration::from_millis(20),
        backoff: BackoffStrategy::Fixed,
        safety: ReplaySafety::Deduplicated(|w| &w.0),
    }
}
fn message() -> Write {
    Write("customer-8/order-15".into())
}

#[tokio::test(start_paused = true)]
async fn unknown_writes_require_explicit_protection_and_keep_the_key() {
    for protected in [false, true] {
        let receiver = Receiver {
            reply_at: 3,
            ..Default::default()
        };
        let mut policy = plan();
        if !protected {
            policy.safety = ReplaySafety::default();
        }
        let result = receiver.ask_with_retry(message(), policy).await;
        if protected {
            assert_eq!(result.unwrap(), 1);
        } else {
            assert_eq!(result.unwrap_err().outcome, ExecutionOutcome::Unknown);
        }
        assert_eq!(
            *receiver.accepted.lock().unwrap(),
            vec![message().0; if protected { 3 } else { 1 }]
        );
        assert_eq!(receiver.committed.lock().unwrap().len(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn no_attempt_after_expiration_or_during_cancelled_backoff() {
    let receiver = Receiver::default();
    let mut expired = plan();
    expired.deadline = Instant::now();
    let err = receiver
        .ask_with_retry(message(), expired)
        .await
        .unwrap_err();
    assert_eq!(err.outcome, ExecutionOutcome::NotAdmitted);
    assert!(receiver.accepted.lock().unwrap().is_empty());
    let mut running = receiver.ask_with_retry(message(), plan());
    assert!(futures::poll!(&mut running).is_pending());
    drop(running);
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(receiver.accepted.lock().unwrap().len(), 1);
    let mut short = plan();
    short.deadline = Instant::now() + short.retry_interval;
    let err = receiver.ask_with_retry(message(), short).await.unwrap_err();
    assert_eq!(err.outcome, ExecutionOutcome::Unknown);
    assert_eq!(receiver.accepted.lock().unwrap().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn decoding_and_committed_results_end_replay() {
    for bad_reply in [false, true] {
        let receiver = Receiver {
            bad_reply,
            reply_at: 1,
            ..Default::default()
        };
        let result = receiver.ask_with_retry(message(), plan()).await;
        if bad_reply {
            assert_eq!(result.unwrap_err().stage, RequestStage::Decode);
        } else {
            assert_eq!(result.unwrap(), 1);
        }
        assert_eq!(receiver.accepted.lock().unwrap().len(), 1);
    }
}
