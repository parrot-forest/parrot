// SPDX-License-Identifier: AGPL-3.0-only
use parrot::thread::{ThreadActorSystem, ThreadActorSystemConfig};
use parrot_api::{
    address::{ActorRefExt, ReplaySafety, RetryPlan},
    message::{BackoffStrategy, Message},
    trace::TraceContext,
    typed::{ParrotMsgVariant, ParrotTypedDispatch},
    types::{ActorResult, BoxedFuture},
};
use std::{
    io::Write,
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);
impl Write for Log {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
#[derive(Clone, Debug)]
struct Query(&'static str);
impl Message for Query {
    type Result = usize;
}
struct Slow(bool);
impl ParrotTypedDispatch for Slow {
    type Msg = Query;
    type Reply = usize;
    fn dispatch(&mut self, msg: Query) -> BoxedFuture<'_, ActorResult<usize>> {
        Box::pin(async move {
            if std::mem::take(&mut self.0) {
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
            Ok(msg.0.len())
        })
    }
}
impl ParrotMsgVariant<Slow> for Query {
    fn inject(message: Query) -> Query {
        message
    }
    fn extract(reply: usize) -> ActorResult<usize> {
        Ok(reply)
    }
}
#[tokio::test]
async fn trace_retry_and_reuse_without_disclosing_payload() {
    let log = Log::default();
    let capture = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .without_time()
        .with_writer(move || capture.clone())
        .with_env_filter("parrot::request=debug")
        .finish();
    tracing::subscriber::set_global_default(subscriber).unwrap();
    let sys = ThreadActorSystem::try_shared(ThreadActorSystemConfig {
        shared_pool_size: 2,
        ..Default::default()
    })
    .unwrap();
    let secret = "credential=CANARY-772 body=private-order";
    let mut roots = Vec::new();
    for slow in [true, false] {
        let actor = sys
            .spawn_typed::<_, Query>(Slow(slow), "/private-account")
            .await
            .unwrap();
        let dynamic = actor.clone().into_dyn();
        let trace = TraceContext::root();
        let result = trace
            .scope(async {
                dynamic
                    .ask_with_retry(
                        Query(secret),
                        RetryPlan {
                            total_attempts: 2.try_into().unwrap(),
                            deadline: tokio::time::Instant::now() + Duration::from_secs(3),
                            per_attempt: Duration::from_millis(100),
                            retry_interval: Duration::from_millis(100),
                            backoff: BackoffStrategy::Fixed,
                            safety: ReplaySafety::ReadOnly,
                        },
                    )
                    .await
            })
            .await
            .unwrap();
        assert_eq!(result, secret.len());
        actor.stop().await.unwrap();
        roots.push(trace);
    }
    sys.shutdown_internal().await.unwrap();
    let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    for value in ["credential", "CANARY", "private-order", "private-account"] {
        assert!(!text.contains(value));
    }
    let mut generations = std::collections::HashSet::new();
    let rows: Vec<_> = text
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap()["fields"].clone())
        .collect();
    assert_eq!(rows.len(), 13, "{rows:?}");
    for (i, trace) in roots.iter().enumerate() {
        let id = uuid::Uuid::from_bytes(trace.trace_id()).to_string();
        let scoped: Vec<_> = rows.iter().filter(|r| r["trace"] == id).collect();
        assert_eq!(scoped.len(), if i == 0 { 9 } else { 4 });
        assert!(
            scoped
                .iter()
                .all(|r| r["request"].as_u64() == Some(u64::from_be_bytes(trace.span_id())))
        );
        let retry: Vec<_> = scoped.iter().filter(|r| r["stage"] == "retry").collect();
        if i == 0 {
            assert_eq!(retry.len(), 1);
            assert_eq!(retry[0]["attempt"], 1);
        } else {
            assert!(retry.is_empty());
        }
        let events: Vec<_> = scoped
            .into_iter()
            .filter(|r| r["stage"] != "retry")
            .collect();
        let generation = events[0]["generation"].as_str().unwrap().to_owned();
        assert!(generations.insert(generation.clone()));
        let mut calls = std::collections::HashSet::new();
        for (index, group) in events.chunks(4).enumerate() {
            let dispatch = group[0]["dispatch"].as_u64().unwrap();
            assert!(calls.insert(dispatch));
            for (r, stage) in group
                .iter()
                .zip(["admission", "execution", "reply", "cleanup"])
            {
                assert_eq!(r["generation"], generation);
                assert_eq!(r["dispatch"], dispatch);
                assert_eq!(r["stage"], stage);
            }
            assert_eq!(
                group[2]["outcome"],
                if i == 0 && index == 0 {
                    "abandoned"
                } else {
                    "sent"
                }
            );
            assert_eq!(group[3]["outcome"], "ok");
        }
    }
    println!(
        "FLOW_OBSERVED requests=2 attempts=3 generations=2 retry=1 abandoned=1 sent=2 leaks=0"
    );
}
