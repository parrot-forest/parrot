use super::*;
use parrot_agent_durable::{JournalStatus, MemoryStore, RunJournal};
use parrot_agent_provider_api::{
    ModelRequest, ModelResponse, Provider, ProviderCapabilities, ProviderError, RunUsage,
};
use std::time::Duration;

struct Blocking {
    provider: MockProvider,
    prepare: bool,
}

#[async_trait]
impl Provider for Blocking {
    fn id(&self) -> &str {
        self.provider.id()
    }

    fn capabilities(&self) -> &ProviderCapabilities {
        self.provider.capabilities()
    }

    fn input_byte_reservation(&self, _: &ModelRequest) -> Result<u64, ProviderError> {
        if self.prepare {
            std::thread::sleep(Duration::from_millis(100));
        }
        Ok(12)
    }

    async fn complete(&self, request: ModelRequest) -> Result<ModelResponse, ProviderError> {
        if !self.prepare {
            std::thread::sleep(Duration::from_millis(100));
        }
        self.provider.complete(request).await
    }
}

async fn check(limit: &str, prepare: bool, durable: bool) {
    let driver = Arc::new(Blocking {
        provider: MockProvider::new("original"),
        prepare,
    });
    let mut definition = graph();
    let mut adapter = ProviderNodeAdapter::new(driver.clone(), "mock");
    match limit {
        "adapter" => adapter = adapter.with_timeout(Duration::from_millis(50)),
        "node" => definition.nodes[0].timeout_ms = Some(50),
        "graph" => definition.budgets.max_wall_time_ms = 50,
        _ => unreachable!(),
    }
    let store = Arc::new(MemoryStore::default());
    let mut runner = GraphRunner::new(definition)
        .unwrap()
        .with_executor("a", Arc::new(adapter))
        .with_executor("b", Arc::new(Identity));
    if durable {
        runner = runner.with_journal(store.clone());
    }
    let meter = RunUsage::new(Default::default());
    let run = || runner.run("late", AgentValue::Integer(1));
    let result = meter.scope(run()).await;
    if prepare {
        assert_eq!(
            driver.provider.call_count(),
            0,
            "expired preparation dispatched"
        );
        assert_eq!(meter.totals().calls, 0);
        assert!(result.is_err());
        if durable {
            assert_eq!(
                store.restore("late").await.unwrap().status,
                JournalStatus::Failed
            );
        }
        return;
    }
    assert_eq!(driver.provider.call_count(), 1);
    assert_eq!(meter.totals().calls, 1);
    assert!(
        matches!(&result, Err(RuntimeError::ProviderOutcomeUnknown { provider_id, request_id })
        if provider_id == "original" && request_id == "late:step:1"),
        "lost pending request: {result:?}"
    );
    if durable {
        let pending = store.restore("late").await.unwrap();
        assert!(matches!(
            pending.status,
            JournalStatus::ProviderReserved {
                input_bytes: 12,
                ..
            }
        ));
        assert!(matches!(
            run().await,
            Err(RuntimeError::ProviderOutcomeUnknown { .. })
        ));
        let mut bill = MockProvider::response(
            &parrot_agent_providers::text_request("late:step:1", "x"),
            "reconciled",
            "original",
        );
        bill.usage.input_bytes = 12;
        bill.usage.output_tokens = 2;
        runner
            .resolve_provider_receipt("late", pending.checkpoint.version, bill)
            .await
            .unwrap();
        assert_eq!(
            run().await.unwrap().output,
            AgentValue::Text("reconciled".into())
        );
        let total = store.restore("late").await.unwrap().usage.unwrap().totals;
        assert_eq!((total.calls, total.bytes, total.output_tokens), (1, 12, 2));
        assert_eq!(driver.provider.call_count(), 1);
    }
}

macro_rules! scenarios {
    ($name:ident, $limit:literal, $prepare:literal) => {
        #[tokio::test]
        async fn $name() {
            for journal in [false, true] {
                check($limit, $prepare, journal).await;
            }
        }
    };
}
scenarios!(adapter_prepare, "adapter", true);
scenarios!(adapter_completion, "adapter", false);
scenarios!(node_prepare, "node", true);
scenarios!(node_completion, "node", false);
scenarios!(graph_prepare, "graph", true);
scenarios!(graph_completion, "graph", false);
