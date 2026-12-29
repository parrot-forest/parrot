use super::*;
use parrot_agent_core::UsageBudget;
use parrot_agent_durable::{FileStore, RunJournal};
use parrot_agent_provider_api::{
    ModelRequest, ModelResponse, Provider, ProviderCapabilities, ProviderError, RunUsage,
};
use std::sync::atomic::{AtomicUsize, Ordering};

struct SizedInput {
    backend: MockProvider,
    estimates: AtomicUsize,
}

#[async_trait]
impl Provider for SizedInput {
    fn id(&self) -> &str {
        self.backend.id()
    }
    fn capabilities(&self) -> &ProviderCapabilities {
        self.backend.capabilities()
    }
    fn input_byte_reservation(&self, _: &ModelRequest) -> Result<u64, ProviderError> {
        assert_eq!(self.estimates.fetch_add(1, Ordering::SeqCst), 0);
        Ok(12)
    }
    async fn complete(&self, request: ModelRequest) -> Result<ModelResponse, ProviderError> {
        self.backend.complete(request).await
    }
}

async fn reopen(input_bytes: u64, limit: u64) {
    let root = std::env::temp_dir().join(format!(
        "parrot-input-floor-{}-{input_bytes}-{limit}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let driver = Arc::new(SizedInput {
        backend: MockProvider::new("original"),
        estimates: AtomicUsize::new(0),
    });
    driver.backend.push_response(Err(ProviderError::Timeout));
    let meter = RunUsage::new(UsageBudget {
        max_calls: 1,
        max_bytes: limit,
        ..Default::default()
    });
    let run_id = "metered";
    let input = AgentValue::Text("question".into());
    {
        let runner = GraphRunner::new(graph())
            .unwrap()
            .with_executor(
                "a",
                Arc::new(ProviderNodeAdapter::new(driver.clone(), "mock")),
            )
            .with_journal(Arc::new(FileStore::open(&root).unwrap()));
        assert!(matches!(
            meter.scope(runner.run(run_id, input.clone())).await,
            Err(RuntimeError::ProviderOutcomeUnknown { .. })
        ));
        assert_eq!((meter.totals().calls, meter.totals().bytes), (1, 12));
    }
    let store = Arc::new(FileStore::open(&root).unwrap());
    let runner = GraphRunner::new(graph())
        .unwrap()
        .with_executor("b", Arc::new(Identity))
        .with_journal(store.clone());
    let pending = store.restore(run_id).await.unwrap();
    assert_eq!(
        pending.status.pending_provider(),
        Some(("original", "metered:step:1", 12))
    );
    let mut smaller = pending.clone();
    if let parrot_agent_durable::JournalStatus::ProviderReserved { input_bytes, .. } =
        &mut smaller.status
    {
        *input_bytes = 2;
    }
    assert!(store.commit(&mut smaller).await.is_err());
    assert_eq!(store.restore(run_id).await.unwrap(), pending);
    assert!(matches!(runner.run(run_id, input.clone()).await,
        Err(RuntimeError::ProviderOutcomeUnknown { provider_id, request_id })
        if provider_id == "original" && request_id == "metered:step:1"));
    let mut receipt = MockProvider::response(
        &parrot_agent_providers::text_request("metered:step:1", "question"),
        "answer",
        "original",
    );
    receipt.usage.input_bytes = input_bytes;
    receipt.usage.output_bytes = 4;
    let revision = pending.checkpoint.version;
    let result = runner
        .resolve_provider_receipt(run_id, revision, receipt.clone())
        .await;
    let expected = input_bytes.max(12) + 4;
    if expected > limit {
        assert!(
            result.is_err(),
            "accepted receipt above original byte budget"
        );
        assert_eq!(store.restore(run_id).await.unwrap(), pending);
        receipt.usage.output_bytes = 0;
        runner
            .resolve_provider_receipt(run_id, revision, receipt.clone())
            .await
            .unwrap();
    } else {
        result.unwrap();
    }
    assert!(runner
        .resolve_provider_receipt(run_id, revision, receipt.clone())
        .await
        .is_err());
    assert_eq!(
        runner.run(run_id, input).await.unwrap().output,
        AgentValue::Text("answer".into())
    );
    let total = store.restore(run_id).await.unwrap().usage.unwrap().totals;
    assert_eq!(total.calls, 1);
    assert_eq!(
        total.bytes,
        input_bytes.max(12) + receipt.usage.output_bytes,
        "receipt lost the original input reservation"
    );
    assert_eq!(driver.backend.call_count(), 1);
    assert_eq!(driver.estimates.load(Ordering::SeqCst), 1);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn smaller_report_cannot_reduce_input() {
    reopen(3, 16).await;
}

#[tokio::test]
async fn larger_report_charges_only_the_difference() {
    reopen(15, 19).await;
}

#[tokio::test]
async fn over_budget_receipt_is_not_committed() {
    reopen(3, 15).await;
}
