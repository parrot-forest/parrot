use parrot_agent_core::{BudgetError, UsageBudget, UsageTotals};
use parrot_agent_provider_api::RunUsage;

#[test]
fn settlement_failed_resume_preserves_prior_snapshot() {
    let limit = UsageBudget {
        max_bytes: 10,
        ..Default::default()
    };
    let usage = RunUsage::new(limit);
    let saved = UsageTotals {
        bytes: 8,
        ..Default::default()
    };
    usage.record(Ok(saved)).unwrap();
    let smaller = UsageBudget {
        max_bytes: 7,
        ..limit
    };
    assert!(usage.resume(smaller, saved).is_err());
    assert!(usage.resume(smaller, Default::default()).is_err());
    assert_eq!(usage.limit(), limit);
    assert_eq!(usage.totals(), saved);
    assert!(usage.failure().is_none());
}

#[test]
fn settlement_concurrent_old_clones_cannot_spend_past_resume() {
    let usage = RunUsage::new(UsageBudget::default());
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(9));
    let mut workers = Vec::new();
    for _ in 0..8 {
        let gate = barrier.clone();
        let old = usage.clone();
        workers.push(std::thread::spawn(move || {
            gate.wait();
            old.record(Ok(UsageTotals {
                calls: 1,
                ..Default::default()
            }))
        }));
    }
    let limit = UsageBudget {
        max_calls: 2,
        ..Default::default()
    };
    let recovered = usage.resume(limit, Default::default()).unwrap();
    barrier.wait();
    let admitted = workers
        .into_iter()
        .map(|h| h.join().unwrap())
        .filter(Result::is_ok)
        .count();
    assert_eq!(admitted, 2);
    assert_eq!(recovered.totals().calls, 2);
    assert_eq!(usage.failure(), Some(BudgetError::Exceeded("calls")));
}

#[test]
fn settlement_resume_tightens_all_existing_clones() {
    let host = RunUsage::new(UsageBudget::default());
    let previous = host.clone();
    let limit = UsageBudget {
        max_calls: 3,
        max_input_tokens: 10,
        max_output_tokens: 20,
        max_bytes: 9,
        max_cost_micros: 15,
    };
    let saved = UsageTotals {
        bytes: 8,
        ..Default::default()
    };
    let resumed = host.resume(limit, saved).unwrap();
    let stale = previous.resume(Default::default(), saved).unwrap();
    assert_eq!(stale.limit(), limit);
    previous
        .record(Ok(UsageTotals {
            bytes: 1,
            ..Default::default()
        }))
        .unwrap();
    assert_eq!(
        previous.record(Ok(UsageTotals {
            bytes: 1,
            ..Default::default()
        })),
        Err(BudgetError::Exceeded("bytes"))
    );
    assert_eq!(resumed.totals().bytes, 9);
    assert_eq!(resumed.failure(), Some(BudgetError::Exceeded("bytes")));
}
