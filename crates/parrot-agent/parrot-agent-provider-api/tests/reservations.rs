use parrot_agent_core::{UsageBudget, UsageTotals};
use parrot_agent_provider_api::RunUsage;

#[tokio::test]
async fn dropping_a_losing_claim_or_cancelled_wait_releases_capacity() {
    let meter = RunUsage::new(UsageBudget {
        max_calls: 2,
        max_bytes: 20,
        ..Default::default()
    });
    meter
        .scope(async {
            let losing = RunUsage::hold_call_with_input(15).unwrap();
            let winner = RunUsage::hold_call_with_input(5).unwrap();
            assert_eq!(meter.totals(), UsageTotals::default());
            assert!(meter.resume(meter.limit(), UsageTotals::default()).is_err());
            winner.commit().unwrap();
            drop(losing);
            let retry = RunUsage::hold_call_with_input(15).unwrap();
            retry.commit().unwrap();
            assert_eq!(
                meter.totals(),
                UsageTotals {
                    calls: 2,
                    bytes: 20,
                    ..Default::default()
                }
            );
        })
        .await;
}

#[tokio::test]
async fn held_bytes_limit_other_charges_and_sealed_meter_cannot_dispatch() {
    for seal in [true, false] {
        let meter = RunUsage::new(UsageBudget {
            max_bytes: 3,
            ..Default::default()
        });
        meter
            .scope(async {
                let held = RunUsage::hold_call_with_input(3).unwrap();
                if seal {
                    let (used, _) = meter.seal();
                    assert_eq!(used, UsageTotals::default());
                } else {
                    assert!(RunUsage::reserve_call_with_input(1).is_err());
                }
                assert!(held.commit().is_err());
                assert_eq!(meter.totals(), UsageTotals::default());
            })
            .await;
    }
}
