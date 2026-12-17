// SPDX-License-Identifier: AGPL-3.0-only
// A sharded system starts one Tokio reactor per available CPU. Bound simultaneous
// fixtures before their clocks start, leaving the real shard count and deadlines intact.
pub(crate) async fn acquire(sharded: bool) -> Option<tokio::sync::SemaphorePermit<'static>> {
    static SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
    if !sharded {
        return None;
    }
    Some(
        tokio::time::timeout(std::time::Duration::from_secs(120), SLOTS.acquire())
            .await
            .expect("sharded fixture stalled")
            .unwrap(),
    )
}
