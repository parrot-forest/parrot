// SPDX-License-Identifier: AGPL-3.0-only
use super::*;
use std::collections::BTreeSet;
use tokio::time::Instant;

type Due = (Instant, String);

pub(in crate::sharding) struct IdleIndex {
    ttl: Duration,
    batch: usize,
    due: std::sync::Mutex<BTreeSet<Due>>,
}

impl IdleIndex {
    pub(in crate::sharding) fn new(policy: ShardLifecyclePolicy) -> Option<Arc<Self>> {
        Some(Arc::new(Self {
            ttl: Duration::from_millis(policy.idle_ttl_ms?),
            batch: policy.max_passivations_per_scan,
            due: Default::default(),
        }))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeSet<Due>> {
        self.due.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn completed(&self, key: &str) -> Due {
        let item = (Instant::now() + self.ttl, key.to_owned());
        self.lock().insert(item.clone());
        item
    }

    pub(super) fn remove(&self, item: &Due) {
        self.lock().remove(item);
    }

    fn expired(&self, due: &mut BTreeSet<Due>, now: Instant) -> Vec<String> {
        let mut keys = Vec::new();
        while keys.len() < self.batch && due.first().is_some_and(|(at, _)| *at <= now) {
            if let Some((_, key)) = due.pop_first() {
                keys.push(key);
            }
        }
        keys
    }
}

impl Host {
    pub(super) fn sweep_idle(&mut self, reply: oneshot::Sender<Vec<(String, Cell)>>) {
        let mut cells = Vec::new();
        if let Some(index) = &self.idle_index {
            // Do not let a worker remove its previous deadline and complete a
            // new request between selection and the active-work check.
            let mut due = index.lock();
            for key in index.expired(&mut due, Instant::now()) {
                let Some(entry) = self.entities.get_mut(&key) else {
                    continue;
                };
                if entry.retiring
                    || entry.cell.active.load(Ordering::Acquire) != 0
                    || entry.cell.exited.load(Ordering::Acquire)
                {
                    continue;
                }
                entry.retiring = true;
                entry.deferred = Some(Vec::new());
                cells.push((key, entry.cell.clone()));
            }
        }
        let _ = reply.send(cells);
    }

    pub(super) async fn finish_idle(
        &mut self,
        key: &str,
        result: ActorResult<()>,
        ctx: &dyn ActorContext,
    ) {
        let Some(queue) = self
            .entities
            .get_mut(key)
            .and_then(|entry| entry.deferred.take())
        else {
            return;
        };
        if let Err(failure) = result {
            tracing::warn!(family = %self.prefix, %key, %failure, "idle retirement requires explicit retry");
            for (context, work) in queue {
                trace::scope(context, async {
                    work.complete(Err(error("idle retirement not confirmed")))
                })
                .await;
            }
            return;
        }
        // Only remove the worker after the exact release and worker stop receipts.
        if let Some(entry) = self.entities.remove(key) {
            self.bucket_loads[entry.bucket] -= 1;
        }
        self.remove_input_store(key);
        for (context, mut work) in queue {
            work.stage_after_activation = work.reply.is_none()
                && (self.input_store_factory.is_some() || self.input_store.is_some());
            trace::scope(context, self.dispatch(work, ctx)).await;
        }
    }
}

#[test]
fn expiry_is_bounded_and_forgets_replaced_deadlines() {
    let index = IdleIndex::new(ShardLifecyclePolicy {
        idle_ttl_ms: Some(100),
        max_passivations_per_scan: 1,
        ..Default::default()
    })
    .unwrap();
    let old = index.completed("old");
    index.remove(&old);
    let first = index.completed("a");
    let second = index.completed("b");
    let mut due = index.lock();
    assert!(index
        .expired(&mut due, first.0 - Duration::from_millis(1))
        .is_empty());
    assert_eq!(index.expired(&mut due, second.0), ["a"]);
    assert_eq!(index.expired(&mut due, second.0), ["b"]);
    assert!(index.expired(&mut due, second.0).is_empty());
}

pub(in crate::sharding) async fn sweep_loop(
    shared: Arc<Shared>,
    mut stop: tokio::sync::watch::Receiver<()>,
) {
    let interval = Duration::from_millis(shared.lifecycle.scan_interval_ms);
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => break,
            _ = tokio::time::sleep(interval) => {}
        }
        let Ok(_turn) = shared.control.try_lock() else {
            continue;
        };
        let (sender, receiver) = oneshot::channel();
        if shared
            .enqueue(Command::SweepIdle(sender), false)
            .await
            .is_err()
        {
            if shared.closed.load(Ordering::Acquire) {
                break;
            }
            continue;
        }
        let Ok(cells) = receiver.await else { break };
        // Once admitted, finish even when close has shut the external gate.
        // Control serialization pins placement until all deferred FIFO work is handed off.
        let mut pending = FuturesUnordered::new();
        for (key, cell) in cells {
            pending.push(async move { (key, cell.control(true, false).await) });
        }
        while let Some((key, outcome)) = pending.next().await {
            let message = Command::FinishIdle(key, outcome);
            if let Err(failure) = resolve(shared.parent.get().send(Box::new(message))).await {
                tracing::warn!(family = %shared.name, %failure, "idle result delivery failed");
                return;
            }
        }
    }
}
