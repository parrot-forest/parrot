// SPDX-License-Identifier: AGPL-3.0-only
use super::*;
use futures::{stream, StreamExt};
use parrot_remote::swim::ProbeOutcome;

async fn observe(
    remote: &Arc<RemoteActorSystem>,
    addr: &NodeAddr,
    suspect: bool,
    dial: Duration,
) -> ProbeOutcome {
    if addr.node_id == remote.config.node_id {
        return ProbeOutcome::Reachable;
    }
    if remote
        .missing_direct_connections(&[&addr.node_id])
        .is_empty()
    {
        // A transport without negotiated membership probes can still report a
        // closed connection. Resource exhaustion in the prober is inconclusive.
        let result = remote.probe_member(&addr.node_id).await;
        if result != ProbeOutcome::Unavailable || !suspect {
            return result;
        }
        // A restarted peer may initiate the new link itself. When probes are
        // unavailable, require a fresh handshake to clear our previous failure.
        return match tokio::time::timeout(dial, remote.connect(addr)).await {
            Ok(Ok(())) => ProbeOutcome::Reachable,
            _ => ProbeOutcome::Unavailable,
        };
    }
    match tokio::time::timeout(dial, remote.connect(addr)).await {
        Ok(Ok(())) => ProbeOutcome::Reachable,
        _ if remote
            .missing_direct_connections(&[&addr.node_id])
            .is_empty() =>
        {
            ProbeOutcome::Reachable
        }
        _ => ProbeOutcome::Failed,
    }
}

pub(super) async fn monitor(shared: Arc<Shared>) {
    let mut observed = None;
    let mut failures = BTreeMap::<String, u8>::new();
    let mut retry_drain = false;
    loop {
        tokio::time::sleep(Duration::from_millis(shared.policy.observation_interval_ms)).await;
        let (routes, configured, layout, active, trusted) = {
            let placement = shared.placement.read().unwrap_or_else(|e| e.into_inner());
            (
                placement.routes.clone(),
                placement.configured.clone(),
                placement.layout.clone(),
                placement.ring.nodes(),
                placement.trusted,
            )
        };
        if !observed
            .as_ref()
            .is_some_and(|old| Arc::ptr_eq(old, &routes))
        {
            failures.clear();
            retry_drain = false;
            observed = Some(routes.clone());
        }
        let available = match shared.membership {
            ShardMembership::Swim => swim_members(&shared.remote, &routes).await,
            ShardMembership::DirectProbes => {
                probed_members(&shared.remote, &routes, &mut failures, shared.policy).await
            }
        };
        if available == active && !retry_drain {
            continue;
        }
        let Ok(ring) = HashRing::try_new_with_algorithm_and_seed(
            &available,
            shared.policy.vnodes_per_member,
            shared.policy.hash_algorithm,
            shared.policy.hash_seed,
        ) else {
            continue;
        };
        let placement = Placement {
            trusted,
            routes,
            configured,
            ring: Arc::new(ring),
            layout,
        };
        let result = shared
            .control(|reply| Command::Refresh(placement, reply), false)
            .await;
        retry_drain = result.is_err();
        if let Err(e) = result {
            tracing::warn!(family = %shared.name, error = %e, "shard placement drain requires retry");
        }
    }
}

pub(super) async fn swim_members(
    remote: &RemoteActorSystem,
    routes: &BTreeMap<String, NodeAddr>,
) -> Vec<String> {
    let membership = remote.membership.lock().await;
    routes
        .keys()
        .filter(|node| {
            membership.members.get(*node).is_some_and(|peer| {
                // Incarnation zero is a provisional transport observation. Keep a
                // confirmed peer in place during suspicion until its death is declared.
                peer.incarnation > 0 && peer.status != parrot_remote::swim::MemberStatus::Dead
            })
        })
        .cloned()
        .collect()
}

async fn probed_members(
    remote: &Arc<RemoteActorSystem>,
    routes: &BTreeMap<String, NodeAddr>,
    failures: &mut BTreeMap<String, u8>,
    policy: ShardHostPolicy,
) -> Vec<String> {
    let dial = Duration::from_millis(policy.probe_dial_timeout_ms);
    let endpoints = routes
        .values()
        .map(|addr| (addr.clone(), failures.contains_key(&addr.node_id)))
        .collect::<Vec<_>>();
    let mut probes = stream::iter(endpoints)
        .map(|(addr, suspect)| async move {
            (observe(remote, &addr, suspect, dial).await, addr.node_id)
        })
        .buffer_unordered(policy.probe_parallelism);
    while let Some((result, node)) = probes.next().await {
        match result {
            ProbeOutcome::Reachable => {
                failures.remove(&node);
            }
            ProbeOutcome::Failed => {
                let count = failures.entry(node).or_default();
                *count = count.saturating_add(1);
            }
            ProbeOutcome::Unavailable => {}
        }
    }
    routes
        .keys()
        .filter(|node| failures.get(*node).copied().unwrap_or(0) < policy.probe_failure_threshold)
        .cloned()
        .collect()
}
