//! Pull missing signed facts for a leased, unresolved operation.
use super::*;
use futures::StreamExt;
use parrot_orchestration_runtime::{CancellationHandle, DispatchQueue, DispatchState};
use std::{sync::Arc, time::Duration};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationReceiptQuery {
    pub key: OperationReceiptKey,
    pub role: ExternalReceiptRole,
    pub revision: u64,
}

#[async_trait]
pub trait OperationReceiptLookup: Send + Sync {
    /// Read the original transaction only. No dispatch, refund, or retries.
    async fn lookup(
        &self,
        query: &OperationReceiptQuery,
    ) -> Result<Option<SignedOperationFact>, DurableError>;
}

#[derive(Clone)]
pub(in crate::postgres) struct Route {
    pub kind: String,
    pub version: String,
    pub source: Arc<dyn OperationReceiptLookup>,
    pub timeout: Duration,
}

impl OperationReceiptQuery {
    pub fn matches(&self, receipt: &SignedOperationFact) -> bool {
        self.key == receipt.statement.key
            && (self.role == ExternalReceiptRole::Charge)
                == matches!(receipt.statement.fact, OperationFact::Charge(_))
    }
}

impl PostgresOperationReceipts {
    pub(in crate::postgres) async fn lookup_missing(
        db: &PostgresAtomicDurableStore,
        cp: &RunCheckpoint,
        routes: &[Route],
        token: u64,
        stop: &CancellationHandle,
    ) -> Result<(), DurableError> {
        let admission = cp.admission.as_ref().ok_or(DurableError::Conflict)?;
        let mut targets = Vec::new();
        for active in &cp.active_nodes {
            let Some(route) = routes
                .iter()
                .find(|r| r.kind == active.node.kind && r.version == active.node.version)
            else {
                continue;
            };
            let ctx = &active.context;
            let Some(binding) = admission.operations.get(&ctx.step_id) else {
                continue;
            };
            if binding.reserved_usage().is_none() {
                continue;
            }
            binding
                .verify(&active.node, ctx)
                .map_err(|_| DurableError::Conflict)?;
            match &active.outcome {
                ActiveNodeOutcome::Unknown { operation_id, .. }
                    if *operation_id != binding.operation_id =>
                {
                    return Err(DurableError::Conflict)
                }
                ActiveNodeOutcome::Unknown { .. } => {}
                ActiveNodeOutcome::InFlight => {
                    let Some(ticket) = admission.dispatch_queue.get(&ctx.step_id) else {
                        continue;
                    };
                    if ticket.settled
                        || !matches!(db.state(ctx, ticket).await?, DispatchState::Dispatched)
                    {
                        continue;
                    }
                }
                _ => continue,
            }
            targets.push((
                route,
                OperationReceiptKey::new(&active.node, ctx, &binding.operation_id)?,
            ));
        }
        if targets.is_empty() {
            return Ok(());
        }
        let ledger = Self::managed(db.clone()).await?;
        let mut queries = Vec::new();
        let mut tx = db.pool.begin().await.map_err(sql_error)?;
        db.lock_run(&mut tx, &cp.run_id).await?;
        ledger.require_current(&mut tx).await?;
        for (route, key) in targets {
            ledger.scope(&key)?;
            let (pair, now) = Self::read(&mut tx, &key).await?;
            for (role, existing) in [ExternalReceiptRole::Result, ExternalReceiptRole::Charge]
                .into_iter()
                .zip(pair)
            {
                if existing.is_some_and(|p| {
                    p.statement.issued_unix_ms <= now
                        && now < p.statement.expires_unix_ms
                        && ledger
                            .verify(&key, &p, role == ExternalReceiptRole::Charge)
                            .is_ok()
                }) {
                    continue;
                }
                queries.push((
                    route.clone(),
                    OperationReceiptQuery {
                        key: key.clone(),
                        role,
                        revision: ledger.revision,
                    },
                ));
            }
        }
        db.verify_run_lease(&mut tx, &cp.run_id, Some(sql_i64_u64(token, "lease")?))
            .await?;
        tx.commit().await.map_err(sql_error)?;

        let width = admission.budget.max_concurrency.clamp(1, 8) as usize;
        let mut work = futures::stream::iter(queries)
            .map(|(route, query)| {
                let ledger = ledger.clone();
                async move {
                    // A previous lookup may have stalled across a revocation.
                    let mut tx = ledger.db.pool.begin().await.map_err(sql_error)?;
                    ledger.require_current(&mut tx).await?;
                    tx.commit().await.map_err(sql_error)?;
                    ledger.db.pending_control(token).await?;
                    let reply = tokio::time::timeout(route.timeout, route.source.lookup(&query))
                        .await
                        .map_err(|_| {
                            DurableError::Store("operation receipt lookup timeout".into())
                        })??;
                    match reply {
                        None => Ok(None),
                        Some(p) if query.matches(&p) => Ok(Some(p)),
                        Some(_) => Err(DurableError::Conflict),
                    }
                }
            })
            .buffer_unordered(width);
        let mut error = None;
        loop {
            let item = tokio::select! {
                biased;
                _=stop.cancelled()=>return Ok(()),
                next=work.next()=>next,
            };
            let Some(response) = item else { break };
            if stop.is_cancelled() {
                return Ok(());
            }
            let result = match response {
                Ok(None) => continue,
                Ok(Some(proof)) => ledger.record_inner(&proof, Some(token)).await,
                Err(e) => Err(e),
            };
            if let Err(e) = result {
                error.get_or_insert(e);
            }
        }
        error.map_or(Ok(()), Err)
    }
}
