use super::{ModelRequest, ProviderError, ProviderRouter};
use parrot_agent_core::{AgentValue, UsageTotals};
use parrot_agent_provider_api::RunUsage;
use std::{collections::HashMap, sync::Arc};

#[cfg(feature = "postgres")]
pub(crate) mod postgres;

#[derive(PartialEq, Eq, Hash)]
pub(super) struct Run {
    tenant: String,
    application: String,
    id: String,
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct Account {
    run: Arc<Run>,
    provider: String,
    model: String,
}

#[derive(Default)]
pub(super) struct Ledger {
    total: UsageTotals,
    accounts: HashMap<Account, UsageTotals>,
}

fn label(s: &str) -> Result<String, ProviderError> {
    if s.trim().is_empty() || s.len() > 512 {
        return Err(ProviderError::InvalidRequest(
            "invalid usage dimension".into(),
        ));
    }
    Ok(s.into())
}

impl Run {
    pub(super) fn account(
        self: &Arc<Self>,
        provider: &str,
        model: &str,
    ) -> Result<Account, ProviderError> {
        Ok(Account {
            run: self.clone(),
            provider: label(provider)?,
            model: label(model)?,
        })
    }

    pub(super) fn bind(&self, request: &mut ModelRequest) -> Result<(), ProviderError> {
        for metadata in
            std::iter::once(&request.metadata).chain(request.messages.iter().map(|m| &m.metadata))
        {
            for (key, expected) in [
                ("tenant", &self.tenant),
                ("parrot.tenant_id", &self.tenant),
                ("parrot.application_id", &self.application),
                ("parrot.run_id", &self.id),
            ] {
                if metadata
                    .get(key)
                    .is_some_and(|v| !matches!(v, AgentValue::Text(t) if t == expected))
                {
                    return Err(ProviderError::InvalidRequest(
                        "usage identity mismatch".into(),
                    ));
                }
            }
        }
        // Let tenant-bound gateways reject a mismatched binding even if the
        // caller did not provide any metadata.
        request.metadata.insert(
            "parrot.tenant_id".into(),
            AgentValue::Text(self.tenant.clone()),
        );
        Ok(())
    }
}

impl ProviderRouter {
    /// Bind an authenticated host identity to a shared router. Each identifier
    /// (including provider and model) must be nonblank and at most 512 bytes.
    /// Bound requests pass parrot.tenant_id to providers and reject conflicting
    /// identities. This is accounting only. Authorize providers separately.
    /// Clones share the original router's lifetime budget and in-memory ledger.
    pub fn for_run(
        &self,
        tenant: &str,
        application: &str,
        run: &str,
    ) -> Result<Self, ProviderError> {
        if self.run.is_some() {
            return Err(ProviderError::InvalidRequest("router already bound".into()));
        }
        let mut bound = self.clone();
        bound.run = Some(Arc::new(Run {
            tenant: label(tenant)?,
            application: label(application)?,
            id: label(run)?,
        }));
        Ok(bound)
    }

    /// Admitted reservations and usage deltas for this run, or for the entire
    /// router when unbound. Includes attempts whose delivery remains unknown.
    pub fn usage(&self) -> UsageTotals {
        let ledger = self.ledger.lock().unwrap();
        let Some(run) = &self.run else {
            return ledger.total;
        };
        let mut sum = UsageTotals::default();
        for (key, delta) in &ledger.accounts {
            if &key.run == run {
                sum.accumulate(self.policy.budget, *delta)
                    .expect("subset of admitted total");
            }
        }
        sum
    }

    /// Look up this run's exact provider and requested model. Returns None on
    /// an unbound router or before the first admitted attempt. Not a receipt.
    pub fn usage_for(&self, provider: &str, model: &str) -> Option<UsageTotals> {
        let key = self.run.as_ref()?.account(provider, model).ok()?;
        self.ledger.lock().unwrap().accounts.get(&key).copied()
    }

    pub(super) fn charge(
        &self,
        key: Option<&Account>,
        delta: UsageTotals,
    ) -> Result<(), ProviderError> {
        let mut ledger = self.ledger.lock().unwrap();
        let mut total = ledger.total;
        let mut account = key
            .and_then(|k| ledger.accounts.get(k))
            .copied()
            .unwrap_or_default();
        let budget = self.policy.budget;
        total
            .accumulate(budget, delta)
            .and_then(|_| account.accumulate(budget, delta))
            .and_then(|_| {
                if delta.calls == 1 {
                    RunUsage::reserve_call_with_input(delta.bytes)
                } else {
                    Ok(())
                }
            })
            .map_err(|e| ProviderError::BudgetExceeded(e.to_string()))?;
        ledger.total = total;
        // Only an admitted reservation can create a new row. The number of
        // rows is bounded by max_calls, even for user-selected models.
        if let Some(key) = key {
            if let Some(current) = ledger.accounts.get_mut(key) {
                *current = account;
            } else {
                ledger.accounts.insert(key.clone(), account);
            }
        }
        Ok(())
    }
}
