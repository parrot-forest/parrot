use crate::McpError;
use parrot_agent_core::{BudgetError, UsageBudget, UsageTotals};
use parrot_agent_provider_api::RunUsage;
use std::future::Future;

/// Host-defined estimates for traffic that belongs to the connection.
/// The peer cannot set prices or claim a different budget.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct McpSessionRates {
    pub per_call_micros: u64,
    pub per_byte_micros: u64,
}

/// A separate budget for one authenticated MCP session. Keep a clone across
/// reconnects. Never share the same session across authorization domains.
#[derive(Clone)]
pub struct McpSessionMeter {
    usage: RunUsage,
    rates: McpSessionRates,
}

impl McpSessionMeter {
    pub fn new(budget: UsageBudget, rates: McpSessionRates) -> Self {
        Self {
            usage: RunUsage::new(budget),
            rates,
        }
    }

    pub fn totals(&self) -> UsageTotals {
        self.usage.totals()
    }

    pub fn failure(&self) -> Option<BudgetError> {
        self.usage.failure()
    }

    /// Stop all clones and return the immutable local settlement.
    pub fn seal(&self) -> (UsageTotals, Option<BudgetError>) {
        self.usage.seal()
    }

    fn price(&self, calls: u64, bytes: u64) -> Result<u64, BudgetError> {
        self.rates
            .per_call_micros
            .checked_mul(calls)
            .and_then(|fixed| {
                self.rates
                    .per_byte_micros
                    .checked_mul(bytes)?
                    .checked_add(fixed)
            })
            .ok_or(BudgetError::Exceeded("cost_micros"))
    }
}

#[derive(Clone)]
pub(crate) enum Owner {
    Run(RunUsage),
    Session(McpSessionMeter),
    Unmetered,
}

impl Owner {
    pub(crate) fn session(meter: &Option<McpSessionMeter>) -> Self {
        meter.clone().map_or(Self::Unmetered, Self::Session)
    }

    pub(crate) fn current(meter: &Option<McpSessionMeter>) -> Self {
        RunUsage::current().map_or_else(|| Self::session(meter), Self::Run)
    }

    /// Queuing and authority checks can outlive either budget. Recheck the
    /// original owners without charging the frame a second time.
    pub(crate) fn check_active(&self, meter: &Option<McpSessionMeter>) -> Result<(), McpError> {
        if matches!(self, Self::Run(_)) {
            Self::session(meter).charge(0, false)?;
        }
        self.charge(0, false)
    }

    /// A scoped caller already reserved the logical call in McpSession.
    /// For a connection-owned exchange, reserve the call with its first frame.
    pub(crate) fn charge(&self, bytes: usize, first: bool) -> Result<(), McpError> {
        let bytes = bytes as u64;
        let (usage, calls, cost) = match self {
            Self::Unmetered => return Ok(()),
            Self::Run(run) => (run, 0, Ok(0)),
            Self::Session(meter) => {
                let calls = u64::from(first);
                (&meter.usage, calls, meter.price(calls, bytes))
            }
        };
        usage
            .record(cost.map(|cost_micros| UsageTotals {
                calls,
                bytes,
                cost_micros,
                ..Default::default()
            }))
            .map_err(|e| McpError::Protocol(e.to_string()))
    }

    pub(crate) async fn scope<F: Future>(&self, f: F) -> F::Output {
        match self {
            Self::Run(run) => run.scope(f).await,
            Self::Session(meter) => meter.usage.scope(f).await,
            Self::Unmetered => f.await,
        }
    }
}
