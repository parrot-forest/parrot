use super::*;
use parrot_agent_core::{GraphDefinition, Metadata, UsageBudget, UsageTotals};

/// Cumulative charges for committed node boundaries in a metered run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalUsage {
    pub limit: UsageBudget,
    pub totals: UsageTotals,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum JournalStatus {
    Ready,
    Executing,
    Paused,
    Cancelled,
    Completed,
    Failed,
    /// Committed before a potentially billable provider call. Only a
    /// definitive result may move this journal across the node boundary.
    ProviderPending {
        provider_id: String,
        request_id: String,
    },
    /// A metered pending request with a positive, immutable input floor.
    /// A separate variant prevents older readers from silently losing it.
    ProviderReserved {
        provider_id: String,
        request_id: String,
        input_bytes: u64,
    },
}

impl JournalStatus {
    /// Provider, request and minimum input charge. Legacy pending records
    /// contain no byte floor, so their receipts must supply the full usage.
    pub fn pending_provider(&self) -> Option<(&str, &str, u64)> {
        match self {
            Self::ProviderPending {
                provider_id,
                request_id,
            } => Some((provider_id, request_id, 0)),
            Self::ProviderReserved {
                provider_id,
                request_id,
                input_bytes,
            } => Some((provider_id, request_id, *input_bytes)),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Journal {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<JournalUsage>,
    pub graph: GraphDefinition,
    pub checkpoint: Checkpoint,
    pub next: Option<String>,
    pub status: JournalStatus,
    pub events: Vec<AgentEvent>,
}
impl Journal {
    pub(crate) fn validate_usage(&self, prior: Option<&Journal>) -> Result<(), StoreError> {
        let invalid = || StoreError::Failure("invalid or regressing journal usage".into());
        if let JournalStatus::ProviderReserved {
            provider_id,
            request_id,
            input_bytes,
        } = &self.status
        {
            if self.usage.is_none()
                || *input_bytes == 0
                || provider_id.trim().is_empty()
                || !matches!(self.events.last(), Some(AgentEvent::NodeStarted { run_id, step_id, node_id, .. })
                    if *run_id == self.checkpoint.run_id && step_id == request_id && self.next.as_ref() == Some(node_id))
            {
                return Err(invalid());
            }
        }
        if let Some(current) = self.usage {
            UsageTotals::default()
                .accumulate(current.limit, current.totals)
                .map_err(|_| invalid())?;
        }
        if let Some(old) = prior {
            if let JournalStatus::ProviderReserved { input_bytes, .. } = old.status {
                // Definitive pre-dispatch failures can carry zero charges.
                // The reservation cannot be rewritten or downgraded in place.
                if self.status != JournalStatus::Failed {
                    let before = old.usage.ok_or_else(invalid)?.totals;
                    let after = self.usage.ok_or_else(invalid)?.totals;
                    if !matches!(
                        self.status,
                        JournalStatus::Ready | JournalStatus::Paused | JournalStatus::Completed
                    ) || self.checkpoint.state.version
                        != old
                            .checkpoint
                            .state
                            .version
                            .checked_add(1)
                            .ok_or_else(invalid)?
                        || after.calls != before.calls.checked_add(1).ok_or_else(invalid)?
                        || after.bytes
                            < before.bytes.checked_add(input_bytes).ok_or_else(invalid)?
                    {
                        return Err(invalid());
                    }
                }
            }
            if let Some(previous) = old.usage {
                let next = self.usage.ok_or_else(invalid)?;
                let a = previous.limit;
                let b = next.limit;
                let x = previous.totals;
                let y = next.totals;
                if b.max_calls > a.max_calls
                    || b.max_input_tokens > a.max_input_tokens
                    || b.max_output_tokens > a.max_output_tokens
                    || b.max_bytes > a.max_bytes
                    || b.max_cost_micros > a.max_cost_micros
                    || y.calls < x.calls
                    || y.input_tokens < x.input_tokens
                    || y.output_tokens < x.output_tokens
                    || y.bytes < x.bytes
                    || y.cost_micros < x.cost_micros
                    || self.checkpoint.state.version < old.checkpoint.state.version
                    || matches!(
                        old.status,
                        JournalStatus::Completed | JournalStatus::Failed | JournalStatus::Cancelled
                    )
                {
                    return Err(invalid());
                }
            } else if self.usage.is_some()
                && (old.checkpoint.state.version != 0 || old.status != JournalStatus::Ready)
            {
                return Err(invalid());
            }
        }
        Ok(())
    }

    pub fn create(
        graph: GraphDefinition,
        id: String,
        input: AgentValue,
    ) -> Result<Self, StoreError> {
        Self::create_with_metadata(graph, id, input, Default::default())
    }

    pub fn create_with_metadata(
        graph: GraphDefinition,
        id: String,
        input: AgentValue,
        metadata: Metadata,
    ) -> Result<Self, StoreError> {
        graph
            .validate()
            .map_err(|e| StoreError::Failure(e.to_string()))?;
        for s in [&graph.input_schema, &graph.state_schema] {
            s.validate(&input)
                .map_err(|e| StoreError::Failure(e.to_string()))?;
        }
        let entry = graph.entry().unwrap().id.clone();
        let start = AgentEvent::RunStarted {
            event_id: format!("{id}:start"),
            run_id: id.clone(),
            input: input.clone(),
            metadata,
        };
        Ok(Self {
            usage: None,
            next: Some(entry),
            status: JournalStatus::Ready,
            checkpoint: Checkpoint {
                run_id: id,
                version: 0,
                graph_version: graph.version,
                state: RunState {
                    value: input,
                    version: 0,
                    updated_by: None,
                },
                last_event_id: Some(start.identity().1.into()),
            },
            graph,
            events: vec![start],
        })
    }

    pub fn record(&mut self, event: AgentEvent) -> Result<(), StoreError> {
        let id = event.identity().1.to_string();
        append_checked(&mut self.events, &self.checkpoint.run_id, event)?;
        self.checkpoint.last_event_id = Some(id);
        Ok(())
    }

    pub fn transition(&mut self, status: JournalStatus, reason: &str) -> Result<(), StoreError> {
        use JournalStatus::*;
        if !matches!(
            (&self.status, &status),
            (Ready | Executing | Paused, Cancelled) | (Paused, Ready) | (Ready, Paused)
        ) {
            return Err(StoreError::Failure("invalid control transition".into()));
        }
        self.record(AgentEvent::Interrupt {
            event_id: format!(
                "{}:control:{}",
                self.checkpoint.run_id, self.checkpoint.version
            ),
            run_id: self.checkpoint.run_id.clone(),
            reason: reason.into(),
        })?;
        self.status = status;
        Ok(())
    }

    pub fn migrate(&mut self, new: GraphDefinition, value: AgentValue) -> Result<(), StoreError> {
        if !matches!(self.status, JournalStatus::Ready | JournalStatus::Paused)
            || new.id != self.graph.id
            || new.version <= self.graph.version
        {
            return Err(StoreError::Failure("incompatible graph migration".into()));
        }
        new.validate()
            .map_err(|e| StoreError::Failure(e.to_string()))?;
        let next = new
            .nodes
            .iter()
            .find(|n| Some(&n.id) == self.next.as_ref())
            .ok_or_else(|| StoreError::Failure("missing continuation".into()))?;
        for schema in [&new.state_schema, &next.input_schema] {
            schema
                .validate(&value)
                .map_err(|e| StoreError::Failure(e.to_string()))?;
        }
        self.checkpoint.graph_version = new.version;
        self.checkpoint.state.value = value;
        self.graph = new;
        Ok(())
    }
}

#[async_trait]
pub trait RunJournal: Send + Sync {
    fn validate_journal_scope(
        &self,
        _application: &str,
        _runtime: &str,
        _tenant: &str,
    ) -> Result<(), StoreError> {
        Ok(())
    }
    async fn restore(&self, id: &str) -> Result<Journal, StoreError>;
    async fn commit(&self, run: &mut Journal) -> Result<(), StoreError>;
}

#[async_trait]
impl RunJournal for FileStore {
    async fn restore(&self, id: &str) -> Result<Journal, StoreError> {
        let run: Journal = self.read_json(&self.path("run", id))?;
        run.validate_usage(None)?;
        if run.checkpoint.run_id != id
            || run.checkpoint.graph_version != run.graph.version
            || run.events.last().map(|e| e.identity().1) != run.checkpoint.last_event_id.as_deref()
        {
            return Err(StoreError::Failure("invalid journal".into()));
        }
        Ok(run)
    }
    async fn commit(&self, run: &mut Journal) -> Result<(), StoreError> {
        let _lock = self.lock()?;
        let path = self.path("run", &run.checkpoint.run_id);
        let previous = path
            .exists()
            .then(|| self.read_json::<Journal>(&path))
            .transpose()?;
        let actual = previous.as_ref().map_or(0, |r| r.checkpoint.version);
        let expected = run.checkpoint.version;
        if actual != expected {
            return Err(StoreError::VersionConflict { actual, expected });
        }
        run.validate_usage(previous.as_ref())?;
        let mut next = run.clone();
        next.checkpoint.version = expected
            .checked_add(1)
            .ok_or_else(|| StoreError::Failure("version overflow".into()))?;
        self.write_json(&path, &next)?;
        *run = next;
        Ok(())
    }
}
