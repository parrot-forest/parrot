use super::*;
use parrot_agent_durable::{Journal, JournalStatus as Status, JournalUsage, RunJournal};

impl GraphRunner {
    pub(super) fn initialize_usage(run: &mut Journal) -> Result<(), RuntimeError> {
        if let Some(meter) = RunUsage::current() {
            if meter.totals() != Default::default() || meter.failure().is_some() {
                return Err(RuntimeError::InvalidInput(
                    "fresh agent meter required".into(),
                ));
            }
            run.usage = Some(JournalUsage {
                limit: meter.limit(),
                totals: Default::default(),
            });
        }
        Ok(())
    }

    /// Read a completed sequential run without re-entering any executor.
    pub async fn completed_journal_output(
        &self,
        id: &str,
        input: &AgentValue,
        metadata: &Metadata,
    ) -> Result<Option<AgentValue>, RuntimeError> {
        Ok(self
            .completed_journal(id, input, metadata)
            .await?
            .map(|r| r.checkpoint.state.value))
    }

    /// Return the output and its usage from one verified snapshot.
    pub async fn completed_journal(
        &self,
        id: &str,
        input: &AgentValue,
        metadata: &Metadata,
    ) -> Result<Option<Journal>, RuntimeError> {
        Ok(self
            .terminal_journal(id, input, metadata)
            .await?
            .filter(|run| run.status == Status::Completed))
    }

    /// Inspect a completed run or a confirmed executor stop. A control-plane
    /// interrupt alone cannot establish the last attempted step's usage.
    pub async fn terminal_journal(
        &self,
        id: &str,
        input: &AgentValue,
        metadata: &Metadata,
    ) -> Result<Option<Journal>, RuntimeError> {
        let Some(store) = &self.journal else {
            return Ok(None);
        };
        let run = match store.restore(id).await {
            Ok(run) => run,
            Err(parrot_agent_durable::StoreError::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        if !matches!(
            run.status,
            Status::Completed | Status::Failed | Status::Cancelled
        ) {
            return Ok(None);
        }
        let invalid =
            || RuntimeError::InvalidInput("agent journal does not match child admission".into());
        if run.graph != *self.graph
            || run.checkpoint.run_id != id
            || run.checkpoint.graph_version != self.graph.version
            || run.checkpoint.version == 0
            || run.events.iter().any(|event| event.identity().0 != id)
            || run.events.last().map(|e| e.identity().1) != run.checkpoint.last_event_id.as_deref()
            || !matches!(run.events.first(),Some(AgentEvent::RunStarted{run_id,input:old,metadata:saved,..}) if run_id==id && old==input && saved==metadata)
        {
            return Err(invalid());
        }
        if run.status != Status::Completed {
            let ordinal = run
                .checkpoint
                .state
                .version
                .checked_add(1)
                .ok_or_else(invalid)?;
            let step = format!("{id}:step:{ordinal}");
            match (&run.status, run.events.last()) {
                (
                    Status::Failed,
                    Some(AgentEvent::RunFailed {
                        event_id, error, ..
                    }),
                ) if *event_id == format!("{id}:failed") && !error.trim().is_empty() => {}
                (Status::Cancelled, Some(AgentEvent::Interrupt { event_id, .. })) => {
                    if *event_id != format!("{step}:cancelled") {
                        return Ok(None);
                    }
                }
                _ => return Err(invalid()),
            }
            if ordinal > u64::from(self.graph.budgets.max_steps)
                || !matches!(run.events.iter().rev().nth(1),
                    Some(AgentEvent::NodeStarted { event_id, step_id, node_id, .. })
                    if *event_id == format!("{step}:start") && *step_id == step
                        && Some(node_id) == run.next.as_ref()
                        && self.graph.nodes.iter().any(|node| node.id == *node_id))
            {
                return Err(invalid());
            }
            return Ok(Some(run));
        }
        let output = &run.checkpoint.state.value;
        if run.next.is_some()
            || !matches!(run.events.last(),Some(AgentEvent::RunCompleted{output:value,..}) if output==value)
        {
            return Err(invalid());
        }
        self.graph
            .output_schema
            .validate(output)
            .map_err(|e| RuntimeError::InvalidInput(e.to_string()))?;
        Ok(Some(run))
    }

    pub fn validate_journal_scope(
        &self,
        app: &str,
        runtime: &str,
        tenant: &str,
    ) -> Result<(), RuntimeError> {
        if let Some(store) = &self.journal {
            store.validate_journal_scope(app, runtime, tenant)?;
        }
        Ok(())
    }
    pub fn with_journal(mut self, store: Arc<dyn RunJournal>) -> Self {
        self.journal = Some(store);
        self
    }

    /// A configured journal remains authoritative even if a particular
    /// run is missing or has no confirmed terminal entry yet.
    pub fn has_journal(&self) -> bool {
        self.journal.is_some()
    }

    /// Continue a sequential graph from the last committed node boundary.
    pub async fn run_journal(
        &self,
        run: &mut Journal,
        store: &dyn RunJournal,
        cancel: &CancellationFlag,
    ) -> Result<GraphRunResult, RuntimeError> {
        self.run_journal_with_overrides(run, store, cancel, RunOverrides::default())
            .await
    }

    pub async fn run_journal_with_overrides(
        &self,
        run: &mut Journal,
        store: &dyn RunJournal,
        cancel: &CancellationFlag,
        overrides: RunOverrides,
    ) -> Result<GraphRunResult, RuntimeError> {
        let deadline = self.journal_deadline(&overrides)?;
        self.run_journal_until(run, store, cancel, overrides, deadline)
            .await
    }

    pub(super) fn journal_deadline(
        &self,
        overrides: &RunOverrides,
    ) -> Result<Instant, RuntimeError> {
        let limit = self.graph.budgets.max_wall_time_ms;
        let ms = overrides.max_wall_time_ms.unwrap_or(limit).min(limit);
        if ms == 0 {
            return Err(RuntimeError::InvalidInput(
                "agent run budget must be non-zero".into(),
            ));
        }
        Instant::now()
            .checked_add(Duration::from_millis(ms))
            .ok_or(RuntimeError::WallTimeExceeded)
    }

    pub(super) async fn run_journal_until(
        &self,
        run: &mut Journal,
        store: &dyn RunJournal,
        cancel: &CancellationFlag,
        overrides: RunOverrides,
        deadline: Instant,
    ) -> Result<GraphRunResult, RuntimeError> {
        if *self.graph != run.graph {
            return Err(RuntimeError::InvalidInput(
                "graph migration required".into(),
            ));
        }
        if (run.usage.is_some() || RunUsage::current().is_some())
            && !matches!(run.events.first(),Some(AgentEvent::RunStarted {run_id,metadata,..})
                if *run_id==run.checkpoint.run_id && *metadata==overrides.metadata)
        {
            return Err(RuntimeError::InvalidInput(
                "metered journal admission changed".into(),
            ));
        }
        let meter = match (run.usage, RunUsage::current()) {
            (Some(saved), outer) => {
                let host = outer.unwrap_or_else(|| RunUsage::new(saved.limit));
                Some(
                    host.resume(saved.limit, saved.totals)
                        .map_err(|e| RuntimeError::InvalidInput(e.to_string()))?,
                )
            }
            (None, Some(host))
                if run.checkpoint.state.version == 0 && run.status == Status::Ready =>
            {
                if host.totals() != Default::default() || host.failure().is_some() {
                    return Err(RuntimeError::InvalidInput(
                        "fresh agent meter required".into(),
                    ));
                }
                Some(host)
            }
            (None, Some(_)) => {
                return Err(RuntimeError::InvalidInput(
                    "legacy journal has no verified usage".into(),
                ))
            }
            (None, None) => None,
        };
        if let Some(meter) = meter {
            run.usage = Some(JournalUsage {
                limit: meter.limit(),
                totals: meter.totals(),
            });
            meter
                .scope(Box::pin(
                    self.drive_journal(run, store, cancel, overrides, deadline),
                ))
                .await
        } else {
            Box::pin(self.drive_journal(run, store, cancel, overrides, deadline)).await
        }
    }

    async fn drive_journal(
        &self,
        run: &mut Journal,
        store: &dyn RunJournal,
        cancel: &CancellationFlag,
        overrides: RunOverrides,
        deadline: Instant,
    ) -> Result<GraphRunResult, RuntimeError> {
        if let Some((provider_id, request_id, _)) = run.status.pending_provider() {
            return Err(RuntimeError::ProviderOutcomeUnknown {
                provider_id: provider_id.into(),
                request_id: request_id.into(),
            });
        }
        if run.status == Status::Paused {
            return Err(RuntimeError::ApprovalRequired);
        }
        let id = run.checkpoint.run_id.clone();
        let max_steps = overrides
            .max_steps
            .unwrap_or(self.graph.budgets.max_steps)
            .min(self.graph.budgets.max_steps);
        if max_steps == 0 {
            return Err(RuntimeError::InvalidInput(
                "agent run budget must be non-zero".into(),
            ));
        }
        let mut signal = cancel.0.subscribe();
        while let Some(current) = run.next.clone() {
            if cancel.is_cancelled() || run.status == Status::Cancelled {
                if run.status != Status::Cancelled {
                    run.transition(Status::Cancelled, "cancelled before node admission")?;
                    store.commit(run).await?;
                }
                return Err(RuntimeError::Cancelled(id));
            }
            if !matches!(run.status, Status::Ready | Status::Executing) {
                return Err(RuntimeError::InvalidInput("run cannot advance".into()));
            }
            if Instant::now() >= deadline {
                return Err(RuntimeError::WallTimeExceeded);
            }
            if run.checkpoint.state.version >= max_steps as u64 {
                return Err(RuntimeError::StepBudgetExceeded);
            }
            let node = self
                .graph
                .nodes
                .iter()
                .find(|n| n.id == current)
                .ok_or_else(|| GraphError::UnknownNode(current.clone()))?;
            let executor = self
                .executors
                .get(&current)
                .ok_or_else(|| RuntimeError::MissingExecutor(current.clone()))?;
            let step = format!("{}:step:{}", id, run.checkpoint.state.version + 1);
            if run.status == Status::Executing && !executor.retry_safe() {
                if let Some(provider_id) = executor.provider_id() {
                    return Err(RuntimeError::ProviderOutcomeUnknown {
                        provider_id: provider_id.into(),
                        request_id: step,
                    });
                }
                return Err(RuntimeError::Actor(
                    "unknown effect requires reconciliation".into(),
                ));
            }
            let state = run.checkpoint.state.clone();
            node.input_schema
                .validate(&state.value)
                .map_err(|e| RuntimeError::InvalidInput(e.to_string()))?;
            let mut metadata = overrides.metadata.clone();
            metadata.extend(node.metadata.clone());
            let host_trace = overrides.trace.clone().unwrap_or_default();
            let context = NodeContext {
                run_id: id.clone(),
                step_id: step.clone(),
                state,
                metadata,
                trace: TraceContext {
                    trace_id: if host_trace.trace_id.is_empty() {
                        id.clone()
                    } else {
                        host_trace.trace_id
                    },
                    span_id: step.clone(),
                    parent_span_id: host_trace
                        .parent_span_id
                        .or_else(|| (!host_trace.span_id.is_empty()).then_some(host_trace.span_id)),
                },
            };
            run.record(AgentEvent::NodeStarted {
                event_id: format!("{step}:start"),
                run_id: id.clone(),
                step_id: step.clone(),
                node_id: current.clone(),
            })?;
            let node_deadline = node
                .timeout()
                .and_then(|d| Instant::now().checked_add(d))
                .unwrap_or(deadline)
                .min(deadline);
            let prepared = EXECUTION_DEADLINE
                .sync_scope(node_deadline, || executor.prepare_journal(node, context));
            let prepared = match prepared {
                Ok(prepared) => prepared,
                Err(error) => {
                    run.status = Status::Failed;
                    run.record(AgentEvent::RunFailed {
                        event_id: format!("{id}:failed"),
                        run_id: id.clone(),
                        error: error.to_string(),
                    })?;
                    cancel.publish_result(&id, store.commit(run)).await?;
                    return Err(error);
                }
            };
            run.status = match executor.provider_id() {
                Some(provider_id) if run.usage.is_some() && prepared.provider_input_bytes > 0 => {
                    Status::ProviderReserved {
                        provider_id: provider_id.into(),
                        request_id: step.clone(),
                        input_bytes: prepared.provider_input_bytes,
                    }
                }
                Some(provider_id) => Status::ProviderPending {
                    provider_id: provider_id.into(),
                    request_id: step.clone(),
                },
                None => Status::Executing,
            };
            if let Some(provider) = executor.provider_id() {
                cancel.dispatch(&step, provider);
            }
            store.commit(run).await?;
            let interrupted = |error| match executor.provider_id() {
                Some(provider_id) => RuntimeError::ProviderOutcomeUnknown {
                    provider_id: provider_id.into(),
                    request_id: step.clone(),
                },
                None => error,
            };
            // Storage may block synchronously, so the caller's timer has not
            // necessarily been polled since recording NodeStarted.
            if Instant::now() >= deadline {
                return Err(interrupted(RuntimeError::WallTimeExceeded));
            }
            let task = EXECUTION_DEADLINE.scope(node_deadline, prepared.task);
            tokio::pin!(task);
            let mut executor_cancelled = false;
            let result = loop {
                tokio::select! {
                    biased;
                    // Do not carry watch::Ref into the asynchronous journal read.
                    _ = async { drop(signal.wait_for(|s|s.cancelled).await) } => break Err(interrupted(RuntimeError::Cancelled(id.clone()))),
                    _ = tokio::time::sleep_until(node_deadline) => break Err(interrupted(if node_deadline==deadline {
                        RuntimeError::WallTimeExceeded
                    } else {
                        RuntimeError::Node{node:current.clone(),reason:"node timeout".into()}
                    })),
                    result=&mut task=>{
                        if let Err(RuntimeError::Cancelled(run_id)) = &result {
                            if executor.provider_id().is_some() {
                                break Err(interrupted(RuntimeError::Cancelled(id.clone())));
                            }
                            executor_cancelled = run_id == &id;
                        }
                        break result
                    },
                    _=tokio::time::sleep(Duration::from_millis(100))=>{
                        if store.restore(&id).await?.status==Status::Cancelled{return Err(interrupted(RuntimeError::Cancelled(id.clone())))}
                    }
                }
            };
            if executor.provider_id().is_some()
                && matches!(&result,Err(error) if !matches!(error,RuntimeError::ProviderOutcomeUnknown{..}))
            {
                cancel.settle(&step);
            }
            if let (Some(saved), Some(meter)) = (&mut run.usage, RunUsage::current()) {
                saved.totals = meter.totals();
            }
            let result =
                result.and_then(
                    |value| match RunUsage::current().and_then(|m| m.failure()) {
                        Some(error) => Err(RuntimeError::Node {
                            node: current.clone(),
                            reason: error.to_string(),
                        }),
                        None => Ok(value),
                    },
                );
            let result = match result {
                Ok(result) => result,
                Err(error @ RuntimeError::ProviderOutcomeUnknown { .. }) => return Err(error),
                Err(RuntimeError::Cancelled(_)) => {
                    if executor_cancelled {
                        run.record(AgentEvent::Interrupt {
                            event_id: format!("{step}:cancelled"),
                            run_id: id.clone(),
                            reason: "executor confirmed cancellation".into(),
                        })?;
                        run.status = Status::Cancelled;
                    } else {
                        run.transition(Status::Cancelled, "cancelled during node execution")?;
                    }
                    cancel.publish_result(&id, store.commit(run)).await?;
                    return Err(RuntimeError::Cancelled(id));
                }
                Err(error) => {
                    run.status = Status::Failed;
                    run.record(AgentEvent::RunFailed {
                        event_id: format!("{id}:failed"),
                        run_id: id.clone(),
                        error: error.to_string(),
                    })?;
                    cancel.publish_result(&id, store.commit(run)).await?;
                    return Err(error);
                }
            };
            if cancel.0.borrow().paused {
                tokio::time::timeout_at(deadline, signal.wait_for(|s| !s.paused || s.cancelled))
                    .await
                    .map_err(|_| interrupted(RuntimeError::WallTimeExceeded))?
                    .map_err(|_| interrupted(RuntimeError::Cancelled(id.clone())))?;
            }
            if cancel.is_cancelled() {
                if executor.provider_id().is_some() {
                    return Err(interrupted(RuntimeError::Cancelled(id.clone())));
                }
                run.transition(Status::Cancelled, "cancelled before node commit")?;
                cancel.publish_result(&id, store.commit(run)).await?;
                return Err(RuntimeError::Cancelled(id));
            }
            if Instant::now() >= deadline {
                return Err(interrupted(RuntimeError::WallTimeExceeded));
            }
            cancel
                .publish_result(&id, self.commit_node(run, store, node, result, &step))
                .await
                .map_err(interrupted)?;
            if executor.provider_id().is_some() {
                cancel.settle(&step);
            }
            if run.status == Status::Paused {
                return Err(RuntimeError::ApprovalRequired);
            }
        }
        if run.status != Status::Completed {
            return Err(RuntimeError::InvalidInput("missing continuation".into()));
        }
        Ok(GraphRunResult {
            run_id: id,
            output: run.checkpoint.state.value.clone(),
            state: run.checkpoint.state.clone(),
            steps: run.checkpoint.state.version as u32,
            events: run.events.clone(),
        })
    }

    /// Apply a verified receipt to a pending provider step without sending
    /// another request. The caller authenticates the receipt and accounts for
    /// the original bill. Resume the graph separately after this CAS succeeds.
    pub async fn resolve_provider_receipt(
        &self,
        run_id: &str,
        expected_version: u64,
        response: parrot_agent_provider_api::ModelResponse,
    ) -> Result<Journal, RuntimeError> {
        let store = self
            .journal
            .as_deref()
            .ok_or_else(|| RuntimeError::InvalidInput("journal required".into()))?;
        let mut run = store.restore(run_id).await?;
        if run.checkpoint.version != expected_version {
            return Err(parrot_agent_durable::StoreError::VersionConflict {
                actual: run.checkpoint.version,
                expected: expected_version,
            }
            .into());
        }
        let mismatch = || {
            RuntimeError::InvalidInput("receipt does not match the pending provider step".into())
        };
        let next = run.next.as_deref().ok_or_else(mismatch)?;
        let node = self
            .graph
            .nodes
            .iter()
            .find(|n| n.id == next)
            .ok_or_else(mismatch)?;
        let ordinal = run
            .checkpoint
            .state
            .version
            .checked_add(1)
            .ok_or_else(mismatch)?;
        let step = format!("{run_id}:step:{ordinal}");
        let (provider_id, request_id, input_floor) =
            run.status.pending_provider().ok_or_else(mismatch)?;
        if run.graph != *self.graph
            || run.checkpoint.run_id != run_id
            || run.checkpoint.graph_version != self.graph.version
            || ordinal > u64::from(self.graph.budgets.max_steps)
            || response.request_id != step
            || request_id != step
            || provider_id != response.provider_id
            || !matches!(run.events.last(),Some(AgentEvent::NodeStarted{run_id:id,node_id,step_id,..}) if id==run_id && node_id==next && *step_id==step)
        {
            return Err(mismatch());
        }
        if let Some(saved) = &mut run.usage {
            let usage = &response.usage;
            saved
                .totals
                .accumulate(
                    saved.limit,
                    parrot_agent_core::UsageTotals {
                        calls: 1,
                        bytes: usage
                            .input_bytes
                            .max(input_floor)
                            .checked_add(usage.output_bytes)
                            .ok_or_else(mismatch)?,
                        input_tokens: usage.input_tokens,
                        output_tokens: usage.output_tokens,
                        cost_micros: usage.estimated_cost_micros,
                    },
                )
                .map_err(|e| RuntimeError::InvalidInput(e.to_string()))?;
        }
        let result = provider_result(run_id.to_owned(), response);
        self.commit_node(&mut run, store, node, result, &step)
            .await?;
        Ok(run)
    }

    async fn commit_node(
        &self,
        original: &mut Journal,
        store: &dyn RunJournal,
        node: &NodeDefinition,
        result: NodeResult,
        step: &str,
    ) -> Result<(), RuntimeError> {
        let mut run = original.clone();
        let current = node.id.clone();
        let id = run.checkpoint.run_id.clone();
        result
            .output
            .validate(ValueLimits::default())
            .map_err(|e| RuntimeError::Node {
                node: current.clone(),
                reason: e.to_string(),
            })?;
        for schema in [&node.output_schema, &self.graph.state_schema] {
            schema
                .validate(&result.output)
                .map_err(|e| RuntimeError::Node {
                    node: current.clone(),
                    reason: e.to_string(),
                })?;
        }
        let prev = run.events.len();
        for e in result.events {
            run.record(e)?;
        }
        run.record(AgentEvent::NodeCompleted {
            event_id: format!("{step}:complete"),
            run_id: id.clone(),
            node_id: current.clone(),
            output: result.output.clone(),
        })?;
        run.next = self
            .graph
            .edges
            .iter()
            .find(|edge| edge.from == current && condition_matches(&edge.condition, &result.output))
            .map(|e| e.to.clone());
        run.checkpoint.state = RunState {
            value: result.output.clone(),
            version: run.checkpoint.state.version + 1,
            updated_by: Some(step.to_owned()),
        };
        if let Some(next) = run.next.clone() {
            run.status = Status::Ready;
            run.record(AgentEvent::EdgeTaken {
                event_id: format!("{step}:edge:{next}"),
                run_id: id.clone(),
                from: current,
                to: next,
                failed: false,
            })?;
            if node.kind == parrot_agent_core::NodeKind::HumanApproval {
                run.transition(Status::Paused, "approval required")?;
            }
        } else {
            self.graph
                .output_schema
                .validate(&result.output)
                .map_err(|e| RuntimeError::InvalidInput(e.to_string()))?;
            run.status = Status::Completed;
            run.record(AgentEvent::RunCompleted {
                event_id: format!("{id}:complete"),
                run_id: id.clone(),
                output: result.output,
            })?;
        }
        store.commit(&mut run).await?;
        if let Some(bus) = &self.bus {
            for e in &run.events[prev..] {
                let _ = bus.publish(e.clone());
            }
        }
        *original = run;
        Ok(())
    }
}
