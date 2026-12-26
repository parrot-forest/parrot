use super::*;
use parrot_agent_durable::{Journal, JournalStatus as Status, RunJournal};

impl GraphRunner {
    pub fn with_journal(mut self, store: Arc<dyn RunJournal>) -> Self {
        self.journal = Some(store);
        self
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
        if *self.graph != run.graph {
            return Err(RuntimeError::InvalidInput(
                "graph migration required".into(),
            ));
        }
        if run.status == Status::Paused {
            return Err(RuntimeError::ApprovalRequired);
        }
        let id = run.checkpoint.run_id.clone();
        let max_steps = overrides
            .max_steps
            .unwrap_or(self.graph.budgets.max_steps)
            .min(self.graph.budgets.max_steps);
        let max_wall_time_ms = overrides
            .max_wall_time_ms
            .unwrap_or(self.graph.budgets.max_wall_time_ms)
            .min(self.graph.budgets.max_wall_time_ms);
        if max_steps == 0 || max_wall_time_ms == 0 {
            return Err(RuntimeError::InvalidInput(
                "agent run budget must be non-zero".into(),
            ));
        }
        let deadline = Instant::now()
            .checked_add(Duration::from_millis(max_wall_time_ms))
            .ok_or(RuntimeError::WallTimeExceeded)?;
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
            if run.status == Status::Executing && !executor.retry_safe() {
                return Err(RuntimeError::Actor(
                    "unknown effect requires reconciliation".into(),
                ));
            }
            let step = format!("{}:step:{}", id, run.checkpoint.state.version + 1);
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
            run.status = Status::Executing;
            run.record(AgentEvent::NodeStarted {
                event_id: format!("{step}:start"),
                run_id: id.clone(),
                step_id: step.clone(),
                node_id: current.clone(),
            })?;
            store.commit(run).await?;
            let node_deadline = node
                .timeout()
                .and_then(|d| Instant::now().checked_add(d))
                .unwrap_or(deadline)
                .min(deadline);
            let mut task = executor.execute(node, context);
            let result = loop {
                tokio::select! {
                    biased;
                    _=async {let _=signal.wait_for(|s|s.cancelled).await;}=>break Err(RuntimeError::Cancelled(id.clone())),
                    _=tokio::time::sleep_until(node_deadline)=>break Err(if node_deadline==deadline{RuntimeError::WallTimeExceeded}else{RuntimeError::Node{node:current.clone(),reason:"node timeout".into()}}),
                    result=&mut task=>break result,
                    _=tokio::time::sleep(Duration::from_millis(100))=>{
                        if store.restore(&id).await?.status==Status::Cancelled{return Err(RuntimeError::Cancelled(id))}
                    }
                }
            };
            let result = match result {
                Ok(result) => result,
                Err(RuntimeError::Cancelled(_)) => {
                    run.transition(Status::Cancelled, "cancelled during node execution")?;
                    store.commit(run).await?;
                    return Err(RuntimeError::Cancelled(id));
                }
                Err(error) => {
                    run.status = if matches!(error, RuntimeError::Cancelled(_)) {
                        Status::Cancelled
                    } else {
                        Status::Failed
                    };
                    run.record(AgentEvent::RunFailed {
                        event_id: format!("{id}:failed"),
                        run_id: id.clone(),
                        error: error.to_string(),
                    })?;
                    store.commit(run).await?;
                    return Err(error);
                }
            };
            if cancel.0.borrow().paused {
                tokio::time::timeout_at(deadline, signal.wait_for(|s| !s.paused || s.cancelled))
                    .await
                    .map_err(|_| RuntimeError::WallTimeExceeded)?
                    .map_err(|_| RuntimeError::Cancelled(id.clone()))?;
            }
            if cancel.is_cancelled() {
                run.transition(Status::Cancelled, "cancelled before node commit")?;
                store.commit(run).await?;
                return Err(RuntimeError::Cancelled(id));
            }
            if Instant::now() >= deadline {
                return Err(RuntimeError::WallTimeExceeded);
            }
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
                .find(|edge| {
                    edge.from == current && condition_matches(&edge.condition, &result.output)
                })
                .map(|e| e.to.clone());
            run.checkpoint.state = RunState {
                value: result.output.clone(),
                version: run.checkpoint.state.version + 1,
                updated_by: Some(step.clone()),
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
            store.commit(run).await?;
            if let Some(bus) = &self.bus {
                for e in &run.events[prev..] {
                    let _ = bus.publish(e.clone());
                }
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
}
