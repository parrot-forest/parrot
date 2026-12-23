//! Command line client for the local durable run store.
//!
//! Use `parrot-agent start DIR ID GRAPH.json INPUT.json` to start a sequential
//! graph with explicit built-in identity transforms and approval barriers.
//! `inspect DIR ID` returns the checkpoint and status. `replay DIR ID` returns
//! events without executing nodes. `cancel DIR ID` records a cancellation.
//! `resume DIR ID APPROVER` records the local operator's approval and continues.
//! The storage directory is trusted. Restrict write access to operators.
//! Custom executors must be resumed by the application that registered them.

use parrot_agent::{
    core::{NodeDefinition, NodeKind},
    durable::{Journal, JournalStatus, RunJournal},
    prelude::*,
    runtime::{CancellationFlag, NodeContext, NodeResult, RuntimeError},
};
use serde_json::{json, Value};
use std::sync::Arc;

struct Builtin;
#[async_trait::async_trait]
impl NodeExecutor for Builtin {
    fn retry_safe(&self) -> bool {
        true
    }
    async fn execute(
        &self,
        _: &NodeDefinition,
        ctx: NodeContext,
    ) -> Result<NodeResult, RuntimeError> {
        Ok(NodeResult {
            output: ctx.state.value,
            events: vec![],
        })
    }
}

fn runner(graph: &GraphDefinition) -> Result<GraphRunner, String> {
    let mut runner = GraphRunner::new(graph.clone()).map_err(|e| e.to_string())?;
    for node in &graph.nodes {
        if !matches!(node.kind, NodeKind::Transform | NodeKind::HumanApproval)
            || node.metadata.get("builtin") != Some(&AgentValue::Text("identity".into()))
        {
            return Err(format!("{} requires the original executor host", node.id));
        }
        runner = runner.with_executor(&node.id, Arc::new(Builtin));
    }
    Ok(runner)
}

pub async fn execute(args: &[String]) -> Result<Value, Box<dyn std::error::Error>> {
    let [cmd, root, id, rest @ ..] = args else {
        return Err("expected command DIR RUN_ID".into());
    };
    if id.trim().is_empty() || id.len() > 96 {
        return Err("invalid run id".into());
    }
    let store = FileStore::open(root)?;
    let mut run = if cmd == "start" {
        let [graph, input] = rest else {
            return Err("expected graph and input JSON paths".into());
        };
        let graph = serde_json::from_slice(&std::fs::read(graph)?)?;
        let value = AgentValue::from_tagged_json(serde_json::from_slice(&std::fs::read(input)?)?)?;
        let mut run = Journal::create(graph, id.clone(), value)?;
        runner(&run.graph)?;
        store.commit(&mut run).await?;
        run
    } else {
        store.restore(id).await?
    };
    match cmd.as_str() {
        "inspect" if rest.is_empty() => (),
        "replay" if rest.is_empty() => return Ok(serde_json::to_value(&run.events)?),
        "cancel" if rest.is_empty() => {
            run.transition(JournalStatus::Cancelled, "operator cancellation")?;
            store.commit(&mut run).await?;
        }
        "start" | "resume" => {
            let graph = runner(&run.graph)?;
            if cmd == "resume" {
                let [who] = rest else {
                    return Err("operator identity required".into());
                };
                if who.trim().is_empty() {
                    return Err("operator identity required".into());
                }
                if run.status == JournalStatus::Paused {
                    run.transition(JournalStatus::Ready, &format!("approved by {who}"))?;
                    store.commit(&mut run).await?;
                } else if !matches!(run.status, JournalStatus::Ready | JournalStatus::Executing) {
                    return Err("run cannot be resumed".into());
                }
            }
            match graph
                .run_journal(&mut run, &store, &CancellationFlag::new())
                .await
            {
                Ok(_) | Err(RuntimeError::ApprovalRequired) => (),
                Err(e) => return Err(e.into()),
            }
        }
        _ => return Err("unknown command or unexpected arguments".into()),
    }
    Ok(json!({"run_id":id,"status":run.status,"next":run.next,"checkpoint":run.checkpoint}))
}
