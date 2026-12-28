//! Native Scheme graph composition over a host-authorized deployment catalog.

use super::control::{identifier, natural, SchemeControl, SchemeOperation};
use super::SchemeProjection;
use parrot_orchestration_core::{
    BudgetSnapshot, CapabilitySet, FlowDefinition, TransitionCondition, TransitionSpec,
};
use parrot_orchestration_runtime::{InlineRuntime, MemoryControlPlane};
use parrot_scheme::{Access, Binding, Context, Contract, Datum, Error, Registry, Result};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

struct Deployment {
    flow: FlowDefinition,
    control: Arc<SchemeControl>,
}

/// One tenant, application and runtime per host. The template's nodes form the
/// complete allowlist, including their executor, profile, config and schemas.
pub struct SchemeGraphHost {
    tenant: String,
    actor: String,
    template: InlineRuntime,
    budget: BudgetSnapshot,
    grants: CapabilitySet,
    limit: usize,
    deployments: Mutex<BTreeMap<(String, u64), Deployment>>,
}

impl SchemeGraphHost {
    pub fn new(
        tenant: impl Into<String>,
        actor: impl Into<String>,
        template: InlineRuntime,
        budget: BudgetSnapshot,
        grants: CapabilitySet,
        limit: usize,
    ) -> Result<Self> {
        let tenant = tenant.into();
        let actor = actor.into();
        if tenant.trim().is_empty() || actor.trim().is_empty() || limit == 0 {
            return Err(Error::InvalidValue);
        }
        if !grants.names.is_subset(&template.capabilities().names) {
            return Err(Error::Denied);
        }
        Ok(Self {
            tenant,
            actor,
            template,
            budget,
            grants,
            limit,
            deployments: Mutex::default(),
        })
    }

    /// Receives `(flow-id version ((node-id catalog-id) ...) ((from to [guard]) ...))`.
    /// Repeating the same graph is idempotent. A changed graph needs a new version.
    pub fn bind_deploy(self: &Arc<Self>, registry: &mut Registry, key: &str) -> Result<()> {
        let host = self.clone();
        registry.service(
            Binding::new(
                key,
                Contract {
                    access: Access::Write,
                    ..Default::default()
                },
            ),
            move |ctx, value| {
                let host = host.clone();
                async move { host.deploy(ctx, value) }
            },
        )
    }

    /// Each operation is independently grantable. Prefix the normal control
    /// arguments with the deployed flow id and exact integer version.
    pub fn bind_operation(
        self: &Arc<Self>,
        registry: &mut Registry,
        key: &str,
        op: SchemeOperation,
    ) -> Result<()> {
        let host = self.clone();
        let access = match op {
            SchemeOperation::Inspect | SchemeOperation::Events => Access::Read,
            _ => Access::Write,
        };
        registry.service(
            Binding::new(
                key,
                Contract {
                    access,
                    ..Default::default()
                },
            ),
            move |ctx, value| {
                let host = host.clone();
                async move {
                    host.check(&ctx)?;
                    let [name, version, args @ ..] = list(&value)? else {
                        return Err(Error::InvalidValue);
                    };
                    let key = (identifier(name)?.to_owned(), natural(version)?);
                    let control = host
                        .deployments
                        .lock()
                        .map_err(|_| Error::Denied)?
                        .get(&key)
                        .ok_or(Error::Denied)?
                        .control
                        .clone();
                    control
                        .invoke(ctx, op, Datum::List(args.to_vec(), None))
                        .await
                }
            },
        )
    }

    fn check(&self, ctx: &Context) -> Result<()> {
        ctx.remaining()?;
        if ctx.tenant() != self.tenant {
            return Err(Error::Denied);
        }
        Ok(())
    }

    fn deploy(&self, ctx: Context, value: Datum) -> Result<Datum> {
        self.check(&ctx)?;
        let [name, version, nodes, edges] = list(&value)? else {
            return Err(Error::InvalidValue);
        };
        let (nodes, edges) = (list(nodes)?, list(edges)?);
        if nodes.len() > self.budget.steps_remaining() as usize
            || nodes.len() > 1024
            || edges.len() > 4096
        {
            return Err(Error::Limit);
        }
        let template = self.template.flow();
        let mut flow = FlowDefinition {
            id: identifier(name)?.to_owned(),
            version: natural(version)?,
            nodes: Vec::with_capacity(nodes.len()),
            transitions: Vec::with_capacity(edges.len()),
            ..template.clone()
        };
        for node in nodes {
            let [id, binding] = list(node)? else {
                return Err(Error::InvalidValue);
            };
            let mut spec = template
                .node(identifier(binding)?)
                .ok_or(Error::Denied)?
                .clone();
            if !spec
                .required_capabilities
                .names
                .is_subset(&self.grants.names)
            {
                return Err(Error::Denied);
            }
            spec.id = identifier(id)?.to_owned();
            flow.nodes.push(spec);
        }
        for edge in edges {
            let [from, to, condition @ ..] = list(edge)? else {
                return Err(Error::InvalidValue);
            };
            let condition = match condition {
                [] => TransitionCondition::Always,
                [Datum::String(test)] if test == "exists" => TransitionCondition::OutputExists,
                [Datum::String(test), expected] if test == "equals" => {
                    TransitionCondition::OutputEquals(
                        SchemeProjection::Native
                            .output(expected)
                            .map_err(|_| Error::InvalidValue)?,
                    )
                }
                _ => return Err(Error::InvalidValue),
            };
            flow.transitions.push(TransitionSpec {
                from: identifier(from)?.to_owned(),
                to: identifier(to)?.to_owned(),
                condition,
            });
        }
        let runtime = self
            .template
            .deploy_flow(flow.clone())
            .map_err(|_| Error::InvalidValue)?;
        let plane = Arc::new(MemoryControlPlane::new(runtime.clone()));
        let control = Arc::new(SchemeControl::new(
            plane,
            &runtime,
            self.actor.clone(),
            self.budget.clone(),
            self.grants.clone(),
        )?);
        let key = (flow.id.clone(), flow.version);
        let mut deployments = self.deployments.lock().map_err(|_| Error::Denied)?;
        self.check(&ctx)?;
        if let Some(previous) = deployments.get(&key) {
            if previous.flow != flow {
                return Err(Error::Denied);
            }
        } else {
            if deployments.len() >= self.limit {
                return Err(Error::Limit);
            }
            deployments.insert(key, Deployment { flow, control });
        }
        Ok(Datum::Boolean(true))
    }
}

fn list(value: &Datum) -> Result<&[Datum]> {
    match value {
        Datum::List(items, None) => Ok(items),
        _ => Err(Error::InvalidValue),
    }
}
