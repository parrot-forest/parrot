//! Native Scheme graph composition over a host-authorized deployment catalog.

use super::control::{identifier, natural, SchemeControl, SchemeOperation};
use super::{decode_portable_datum, encode_portable_datum, SchemeNode, SchemeProjection};
use parrot_orchestration_core::{
    BudgetSnapshot, CapabilitySet, EventKind, ExecutionProfile, FlowDefinition, NodeSpec,
    OrchestrationEvent, OrchestrationValue, TransitionCondition, TransitionSpec,
};
use parrot_orchestration_runtime::{
    AtomicEventStore, CheckpointStore, DurableError, EventCursor, IdempotencyStore, InlineRuntime,
    MemoryControlPlane,
};
use parrot_scheme::{Access, Binding, Context, Contract, Datum, Error, Registry, Result};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

struct Deployment {
    registration: bool,
    flow: FlowDefinition,
    control: Arc<SchemeControl>,
    source: Option<OrchestrationValue>,
}

#[derive(serde::Serialize)]
struct Procedure {
    #[serde(skip)]
    context: Context,
    spec: NodeSpec,
    source_name: String,
    sha256: String,
    input: SchemeProjection,
    output: SchemeProjection,
}

type Deployments = BTreeMap<(String, u64), Deployment>;

impl SchemeNode {
    /// Digest of the exact UTF-8 procedure source supplied by the trusted host.
    pub fn source_sha256(&self) -> String {
        format!("{:x}", Sha256::digest(self.source.as_bytes()))
    }
}

struct Catalog {
    stream: String,
    policy: [u8; 32],
    events: Arc<dyn AtomicEventStore>,
    checkpoints: Arc<dyn CheckpointStore>,
    idempotency: Arc<dyn IdempotencyStore>,
    // Serializes local refreshes. Cross-process exclusion is the store's CAS.
    tail: tokio::sync::Mutex<String>,
}

/// One tenant, application and runtime per host. Only template nodes and
/// explicitly approved, registered in-memory procedures can be composed.
pub struct SchemeGraphHost {
    tenant: String,
    actor: String,
    template: InlineRuntime,
    budget: BudgetSnapshot,
    grants: CapabilitySet,
    limit: usize,
    idempotency_lease_ttl_ms: Option<u64>,
    catalog: Option<Catalog>,
    procedures: BTreeMap<String, BTreeMap<u64, Procedure>>,
    deployments: Mutex<Deployments>,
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
        let grants = template
            .capabilities()
            .admit(&grants)
            .map_err(|_| Error::Denied)?;
        Ok(Self {
            tenant,
            actor,
            template,
            budget,
            grants,
            limit,
            idempotency_lease_ttl_ms: None,
            catalog: None,
            procedures: BTreeMap::new(),
            deployments: Mutex::default(),
        })
    }

    /// Authorize an inline Scheme procedure before opening the catalog.
    /// The host supplies the source and a tenant-scoped Context. Use a
    /// distinct kind for each procedure version. Registration is separate.
    pub fn with_memory_procedure(mut self, spec: NodeSpec, node: SchemeNode) -> Result<Self> {
        let version: u64 = spec.version.parse().map_err(|_| Error::InvalidValue)?;
        if version == 0
            || version.to_string() != spec.version
            || spec.id.trim().is_empty()
            || spec.id.len() > 1024
            || spec.kind.trim().is_empty()
            || node.source.trim().is_empty()
            || node.source_name.trim().is_empty()
        {
            return Err(Error::InvalidValue);
        }
        if self.catalog.is_some()
            || !self
                .deployments
                .get_mut()
                .map_err(|_| Error::Denied)?
                .is_empty()
            || self.template.flow().node(&spec.id).is_some()
            || spec.execution != ExecutionProfile::Inline
            || node.context.tenant() != self.tenant
            || !spec
                .required_capabilities
                .names
                .is_subset(&self.grants.names)
        {
            return Err(Error::Denied);
        }
        node.context.remaining()?;
        let versions = self.procedures.entry(spec.id.clone()).or_default();
        if versions.contains_key(&version) {
            return Err(Error::Denied);
        }
        let procedure = Procedure {
            context: node.context.clone(),
            source_name: node.source_name.to_string(),
            sha256: node.source_sha256(),
            input: node.input_projection,
            output: node.output_projection,
            spec,
        };
        self.template = self
            .template
            .with_additional_executor(procedure.spec.kind.clone(), Arc::new(node))
            .map_err(|_| Error::Denied)?;
        versions.insert(version, procedure);
        Ok(self)
    }

    /// Bind an independently grantable (procedure-id version source-sha256)
    /// operation. Each registration publishes one versioned single-node graph.
    pub fn bind_register(self: &Arc<Self>, registry: &mut Registry, key: &str) -> Result<()> {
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
                async move { host.deploy(ctx, value, true).await }
            },
        )
    }

    /// Set the Start renewal interval's lease lifetime before opening a catalog.
    /// Use the store's configured TTL to keep crash recovery within that window.
    /// Existing hosts default to the control plane's 60 second lease.
    pub fn with_idempotency_lease_ttl_ms(mut self, ttl_ms: u64) -> Result<Self> {
        if ttl_ms < 2
            || self.catalog.is_some()
            || !self
                .deployments
                .get_mut()
                .map_err(|_| Error::Denied)?
                .is_empty()
        {
            return Err(Error::InvalidValue);
        }
        self.idempotency_lease_ttl_ms = Some(ttl_ms);
        Ok(self)
    }

    /// Open an append-only deployment catalog before registering any bindings.
    /// Supply a trusted release identifier covering executable bindings and
    /// frozen registry dependencies. Never rebuild permissions from the log.
    pub async fn with_durable_catalog(
        mut self,
        release: &str,
        events: Arc<dyn AtomicEventStore>,
        checkpoints: Arc<dyn CheckpointStore>,
        idempotency: Arc<dyn IdempotencyStore>,
    ) -> Result<Self> {
        if self.catalog.is_some()
            || !self
                .deployments
                .get_mut()
                .map_err(|_| Error::Denied)?
                .is_empty()
            || release.trim().is_empty()
        {
            return Err(Error::InvalidValue);
        }
        let mut namespace = Sha256::new();
        for part in [
            &self.tenant[..],
            self.template.application_id(),
            self.template.runtime_id(),
        ] {
            namespace.update((part.len() as u64).to_be_bytes());
            namespace.update(part.as_bytes());
        }
        let stream = format!("scheme-graphs-v1-{:x}", namespace.finalize());
        // Only Rust policy metadata is hashed here. The persisted graph is +datum.
        let policy: [u8; 32] = Sha256::digest(
            serde_json::to_vec(&(
                &stream,
                release,
                &self.actor,
                &self.grants,
                &self.budget,
                self.limit,
                self.template.flow(),
            ))
            .map_err(|_| Error::InvalidValue)?,
        )
        .into();
        // Keep the digest of catalogs without procedure support unchanged.
        let policy = if self.procedures.is_empty() {
            policy
        } else {
            let mut hash = Sha256::new();
            hash.update(b"scheme-graph-procedures-v1");
            hash.update(policy);
            hash.update(serde_json::to_vec(&self.procedures).map_err(|_| Error::InvalidValue)?);
            hash.finalize().into()
        };
        // Bind the same verified schema artifact as the run checkpoints.
        // A host without a snapshot keeps the legacy catalog digest.
        let policy = match self
            .template
            .schema_registry()
            .deployment_pin()
            .map_err(|_| Error::InvalidValue)?
        {
            Some(pin) => {
                let mut hash = Sha256::new();
                hash.update(b"scheme-graph-schemas-v1");
                hash.update(policy);
                hash.update(pin);
                hash.finalize().into()
            }
            None => policy,
        };
        self.catalog = Some(Catalog {
            stream,
            policy,
            events,
            checkpoints,
            idempotency,
            tail: tokio::sync::Mutex::new(String::new()),
        });
        self.refresh().await?;
        Ok(self)
    }

    /// Receives `(flow-id version ((node-id catalog-id) ...) ((from to [guard]) ...))`.
    /// A loop-enabled host also accepts an explicit header binding
    /// `(node-id catalog-id "loop" counter-key max-iterations allow-reentry?)`.
    /// Joins use `(node-id catalog-id "join" mode [argument])`. A custom
    /// reducer must be explicitly bound to this catalog node by the host.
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
                async move { host.deploy(ctx, value, false).await }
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
        let access = op.access();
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
                    let (control, args) = host.resolve(&ctx, &value).await?;
                    control
                        .invoke(ctx, op, Datum::List(args.to_vec(), None))
                        .await
                }
            },
        )
    }

    pub(super) async fn resolve<'a>(
        &self,
        ctx: &Context,
        value: &'a Datum,
    ) -> Result<(Arc<SchemeControl>, &'a [Datum])> {
        self.check(ctx)?;
        let [name, version, args @ ..] = list(value)? else {
            return Err(Error::InvalidValue);
        };
        let key = (identifier(name)?.to_owned(), natural(version)?);
        if !self
            .deployments
            .lock()
            .map_err(|_| Error::Denied)?
            .contains_key(&key)
        {
            self.refresh().await?;
            self.check(ctx)?;
        }
        let control = self
            .deployments
            .lock()
            .map_err(|_| Error::Denied)?
            .get(&key)
            .ok_or(Error::Denied)?
            .control
            .clone();
        Ok((control, args))
    }

    fn check(&self, ctx: &Context) -> Result<()> {
        ctx.remaining()?;
        if ctx.tenant() != self.tenant {
            return Err(Error::Denied);
        }
        Ok(())
    }

    fn compile(&self, value: &Datum, additions: &Deployments) -> Result<Deployment> {
        if let [name, version, sha256] = list(value)? {
            let name = identifier(name)?;
            let version = natural(version)?;
            let approved = self
                .procedures
                .get(name)
                .and_then(|versions| versions.get(&version))
                .ok_or(Error::Denied)?;
            if identifier(sha256)? != approved.sha256 {
                return Err(Error::Denied);
            }
            approved.context.remaining()?;
            if self.budget.steps_remaining() == 0 {
                return Err(Error::Limit);
            }
            return self.prepare(
                value,
                FlowDefinition {
                    id: name.into(),
                    version,
                    nodes: vec![approved.spec.clone()],
                    transitions: vec![],
                    ..self.template.flow().clone()
                },
                true,
            );
        }
        let [name, version, nodes, edges] = list(value)? else {
            return Err(Error::InvalidValue);
        };
        if self.procedures.contains_key(identifier(name)?) {
            return Err(Error::Denied);
        }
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
            let [id, binding, options @ ..] = list(node)? else {
                return Err(Error::InvalidValue);
            };
            let mut spec = if let Datum::List(_, None) = binding {
                let [procedure, version] = list(binding)? else {
                    return Err(Error::InvalidValue);
                };
                let key = (identifier(procedure)?.to_owned(), natural(version)?);
                self.procedures
                    .get(&key.0)
                    .and_then(|versions| versions.get(&key.1))
                    .ok_or(Error::Denied)?
                    .context
                    .remaining()?;
                let deployed = self.deployments.lock().map_err(|_| Error::Denied)?;
                let registration = additions
                    .get(&key)
                    .or_else(|| deployed.get(&key))
                    .filter(|d| d.registration)
                    .ok_or(Error::Denied)?;
                registration
                    .flow
                    .nodes
                    .first()
                    .ok_or(Error::Integrity)?
                    .clone()
            } else {
                template
                    .node(identifier(binding)?)
                    .ok_or(Error::Denied)?
                    .clone()
            };
            if !spec
                .required_capabilities
                .names
                .is_subset(&self.grants.names)
            {
                return Err(Error::Denied);
            }
            spec.id = identifier(id)?.to_owned();
            match options {
                [] => {}
                [Datum::String(tag), Datum::String(mode), args @ ..] if tag == "join" => {
                    use parrot_orchestration_core::JoinPolicy;
                    let policy = match (mode.as_ref(), args) {
                        ("all", []) => JoinPolicy::All,
                        ("any", []) => JoinPolicy::Any,
                        ("first-successful", []) => JoinPolicy::FirstSuccessful,
                        ("quorum", [required]) => JoinPolicy::Quorum {
                            required: u32::try_from(natural(required)?)
                                .map_err(|_| Error::InvalidValue)?,
                        },
                        ("custom", [reducer]) => JoinPolicy::Custom {
                            reducer_id: identifier(reducer)?.into(),
                        },
                        _ => return Err(Error::InvalidValue),
                    };
                    match spec.join_policy().map_err(|_| Error::InvalidValue)? {
                        Some(cap) if cap != policy => return Err(Error::Denied),
                        None if matches!(policy, JoinPolicy::Custom { .. }) => {
                            return Err(Error::Denied)
                        }
                        _ => {}
                    }
                    spec = spec
                        .with_join_policy(policy)
                        .map_err(|_| Error::InvalidValue)?;
                }
                [Datum::String(tag), key, max, Datum::Boolean(reentry)] if tag == "loop" => {
                    if !template.policies.allow_cycles {
                        return Err(Error::Denied);
                    }
                    let policy = parrot_orchestration_core::LoopPolicy {
                        counter_key: identifier(key)?.into(),
                        max_iterations: u32::try_from(natural(max)?)
                            .map_err(|_| Error::InvalidValue)?,
                        allow_reentry: *reentry,
                    };
                    if policy.max_iterations > self.budget.steps_remaining()
                        || policy.max_iterations > template.policies.max_steps
                        || spec
                            .loop_policy()
                            .map_err(|_| Error::InvalidValue)?
                            .is_some_and(|cap| {
                                policy.max_iterations > cap.max_iterations
                                    || policy.counter_key != cap.counter_key
                                    || (policy.allow_reentry && !cap.allow_reentry)
                            })
                    {
                        return Err(Error::Denied);
                    }
                    spec = spec
                        .with_loop_policy(policy)
                        .map_err(|_| Error::InvalidValue)?;
                }
                _ => return Err(Error::InvalidValue),
            }
            flow.nodes.push(spec);
        }
        for edge in edges {
            let [from, to, condition @ ..] = list(edge)? else {
                return Err(Error::InvalidValue);
            };
            let (priority, condition) = match condition {
                [Datum::String(tag), rank, rest @ ..] if tag == "priority" => (
                    Some(u32::try_from(natural(rank)?).map_err(|_| Error::InvalidValue)?),
                    rest,
                ),
                other => (None, other),
            };
            let condition = match condition {
                [] => TransitionCondition::Always,
                [Datum::String(test)] if test == "exists" => TransitionCondition::OutputExists,
                [Datum::String(test)] if test == "failure" => TransitionCondition::OnFailure,
                [Datum::String(test), Datum::String(path)] if test == "state-exists" => {
                    TransitionCondition::StateExists {
                        path: path.to_string(),
                    }
                }
                [Datum::String(test), Datum::String(path), expected] if test == "state-equals" => {
                    TransitionCondition::StateEquals {
                        path: path.to_string(),
                        value: SchemeProjection::Native
                            .output(expected)
                            .map_err(|_| Error::InvalidValue)?,
                    }
                }
                [Datum::String(test), Datum::String(kind)] if test == "event-accepted" => {
                    TransitionCondition::EventAccepted {
                        event_type: kind.to_string(),
                    }
                }
                [Datum::String(test), expected] if test == "equals" => {
                    TransitionCondition::OutputEquals(
                        SchemeProjection::Native
                            .output(expected)
                            .map_err(|_| Error::InvalidValue)?,
                    )
                }
                _ => return Err(Error::InvalidValue),
            };
            let transition = TransitionSpec {
                from: identifier(from)?.to_owned(),
                to: identifier(to)?.to_owned(),
                condition,
            };
            flow.transitions.push(match priority {
                Some(rank) => transition.with_priority(rank),
                None => transition,
            });
        }
        self.prepare(value, flow, false)
    }

    fn prepare(
        &self,
        value: &Datum,
        flow: FlowDefinition,
        registration: bool,
    ) -> Result<Deployment> {
        let runtime = self
            .template
            .deploy_flow(flow.clone())
            .map_err(|_| Error::InvalidValue)?;
        let mut plane = MemoryControlPlane::new(runtime.clone());
        if let Some(ttl_ms) = self.idempotency_lease_ttl_ms {
            plane = plane.with_idempotency_lease_ttl_ms(ttl_ms);
        }
        let source = if let Some(catalog) = &self.catalog {
            plane = plane
                .with_checkpoint_store(catalog.checkpoints.clone())
                .with_idempotency_store(catalog.idempotency.clone())
                .with_command_journal(
                    catalog.events.clone(),
                    &format!("{:x}", Sha256::digest(catalog.policy)),
                )
                .map_err(|_| Error::InvalidValue)?;
            Some(encode_portable_datum(value).map_err(|_| Error::InvalidValue)?)
        } else {
            None
        };
        let control = Arc::new(SchemeControl::new(
            Arc::new(plane),
            &runtime,
            self.actor.clone(),
            self.budget.clone(),
            self.grants.clone(),
        )?);
        Ok(Deployment {
            registration,
            flow,
            control,
            source,
        })
    }

    async fn refresh(&self) -> Result<()> {
        if let Some(catalog) = &self.catalog {
            let mut tail = catalog.tail.lock().await;
            self.catch_up(catalog, &mut tail).await?;
        }
        Ok(())
    }

    async fn catch_up(&self, catalog: &Catalog, tail: &mut String) -> Result<()> {
        loop {
            let offset = self.deployments.lock().map_err(|_| Error::Denied)?.len();
            let cursor = EventCursor {
                run_id: catalog.stream.clone(),
                offset,
            };
            let page = catalog
                .events
                .read_from(&catalog.stream, Some(&cursor), 64)
                .await
                .map_err(|_| Error::Busy)?;
            if page.events.len() > self.limit.saturating_sub(offset) {
                return Err(Error::Limit);
            }
            if page.next.is_some() && page.events.is_empty() {
                return Err(Error::Integrity);
            }
            let mut additions = BTreeMap::new();
            let mut previous = tail.clone();
            for event in page.events {
                let source = event.payload.as_ref().ok_or(Error::Integrity)?;
                if catalog.event(&previous, source)? != event {
                    return Err(Error::Integrity);
                }
                let value = decode_portable_datum(source).map_err(|_| Error::Integrity)?;
                let deployment = self.compile(&value, &additions)?;
                let key = (deployment.flow.id.clone(), deployment.flow.version);
                if deployment.source.as_ref() != Some(source)
                    || additions.insert(key, deployment).is_some()
                {
                    return Err(Error::Integrity);
                }
                previous = event.event_id;
            }
            let mut deployments = self.deployments.lock().map_err(|_| Error::Denied)?;
            if additions.keys().any(|key| deployments.contains_key(key)) {
                return Err(Error::Integrity);
            }
            deployments.append(&mut additions);
            *tail = previous;
            if page.next.is_none() {
                return Ok(());
            }
        }
    }

    async fn deploy(&self, ctx: Context, value: Datum, registration: bool) -> Result<Datum> {
        self.check(&ctx)?;
        if list(&value)?.len() != if registration { 3 } else { 4 } {
            return Err(Error::InvalidValue);
        }
        // A different catalog writer may have registered a procedure.
        if !registration && !self.procedures.is_empty() {
            self.refresh().await?;
            self.check(&ctx)?;
        }
        let deployment = self.compile(&value, &Deployments::new())?;
        let key = (deployment.flow.id.clone(), deployment.flow.version);
        let existing = |old: &Deployment| {
            if old.registration == deployment.registration
                && old.flow == deployment.flow
                && old.source == deployment.source
            {
                Ok(Datum::Boolean(true))
            } else {
                Err(Error::Denied)
            }
        };
        let Some(catalog) = &self.catalog else {
            let mut deployments = self.deployments.lock().map_err(|_| Error::Denied)?;
            self.check(&ctx)?;
            if let Some(old) = deployments.get(&key) {
                return existing(old);
            }
            if deployments.len() >= self.limit {
                return Err(Error::Limit);
            }
            deployments.insert(key, deployment);
            return Ok(Datum::Boolean(true));
        };
        let mut tail = catalog.tail.lock().await;
        loop {
            self.check(&ctx)?;
            let offset = {
                let deployments = self.deployments.lock().map_err(|_| Error::Denied)?;
                if let Some(old) = deployments.get(&key) {
                    return existing(old);
                }
                deployments.len()
            };
            if offset >= self.limit {
                return Err(Error::Limit);
            }
            let event =
                catalog.event(&tail, deployment.source.as_ref().ok_or(Error::Integrity)?)?;
            let event_id = event.event_id.clone();
            let result = catalog
                .events
                .append_batch_if(&catalog.stream, offset as u64, vec![event])
                .await;
            if result.is_ok() {
                let mut deployments = self.deployments.lock().map_err(|_| Error::OutcomeUnknown)?;
                deployments.insert(key, deployment);
                *tail = event_id;
                return Ok(Datum::Boolean(true));
            }
            let conflict = matches!(result, Err(DurableError::Conflict));
            self.catch_up(catalog, &mut tail).await.map_err(|e| {
                if conflict {
                    e
                } else {
                    Error::OutcomeUnknown
                }
            })?;
            let deployments = self.deployments.lock().map_err(|_| Error::Denied)?;
            if let Some(old) = deployments.get(&key) {
                return existing(old);
            }
            if !conflict || deployments.len() == offset {
                return Err(Error::OutcomeUnknown);
            }
        }
    }
}

impl Catalog {
    fn event(&self, previous: &str, source: &OrchestrationValue) -> Result<OrchestrationEvent> {
        let OrchestrationValue::Bytes(bytes) = source else {
            return Err(Error::Integrity);
        };
        let mut hash = Sha256::new();
        hash.update(self.policy);
        hash.update((previous.len() as u64).to_be_bytes());
        hash.update(previous.as_bytes());
        hash.update(bytes);
        Ok(OrchestrationEvent {
            event_id: format!("graph-{:x}", hash.finalize()),
            run_id: self.stream.clone(),
            step_id: None,
            node_id: None,
            kind: EventKind::GraphDeployed,
            payload: Some(source.clone()),
        })
    }
}

fn list(value: &Datum) -> Result<&[Datum]> {
    match value {
        Datum::List(items, None) => Ok(items),
        _ => Err(Error::InvalidValue),
    }
}
