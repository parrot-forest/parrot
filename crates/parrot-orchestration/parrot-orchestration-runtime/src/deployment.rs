use super::*;
use parrot_orchestration_core::{SchemaDescriptor, SideEffectClass};
use sha2::{Digest, Sha256};

/// Host-owned declaration. Do not infer this from an untrusted graph.
/// Change implementation_id whenever the implementation or its durable
/// receipt protocol changes, even when the public node version is unchanged.
#[derive(Clone, Debug, serde::Serialize)]
pub struct NodeContract {
    pub implementation_id: String,
    pub input_schema: SchemaDescriptor,
    pub output_schema: SchemaDescriptor,
    pub config_schema: SchemaDescriptor,
    pub execution: ExecutionProfile,
    pub effect: SideEffectClass,
    pub required_capabilities: BTreeSet<String>,
}

#[derive(Clone)]
struct Binding {
    contract: NodeContract,
    executor: Arc<dyn NodeExecutor>,
}

/// A closed set of deployed flows and their exact executor versions.
/// Conversion to a NodeRegistry keeps versioned resolution mandatory.
#[derive(Clone, Default)]
pub struct DeploymentCatalog {
    bindings: BTreeMap<String, BTreeMap<String, Binding>>,
    flows: BTreeMap<(String, u64), [u8; 32]>,
}

fn reject(message: impl Into<String>) -> RuntimeError {
    RuntimeError::InvalidInput(message.into())
}

fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/' | b':'))
}

fn digest(value: &impl serde::Serialize) -> Result<[u8; 32], RuntimeError> {
    let bytes = serde_json::to_vec(value).map_err(|_| reject("invalid deployment descriptor"))?;
    Ok(Sha256::digest(bytes).into())
}

impl DeploymentCatalog {
    pub fn register_executor(
        &mut self,
        kind: &str,
        version: &str,
        contract: NodeContract,
        executor: Arc<dyn NodeExecutor>,
    ) -> Result<(), RuntimeError> {
        if !valid_id(kind) || !valid_id(version) || !valid_id(&contract.implementation_id) {
            return Err(reject("invalid executor identity"));
        }
        for schema in [
            &contract.input_schema,
            &contract.output_schema,
            &contract.config_schema,
        ] {
            schema
                .validate_definition()
                .map_err(|e| reject(e.to_string()))?;
        }
        let versions = self.bindings.entry(kind.into()).or_default();
        if versions.contains_key(version) {
            return Err(reject(format!("duplicate executor {kind}@{version}")));
        }
        versions.insert(version.into(), Binding { contract, executor });
        Ok(())
    }

    fn binding(&self, node: &NodeSpec) -> Result<&Binding, RuntimeError> {
        self.bindings
            .get(&node.kind)
            .and_then(|v| v.get(&node.version))
            .ok_or_else(|| RuntimeError::MissingExecutor(format!("{}@{}", node.kind, node.version)))
    }

    fn describe(&self, flow: &FlowDefinition) -> Result<[u8; 32], RuntimeError> {
        if !valid_id(&flow.id) {
            return Err(reject("invalid flow identity"));
        }
        let mut contracts = BTreeMap::new();
        for node in &flow.nodes {
            let c = &self.binding(node)?.contract;
            if !valid_id(&node.id)
                || c.input_schema != node.input_schema
                || c.output_schema != node.output_schema
                || c.execution != node.execution
                || c.required_capabilities != node.required_capabilities.names
                || node.retry_policy()?.effect != Some(c.effect)
            {
                return Err(reject(format!("node contract mismatch for {}", node.id)));
            }
            contracts.insert((&node.kind, &node.version), c);
        }
        // Include only referenced bindings, in stable order. Unrelated deployments
        // must not invalidate a running flow.
        digest(&(
            "parrot.deployment.v1",
            flow,
            contracts.into_iter().collect::<Vec<_>>(),
        ))
    }

    pub fn register_flow(&mut self, flow: &FlowDefinition) -> Result<(), RuntimeError> {
        flow.validate()?;
        if flow.entry_nodes().is_empty() {
            return Err(RuntimeError::NoEntry);
        }
        let key = (flow.id.clone(), flow.version);
        if self.flows.contains_key(&key) {
            return Err(reject("flow version already registered"));
        }
        self.flows.insert(key, self.describe(flow)?);
        Ok(())
    }

    pub fn into_registry(self) -> NodeRegistry {
        NodeRegistry {
            catalog: Some(Arc::new(self)),
            ..Default::default()
        }
    }

    pub(super) fn bind_schemas(
        &mut self,
        schemas: Arc<SchemaRegistry>,
    ) -> Result<(), RuntimeError> {
        for binding in self
            .bindings
            .values_mut()
            .flat_map(|versions| versions.values_mut())
        {
            if let Some(bound) = binding.executor.bind_schemas(schemas.clone())? {
                binding.executor = bound;
            }
        }
        Ok(())
    }
}

impl NodeRegistry {
    /// Resolve a trusted worker binding using the same version checks as a run.
    /// The worker must still verify its claim and live grants before dispatch.
    pub fn executor_for(&self, node: &NodeSpec) -> Result<Arc<dyn NodeExecutor>, RuntimeError> {
        match &self.catalog {
            Some(catalog) => Ok(catalog.binding(node)?.executor.clone()),
            None => self
                .get(&node.kind)
                .ok_or_else(|| RuntimeError::MissingExecutor(node.kind.clone())),
        }
    }

    pub(super) fn deployment_digest(
        &self,
        application: &str,
        runtime: &str,
        flow: &FlowDefinition,
    ) -> Result<Option<[u8; 32]>, RuntimeError> {
        let Some(catalog) = &self.catalog else {
            return Ok(None);
        };
        let hash = catalog.describe(flow)?;
        if catalog.flows.get(&(flow.id.clone(), flow.version)) != Some(&hash) {
            return Err(reject("undeployed or inconsistent flow version"));
        }
        digest(&(application, runtime, hash)).map(Some)
    }
}

impl InlineRuntime {
    pub(super) fn resource_digest(
        &self,
        flow: &FlowDefinition,
        controller: Option<&ConcurrencyController>,
    ) -> Result<Option<[u8; 32]>, RuntimeError> {
        let catalog =
            self.registry
                .deployment_digest(&self.application_id, &self.runtime_id, flow)?;
        let resources = match controller {
            None => catalog,
            Some(c) => digest(&(
                "parrot.resources.v1",
                &self.application_id,
                &self.runtime_id,
                flow,
                catalog,
                c.policy(),
            ))
            .map(Some)?,
        };
        match self
            .schemas
            .deployment_pin()
            .map_err(|e| reject(e.to_string()))?
        {
            None => Ok(resources),
            Some(pin) => digest(&(
                "parrot.schema-deployment.v1",
                &self.application_id,
                &self.runtime_id,
                flow,
                resources,
                pin,
            ))
            .map(Some),
        }
    }

    pub(super) fn validate_production_graph(&self) -> Result<(), RuntimeError> {
        let mut fanout = BTreeSet::new();
        let mut incoming = BTreeSet::new();
        let mut parallel = self.flow.entry_nodes().len() > 1;
        for edge in &self.flow.transitions {
            if !edge.condition.is_failure() && !fanout.insert(&edge.from) {
                parallel = true;
            }
            if !self.flow.policies.allow_cycles
                && !incoming.insert(&edge.to)
                && !self.joins.contains(&edge.to)
            {
                return Err(reject(format!(
                    "production requires an explicit join at {}",
                    edge.to
                )));
            }
        }
        if parallel && self.concurrency.is_none() {
            return Err(reject(
                "parallel production flows require a concurrency controller",
            ));
        }
        Ok(())
    }

    /// Check that the complete graph has explicit, versioned host bindings
    /// and that the scoped policy authorizes every declared node.
    pub async fn validate_production(&self, tenant: &str) -> Result<(), RuntimeError> {
        if self.registry.catalog.is_none()
            || self.deployment_digest.is_none()
            || self.authority.is_none()
            || self.capabilities.policy.is_none()
        {
            return Err(reject(
                "production requires a deployment catalog, scoped capabilities and live authority",
            ));
        }
        self.validate_production_graph()?;
        self.admit_schemas()?;
        let caps = self.capabilities.for_tenant(tenant);
        self.check_live(tenant, &caps, "deployment").await?;
        for node in &self.flow.nodes {
            caps.for_node(node, tenant, now_unix_ms()).map_err(
                |parrot_orchestration_core::CapabilityError::Denied(capability)| {
                    RuntimeError::CapabilityDenied {
                        node: node.id.clone(),
                        capability,
                    }
                },
            )?;
        }
        Ok(())
    }

    pub(super) fn require_checkpoint_for_writes(
        &self,
        has_store: bool,
    ) -> Result<(), RuntimeError> {
        if !has_store
            && self
                .flow
                .nodes
                .iter()
                .any(|n| n.failure_policy() == Ok(Some(EdgeErrorPolicy::MarkUnknown)))
        {
            return Err(reject("MarkUnknown requires a checkpoint store"));
        }
        if let Some(catalog) = &self.registry.catalog {
            if !has_store {
                for node in &self.flow.nodes {
                    if matches!(
                        catalog.binding(node)?.contract.effect,
                        SideEffectClass::ExternalWrite
                            | SideEffectClass::Unknown
                            | SideEffectClass::Idempotent
                    ) {
                        return Err(reject("deployment requires a checkpoint store for writes"));
                    }
                }
            }
        }
        Ok(())
    }

    /// Validate the entire ready set before even the first chunk is dispatched.
    /// Per-attempt binding verifies the original identity again after staging.
    pub(super) fn stage_operations(
        &self,
        jobs: &[(NodeSpec, Arc<dyn NodeExecutor>, NodeContext)],
        ledger: &mut RunBudget,
    ) -> Result<(), RuntimeError> {
        if self.registry.catalog.is_none()
            && !jobs
                .iter()
                .any(|(node, _, _)| node.failure_policy() == Ok(Some(EdgeErrorPolicy::MarkUnknown)))
        {
            return Ok(());
        }
        let mut keys = BTreeSet::new();
        for (node, executor, ctx) in jobs {
            if let Some(binding) = retry::bind(node, ctx, executor.as_ref(), None, false)? {
                if !keys.insert(binding.operation_id.clone()) {
                    return Err(reject("duplicate operation id in ready set"));
                }
                ledger.operations.insert(ctx.step_id.clone(), binding);
            }
        }
        Ok(())
    }

    pub(super) fn admit_config(&self, node: &NodeSpec) -> Result<(), RuntimeError> {
        if let Some(catalog) = &self.registry.catalog {
            let schema = &catalog.binding(node)?.contract.config_schema;
            node.config
                .validate(self.value_limits)
                .map_err(|e| reject(e.to_string()))?;
            self.schemas
                .validate(schema, &node.config)
                .map_err(|e| reject(format!("node {} configuration: {e}", node.id)))?;
        }
        Ok(())
    }

    pub(super) fn check_deployment(&self, cp: &RunCheckpoint) -> Result<(), RuntimeError> {
        if self.deployment_digest != cp.admission.as_ref().and_then(|a| a.deployment_digest) {
            return Err(reject("checkpoint deployment mismatch"));
        }
        Ok(())
    }
}
