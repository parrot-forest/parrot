//! Profile-specific admission for embedded development runtimes.
use super::*;

/// Host routers can expose these responses without publishing identifiers or payloads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HealthStatus {
    pub live: bool,
    pub ready: bool,
}

impl HealthStatus {
    /// Return the HTTP status and plain text body for a GET probe.
    pub fn response(self, path: &str) -> (u16, &'static str) {
        let healthy = match path {
            "/livez" => self.live,
            "/readyz" => self.live && self.ready,
            _ => return (404, "not found"),
        };
        if healthy {
            (200, "ok")
        } else {
            (503, "unavailable")
        }
    }
}

/// Deserialize the host's orchestration section. No implicit production fallback.
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct InlineDevConfig {
    pub profile: String,
    pub durable: String,
    pub event_bus_capacity: usize,
    pub max_concurrency: u32,
}

/// A shared in-process admission pool and its best-effort event bus.
pub struct InlineDevRuntime {
    pub runtime: InlineRuntime,
    pub events: EventBus,
    controller: ConcurrencyController,
}

impl InlineDevRuntime {
    pub fn usage(&self) -> ConcurrencyUsage {
        self.controller.usage()
    }

    pub fn health(&self) -> HealthStatus {
        HealthStatus {
            live: true,
            ready: self.usage().active_units < self.controller.policy().global_limit,
        }
    }
}

impl InlineDevConfig {
    pub fn validate(&self) -> Result<(), RuntimeError> {
        if self.profile != "inline-dev"
            || self.durable != "memory"
            || !(1..=65536).contains(&self.event_bus_capacity)
            || self.max_concurrency == 0
        {
            return Err(RuntimeError::InvalidInput(
                "invalid inline-dev profile".into(),
            ));
        }
        Ok(())
    }

    /// Supply one unit for unannotated nodes. Preserve explicit weights and
    /// enforce the same global ceiling across all resource classes.
    pub fn build(
        &self,
        app: &str,
        runtime: &str,
        mut flow: FlowDefinition,
        registry: NodeRegistry,
    ) -> Result<InlineDevRuntime, RuntimeError> {
        self.validate()?;
        if [app, runtime]
            .iter()
            .any(|v| v.trim().is_empty() || v.chars().any(char::is_control))
        {
            return Err(RuntimeError::InvalidInput(
                "invalid inline-dev identity".into(),
            ));
        }
        let limit = self.max_concurrency;
        let mut class_limits = BTreeMap::new();
        let mut nodes = Vec::with_capacity(flow.nodes.len());
        for node in flow.nodes {
            let (node, class) = match node.resource_request()? {
                Some(request) => (node, request.class),
                None => (node.with_resource("cpu-inline", 1)?, "cpu-inline".into()),
            };
            registry.executor_for(&node)?;
            class_limits.insert(
                class,
                ClassPolicy {
                    limit,
                    queue_capacity: limit as usize,
                    queue_timeout_ms: flow.policies.max_wall_time_ms,
                    priority: 0,
                },
            );
            nodes.push(node);
        }
        flow.nodes = nodes;
        let controller = ConcurrencyController::new(ConcurrencyPolicy {
            global_limit: limit,
            per_runtime_limit: limit,
            per_tenant_limit: limit,
            per_run_limit: limit,
            queue_capacity: limit as usize,
            class_limits,
        })?;
        let events = EventBus::new(self.event_bus_capacity);
        let runtime = InlineRuntime::new(app, runtime, flow, registry)?
            .with_concurrency(controller.clone())?
            .with_event_bus(events.clone());
        Ok(InlineDevRuntime {
            runtime,
            events,
            controller,
        })
    }
}
