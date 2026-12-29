//! Explicit tenant-owned thread actor systems.
use super::*;
use parrot::thread::ThreadActorSystemConfig;
use parrot_orchestration_runtime::HealthStatus;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DedicatedActorConfig {
    pub profile: String,
    pub runtime_id: String,
    pub actor_runtime_mode: String,
    pub mailbox_capacity: usize,
    pub max_actor_concurrency: u32,
}

impl DedicatedActorConfig {
    pub fn validate(&self) -> Result<(), ActorRuntimeError> {
        if self.profile != "actor-dedicated"
            || self.actor_runtime_mode != "dedicated"
            || self.runtime_id.trim().is_empty()
            || self.runtime_id.len() > 256
            || self.runtime_id.chars().any(char::is_control)
            || !(1..=1_048_576).contains(&self.mailbox_capacity)
            || self.max_actor_concurrency == 0
        {
            return Err(ActorRuntimeError::Invalid);
        }
        Ok(())
    }

    /// Create a dedicated system on the host Tokio runtime. Close through
    /// ActorRuntimeRegistry::shutdown to drain and retire the registration.
    pub fn start(
        &self,
        registry: &ActorRuntimeRegistry,
        tenant: &str,
        application: &str,
    ) -> Result<Arc<ActorRuntimeHandle>, ActorRuntimeError> {
        self.validate()?;
        let system = ThreadActorSystemConfig {
            name: self.runtime_id.clone(),
            default_mailbox_capacity: self.mailbox_capacity,
            ..Default::default()
        };
        registry.dedicated(
            &self.runtime_id,
            tenant,
            application,
            system,
            self.max_actor_concurrency,
        )
    }
}

impl ActorRuntimeHandle {
    /// Draining systems remain live. Saturated and closed generations
    /// must not receive new work through the host's readiness route.
    pub fn probe(&self) -> HealthStatus {
        let state = self.health();
        HealthStatus {
            live: matches!(
                state.phase,
                ActorRuntimePhase::Open | ActorRuntimePhase::Draining
            ),
            ready: state.phase == ActorRuntimePhase::Open && state.in_flight < state.limit,
        }
    }
}
