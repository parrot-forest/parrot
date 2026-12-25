//! `admin-v2` component deployment & lifecycle controller for `parrot-fsm-actor`
//! (TECH_DESIGN_11 §7.2 & DEV_09 §3.2).
//!
//! Translates control-plane Deploy / Drain / Stop / Status lifecycle operations into
//! atomic registration, graceful `DrainGate` draining, and unregistration of FSM engines
//! behind `/user/parrot-fsm`.

use crate::actor::DrainGate;
use crate::registry::{DynFsmEngine, FsmEngineRegistry};
use parking_lot::RwLock;
use parrot_fsm_core::prelude::*;
use parrot_remote::admin_v2::AdminArtifactRef;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FsmComponentPhase {
    Running,
    Draining,
    Stopped,
}

/// Deployable FSM component specification accepted by `FsmAdminController`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FsmDeploySpec {
    pub component_id: String,
    pub machine_id: String,
    pub artifact: AdminArtifactRef,
    /// Optional JSON-serialized `StateMachineDefinition<String>` for hot declarative deploy.
    #[serde(default)]
    pub definition_json: Option<String>,
}

/// Runtime status snapshot reported to `admin-v2` control plane.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FsmComponentStatus {
    pub component_id: String,
    pub machine_id: String,
    pub definition_version: String,
    pub deterministic: bool,
    pub phase: String,
    pub draining: bool,
}

/// Manages `admin-v2` lifecycle (Deploy / Replace / Drain / Stop / Status) for FSM components.
#[derive(Clone)]
pub struct FsmAdminController {
    registry: FsmEngineRegistry,
    drain_gate: Arc<DrainGate>,
    components: Arc<RwLock<BTreeMap<String, DeployedEntry>>>,
}

#[derive(Clone)]
struct DeployedEntry {
    component_id: String,
    machine_id: String,
    definition_version: String,
    deterministic: bool,
    status: FsmComponentPhase,
}

impl FsmAdminController {
    pub fn new(registry: FsmEngineRegistry, drain_gate: Arc<DrainGate>) -> Self {
        Self {
            registry,
            drain_gate,
            components: Arc::new(RwLock::new(BTreeMap::new())),
        }
    }

    /// Deploy or hot-replace a declarative JSON FSM definition via `admin-v2`.
    pub fn deploy_json_machine(&self, spec: FsmDeploySpec) -> Result<FsmComponentStatus, FsmError> {
        let json_src = spec.definition_json.as_deref().ok_or_else(|| {
            FsmError::InvalidArgument("deploy_json_machine requires definition_json".into())
        })?;
        let def: StateMachineDefinition<String> = serde_json::from_str(json_src).map_err(|e| {
            FsmError::InvalidArgument(format!("invalid FSM definition JSON: {}", e))
        })?;
        if def.machine_id != spec.machine_id {
            return Err(FsmError::InvalidArgument(format!(
                "spec.machine_id '{}' mismatches definition.machine_id '{}'",
                spec.machine_id, def.machine_id
            )));
        }
        let engine =
            Arc::new(StateMachine::from_definition::<String, ContextMap>(def).build_engine()?);
        let dyn_eng = self.registry.register(engine);
        Ok(self.record_deployed(spec.component_id, dyn_eng))
    }

    /// Deploy or hot-replace a pre-built `DynFsmEngine` under `component_id`.
    pub fn deploy_engine(
        &self,
        component_id: impl Into<String>,
        engine: Arc<dyn DynFsmEngine>,
    ) -> FsmComponentStatus {
        self.registry.register_dyn(engine.clone());
        self.record_deployed(component_id.into(), engine)
    }

    fn record_deployed(
        &self,
        component_id: String,
        engine: Arc<dyn DynFsmEngine>,
    ) -> FsmComponentStatus {
        let entry = DeployedEntry {
            component_id: component_id.clone(),
            machine_id: engine.machine_id().to_owned(),
            definition_version: engine.definition_version().to_owned(),
            deterministic: engine.is_purely_deterministic(),
            status: FsmComponentPhase::Running,
        };
        self.components.write().insert(component_id, entry.clone());
        self.to_status(&entry)
    }

    /// Gracefully drain in-flight requests for this FSM host and mark component `Draining`.
    pub async fn drain_component(
        &self,
        component_id: &str,
    ) -> Result<FsmComponentStatus, FsmError> {
        {
            let mut guard = self.components.write();
            let entry = guard.get_mut(component_id).ok_or_else(|| {
                FsmError::InstanceNotFound(format!("component '{}' not found", component_id))
            })?;
            entry.status = FsmComponentPhase::Draining;
        }
        self.drain_gate.drain().await;
        let guard = self.components.read();
        let entry = guard.get(component_id).unwrap();
        Ok(self.to_status(entry))
    }

    /// Stop and unregister the FSM engine from `/user/parrot-fsm`.
    pub fn stop_component(&self, component_id: &str) -> Result<FsmComponentStatus, FsmError> {
        let mut guard = self.components.write();
        let entry = guard.get_mut(component_id).ok_or_else(|| {
            FsmError::InstanceNotFound(format!("component '{}' not found", component_id))
        })?;
        self.registry.unregister(&entry.machine_id);
        entry.status = FsmComponentPhase::Stopped;
        Ok(self.to_status(entry))
    }

    pub fn status(&self, component_id: &str) -> Option<FsmComponentStatus> {
        self.components
            .read()
            .get(component_id)
            .map(|e| self.to_status(e))
    }

    pub fn list_statuses(&self) -> Vec<FsmComponentStatus> {
        self.components
            .read()
            .values()
            .map(|e| self.to_status(e))
            .collect()
    }

    fn to_status(&self, entry: &DeployedEntry) -> FsmComponentStatus {
        FsmComponentStatus {
            component_id: entry.component_id.clone(),
            machine_id: entry.machine_id.clone(),
            definition_version: entry.definition_version.clone(),
            deterministic: entry.deterministic,
            phase: format!("{:?}", entry.status),
            draining: self.drain_gate.is_draining(),
        }
    }
}
