//! `parrot-fsm-actor` — Parrot Actor-per-Instance runtime and Mode A `/user/parrot-fsm`
//! Wire 1.0 (`JSON` + `+datum`) federated service component.

pub mod actor;
pub mod admin;
pub mod registry;
pub mod remote;
pub mod wire;

pub use actor::{
    DrainGate, DrainGuard, FsmDrainRequest, FsmInstanceActor, FsmInstanceCmd, FsmInstanceReply,
    FsmServiceActor, FsmWireRequest,
};
pub use admin::{FsmAdminController, FsmComponentStatus, FsmDeploySpec};
pub use registry::{DynFsmEngine, FsmEngineRegistry, TypedEngineAdapter};
pub use remote::{FsmWireTransport, RemoteFsmClient};
pub use wire::{
    json_to_sexpr, sexpr_to_json, FsmWireCodec, WireError, WireQuotas, WireReply,
    CODE_BAD_REQUEST, CODE_CONFLICT, CODE_DRAINING, CODE_FORBIDDEN, CODE_INTERNAL, CODE_NOT_FOUND,
    TYPE_CREATE, TYPE_DISTRIBUTION, TYPE_DISTRIBUTION_REPLY, TYPE_EVALUATE, TYPE_FIRE, TYPE_GET,
    TYPE_PAUSE, TYPE_REOPEN, TYPE_REPLAY, TYPE_RESTORE, TYPE_SIMULATE, TYPE_SIMULATION_REPLY,
    TYPE_SNAPSHOT, TYPE_TIMEOUT, TYPE_TRANSITION,
};
