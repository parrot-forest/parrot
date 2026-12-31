//! `parrot-fsm-scheme` — Full bidirectional R6RS Scheme (`parrot-scheme-rust`)
//! interoperability for `parrot-fsm`.
//!
//! - **Direction 1 (Scheme inside FSM)**: L0 `.sexp` / L1 `.ss` declarative DSL (`SchemeFsmLoader`)
//!   with exact rationals and multi-RV logical combinators, plus sandboxed `SchemeConditionEvaluator`,
//!   `SchemeActionHandler`, and `SchemeDistributionEvaluator`.
//! - **Direction 2 (Scheme as Host)**: `(import (rnrs) (parrot fsm))` native library (`SchemeFsmHost`)
//!   with opaque handles, exact rational Belief-State inference, and Monte Carlo simulation.

pub mod codec;
mod driver;
pub mod dsl;
pub use driver::SchemeAsyncError;
mod execution;
pub use execution::SchemeExecutionPolicy;
pub mod host_lib;
pub mod spi;

pub use codec::{
    context_map_to_datum, datum_to_context_map, datum_to_json, datum_to_prob, datum_to_weight,
    exact_prob_to_datum, json_to_datum, json_to_kebab_datum, kebab_json_to_snake, rv_map_to_datum,
    rv_value_to_datum,
};
pub use dsl::{SchemeFsmLoader, parse_distribution_datum, parse_guard_datum, parse_machine_datum};
pub use host_lib::{
    FsmEngineHandle, FsmHostContext, PendingFsmWork, SchemeFsmHost, build_parrot_fsm_async_library,
    build_parrot_fsm_library, fsm_engine_host_type,
};
pub use spi::{SchemeActionHandler, SchemeConditionEvaluator, SchemeDistributionEvaluator};
