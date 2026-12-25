//! `parrot-fsm` — Unified facade for Parrot deterministic-first and probabilistic state machines.

pub use parrot_fsm_core::*;

#[cfg(feature = "actor")]
pub mod actor {
    pub use parrot_fsm_actor::*;
}
