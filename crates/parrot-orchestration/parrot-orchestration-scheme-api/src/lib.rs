//! VM-neutral orchestration messages. The canonical Scheme adapter is
//! responsible for parsing and rendering the opaque payload.
//!
//! Use [`wire`] for new code. Enabling `compatibility` restores the original
//! v1 imports without changing the v2 protocol.

pub mod wire;

#[cfg(all(test, feature = "compatibility"))]
extern crate tokio_orchestration as tokio;
#[cfg(feature = "compatibility")]
pub mod compatibility;
#[cfg(feature = "compatibility")]
pub use compatibility::*;
