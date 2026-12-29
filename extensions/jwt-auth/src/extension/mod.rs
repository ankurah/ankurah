//! The JWT agent as a portable policy extension.
//!
//! With `extension` enabled, a new agent uses the native guest. For Wasmtime,
//! construct a [Provider] from an approved signed package and pass it to
//! `JwtAgent::with_extension` before starting the node.
#![cfg_attr(not(feature = "extension"), allow(dead_code))]
mod guest;
#[cfg(feature = "extension")]
mod host;
mod messages;
mod protocol;

pub use guest::description;
#[cfg(feature = "extension")]
pub(crate) use host::ActivePolicy;
#[cfg(feature = "extension")]
pub use host::Provider;
pub use messages::*;
pub(crate) use protocol::scope;
