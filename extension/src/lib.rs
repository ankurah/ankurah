//! Descriptions readable without a node, with optional signed Stream transport and host dispatch.
#![forbid(unsafe_code)]

mod description;
#[cfg(feature = "stream")]
mod document;
pub use ankurah_core_types::{EntityId, ValueType};
pub use description::*;
#[cfg(feature = "stream")]
pub use document::Document;

#[cfg(all(feature = "wasmtime", not(target_arch = "wasm32")))]
pub mod engine;
#[cfg(feature = "stream")]
pub mod guest;
#[cfg(feature = "host")]
pub mod host;
#[cfg(feature = "stream")]
pub mod package;
#[cfg(feature = "stream")]
pub mod task;
#[cfg(feature = "stream")]
pub mod wire;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid description: {0}")]
    Description(&'static str),
    #[error("unsupported description or required capability")]
    Unsupported,
    #[error("no compatible named provider, verb, contract or release")]
    Incompatible,
    #[error("invalid message: {0}")]
    Message(&'static str),
    #[error("invalid package: {0}")]
    Package(&'static str),
    #[error("call not granted")]
    Denied,
    #[error("binding or grant changed during execution")]
    Stale,
    #[error("missing local installation or binding")]
    Missing,
    #[error("call budget exhausted or recursion detected")]
    Budget,
    #[error("guest execution failed: {0}")]
    Guest(String),
    #[cfg(feature = "stream")]
    #[error(transparent)]
    Stream(#[from] ankurah_stream::Error),
}
