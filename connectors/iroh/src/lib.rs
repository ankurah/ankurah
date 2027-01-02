#![doc = include_str!("../README.md")]

mod client;
mod connection;
mod error;
#[cfg(test)]
mod fake_node;
mod server;

pub use client::{ConnectionState, IrohClient};
pub use error::ConnectionError;
pub use server::IrohServer;

/// The ALPN that identifies Ankurah connections over iroh.
pub const ALPN: &[u8] = b"ankurah/1";
