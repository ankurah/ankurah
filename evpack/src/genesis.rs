//! A creation event as a file states it.

use std::collections::BTreeMap;

use ankurah_core_types::{ComponentId, EntityId, PropertyId, Value};

/// The backend whose operations a block may write as values, and whose values name entities.
pub const LWW: &str = "lww";

/// A creation event as an `.evpack` block states it, with every name resolved to its id.
#[derive(Debug, Clone, PartialEq)]
pub struct Genesis {
    /// The entity the block's header says the event creates. Nothing here builds the event,
    /// so whoever does checks that it is this entity's genesis.
    pub entity: EntityId,
    pub nonce: [u8; 32],
    /// Unix milliseconds.
    pub timestamp: u64,
    pub operations: Operations,
}

/// An event's operations as a block states them: each property backend's, by the backend's
/// name, and the models the event adds its entity to, in order.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Operations {
    pub backends: BTreeMap<String, BackendOperations>,
    pub memberships: Vec<ComponentId>,
}

/// One property backend's operations for an event.
#[derive(Debug, Clone, PartialEq)]
pub enum BackendOperations {
    /// Values to set on a fresh backend, whose operations are then taken: the backend's text
    /// form. Only `lww` has one.
    Values(Vec<(PropertyId, Option<Value>)>),
    /// The bytes of the backend's one operation, as they are.
    Bytes(Vec<u8>),
}
