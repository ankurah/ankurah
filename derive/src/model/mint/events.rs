//! The events a mint states, built as the struct compiles: each block's creation event,
//! checked to be the entity the block's header names, then all of them serialized as the
//! node that loads them decodes them.

use std::{collections::BTreeMap, fmt};

use ankurah_core_types::{PropertyId, Value};
use ankurah_evpack::{BackendOperations, Block, Genesis, Operations, LWW};
use ankurah_proto::{BackendOperation, Event, Membership, Operation, OperationSet};
use serde::Serialize;

#[cfg(test)]
mod tests;

/// The events of `blocks`, those of `file`, in their order, as bincode.
pub(super) fn serialized(file: &str, blocks: &[Block]) -> Result<Vec<u8>, String> {
    // Cannot fail: bincode writes any event.
    Ok(bincode::serialize(&events(file, blocks)?).expect("bincode writes any event"))
}

/// The events of `blocks`, those of `file`, in their order, each the entity its block's header
/// names.
fn events(file: &str, blocks: &[Block]) -> Result<Vec<Event>, String> {
    let mut events = Vec::with_capacity(blocks.len());
    for Block { line, genesis } in blocks {
        let event = event(genesis).map_err(|error| format!("{file}:{line}: the block's operations do not build: {error}"))?;
        // A block that refers to itself is always another entity than its header names: no
        // event's id is among the operations it derives from.
        if event.entity_id != genesis.entity {
            let (header, built) = (genesis.entity, event.entity_id);
            return Err(format!("{file}:{line}: the block's event is the entity {built}, not {header}, which its header names"));
        }
        events.push(event);
    }
    Ok(events)
}

/// Why a block's operations do not build.
#[derive(Debug, PartialEq)]
enum BuildError {
    /// Values for a backend that has no text form.
    NoTextForm(String),
    /// A value for the `id` pseudo-property, which no backend stores.
    IdProperty,
    RepeatedProperty(PropertyId),
}

impl fmt::Display for BuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoTextForm(backend) => write!(f, "the `{backend}` backend has no text form: write its operation's bytes"),
            Self::IdProperty => f.write_str("the values set `id`, which no backend stores"),
            Self::RepeatedProperty(property) => write!(f, "the values set `{property}` twice"),
        }
    }
}

/// The creation event `genesis` states. It names no system root and no author, so it is the
/// same entity on every node. Its entity is the one its content derives, which the block's
/// header need not name.
fn event(genesis: &Genesis) -> Result<Event, BuildError> {
    Ok(Event::genesis_from_parts(genesis.nonce, genesis.timestamp, operation_set(&genesis.operations)?))
}

/// The operations of the creation a block states: each backend's, in the order of the
/// backends' names, as a node lays them out, then the memberships in the order the block
/// states them. A backend whose values are none builds no operation.
fn operation_set(operations: &Operations) -> Result<OperationSet, BuildError> {
    let mut backends = BTreeMap::new();
    for (backend, stated) in &operations.backends {
        let built = backend_operations(backend, stated)?;
        if !built.is_empty() {
            backends.insert(backend.clone(), built);
        }
    }
    let mut set = OperationSet::from_backends(backends);
    for &model in &operations.memberships {
        set.push(Operation::Membership(Membership::Add(model)));
    }
    Ok(set)
}

/// One backend's operations for a creation. Whether a node keeps a backend of that name is the
/// node's to say, when it applies the event.
fn backend_operations(backend: &str, stated: &BackendOperations) -> Result<Vec<BackendOperation>, BuildError> {
    let values = match stated {
        BackendOperations::Bytes(diff) => return Ok(vec![BackendOperation { diff: diff.clone() }]),
        BackendOperations::Values(_) if backend != LWW => return Err(BuildError::NoTextForm(backend.to_owned())),
        BackendOperations::Values(values) => values,
    };
    let mut writes = BTreeMap::new();
    for (property, value) in values {
        // The backend would skip the one and keep the last of the other, silently.
        if *property == PropertyId::Id {
            return Err(BuildError::IdProperty);
        }
        if writes.insert(*property, value.clone()).is_some() {
            return Err(BuildError::RepeatedProperty(*property));
        }
    }
    if writes.is_empty() {
        return Ok(Vec::new());
    }
    Ok(vec![BackendOperation { diff: lww_diff(&writes) }])
}

/// The version-2 LWW wire format: a version byte and the serialized property writes.
/// Core depends on the derive, so this encoder cannot call its backend. Kept fixtures pin
/// event identity; the mint installation tests also verify compatibility with core's decoder.
fn lww_diff(writes: &BTreeMap<PropertyId, Option<Value>>) -> Vec<u8> {
    #[derive(Serialize)]
    struct Diff {
        version: u8,
        data: Vec<u8>,
    }
    // Cannot fail: bincode writes any `Value`, and any bytes.
    let data = bincode::serialize(writes).expect("bincode writes any value");
    bincode::serialize(&Diff { version: 2, data }).expect("bincode writes any bytes")
}
