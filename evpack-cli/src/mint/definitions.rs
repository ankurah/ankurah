//! Minting a model's definitions: their creation events made outside any node, so that they
//! are the same entities, with the same ids, on every node that holds them.
//!
//! Registration draws a model's definitions on the node that first registers it, so one
//! struct gets other ids in every system. Definitions minted once and kept as an `.evpack` file
//! are the same model in every system.

use std::collections::{BTreeMap, BTreeSet};

use ankurah_core::{
    component::Component,
    entity::LocalTrxEntity,
    error::MutationError,
    property::backend::{LWWBackend, PropertyBackend, YrsBackend},
    proto::{ComponentId, SystemComponent},
    schema::{
        catalog::{SysModelPropertyRow, SysModelRow, SysPropertyRow},
        StructPropertyExt, SystemEpoch, RESERVED_COLLECTION_PREFIX,
    },
    value::ValueType,
};
use ankurah_evpack::{BackendOperations, Genesis, Operations, LWW};

#[cfg(test)]
mod tests;

/// A model as a struct declares it: what registration defines the model from.
#[derive(Debug)]
pub struct ModelDeclaration<'a> {
    /// The label registration files the model under.
    pub label: &'a str,
    /// The model's display name, which for a struct is the struct's own.
    pub name: &'a str,
    /// The model's properties, in the order of the struct's fields.
    pub properties: &'a [PropertyDeclaration<'a>],
}

/// A property as a field of the struct declares it.
#[derive(Debug)]
pub struct PropertyDeclaration<'a> {
    pub name: &'a str,
    /// The name of the backend that keeps the property, such as `lww`.
    pub backend: &'a str,
    /// The property's value type as the catalog spells it, such as `string`.
    pub value_type: &'a str,
    /// Whether an entity of the model may lack the property.
    pub optional: bool,
}

/// Why a declaration's definitions were not minted.
#[derive(Debug, thiserror::Error)]
pub enum MintError {
    #[error("the label `{0}` starts with `{prefix}`, which is kept for the system's own models", prefix = RESERVED_COLLECTION_PREFIX)]
    ReservedLabel(String),
    #[error("the property `{0}` is declared twice")]
    RepeatedProperty(String),
    #[error("the property `{property}` names the backend `{backend}`, and there is no such property backend")]
    UnknownBackend { property: String, backend: String },
    #[error("the property `{property}` names the value type `{value_type}`, and there is no such value type")]
    UnknownValueType { property: String, value_type: String },
    /// A definition could not be made as a transaction makes one.
    #[error(transparent)]
    Creation(Box<MutationError>),
}

impl From<MutationError> for MintError {
    fn from(error: MutationError) -> Self { Self::Creation(Box::new(error)) }
}

/// Mints the definitions that registering `declaration` writes on a store that holds none of
/// them: the model's, then each property's followed by that of the link that gives the model
/// the property. Each is a new entity every time, so a model is minted once and its
/// definitions are kept.
pub fn definitions(declaration: &ModelDeclaration) -> Result<Vec<Genesis>, MintError> {
    validate(declaration)?;
    let mut definitions = Vec::with_capacity(1 + 2 * declaration.properties.len());
    let model = mint(&SysModelRow { label: declaration.label.to_owned(), name: declaration.name.to_owned() }, SystemComponent::Model)?;
    let model_id = model.entity;
    definitions.push(model);
    for declared in declaration.properties {
        let row = SysPropertyRow {
            name: declared.name.to_owned(),
            backend: declared.backend.to_owned(),
            value_type: declared.value_type.to_owned(),
            minted_for: Some(model_id),
            // Registration writes no target either, even for a reference (#513).
            target_model: None,
        };
        let property = mint(&row, SystemComponent::Property)?;
        let row = SysModelPropertyRow { model: model_id, property: property.entity, optional: declared.optional };
        let link = mint(&row, SystemComponent::ModelProperty)?;
        definitions.extend([property, link]);
    }
    Ok(definitions)
}

/// Refuses a declaration that no struct could make, or that no node could keep.
fn validate(declaration: &ModelDeclaration) -> Result<(), MintError> {
    if declaration.label.starts_with(RESERVED_COLLECTION_PREFIX) {
        return Err(MintError::ReservedLabel(declaration.label.to_owned()));
    }
    let mut declared = BTreeSet::new();
    for PropertyDeclaration { name, backend, value_type, .. } in declaration.properties {
        let property = || name.to_string();
        if !declared.insert(name) {
            return Err(MintError::RepeatedProperty(property()));
        }
        if *backend != LWWBackend::property_backend_name() && *backend != YrsBackend::property_backend_name() {
            return Err(MintError::UnknownBackend { property: property(), backend: backend.to_string() });
        }
        if ValueType::from_property_str(value_type).is_none() {
            return Err(MintError::UnknownValueType { property: property(), value_type: value_type.to_string() });
        }
    }
    Ok(())
}

/// Mints `row`, a member of the system's model `model`, as a transaction creates one, only
/// outside any node: its creation event names no system root and no author.
fn mint<R: Component>(row: &R, model: SystemComponent) -> Result<Genesis, MutationError> {
    let model = ComponentId::System(model);
    // A pending entity that no transaction holds, so nothing ever closes it. A system model's
    // properties are pinned, so they resolve before any system exists.
    let entity = LocalTrxEntity::detached();
    row.initialize_new_entity(&entity, model, SystemEpoch::BOOTSTRAP)?;
    // The system's models keep every property in `lww`, so the values of the row's fields, in
    // the fields' order, state the whole creation.
    let lww = entity.get_backend::<LWWBackend>()?;
    let mut values = Vec::with_capacity(R::descriptor().properties.len());
    for property in R::descriptor().properties {
        let id = property.resolved_id(SystemEpoch::BOOTSTRAP)?;
        values.push((id, lww.get(&id)));
    }
    let events = entity.into_events()?;
    let [genesis] = &events[..] else { unreachable!("a creation's only event is its genesis") };
    let genesis = &genesis.payload;
    Ok(Genesis {
        entity: genesis.entity_id,
        nonce: *genesis.nonce(),
        timestamp: genesis.timestamp(),
        operations: Operations {
            backends: BTreeMap::from([(LWW.to_owned(), BackendOperations::Values(values))]),
            memberships: vec![model],
        },
    })
}
