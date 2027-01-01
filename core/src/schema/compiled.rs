//! Core operations on shared component and property descriptors.

use super::{ComponentStructDescriptor, StructProperty};
use crate::entity::{Entity, LocalTrxEntity};
use crate::error::RetrievalError;
use crate::property::{FromLocalTrxEntity, InitializeWith, Property, PropertyAccessError};

/// Access a property using a Core entity or transaction.
pub trait StructPropertyExt {
    /// Read this property from its storage backend.
    fn read<T: Property>(&self, entity: &Entity) -> Result<T, PropertyAccessError>;
    /// Open this field for editing in its transaction.
    fn edit<A: FromLocalTrxEntity>(&self, entity: &LocalTrxEntity) -> Result<A, PropertyAccessError>;
    /// Prepare a field before any initial values are written.
    fn prepare<A: InitializeWith<T>, T>(
        &self,
        value: &T,
    ) -> Result<impl FnOnce(&LocalTrxEntity) -> Result<(), PropertyAccessError>, PropertyAccessError>;
}

impl StructPropertyExt for StructProperty {
    fn read<T: Property>(&self, entity: &Entity) -> Result<T, PropertyAccessError> {
        Ok(T::from_value(entity.read_property(self.backend, &self.id)?)?)
    }

    fn edit<A: FromLocalTrxEntity>(&self, entity: &LocalTrxEntity) -> Result<A, PropertyAccessError> {
        A::from_local_entity(self.id, entity)
    }

    fn prepare<A: InitializeWith<T>, T>(
        &self,
        value: &T,
    ) -> Result<impl FnOnce(&LocalTrxEntity) -> Result<(), PropertyAccessError>, PropertyAccessError> {
        let id = self.id;
        let prepared = A::prepare(value)?;
        Ok(move |entity: &LocalTrxEntity| A::initialize_with(entity, id, prepared))
    }
}

/// Membership checks on a Core entity.
pub trait ComponentDescriptorExt {
    /// Require a live entity with this component.
    fn check_membership(&self, entity: &Entity) -> Result<(), RetrievalError>;
}

impl ComponentDescriptorExt for ComponentStructDescriptor {
    fn check_membership(&self, entity: &Entity) -> Result<(), RetrievalError> {
        if !entity.is_alive() {
            return Err(PropertyAccessError::TransactionClosed.into());
        }
        let model_id = self.id();
        if !entity.has_membership(&model_id) {
            return Err(RetrievalError::MissingComponent { entity_id: entity.id(), model_id });
        }
        Ok(())
    }
}
