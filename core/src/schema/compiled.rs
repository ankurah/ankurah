//! Core operations on shared component and property descriptors.

use super::catalog::register::{Registrant, RegistrantProperty};
use super::catalog::{CatalogManager, SysModelRow, SysPropertyRow};
use super::registration::{RegistrationError, RegistrationError::Retrieval};
use super::{ComponentStructDescriptor, StructProperty, SystemEpoch};
use ankurah_proto::{ComponentId, EntityId, PropertyId};

use crate::entity::{Entity, LocalTrxEntity};
use crate::error::RetrievalError;
use crate::property::{FromLocalTrxEntity, InitializeWith, Property, PropertyAccessError};

/// Access a property using a Core entity or transaction.
pub trait StructPropertyExt {
    /// Read this field through its catalog binding and backend.
    fn read<T: Property>(&self, entity: &Entity) -> Result<T, PropertyAccessError>;
    /// Open this field for editing in its transaction.
    fn edit<A: FromLocalTrxEntity>(&self, entity: &LocalTrxEntity) -> Result<A, PropertyAccessError>;
    /// Prepare a field before any initial values are written.
    fn prepare<A: InitializeWith<T>, T>(
        &self,
        epoch: SystemEpoch,
        value: &T,
    ) -> Result<impl FnOnce(&LocalTrxEntity) -> Result<(), PropertyAccessError>, PropertyAccessError>;
    /// Use the declared ID, or the catalog binding for this epoch.
    fn resolved_id(&self, epoch: SystemEpoch) -> Result<PropertyId, PropertyAccessError>;
}

impl StructPropertyExt for StructProperty {
    fn read<T: Property>(&self, entity: &Entity) -> Result<T, PropertyAccessError> {
        let id = self.resolved_id(entity.system_epoch())?;
        Ok(T::from_value(entity.read_property(self.backend, &id)?)?)
    }

    fn edit<A: FromLocalTrxEntity>(&self, entity: &LocalTrxEntity) -> Result<A, PropertyAccessError> {
        A::from_local_entity(self.resolved_id(entity.system_epoch())?, entity)
    }

    fn prepare<A: InitializeWith<T>, T>(
        &self,
        epoch: SystemEpoch,
        value: &T,
    ) -> Result<impl FnOnce(&LocalTrxEntity) -> Result<(), PropertyAccessError>, PropertyAccessError> {
        let id = self.resolved_id(epoch)?;
        let prepared = A::prepare(value)?;
        Ok(move |entity: &LocalTrxEntity| A::initialize_with(entity, id, prepared))
    }

    fn resolved_id(&self, epoch: SystemEpoch) -> Result<PropertyId, PropertyAccessError> {
        if let Some(id) = self.explicit_id {
            return Ok(PropertyId::EntityId(id));
        }
        self.resolved.get(epoch).map_err(|_| PropertyAccessError::Unresolved { component: self.component_label, field: self.field })
    }
}

impl RegistrantProperty for StructProperty {
    fn build_id(&self) -> [u8; 16] { self.build_id }

    fn name(&self) -> &str { self.name }

    fn renamed_from(&self) -> Option<&str> { self.renamed_from }

    fn backend(&self) -> &str { self.backend }

    fn value_type(&self) -> &str { self.value_type }

    fn explicit_id(&self) -> Option<EntityId> { self.explicit_id }

    fn optional(&self) -> bool { self.optional }
}

/// Resolve a component in a Core catalog or check its membership on an entity.
pub trait ComponentDescriptorExt {
    /// Require a live entity with this component in its own system epoch.
    fn check_membership(&self, entity: &Entity) -> Result<(), RetrievalError>;
    /// Use the declared ID, or the catalog binding for this epoch.
    fn component_id(&self, epoch: SystemEpoch) -> Result<ComponentId, RetrievalError>;
    /// Bind from the local catalog if needed, without registering a model.
    fn bind_local(&'static self, catalog: &CatalogManager, epoch: SystemEpoch) -> Result<ComponentId, RetrievalError>;
}

impl ComponentDescriptorExt for ComponentStructDescriptor {
    fn check_membership(&self, entity: &Entity) -> Result<(), RetrievalError> {
        if !entity.is_alive() {
            return Err(PropertyAccessError::TransactionClosed.into());
        }
        let model_id = self.component_id(entity.system_epoch())?;
        if !entity.has_membership(&model_id) {
            return Err(RetrievalError::MissingComponent { entity_id: entity.id(), model_id });
        }
        Ok(())
    }

    fn component_id(&self, epoch: SystemEpoch) -> Result<ComponentId, RetrievalError> {
        if let Some(id) = self.explicit_id {
            return Ok(ComponentId::EntityId(id));
        }
        self.resolved.get(epoch).map_err(|_| RetrievalError::UnboundDeclaration { label: self.label.into() })
    }

    fn bind_local(&'static self, catalog: &CatalogManager, epoch: SystemEpoch) -> Result<ComponentId, RetrievalError> {
        if self.minted.is_some() && !catalog.mint_installed(self) {
            return Err(RetrievalError::UnboundDeclaration { label: self.label.into() });
        }
        if needs_resolution(self, epoch) {
            // Cached rows may be stale until the catalog's first durable answer, and an epoch's first binding is permanent.
            if !catalog.is_ready() {
                return Err(RetrievalError::NodeNotReady);
            }
            catalog.resolve_local(&mut DescriptorRegistrant::new(self, epoch))?;
        }
        self.component_id(epoch)
    }
}

/// Registration publishes an implicit component ID last. With a fixed component
/// ID, only fields without an ID can still need a catalog binding.
pub(crate) fn needs_resolution(schema: &ComponentStructDescriptor, epoch: SystemEpoch) -> bool {
    if schema.explicit_id.is_none() {
        return schema.resolved.get(epoch).is_err();
    }
    schema.properties.iter().any(|field| field.explicit_id.is_none() && field.resolved.get(epoch).is_err())
}

pub(crate) struct DescriptorRegistrant {
    schema: &'static ComponentStructDescriptor,
    epoch: SystemEpoch,
    model: Option<EntityId>,
    properties: Vec<Option<EntityId>>,
}

impl DescriptorRegistrant {
    pub(crate) fn new(schema: &'static ComponentStructDescriptor, epoch: SystemEpoch) -> Self {
        Self { schema, epoch, model: None, properties: vec![None; schema.properties.len()] }
    }

    fn incomplete(&self) -> RegistrationError {
        Retrieval(RetrievalError::Other(format!(
            "registration of '{}' succeeded without a complete compatible catalog binding",
            self.schema.label
        )))
    }
}

impl Registrant for DescriptorRegistrant {
    type Property = StructProperty;

    fn build_id(&self) -> [u8; 16] { self.schema.build_id }

    fn label(&self) -> &str { self.schema.label }

    fn name(&self) -> &str { self.schema.name }

    fn explicit_id(&self) -> Option<EntityId> { self.schema.explicit_id }

    fn properties(&self) -> impl ExactSizeIterator<Item = &Self::Property> { self.schema.properties.iter() }

    fn set_model(&mut self, id: EntityId, _model: SysModelRow) -> Result<(), RegistrationError> {
        if self.schema.explicit_id.is_some_and(|explicit| explicit != id) {
            return Err(self.incomplete());
        }
        self.model = Some(id);
        Ok(())
    }

    fn set_property(
        &mut self,
        index: usize,
        id: EntityId,
        property: SysPropertyRow,
        _membership_id: EntityId,
        optional: bool,
    ) -> Result<(), RegistrationError> {
        let field = &self.schema.properties[index];
        if field.explicit_id.is_some_and(|explicit| explicit != id)
            || field.explicit_id.is_none() && property.name != field.name
            || property.backend != field.backend
            || property.value_type != field.value_type
            || optional != field.optional
        {
            return Err(self.incomplete());
        }
        self.properties[index] = Some(id);
        Ok(())
    }

    fn finish(&mut self) -> Result<(), RegistrationError> {
        let Some(model) = self.model else { return Err(self.incomplete()) };
        if self.properties.iter().any(Option::is_none) {
            return Err(self.incomplete());
        }
        for (field, property) in self.schema.properties.iter().zip(&self.properties) {
            if field.explicit_id.is_none() {
                field.resolved.set(self.epoch, PropertyId::EntityId(property.expect("checked above")));
            }
        }
        if self.schema.explicit_id.is_none() {
            self.schema.resolved.set(self.epoch, ComponentId::EntityId(model));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_resolution_distinguishes_unbound_from_invalid_declarations() {
        let catalog = CatalogManager::default();
        for label in ["local_resolution", "_ankurah_reserved"] {
            let schema = Box::leak(Box::new(ComponentStructDescriptor {
                label,
                name: label,
                properties: &[],
                system: None,
                explicit_id: None,
                minted: None,
                build_id: [0; 16],
                must_understand: false,
                resolved: ankurah_core_types::PerEpochOnceCell::per_epoch(),
            }));
            let epoch = SystemEpoch::allocate();
            let error = catalog.resolve_local(&mut DescriptorRegistrant::new(schema, epoch)).expect_err("an empty catalog cannot bind");
            if label == "local_resolution" {
                assert!(
                    matches!(error, RegistrationError::Retrieval(RetrievalError::UnboundDeclaration { label: found }) if found == label)
                );
            } else {
                assert!(matches!(error, RegistrationError::ReservedCollection(found) if found == label));
            }
            assert!(schema.resolved.get(epoch).is_err());
        }
        assert_eq!(catalog.counts(), (0, 0, 0));
    }
}
