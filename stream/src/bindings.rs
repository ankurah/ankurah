use crate::Error;
use ankurah_core_types::{ComponentStructDescriptor, EntityId, StructProperty};
use std::{collections::BTreeMap, sync::Arc};

/// Component and property IDs for declarations registered at runtime.
///
/// Give the writer and reader bindings for the same catalog. Declarations
/// with fixed IDs work without bindings and cannot be remapped.
#[derive(Clone, Default)]
pub struct Bindings(Arc<BTreeMap<Key, EntityId>>);

// The derive generates a build ID for each descriptor. It only connects
// a local Rust descriptor to its binding. Only EntityIds go on the wire.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Key {
    Component([u8; 16]),
    Property([u8; 16]),
}

impl Bindings {
    /// Associate a component descriptor with its registered entity ID.
    pub fn bind_component(&mut self, component: &ComponentStructDescriptor, id: EntityId) -> Result<(), Error> {
        self.bind(Key::Component(component.build_id), component.explicit_id, id)
    }

    /// Associate a property descriptor with its registered entity ID.
    pub fn bind_property(&mut self, property: &StructProperty, id: EntityId) -> Result<(), Error> {
        self.bind(Key::Property(property.build_id), property.explicit_id, id)
    }

    fn bind(&mut self, key: Key, fixed: Option<EntityId>, id: EntityId) -> Result<(), Error> {
        match fixed.or_else(|| self.0.get(&key).copied()) {
            Some(existing) if existing != id => return Err(Error::Invalid("conflicting entity IDs for one descriptor")),
            Some(_) => {}
            None => {
                Arc::make_mut(&mut self.0).insert(key, id);
            }
        }
        Ok(())
    }

    pub(crate) fn merged(&self, other: &Self) -> Result<Self, Error> {
        if self.0.is_empty() {
            return Ok(other.clone());
        }
        let mut merged = self.clone();
        for (&key, &id) in other.0.iter() {
            merged.bind(key, None, id)?;
        }
        Ok(merged)
    }

    pub(crate) fn component_id(&self, component: &ComponentStructDescriptor) -> Result<EntityId, Error> {
        component.explicit_id.or_else(|| self.0.get(&Key::Component(component.build_id)).copied()).ok_or(Error::Unbound(component.name))
    }

    pub(crate) fn property_id(&self, property: &StructProperty) -> Result<EntityId, Error> {
        property.explicit_id.or_else(|| self.0.get(&Key::Property(property.build_id)).copied()).ok_or(Error::Unbound(property.name))
    }
}
