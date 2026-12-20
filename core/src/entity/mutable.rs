use super::{EntityAndContext, EntitySnapshot, EntityView, LocalTrxEntity};
use crate::{
    component::Mutable,
    error::{MutationError, RetrievalError},
    property::{ActiveProperty, ActiveValues, BuiltinActiveValue},
};
use ankurah_proto::{ComponentId, PropertyId};

/// Edit an entity by property ID in the transaction that checked it out.
#[derive(Debug)]
pub struct EntityMutable(EntityAndContext<LocalTrxEntity>);

impl Mutable for EntityMutable {
    type Model = EntitySnapshot;
    type View = EntityView;

    fn entity(&self) -> &LocalTrxEntity { &self.0 }
    fn new(entity: EntityAndContext<LocalTrxEntity>) -> Result<Self, RetrievalError> { Ok(Self(entity)) }
    fn read(&self) -> Result<EntityView, RetrievalError> { self.0.view() }
}

impl EntityMutable {
    /// Get the active value for a property using the built-in backends.
    /// The property definition and a declaration must be available in the local catalog.
    ///
    /// ```
    /// # use ankurah_core::{entity::EntityMutable, property::{BuiltinActiveValue, PropertyId}};
    /// # fn edit(mutable: &EntityMutable, id: PropertyId) -> anyhow::Result<()> {
    /// if let BuiltinActiveValue::YrsString(text) = mutable.get(id)? {
    ///     text.insert(0, "Hello ")?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn get(&self, id: PropertyId) -> Result<BuiltinActiveValue, MutationError> { self.get_with(id, None) }

    /// Let the application's [`ActiveValues`] implementation choose the accessor.
    ///
    /// `None` uses the entity's current memberships. With an explicit scope only the
    /// listed components determine whether the property is declared and optional.
    /// Adding a component later does not change an accessor already returned.
    /// Clearing a value can leave a component outside the scope without a required field.
    pub fn get_with<A: ActiveValues>(&self, id: PropertyId, scope: Option<&[ComponentId]>) -> Result<A, MutationError> {
        let entity = self.entity();
        entity.check_open()?;
        let node = self.0.context.0.node()?;
        let (definition, optional) = match scope {
            Some(components) => node.catalog().editable_property(id, components),
            None => node.catalog().editable_property(id, &entity.memberships()),
        }?;
        A::open(ActiveProperty { id, entity, definition: &definition, optional })
    }
}
