use super::state::EntityState;
use crate::value::Value;
use ankurah_proto::{Clock, EntityId, ModelId, PropertyId};
use std::collections::BTreeSet;

/// An entity's id and state, borrowed: what the policy agent reads when it judges a write.
/// Nothing is copied, so a resident borrowed this way can move on between reads.
#[derive(Debug, Clone, Copy)]
pub struct EntityStateRef<'a> {
    id: EntityId,
    state: &'a EntityState,
}

impl<'a> From<(EntityId, &'a EntityState)> for EntityStateRef<'a> {
    fn from((id, state): (EntityId, &'a EntityState)) -> Self { Self { id, state } }
}

impl<'a> EntityStateRef<'a> {
    pub(super) fn new(id: EntityId, state: &'a EntityState) -> Self { Self { id, state } }

    pub fn id(&self) -> EntityId { self.id }

    pub fn head(&self) -> Clock { self.state.head() }

    pub fn memberships(&self) -> BTreeSet<ModelId> { self.state.memberships() }

    pub fn has_membership(&self, model: &ModelId) -> bool { self.memberships().contains(model) }

    pub fn property_value(&self, property: &PropertyId) -> Option<Value> {
        if *property == PropertyId::Id {
            Some(Value::EntityId(self.id))
        } else {
            self.state.value(property)
        }
    }
}

impl crate::reactor::AbstractEntity for EntityStateRef<'_> {
    fn id(&self) -> EntityId { self.id }

    fn memberships(&self) -> BTreeSet<ModelId> { self.state.memberships() }

    fn value(&self, property: &PropertyId) -> Option<Value> { self.property_value(property) }
}

impl crate::selection::filter::Filterable for EntityStateRef<'_> {
    fn value(&self, property: &PropertyId) -> Option<Value> { self.property_value(property) }

    fn is_member_of(&self, model: &ModelId) -> Result<bool, crate::selection::filter::Error> { Ok(self.has_membership(model)) }
}
