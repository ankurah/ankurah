use super::{
    entity::{Entity, EntityInner},
    state::{EntityInnerState, EntityState},
};
use crate::{
    error::{MutationError, RetrievalError},
    retrieval::{GetEvents, GetState},
    schema::NodeEpoch,
};
use ankurah_proto::{EntityId, State};
use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock, Weak},
};

/// Proof that a `WeakEntitySet` built an `EntityInner`: only this module can create one, so every resident is
/// registered. Holding it also keeps the registry alive while the resident is.
pub(super) struct Registration(WeakEntitySet);

impl Registration {
    pub(super) fn node_epoch(&self) -> NodeEpoch { self.0.node_epoch }
}

/// The node's resident entities: at most one live `EntityInner` per entity ID.
///
/// Every resident `Entity` for an ID shares that one instance, so a change applied to it
/// reaches every View and livequery holding it. The set holds only weak references; an entity stays
/// resident while something uses it and is loaded from storage again when next needed.
///
/// Only committed state enters: `get_or_retrieve` and `with_state` load entities from storage or a
/// peer's answer, and `publish_new` registers a creation once its storage transaction commits.
/// Pending creations stay outside. Every resident entity takes the set's node epoch.
#[derive(Clone)]
pub struct WeakEntitySet {
    entities: Arc<RwLock<BTreeMap<EntityId, Weak<EntityInner>>>>,
    node_epoch: NodeEpoch,
}

impl WeakEntitySet {
    pub(crate) fn new(node_epoch: NodeEpoch) -> Self { Self { entities: Arc::new(RwLock::new(BTreeMap::new())), node_epoch } }

    pub(crate) fn node_epoch(&self) -> NodeEpoch { self.node_epoch }

    pub fn get(&self, id: &EntityId) -> Option<Entity> { self.entities.read().unwrap().get(id)?.upgrade().map(Entity::from_resident) }

    /// Deliberately load invalid state so adversarial tests can exercise phantom-entity rejection.
    #[cfg(feature = "test-helpers")]
    pub fn conjure_evil_phantom(&self, id: EntityId, model: ankurah_proto::ComponentId) -> Entity {
        let state = State { memberships: [model].into_iter().collect(), ..State::default() };
        Entity::from_resident(self.get_or_insert_state(id, &state).unwrap().1)
    }

    /// Return the resident entity for `id`. If none is resident, load its committed state from storage and register it.
    /// `None` means storage has no state for `id` either. Peers are never asked for the entity, so it may still exist on
    /// one, or in a creation that has not committed.
    pub async fn get_or_retrieve<S, E>(&self, state_getter: &S, event_getter: &E, id: &EntityId) -> Result<Option<Entity>, RetrievalError>
    where
        S: GetState + Send + Sync,
        E: GetEvents + Send + Sync,
    {
        match self.get(id) {
            Some(entity) => Ok(Some(entity)),
            None => match state_getter.get_state(*id).await? {
                None => Ok(None),
                Some(state) => Ok(Some(self.with_state(state_getter, event_getter, *id, state.payload.state).await?.1)),
            },
        }
    }

    /// Register a persisted creation, transferring its prepared state without decoding it again.
    /// Returns whether the resident entity already existed; only a new one takes the prepared state.
    pub(super) fn publish_new(&self, id: EntityId, state: &EntityState) -> Result<(bool, Arc<EntityInner>), MutationError> {
        if state.head().is_empty() {
            return Err(MutationError::PhantomEntity(id));
        }
        let mut entities = self.entities.write().unwrap();
        if let Some(entity) = entities.get(&id).and_then(Weak::upgrade) {
            return Ok((true, entity));
        }
        let entity = Arc::new(EntityInner { id, state: EntityState::new(state.take()), registry: Registration(self.clone()) });
        entities.insert(id, Arc::downgrade(&entity));
        Ok((false, entity))
    }

    fn get_or_insert_state(&self, id: EntityId, state: &State) -> Result<(bool, Arc<EntityInner>), RetrievalError> {
        let mut entities = self.entities.write().unwrap();
        if let Some(entity) = entities.get(&id).and_then(Weak::upgrade) {
            return Ok((true, entity));
        }
        let state = EntityState::new(EntityInnerState::from_state(state)?);
        let entity = Arc::new(EntityInner { id, state, registry: Registration(self.clone()) });
        entities.insert(id, Arc::downgrade(&entity));
        Ok((false, entity))
    }

    /// The caller just re-read the selected row from canonical storage.
    /// Install it once or merge with the resident that won the race.
    pub(crate) async fn with_stored_state<E: GetEvents + Send + Sync>(
        &self,
        event_getter: &E,
        id: EntityId,
        state: State,
    ) -> Result<Entity, RetrievalError> {
        let (resident, entity) = self.get_or_insert_state(id, &state)?;
        if resident {
            entity.state.apply_state(event_getter, &state).await?;
        }
        Ok(Entity::from_resident(entity))
    }

    /// Reconstitute or merge committed state without replacing a retained resident entity.
    /// Returns `(changed, entity)`; `changed` is `None` when first loading the entity.
    pub async fn with_state<S, E>(
        &self,
        state_getter: &S,
        event_getter: &E,
        id: EntityId,
        state: State,
    ) -> Result<(Option<bool>, Entity), RetrievalError>
    where
        S: GetState + Send + Sync,
        E: GetEvents + Send + Sync,
    {
        let entity = match self.get(&id) {
            Some(entity) => entity.resident()?,
            None => {
                if let Some(stored) = state_getter.get_state(id).await? {
                    self.get_or_insert_state(id, &stored.payload.state)?.1
                } else {
                    match self.get_or_insert_state(id, &state)? {
                        (true, entity) => entity,
                        (false, entity) => return Ok((None, Entity::from_resident(entity))),
                    }
                }
            }
        };
        let adopted = entity.state.apply_state(event_getter, &state).await?;
        Ok((Some(adopted), Entity::from_resident(entity)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        entity::{LocalTrxEntity, TemporaryEntity},
        property::backend::LWWBackend,
        value::Value,
    };
    use ankurah_proto::{AuthorId, Clock, EventId, PropertyId};
    use std::sync::atomic::AtomicBool;

    #[test]
    fn resident_and_temporary_values_preserve_property_ids_and_missing_values() -> anyhow::Result<()> {
        let entities = WeakEntitySet::new(NodeEpoch::allocate());
        let state = EntityState::empty();
        let backend = state.get_backend::<LWWBackend>()?;
        let expected = BTreeMap::from([
            (PropertyId::EntityId(EntityId::from_bytes([2; 32])), Some(Value::String("value".into()))),
            (PropertyId::System(ankurah_proto::SystemProperty::Name), None),
        ]);
        for (property, value) in &expected {
            backend.set(*property, value.clone());
        }
        let event = crate::test_helpers::commit_backend(&*backend, 3)?;
        state.set_head(Clock::singleton(&event));
        let entity = Entity::from_resident(entities.get_or_insert_state(EntityId::from_bytes([1; 32]), &state.to_state()?)?.1);
        assert_eq!(entity.values()?, expected.into_iter().collect::<Vec<_>>());
        let temporary = TemporaryEntity::new(entity.id(), &entity.to_state()?)?;
        assert_eq!(temporary.values(), entity.values()?);
        Ok(())
    }

    #[test]
    fn read_only_snapshot_keeps_its_values_without_retaining_the_resident() -> anyhow::Result<()> {
        use crate::{entity::RemoteTrxEntity, property::PropertyAccessError};

        let entities = WeakEntitySet::new(NodeEpoch::allocate());
        let state = EntityState::empty();
        let name = PropertyId::System(ankurah_proto::SystemProperty::Name);
        let backend = state.get_backend::<LWWBackend>()?;
        backend.set(name, Some(Value::String("before".into())));
        let genesis = crate::test_helpers::commit_backend(&*backend, 1)?;
        state.set_head(Clock::singleton(&genesis));
        let resident = Entity::from_resident(entities.publish_new(genesis.entity_id, &state)?.1);
        let fork = RemoteTrxEntity::edit(&resident)?;
        let snapshot = fork.snapshot();
        fork.read().with_state(|state| state.get_backend::<LWWBackend>())??.set(name, Some(Value::String("after".into())));
        assert_eq!(fork.read().property_value(&name)?, Some(Value::String("after".into())));
        assert!(matches!(RemoteTrxEntity::edit(&snapshot), Err(PropertyAccessError::ReadOnlySnapshot)));
        drop((fork, resident));

        assert!(entities.get(&genesis.entity_id).is_none());
        assert_eq!(snapshot.id(), genesis.entity_id);
        assert_eq!(snapshot.node_epoch(), entities.node_epoch());
        assert_eq!(snapshot.head(), Clock::singleton(&genesis));
        assert_eq!(snapshot.property_value(&name)?, Some(Value::String("before".into())));
        Ok(())
    }

    #[test]
    fn forks_retain_their_resident_and_nodes_keep_independent_instances() -> anyhow::Result<()> {
        let original = WeakEntitySet::new(NodeEpoch::allocate());
        let replacement = WeakEntitySet::new(NodeEpoch::allocate());
        let id = EntityId::from_bytes([1; 32]);
        let state = State { head: Clock::genesis(EventId::from_bytes([2; 32])), ..State::default() };
        let resident = Entity::from_resident(original.get_or_insert_state(id, &state)?.1);
        let fresh = Entity::from_resident(replacement.get_or_insert_state(id, &state)?.1);
        assert_ne!(resident, fresh);
        assert_ne!(resident.node_epoch(), fresh.node_epoch());
        let fork = LocalTrxEntity::edit(&resident, AuthorId::Unknown, Arc::new(AtomicBool::new(true)))?;
        drop(resident);
        assert!(original.get(&id).is_some());
        drop(fork);
        assert!(original.get(&id).is_none());
        assert_eq!(replacement.get(&id), Some(fresh.clone()));
        let registry = Arc::downgrade(&replacement.entities);
        drop(replacement);
        assert_eq!(fresh.resident()?.registry.0.get(&id), Some(fresh.clone()));
        drop(fresh);
        assert!(registry.upgrade().is_none(), "the registry must not form a cycle with its resident entities");
        Ok(())
    }
}
