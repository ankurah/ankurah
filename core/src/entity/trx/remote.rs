use super::{TransactionEventGetter, TrxEntity};
use crate::{
    changes::EntityChange,
    entity::{
        proxy::{ProxyTarget, RolledBackCreation},
        Entity, WeakEntitySet,
    },
    error::{MutationError, StateError},
    event_dag::EventLayers,
    property::PropertyError,
    retrieval::{GetEvents, GetState},
    schema::SystemEpoch,
};
use ankurah_proto::{Attested, Clock, EntityId, Event, State};
use std::sync::Arc;

/// Transaction-local application of existing events and state snapshots, isolated from the resident entity until
/// storage commits. "Remote" names this input mode, not where the events come from: an import of events made
/// outside the node uses it too.
#[derive(Debug, Clone)]
pub struct RemoteTrxEntity(Arc<RemoteTrxEntityInner>);

#[derive(Debug)]
pub(in crate::entity) struct RemoteTrxEntityInner {
    data: TrxEntity,
}

impl RemoteTrxEntity {
    /// Fork the entity an event targets, loading it from storage if it isn't resident.
    /// If this node has no such entity, the event must create it.
    pub(crate) async fn for_event<S, G>(
        entities: &WeakEntitySet,
        state_getter: &S,
        event_getter: &G,
        event: &Event,
    ) -> Result<Self, MutationError>
    where
        S: GetState + Send + Sync,
        G: GetEvents + Send + Sync,
    {
        match entities.get_or_retrieve(state_getter, event_getter, &event.entity_id).await? {
            Some(entity) => Ok(Self::edit(&entity)?),
            None => Self::new(event, entities.system_epoch()),
        }
    }

    /// Check that an event is a valid genesis, then start an empty creation for its entity. The caller applies the
    /// genesis next; no resident entity is registered until the creation commits.
    pub(crate) fn new(genesis: &Event, epoch: SystemEpoch) -> Result<Self, MutationError> {
        genesis.validate_structure()?;
        if !genesis.is_entity_create() {
            return Err(MutationError::InvalidEvent);
        }

        let data = TrxEntity::empty(epoch);
        data.id.set(genesis.entity_id).unwrap();
        Ok(Self(Arc::new(RemoteTrxEntityInner { data })))
    }

    /// Fork a resident entity; committing the fork applies its events to that entity.
    pub(crate) fn edit(entity: &Entity) -> Result<Self, PropertyError> {
        Ok(Self(Arc::new(RemoteTrxEntityInner { data: TrxEntity::fork(entity.resident()?) })))
    }

    pub fn id(&self) -> EntityId { self.0.id() }

    pub fn head(&self) -> Clock { self.0.data.head() }

    pub fn to_state(&self) -> Result<State, StateError> { self.0.data.to_state() }

    pub fn read(&self) -> Entity { self.0.data.read(ProxyTarget::Remote(self.0.clone()), || RolledBackCreation::Remote(self.id())) }

    /// Take an extending snapshot and retain its accompanying payloads, already checked against that snapshot.
    pub(crate) async fn apply_state<G>(&self, getter: &G, state: &State, events: &[Attested<Event>]) -> Result<bool, MutationError>
    where G: GetEvents + Send + Sync {
        let applied = self.0.data.state.apply_state(getter, state).await?;
        if applied {
            self.0.data.events.lock().unwrap().extend_from_slice(events);
        }
        Ok(applied)
    }

    pub(crate) fn data(&self) -> &TrxEntity { &self.0.data }

    /// Apply received events to the working state and retain their payloads for storage.
    /// Then call the shared `rebase` with this node's policy before persisting. On failure, discard the transaction.
    pub(crate) async fn apply_events<G>(&self, getter: &G, events: &[Attested<Event>]) -> Result<(), MutationError>
    where G: GetEvents + Send + Sync {
        if events.is_empty() {
            return Ok(());
        }
        if events.iter().any(|event| event.payload.entity_id != self.id()) {
            return Err(MutationError::InvalidEvent);
        }
        let data = &self.0.data;
        let mut head = data.state.head();
        let getter = TransactionEventGetter::new(&data.events, events.iter().map(|event| &event.payload), getter);
        let prepared = EventLayers::prepare(&getter, events, &head).await?;
        data.state.apply_prepared_layers(&mut head, prepared.layers())?;
        // A snapshot can already contain an event's effects while storage still needs its payload.
        data.events.lock().unwrap().extend_from_slice(events);
        Ok(())
    }

    /// Merge into upstream after storage has accepted the write.
    pub(crate) fn commit(&self, entities: &WeakEntitySet, events: Vec<Attested<Event>>) -> Result<Option<EntityChange>, MutationError> {
        Ok(self.0.data.commit(entities, events)?.map(|(resident, events)| EntityChange::new(Entity::from_resident(resident), events)))
    }

    pub(crate) fn rollback(&self) { self.0.data.rollback(RolledBackCreation::Remote(self.id())); }
}

impl RemoteTrxEntityInner {
    pub(in crate::entity) fn data(&self) -> &TrxEntity { &self.data }

    pub(in crate::entity) fn id(&self) -> EntityId { self.data.id() }
}
