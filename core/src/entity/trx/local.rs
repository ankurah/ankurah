use super::TrxEntity;
use crate::{
    changes::EntityChange,
    entity::{
        proxy::{ProxyTarget, RolledBackCreation},
        Entity, WeakEntitySet,
    },
    error::{MutationError, RetrievalError, StateError},
    property::{backend::PropertyBackend, PropertyError},
    retrieval::GetEvents,
    schema::SystemEpoch,
};
use ankurah_proto::{Attested, AuthorId, Clock, EntityId, Event, Membership, ModelId, Operation, OperationSet, State};
use std::{
    collections::BTreeSet,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};

/// A node's own creation or edit: it mints its events, finalizes each into its own state, and merges into upstream
/// once storage accepts the write.
#[derive(Debug, Clone)]
pub struct LocalTrxEntity(Arc<LocalTrxEntityInner>);

#[derive(Debug)]
pub(in crate::entity) struct LocalTrxEntityInner {
    system: Option<EntityId>,
    author: AuthorId,
    data: TrxEntity,
    /// Cleared when the transaction commits or rolls back; local writes check it.
    alive: Arc<AtomicBool>,
    /// Memberships added to the working state but not yet written into an event.
    staged_memberships: Mutex<BTreeSet<ModelId>>,
}

impl LocalTrxEntity {
    pub(crate) fn new(system: Option<EntityId>, author: AuthorId, epoch: SystemEpoch, alive: Arc<AtomicBool>) -> Self {
        Self(Arc::new(LocalTrxEntityInner {
            system,
            author,
            data: TrxEntity::empty(epoch),
            alive,
            staged_memberships: Mutex::default(),
        }))
    }

    pub(crate) fn edit(entity: &Entity, author: AuthorId, alive: Arc<AtomicBool>) -> Result<Self, PropertyError> {
        Ok(Self(Arc::new(LocalTrxEntityInner {
            system: None,
            author,
            data: TrxEntity::fork(entity.resident()?),
            alive,
            staged_memberships: Mutex::default(),
        })))
    }

    /// Freeze the genesis on first demand, including all mutations made so far.
    pub fn id(&self) -> EntityId { self.0.id() }

    /// Inspect identity without forcing a pending creation to generate its genesis.
    pub(crate) fn assigned_id(&self) -> Option<EntityId> { self.0.assigned_id() }

    pub fn system_epoch(&self) -> SystemEpoch { self.0.data.system_epoch }

    pub fn head(&self) -> Clock { self.0.data.head() }

    pub fn memberships(&self) -> BTreeSet<ModelId> { self.0.data.state.memberships() }

    pub fn has_membership(&self, model: &ModelId) -> bool { self.memberships().contains(model) }

    /// Add a membership now; the next generated event records it.
    pub fn add_membership(&self, model: ModelId) -> Result<(), PropertyError> {
        self.check_open()?;
        // Holding the staged set keeps event generation from seeing the addition in only one place.
        let mut staged = self.0.staged_memberships.lock().unwrap();
        if self.0.data.state.add_membership(model) {
            staged.insert(model);
        }
        Ok(())
    }

    pub(crate) fn check_open(&self) -> Result<(), PropertyError> {
        if self.0.alive.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(PropertyError::TransactionClosed)
        }
    }

    pub(crate) fn notify_changed(&self) { self.0.data.state.broadcast.send(()); }

    pub fn get_backend<P: PropertyBackend>(&self) -> Result<Arc<P>, RetrievalError> {
        self.check_open()?;
        self.0.data.state.get_backend::<P>()
    }

    pub fn to_state(&self) -> Result<State, StateError> { self.0.data.to_state() }

    /// Read local mutations now, then follow the committed resident entity or rollback outcome.
    pub fn read(&self) -> Entity { self.0.data.read(ProxyTarget::Local(self.0.clone()), || RolledBackCreation::Local(self.0.clone())) }

    /// Mint one event from pending edits and append it to the retained events.
    /// The first call for an unassigned creation mints genesis; later calls mint updates.
    /// Identity demand may mint genesis before commit preparation. Storage retries reuse the retained events.
    pub(crate) fn mint_event(&self) -> Result<(), MutationError> {
        self.0.mint_event(&mut self.0.data.events.lock().unwrap())
    }

    pub(crate) fn data(&self) -> &TrxEntity { &self.0.data }

    pub(crate) fn rollback(&self) { self.0.data.rollback(RolledBackCreation::Local(self.0.clone())); }

    /// Merge into upstream after storage has accepted the write, then redirect views to the resident entity. Upstream
    /// takes our state whole only while it is still at the current base head. Returns the change to announce,
    /// or `None` when there is nothing left to announce.
    pub(crate) async fn commit<G>(
        &self,
        entities: &WeakEntitySet,
        getter: &G,
        nothing_else_published: bool,
    ) -> Result<Option<EntityChange>, MutationError>
    where
        G: GetEvents + Send + Sync,
    {
        let (resident, events) = self.0.data.commit(entities, getter, nothing_else_published).await?;
        Ok((!events.is_empty()).then(|| EntityChange::new(Entity::from_resident(resident), events)))
    }
}

impl PartialEq for LocalTrxEntity {
    fn eq(&self, other: &Self) -> bool { Arc::ptr_eq(&self.0, &other.0) }
}

impl LocalTrxEntityInner {
    pub(in crate::entity) fn data(&self) -> &TrxEntity { &self.data }

    pub(in crate::entity) fn id(&self) -> EntityId {
        if let Some(id) = self.assigned_id() {
            return id;
        }
        let mut events = self.data.events.lock().unwrap();
        // Another identity request may have minted genesis while we waited.
        if self.assigned_id().is_none() {
            // Cannot fail: Yrs encoding has no error path, and LWW's Value encoding cannot fail.
            self.mint_event(&mut events).unwrap();
        }
        self.data.id()
    }

    pub(in crate::entity) fn assigned_id(&self) -> Option<EntityId> { self.data.assigned_id() }

    /// Holding the event list serializes minting and the first assignment of identity.
    fn mint_event(&self, events: &mut Vec<Attested<Event>>) -> Result<(), MutationError> {
        let operations = self.take_operations()?;
        let event = match self.assigned_id() {
            None => Event::genesis(self.system, self.author.clone(), operations),
            Some(id) => {
                if operations.is_empty() {
                    return Ok(());
                }
                Event::update(id, self.data.head(), self.author.clone(), operations)
            }
        };
        let id = event.entity_id;
        self.data.state.finalize_event(&event);
        events.push(event.into());
        self.data.id.get_or_init(|| id);
        Ok(())
    }

    /// Drain pending property operations and staged memberships into one event's operations.
    fn take_operations(&self) -> Result<OperationSet, MutationError> {
        let mut operations = self.data.state.extract_backend_operations()?;
        for model in std::mem::take(&mut *self.staged_memberships.lock().unwrap()) {
            operations.push(Operation::Membership(Membership::Add(model)));
        }
        Ok(operations)
    }
}
