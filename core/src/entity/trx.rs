mod local;
mod remote;

pub use local::LocalTrxEntity;
pub(super) use local::LocalTrxEntityInner;
pub use remote::RemoteTrxEntity;
pub(super) use remote::RemoteTrxEntityInner;

use super::{
    entity::EntityInner,
    proxy::{EntityProxy, ProxyTarget, RolledBackCreation},
    state::EntityState,
    Entity, EntityStateRef, WeakEntitySet,
};
use crate::{
    error::{MutationError, RetrievalError, StateError},
    retrieval::GetEvents,
    schema::SystemEpoch,
};
use ankurah_proto::{Attested, Clock, EntityId, Event, EventId, State};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock, Weak},
};

/// State and lifecycle shared by locally minted and received transaction events.
/// For event-based writes, once pending local edits have been minted, `state` is the current base with
/// `events` applied, including their required causal history. Events already in the base apply idempotently.
/// A supplied state snapshot can additionally carry history without retaining its events here.
#[derive(Debug)]
pub(crate) struct TrxEntity {
    /// Supplied for received entities and edits; established by minting a local creation's genesis.
    id: OnceLock<EntityId>,
    /// Set immediately for an edit, or during recovery when another delivery stored the creation.
    /// Once attached, this is the same resident for the rest of the transaction.
    upstream: OnceLock<Arc<EntityInner>>,
    pub(super) state: EntityState,
    /// Retain payloads across attempts, even when a newer base already contains their effects.
    events: Mutex<Vec<Attested<Event>>>,
    /// The upstream history incorporated into `state`, and the head storage must still hold to accept the write.
    /// Advances when upstream history is incorporated; the original fork head is not retained.
    base_head: Mutex<Clock>,
    system_epoch: SystemEpoch,
    /// Coordinate proxy creation with the final outcome; otherwise a racing read could
    /// create a view that never receives the commit/rollback redirection.
    view: Mutex<TrxView>,
}

#[derive(Debug)]
enum TrxView {
    /// The proxy owns its transaction target, so the back-reference must be weak.
    Open(Weak<EntityProxy>),
    Resident(Arc<EntityInner>),
    RolledBack,
}

impl TrxEntity {
    fn new(state: EntityState, system_epoch: SystemEpoch) -> Self {
        let base_head = Mutex::new(state.head());
        Self {
            id: OnceLock::new(),
            upstream: OnceLock::new(),
            state,
            events: Mutex::new(Vec::new()),
            base_head,
            system_epoch,
            view: Mutex::new(TrxView::Open(Weak::new())),
        }
    }

    /// Incorporate upstream history and check the remaining write against this node's policy.
    /// Mint local edits or apply received events first. Check even if the base has not moved: this is also initial admission.
    /// Returns whether the base advanced. On failure, abort the transaction; the working state may have changed.
    pub(crate) async fn rebase<SE, PA, C, G>(
        &self,
        node: &crate::node::Node<SE, PA>,
        policy: &crate::policy::ContextPolicy<'_, PA, C>,
        getter: &G,
    ) -> Result<bool, MutationError>
    where
        SE: crate::storage::StorageEngine + 'static,
        PA: crate::policy::PolicyAgent,
        C: ankurah_signals::Signal + ankurah_signals::Peek<Vec<PA::ContextData>>,
        G: GetEvents + Send + Sync,
    {
        let upstream = self.upstream();
        let head = upstream.map(|upstream| upstream.state.head()).unwrap_or_default();
        let advanced = head != self.base_head();
        if advanced {
            self.state.apply_head(&self.event_getter(getter), &head).await?;
            *self.base_head.lock().unwrap() = head.clone();
        }

        // History already accepted here is not a pending admission.
        if self.head() != head {
            let before = upstream.map(|upstream| EntityStateRef::new(upstream.id, &upstream.state));
            policy.check_write_event(node, before, (self.id(), &self.state).into())?;
        }
        Ok(advanced)
    }
    async fn commit<G>(
        &self,
        entities: &WeakEntitySet,
        getter: &G,
        nothing_else_published: bool,
    ) -> Result<(Arc<EntityInner>, Vec<Attested<Event>>), MutationError>
    where
        G: GetEvents + Send + Sync,
    {

/// Search transaction events before falling back to stored or remote history.
/// Later events can depend on earlier events in the same uncommitted transaction.
pub(crate) struct TransactionEventGetter<'a, G> {
    events: &'a Mutex<Vec<Attested<Event>>>,
    batch: BTreeMap<EventId, &'a Event>,
    fallback: &'a G,
}

impl<'a, G> TransactionEventGetter<'a, G> {
    fn new(events: &'a Mutex<Vec<Attested<Event>>>, batch: impl IntoIterator<Item = &'a Event>, fallback: &'a G) -> Self {
        Self { events, batch: batch.into_iter().map(|event| (event.id(), event)).collect(), fallback }
    }
}

#[async_trait::async_trait]
impl<G: GetEvents + Send + Sync> GetEvents for TransactionEventGetter<'_, G> {
    async fn get_event(&self, id: &EventId) -> Result<Event, RetrievalError> {
        if let Some(event) = self.batch.get(id) {
            return Ok((*event).clone());
        }
        if let Some(event) = self.events.lock().unwrap().iter().find(|event| event.payload.id() == *id) {
            return Ok(event.payload.clone());
        }
        self.fallback.get_event(id).await
    }

    // Pending events are discoverable, but are not evidence of permanent storage.
    async fn event_stored(&self, id: &EventId) -> Result<bool, RetrievalError> { self.fallback.event_stored(id).await }

    fn storage_is_definitive(&self) -> bool { self.fallback.storage_is_definitive() }
}
