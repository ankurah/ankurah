mod local;
mod remote;
#[cfg(test)]
mod tests;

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

    fn empty(system_epoch: SystemEpoch) -> Self { Self::new(EntityState::empty(), system_epoch) }

    fn fork(upstream: Arc<EntityInner>) -> Self {
        let state = upstream.state.fork();
        let system_epoch = upstream.system_epoch();
        Self { id: OnceLock::from(upstream.id), upstream: OnceLock::from(upstream), ..Self::new(state, system_epoch) }
    }

    pub(crate) fn head(&self) -> Clock { self.state.head() }

    pub(crate) fn to_state(&self) -> Result<State, StateError> { self.state.to_state() }

    /// Inspect identity without minting a local creation's genesis.
    pub(crate) fn assigned_id(&self) -> Option<EntityId> { self.id.get().copied() }

    /// Admission and persistence operate on entities whose identity has already been established.
    pub(crate) fn id(&self) -> EntityId { *self.id.get().expect("transaction entity identity has not been established") }

    pub(crate) fn upstream(&self) -> Option<&Arc<EntityInner>> { self.upstream.get() }

    /// Recovery supplies the registered resident for this identity after another delivery stored its creation.
    pub(crate) fn attach_upstream(&self, upstream: Arc<EntityInner>) -> &Arc<EntityInner> {
        self.upstream.get_or_init(|| upstream)
    }

    fn read(&self, target: ProxyTarget, rolled_back: impl FnOnce() -> RolledBackCreation) -> Entity {
        match &mut *self.view.lock().unwrap() {
            TrxView::Open(proxy) => Entity::from_proxy(proxy.upgrade().unwrap_or_else(|| {
                let entity = Arc::new(EntityProxy::new(target, self.system_epoch));
                *proxy = Arc::downgrade(&entity);
                entity
            })),
            TrxView::Resident(entity) => Entity::from_resident(entity.clone()),
            TrxView::RolledBack => {
                Entity::from_proxy(Arc::new(EntityProxy::new(ProxyTarget::RolledBack(rolled_back()), self.system_epoch)))
            }
        }
    }

    /// Redirect this transaction entity's existing and future reads to the committed resident.
    /// Call after persistence and publication; existing proxies switch their signal subscriptions
    /// and notify their listeners.
    fn committed(&self, resident: Arc<EntityInner>) { self.finish(TrxView::Resident(resident.clone()), ProxyTarget::Resident(resident)); }

    fn rollback(&self, creation: RolledBackCreation) {
        match self.upstream() {
            Some(entity) => self.finish(TrxView::Resident(entity.clone()), ProxyTarget::Resident(entity.clone())),
            None => self.finish(TrxView::RolledBack, ProxyTarget::RolledBack(creation)),
        }
    }

    fn finish(&self, outcome: TrxView, target: ProxyTarget) {
        let mut view = self.view.lock().unwrap();
        let TrxView::Open(proxy) = &*view else { return };
        let proxy = proxy.upgrade();
        *view = outcome;
        drop(view);
        if let Some(proxy) = proxy {
            proxy.finish(target);
        }
    }

    /// The head storage must still hold for it to accept this entity's write.
    pub(crate) fn base_head(&self) -> Clock { self.base_head.lock().unwrap().clone() }

    pub(crate) fn events(&self) -> Vec<Attested<Event>> { self.events.lock().unwrap().clone() }

    /// A getter that finds our events before asking `fallback`.
    pub(crate) fn event_getter<'a, G>(&'a self, fallback: &'a G) -> TransactionEventGetter<'a, G> {
        TransactionEventGetter::new(&self.events, [], fallback)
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

    // TODO: Review publication and event selection together now that the current base advances.
    /// Publish into upstream once storage has accepted the write, or register a resident for a creation.
    /// Redirect existing and future views to that resident. Return it and the events for the enclosing transaction
    /// to announce to the reactor, whether or not this entity had a view.
    ///
    /// With `nothing_else_published`, every event is announced even if the resident already holds it: a read may
    /// have loaded the committed state without telling the reactor, and dropped, the event would reach no live
    /// query. A durable node passes it, as its reads tell the reactor nothing; an event another writer stored first
    /// may then be announced twice, which does no harm. Without it, only the events this merge applied are announced,
    /// since whoever applied the others announced them: an ephemeral node may hear its own commit back from its durable
    /// peer first.
    async fn commit<G>(
        &self,
        entities: &WeakEntitySet,
        getter: &G,
        nothing_else_published: bool,
    ) -> Result<(Arc<EntityInner>, Vec<Attested<Event>>), MutationError>
    where
        G: GetEvents + Send + Sync,
    {
        let events = std::mem::take(&mut *self.events.lock().unwrap());

        let (resident, installed) = match self.upstream() {
            Some(upstream) => {
                let installed = !events.is_empty() && upstream.state.replace_if_head_matches(&self.base_head(), &self.state);
                (upstream.clone(), installed)
            }
            None => {
                // Keep resident backends independent of mutable handles retained from local editing.
                let (existed, resident) = entities.publish_new(self.id(), &self.state.fork())?;
                (resident, !existed)
            }
        };

        let published = if installed {
            events
        } else {
            // A reader may have loaded committed state while this transaction was publishing.
            let applied = resident.state.apply_events(getter, &events).await?;
            if nothing_else_published {
                events
            } else {
                events.into_iter().zip(applied).filter_map(|(event, applied)| applied.then_some(event)).collect()
            }
        };

        self.committed(resident.clone());
        Ok((resident, published))
    }
}

/// Search transaction events before falling back to stored or remote history.
/// Later events can depend on earlier events in the same uncommitted transaction.
pub(crate) struct TransactionEventGetter<'a, G> {
    // Do we need both events AND batch? I don't understand why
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
