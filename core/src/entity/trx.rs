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
    error::{LineageError, MutationError, RetrievalError, StateError},
    retrieval::GetEvents,
    schema::SystemEpoch,
};
use ankurah_proto::{Attested, Clock, EntityId, Event, EventId, State};
use std::{
    collections::{BTreeMap, BTreeSet},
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
    pub(crate) fn attach_upstream(&self, upstream: Arc<EntityInner>) -> &Arc<EntityInner> { self.upstream.get_or_init(|| upstream) }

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

    /// Select the retained events absent from the current base, before attempting storage.
    /// A silent read can load the committed state before publication, so resident mutation cannot determine this.
    /// All retained payloads still go to storage, including those whose effects the base already contains.
    pub(crate) async fn events_since_base<G>(&self, getter: &G) -> Result<Vec<Attested<Event>>, MutationError>
    where G: GetEvents + Send + Sync {
        use crate::event_dag::{compare, AbstractCausalRelation, DEFAULT_BUDGET};
        let base = self.base_head();
        let getter = self.event_getter(getter);
        let mut seen = BTreeSet::new();
        let mut new_events = Vec::new();
        for event in self.events() {
            let id = event.payload.id();
            if !seen.insert(id.clone()) {
                continue;
            }
            // The base names this event directly; other tips may have no locally retained payloads.
            if let Some(known) = base.generation_of(&id) {
                let claimed = event.payload.generation();
                if claimed != known {
                    return Err(ankurah_proto::EventStructureError::GenerationMismatch { event: id, claimed, known }.into());
                }
                continue;
            }
            // A newer generation cannot already belong to the base, including when the base is empty.
            if event.payload.generation() > base.max_generation().unwrap_or(0) {
                new_events.push(event);
                continue;
            }
            match compare(&getter, &Clock::singleton(&event.payload), &base, DEFAULT_BUDGET).await?.relation {
                AbstractCausalRelation::Equal | AbstractCausalRelation::StrictAscends => {}
                AbstractCausalRelation::StrictDescends { .. } | AbstractCausalRelation::DivergedSince { .. } => new_events.push(event),
                AbstractCausalRelation::Disjoint { .. } => return Err(LineageError::Disjoint.into()),
                AbstractCausalRelation::BudgetExceeded { subject, other } => {
                    return Err(LineageError::BudgetExceeded {
                        original_budget: DEFAULT_BUDGET,
                        subject_frontier: subject,
                        other_frontier: other,
                    }
                    .into());
                }
            }
        }
        Ok(new_events)
    }

    /// Publish after storage accepts, then redirect existing and future views to the resident.
    /// `events` was selected against this attempt's base before storage. A state change needs reactor notification
    /// even without events, and even if a read already loaded it into the resident.
    fn commit(
        &self,
        entities: &WeakEntitySet,
        events: Vec<Attested<Event>>,
    ) -> Result<Option<(Arc<EntityInner>, Vec<Attested<Event>>)>, MutationError> {
        let base = self.base_head();
        let changed = self.head() != base;
        let resident = match self.upstream() {
            Some(upstream) => upstream.clone(),
            None => {
                // Local editing handles may outlive the transaction; resident backends must be independent.
                entities.publish_new(self.id(), &self.state.fork())?.1
            }
        };
        // Storage accepted this write from `base`. Residents only load committed state, so a resident
        // beyond that base already contains our write. Publication needs no history reads or validation.
        if changed {
            resident.state.replace_if_head_matches(&base, &self.state);
        }
        self.committed(resident.clone());
        Ok(changed.then_some((resident, events)))
    }
}

/// Search transaction events before falling back to stored or remote history.
/// Later events can depend on earlier events in the same uncommitted transaction.
pub(crate) struct TransactionEventGetter<'a, G> {
    /// Events retained from earlier applications or local minting.
    events: &'a Mutex<Vec<Attested<Event>>>,
    /// The incoming batch being prepared, before it joins the retained events.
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
