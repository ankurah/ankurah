mod delivery;
use crate::{
    component::{self, ComponentData, ComponentTuple, Membership, Memberships},
    signal::{Changes, EntitySignal},
    target::SlotScope,
    Boundary, EntityIdentity, Error, Event, ReadAccess, StreamEntity, StreamId, VerifiedSignature,
};
use ankurah_core_types::{BaseComponent, ComponentSet, EntityId, Ref, RefTarget, Value};
pub(crate) use delivery::Cursor;
use delivery::Deliveries;
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard},
};

/// The resident state of one stream. All clones share updates.
/// Lookups only inspect the current state and never read from the source.
#[derive(Clone)]
pub struct Graph {
    inner: Arc<RwLock<GraphInner>>,
}

#[derive(Default)]
pub(crate) struct GraphInner {
    scope: SlotScope,
    first_batch_applied: bool,
    entities: HashMap<RefTarget, Resident>,
    sequence: usize,
    deliveries: Deliveries,
    pub(crate) entry_point: Option<RefTarget>,
    signatures: Vec<VerifiedSignature>,
    completion: Option<Boundary>,
}
#[derive(Debug)]
struct Resident {
    sequence: usize,
    taken: bool,
    pins: usize,
    entity: Arc<EntityView>,
    signal: EntitySignal,
}
#[derive(Clone)]
pub struct EntityView {
    identity: EntityIdentity,
    pub(crate) components: Memberships,
    pub(crate) properties: BTreeMap<EntityId, Value>,
}
impl std::fmt::Debug for EntityView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EntityView").field("identity", &self.identity).field("components", &self.components).finish_non_exhaustive()
    }
}
impl std::fmt::Debug for Graph {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.read();
        f.debug_struct("Graph")
            .field("entities", &state.entities.len())
            .field("entry_point", &state.entry_point.map(|target| EntityIdentity { target }))
            .field("signatures", &state.signatures.len())
            .field("complete", &state.completion.is_some())
            .finish_non_exhaustive()
    }
}

impl EntityView {
    pub(crate) fn new(identity: EntityIdentity) -> Self { Self { identity, components: BTreeMap::new(), properties: BTreeMap::new() } }

    pub fn identity(&self) -> EntityIdentity { self.identity }
    pub fn entity_id(&self) -> Option<EntityId> { self.identity.entity_id() }

    /// Read one component or a tuple of components from this entity.
    pub fn get<C: ComponentSet<Tuple: ComponentTuple>>(&self) -> Result<C, Error> { component::read::<C::Tuple>(self).map(C::from_tuple) }

    /// Consume this record and move owned fields into the requested component
    /// or tuple where possible. Checks the same required components as [Self::get].
    pub fn into_components<C: ComponentSet<Tuple: ComponentTuple>>(self) -> Result<C, Error> {
        component::take::<C::Tuple>(self).map(C::from_tuple)
    }

    /// Return `None` for an absent component. Other read errors still propagate.
    pub fn get_opt<C: BaseComponent>(&self) -> Result<Option<C>, Error> {
        match self.get::<C>() {
            Ok(component) => Ok(Some(component)),
            Err(Error::MissingComponent(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Check that `C` includes every required component, without decoding property values.
    pub fn require_understood<C: ComponentTuple>(&self) -> Result<(), Error> { component::require_understood::<C>(self) }
    pub fn has<C: BaseComponent>(&self) -> Result<bool, Error> {
        Ok(self.components.contains_key(&component::component_id(C::descriptor())?))
    }
    /// Return each component with the current values of the properties it supplied.
    pub fn components(&self) -> impl Iterator<Item = ComponentData> + '_ {
        self.components.iter().map(|(&id, membership)| ComponentData {
            id,
            must_understand: membership.must_understand,
            properties: membership.fields.iter().map(|&field| (field, self.properties[&field].clone())).collect(),
        })
    }
    pub fn properties(&self) -> &BTreeMap<EntityId, Value> { &self.properties }
    pub(crate) fn add(&mut self, components: Vec<ComponentData>) {
        for component in components {
            let membership = self
                .components
                .entry(component.id)
                .or_insert_with(|| Membership { must_understand: component.must_understand, fields: Default::default() });
            membership.fields.extend(component.properties.keys().copied());
            self.properties.extend(component.properties);
        }
    }
}
impl<T> From<&EntityView> for Ref<T> {
    fn from(entity: &EntityView) -> Self { entity.identity.reference() }
}
impl Graph {
    pub(crate) fn new(scope: SlotScope) -> Self { Self { inner: Arc::new(RwLock::new(GraphInner { scope, ..GraphInner::default() })) } }

    pub(crate) fn read(&self) -> RwLockReadGuard<'_, GraphInner> { self.inner.read().unwrap() }
    pub(crate) fn write(&self) -> RwLockWriteGuard<'_, GraphInner> { self.inner.write().unwrap() }
    pub(crate) fn shares_state(&self, other: &Graph) -> bool { Arc::ptr_eq(&self.inner, &other.inner) }

    /// The ID from the stream's first record, if present.
    pub fn stream_id(&self) -> Option<StreamId> {
        match self.read().scope {
            SlotScope::Stream(id) => Some(id),
            SlotScope::Local(_) => None,
        }
    }

    /// Return the entry point if it is resident. Use [`crate::Reader::entry_point`] to wait for it.
    pub fn entry_point(&self) -> Result<StreamEntity<ReadAccess<'static>>, Error> {
        let target = self.read().entry_point.ok_or(Error::MissingEntity)?;
        self.retain(target)
    }

    /// Return a view of the target without reading more bytes.
    pub fn resolve<T>(&self, reference: &Ref<T>) -> Result<StreamEntity<ReadAccess<'static>>, Error> { self.retain(reference.target()) }

    fn retain(&self, target: RefTarget) -> Result<StreamEntity<ReadAccess<'static>>, Error> {
        let mut inner = self.write();
        inner.entity(target)?;
        inner.pin(target);
        Ok(StreamEntity::resident(self.clone(), target))
    }

    /// List the current residents in arrival order. These views stay live
    /// and hold their entities until the views or the iterator are dropped.
    pub fn entities(&self) -> impl ExactSizeIterator<Item = StreamEntity<ReadAccess<'static>>> {
        let mut inner = self.write();
        let mut items: Vec<_> = inner
            .entities
            .values_mut()
            .map(|item| {
                item.pins += 1;
                (item.sequence, StreamEntity::resident(self.clone(), item.entity.identity.target))
            })
            .collect();
        drop(inner);
        items.sort_unstable_by_key(|(sequence, _)| *sequence);
        items.into_iter().map(|(_, entity)| entity)
    }

    /// Each verified signature covers only the records through its own boundary.
    pub fn signatures(&self) -> Vec<VerifiedSignature> { self.read().signatures.clone() }

    pub fn completion(&self) -> Option<Boundary> { self.read().completion.clone() }

    /// Require this particular key to have endorsed the complete stream.
    /// Trusting that key and applying request/replay policy remain the caller's job.
    pub fn require_final_signature(&self, signer: &impl AsRef<[u8]>) -> Result<VerifiedSignature, Error> {
        let inner = self.read();
        let final_boundary = inner.completion.as_ref().ok_or(Error::Incomplete)?;
        inner
            .signatures
            .iter()
            .find(|s| s.signer == signer.as_ref() && &s.boundary == final_boundary)
            .cloned()
            .ok_or(Error::MissingFinalSignature)
    }
}

impl GraphInner {
    pub(crate) fn entity(&self, target: RefTarget) -> Result<&EntityView, Error> { self.entity_handle(target).map(Arc::as_ref) }
    pub(crate) fn entity_handle(&self, target: RefTarget) -> Result<&Arc<EntityView>, Error> {
        // Only the first record can set a stream ID. Until it arrives an
        // identified slot is missing, even when its scope will match.
        if !self.first_batch_applied && matches!(target, RefTarget::IdentifiedStream { .. }) {
            return Err(Error::MissingEntity);
        }
        self.scope.check(target)?;
        Ok(&self.entities.get(&target).ok_or(Error::MissingEntity)?.entity)
    }

    #[cfg(feature = "signals")]
    pub(crate) fn broadcast(&self, target: RefTarget) -> ankurah_signals::broadcast::Broadcast { self.entities[&target].signal.broadcast() }

    fn resident(&mut self, target: RefTarget) -> &mut Resident {
        self.entities.get_mut(&target).expect("a view or pending delivery retains its entity")
    }

    pub(crate) fn take(&mut self, target: RefTarget) { self.resident(target).taken = true; }

    pub(crate) fn pin(&mut self, target: RefTarget) { self.resident(target).pins += 1; }

    // A listener can own another view in this graph. Its destructor must
    // run only after the caller releases the graph write lock.
    pub(crate) fn release(&mut self, target: RefTarget) -> Option<EntitySignal> {
        let item = self.resident(target);
        item.pins -= 1;
        if item.taken && item.pins == 0 {
            return self.entities.remove(&target).map(|item| item.signal);
        }
        None
    }

    #[cfg(test)]
    pub(crate) fn usage(&self) -> (usize, usize) { (self.entities.len(), self.deliveries.len()) }

    pub(crate) fn is_complete(&self) -> bool { self.completion.is_some() }

    pub(crate) fn apply(&mut self, event: Event, changes: &mut Changes) {
        self.first_batch_applied = true;
        match event {
            Event::StreamId(id) => self.scope = SlotScope::Stream(id),
            Event::Write { entity, entry_point, components } => {
                if entry_point {
                    self.entry_point = Some(entity.target);
                }
                let target = entity.target;
                let item = self.entities.entry(target).or_insert_with(|| {
                    let sequence = self.sequence;
                    self.sequence += 1;
                    Resident { sequence, taken: false, pins: 0, entity: Arc::new(EntityView::new(entity)), signal: EntitySignal::default() }
                });
                Arc::make_mut(&mut item.entity).add(components);
                item.signal.record(changes);
                item.pins += self.deliveries.enqueue(target);
            }
            Event::EntryPoint(entity) => self.entry_point = Some(entity.target),
            Event::Signature(signature) => self.signatures.push(signature),
            Event::Complete(boundary) => self.completion = Some(boundary),
        }
    }
}
