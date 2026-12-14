use crate::{
    component::{self, ComponentData, ComponentTuple, Membership, Memberships},
    facts::SlotScope,
    observe::{Changes, EntitySignal},
    reader::Drive,
    Bindings, Boundary, EntityIdentity, Error, Event, ReadAccess, StreamEntity, StreamId, VerifiedSignature,
};
use ankurah_core_types::{BaseComponent, ComponentSet, EntityId, Ref, RefTarget, Value};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::{Arc, RwLock, Weak},
};

/// The entities currently held by a reader. Clones share the same graph.
/// While the reader is alive, awaiting a reference can read more of the stream.
#[derive(Clone)]
pub struct Graph<'source> {
    pub(crate) inner: Arc<RwLock<GraphInner>>,
    pub(crate) driver: Option<Weak<dyn Drive + 'source>>,
}

#[derive(Default)]
pub(crate) struct GraphInner {
    pub(crate) bindings: Bindings,
    scope: SlotScope,
    entities: HashMap<RefTarget, Resident>,
    sequence: usize,
    // One shared log for observers. Each unread delivery holds the entity
    // alive. A lagging observer keeps identities, never old field values.
    observers: usize,
    observed_from: usize,
    pending: VecDeque<(RefTarget, usize)>,
    // All drainers compete for the same queue, including any initial backlog.
    drainers: usize,
    draining: VecDeque<RefTarget>,
    pub(crate) entry_point: Option<RefTarget>,
    signatures: Vec<VerifiedSignature>,
    completion: Option<Boundary>,
}
#[derive(Debug)]
struct Resident {
    sequence: usize,
    taken: bool,
    views: usize,
    entity: Arc<EntityView>,
    signal: EntitySignal,
}
#[derive(Clone)]
pub struct EntityView {
    pub(crate) bindings: Bindings,
    identity: EntityIdentity,
    pub(crate) components: Memberships,
    pub(crate) properties: BTreeMap<EntityId, Value>,
}
impl std::fmt::Debug for EntityView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EntityView").field("identity", &self.identity).field("components", &self.components).finish_non_exhaustive()
    }
}
impl std::fmt::Debug for Graph<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.inner.read().unwrap();
        f.debug_struct("Graph")
            .field("entities", &state.entities.len())
            .field("entry_point", &state.entry_point.map(|target| EntityIdentity { target }))
            .field("signatures", &state.signatures.len())
            .field("complete", &state.completion.is_some())
            .finish_non_exhaustive()
    }
}

impl EntityView {
    pub fn identity(&self) -> EntityIdentity { self.identity }
    pub fn entity_id(&self) -> Option<EntityId> { self.identity.entity_id() }

    /// Read one component or a tuple of components from this entity.
    pub fn get<C: ComponentSet<Tuple: ComponentTuple>>(&self) -> Result<C, Error> { component::read::<C::Tuple>(self).map(C::from_tuple) }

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
        Ok(self.components.contains_key(&self.bindings.component_id(C::descriptor())?))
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
    fn add(&mut self, components: Vec<ComponentData>) {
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
impl<'source> Graph<'source> {
    /// The ID from the stream's first record, if present.
    pub fn stream_id(&self) -> Option<StreamId> {
        match self.inner.read().unwrap().scope {
            SlotScope::Stream(id) => Some(id),
            SlotScope::Local(_) => None,
        }
    }

    /// Return the entry point if it is resident. Use [`crate::Reader::entry_point`] to wait for it.
    pub fn entry_point(&self) -> Result<StreamEntity<ReadAccess<'source>>, Error> {
        let target = self.inner.read().unwrap().entry_point.ok_or(Error::MissingEntity)?;
        self.retain(target)
    }

    /// Return a view of the target without reading more bytes.
    pub fn resolve<T>(&self, reference: &Ref<T>) -> Result<StreamEntity<ReadAccess<'source>>, Error> { self.retain(reference.target()) }

    fn retain(&self, target: RefTarget) -> Result<StreamEntity<ReadAccess<'source>>, Error> {
        let mut inner = self.inner.write().unwrap();
        inner.entity(target)?;
        inner.retain(target);
        Ok(StreamEntity::untyped(self.clone(), target))
    }

    /// List the current residents in arrival order. These views stay live
    /// and hold their entities until the views or the iterator are dropped.
    pub fn entities(&self) -> impl ExactSizeIterator<Item = StreamEntity<ReadAccess<'source>>> {
        let mut inner = self.inner.write().unwrap();
        let mut items: Vec<_> = inner
            .entities
            .values_mut()
            .map(|item| {
                item.views += 1;
                (item.sequence, StreamEntity::untyped(self.clone(), item.entity.identity.target))
            })
            .collect();
        drop(inner);
        items.sort_unstable_by_key(|(sequence, _)| *sequence);
        items.into_iter().map(|(_, entity)| entity)
    }

    /// Each verified signature covers only the records through its own boundary.
    pub fn signatures(&self) -> Vec<VerifiedSignature> { self.inner.read().unwrap().signatures.clone() }

    pub fn completion(&self) -> Option<Boundary> { self.inner.read().unwrap().completion.clone() }

    /// Require this particular key to have endorsed the complete stream.
    /// Trusting that key and applying request/replay policy remain the caller's job.
    pub fn require_final_signature(&self, signer: &[u8; 32]) -> Result<VerifiedSignature, Error> {
        let inner = self.inner.read().unwrap();
        let final_boundary = inner.completion.as_ref().ok_or(Error::Incomplete)?;
        inner.signatures.iter().find(|s| &s.signer == signer && &s.boundary == final_boundary).cloned().ok_or(Error::MissingFinalSignature)
    }
}

impl GraphInner {
    pub(crate) fn new(scope: SlotScope) -> Self { Self { scope, ..Self::default() } }

    pub(crate) fn available(&self, target: RefTarget) -> Result<bool, Error> {
        self.scope.check(target)?;
        if self.entities.contains_key(&target) {
            Ok(true)
        } else if self.completion.is_some() {
            Err(Error::MissingEntity)
        } else {
            Ok(false)
        }
    }

    pub(crate) fn entity(&self, target: RefTarget) -> Result<&EntityView, Error> { self.entity_handle(target).map(Arc::as_ref) }
    pub(crate) fn entity_handle(&self, target: RefTarget) -> Result<&Arc<EntityView>, Error> {
        self.scope.check(target)?;
        Ok(&self.entities.get(&target).ok_or(Error::MissingEntity)?.entity)
    }

    #[cfg(feature = "signals")]
    pub(crate) fn broadcast(&self, target: RefTarget) -> ankurah_signals::broadcast::Broadcast { self.entities[&target].signal.broadcast() }

    pub(crate) fn observe(&mut self) -> usize {
        self.observers += 1;
        self.observed_from + self.pending.len()
    }

    pub(crate) fn observed(&mut self, next: &mut usize) -> Option<RefTarget> {
        let (target, unread) = self.pending.get_mut(*next - self.observed_from)?;
        let target = *target;
        *next += 1;
        *unread -= 1;
        // All observers read in order, so the last one always retires the front.
        if *unread == 0 {
            debug_assert_eq!(*next, self.observed_from + 1);
            self.pending.pop_front();
            self.observed_from += 1;
        }
        Some(target)
    }

    pub(crate) fn stop_observing(&mut self, mut next: usize) {
        self.observers -= 1;
        while let Some(target) = self.observed(&mut next) {
            self.release(target);
        }
    }

    pub(crate) fn start_draining(&mut self) {
        if self.drainers == 0 {
            let mut backlog: Vec<_> = self.entities.values_mut().filter(|item| !item.taken).collect();
            backlog.sort_unstable_by_key(|item| item.sequence);
            for item in backlog {
                item.views += 1;
                self.draining.push_back(item.entity.identity.target);
            }
        }
        self.drainers += 1;
    }

    pub(crate) fn drain_one(&mut self) -> Option<RefTarget> {
        let target = self.draining.pop_front()?;
        self.take(target);
        Some(target)
    }

    pub(crate) fn stop_draining(&mut self) {
        self.drainers -= 1;
        if self.drainers == 0 {
            while let Some(target) = self.draining.pop_front() {
                self.release(target);
            }
        }
    }

    fn resident(&mut self, target: RefTarget) -> &mut Resident {
        self.entities.get_mut(&target).expect("a view or pending delivery retains its entity")
    }

    pub(crate) fn take(&mut self, target: RefTarget) { self.resident(target).taken = true; }

    pub(crate) fn retain(&mut self, target: RefTarget) { self.resident(target).views += 1; }

    pub(crate) fn release(&mut self, target: RefTarget) {
        let item = self.resident(target);
        item.views -= 1;
        if item.taken && item.views == 0 {
            self.entities.remove(&target);
        }
    }

    #[cfg(test)]
    pub(crate) fn usage(&self) -> (usize, usize) { (self.entities.len(), self.pending.len() + self.draining.len()) }

    pub(crate) fn is_complete(&self) -> bool { self.completion.is_some() }

    pub(crate) fn apply(&mut self, event: Event, changes: &mut Changes) {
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
                    Resident {
                        sequence,
                        taken: false,
                        views: 0,
                        entity: Arc::new(EntityView {
                            bindings: self.bindings.clone(),
                            identity: entity,
                            components: BTreeMap::new(),
                            properties: BTreeMap::new(),
                        }),
                        signal: EntitySignal::default(),
                    }
                });
                Arc::make_mut(&mut item.entity).add(components);
                item.signal.record(changes);
                if self.observers > 0 {
                    self.pending.push_back((target, self.observers));
                    item.views += self.observers;
                }
                if self.drainers > 0 {
                    self.draining.push_back(target);
                    item.views += 1;
                }
            }
            Event::EntryPoint(entity) => self.entry_point = Some(entity.target),
            Event::Signature(signature) => self.signatures.push(signature),
            Event::Complete(boundary) => self.completion = Some(boundary),
        }
    }
}
