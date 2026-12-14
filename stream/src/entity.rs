use ankurah_core_types::{EntityId, Ref, RefTarget};

/// An included entity's identity. Anonymous slots are scoped to the stream
/// ID when present, or to the individual reader or writer otherwise.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct EntityIdentity {
    pub(crate) target: RefTarget,
}
impl std::fmt::Debug for EntityIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.entity_id() {
            Some(id) => f.debug_tuple("Entity").field(&id).finish(),
            None => f.write_str("AnonymousEntity"),
        }
    }
}
impl EntityIdentity {
    pub fn entity_id(&self) -> Option<EntityId> { self.target.id().ok() }
    pub fn reference<T>(&self) -> Ref<T> { Ref::from_target(self.target) }
}
impl<T> From<&EntityIdentity> for Ref<T> {
    fn from(entity: &EntityIdentity) -> Self { entity.reference() }
}

/// An untyped entity in a stream. Both readers and writers expose the same
/// identity and references. The handle's access determines which operations
/// are available. Typed views wrap a reader's handle.
pub struct StreamEntity<A: EntityAccess> {
    pub(crate) target: RefTarget,
    pub(crate) access: A,
}

/// Access held by a `StreamEntity`. A reader pins a resident entity for each
/// live handle. A writer only needs access to the output.
pub trait EntityAccess: Clone {
    #[doc(hidden)]
    fn retain(&self, _target: RefTarget) {}
    #[doc(hidden)]
    fn release(&self, _target: RefTarget) {}
}

impl<A: EntityAccess> StreamEntity<A> {
    pub fn identity(&self) -> EntityIdentity { EntityIdentity { target: self.target } }
    pub fn entity_id(&self) -> Option<EntityId> { self.identity().entity_id() }

    /// Get a typed reference without keeping this handle alive.
    pub fn r<C>(&self) -> Ref<C> { self.identity().reference() }
}

impl<A: EntityAccess, C> From<&StreamEntity<A>> for Ref<C> {
    fn from(entity: &StreamEntity<A>) -> Self { entity.r() }
}

impl<A: EntityAccess> Clone for StreamEntity<A> {
    fn clone(&self) -> Self {
        self.access.retain(self.target);
        Self { access: self.access.clone(), target: self.target }
    }
}

impl<A: EntityAccess> Drop for StreamEntity<A> {
    fn drop(&mut self) { self.access.release(self.target); }
}

impl<A: EntityAccess> std::fmt::Debug for StreamEntity<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamEntity").field("identity", &self.identity()).finish_non_exhaustive()
    }
}
