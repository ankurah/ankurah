use crate::{component, Bindings, ComponentTuple, EntityAccess, EntityView, Error, Graph, Insert, StreamEntity};
use ankurah_core_types::{
    BaseComponent, ComponentSet, EntityId, Property, Ref, RefResolver, RefTarget, StructProperty, SyncRefResolver, ViewRef,
};
use futures::future::{BoxFuture, Either};
use std::{
    future::{ready, Ready},
    sync::{Arc, RwLock, Weak},
};

/// A component with a generated stream view.
pub trait StreamComponent<'source>: BaseComponent + 'source {
    type View;
    #[doc(hidden)]
    fn view_in(graph: &Graph<'source>, reference: Ref<Self>) -> Result<Self::View, Error>;
}

impl<'source, C: StreamComponent<'source>> SyncRefResolver<C> for Graph<'source> {
    fn resolve_ref_sync(&self, reference: Ref<C>) -> Self::Output { C::view_in(self, reference) }
}

impl<'source, C: StreamComponent<'source>> RefResolver<C> for Graph<'source> {
    type Output = Result<C::View, Error>;
    type Future = Either<Ready<Self::Output>, BoxFuture<'source, Self::Output>>;
    fn resolve_ref(&self, reference: Ref<C>) -> Self::Future {
        let result = self.resolve_ref_sync(reference);
        if matches!(result, Err(Error::MissingEntity)) {
            if let Some(driver) = self.driver.as_ref().and_then(Weak::upgrade) {
                let graph = self.clone();
                return Either::Right(Box::pin(async move {
                    loop {
                        driver.wait_for_target(reference.target()).await?;
                        // Another task may have drained the target between waking
                        // and pinning it. Wait for the next write in that case.
                        match graph.resolve_ref_sync(reference) {
                            Err(Error::MissingEntity) => continue,
                            result => return result,
                        }
                    }
                }));
            }
        }
        Either::Left(ready(result))
    }
}

/// Read an entity from a complete graph, an entity iterator, or a typed stream view.
pub trait ReadEntity {
    /// Inspect a consistent set of values, even if the reader advances during the callback.
    fn with_entity<T>(&self, read: impl FnOnce(&EntityView) -> T) -> T;
}
impl ReadEntity for EntityView {
    fn with_entity<T>(&self, read: impl FnOnce(&EntityView) -> T) -> T { read(self) }
}
impl ReadEntity for StreamEntity<ReadAccess<'_>> {
    fn with_entity<T>(&self, read: impl FnOnce(&EntityView) -> T) -> T { self.read(read) }
}
impl<'a, V: std::ops::Deref<Target = StreamEntity<ReadAccess<'a>>>> ReadEntity for V {
    fn with_entity<T>(&self, read: impl FnOnce(&EntityView) -> T) -> T { self.deref().read(read) }
}

/// Read access to a live entity in a reader's graph.
#[derive(Clone)]
pub struct ReadAccess<'source> {
    graph: Graph<'source>,
    component: Option<EntityId>,
}

impl EntityAccess for ReadAccess<'_> {
    fn retain(&self, target: RefTarget) { self.graph.inner.write().unwrap().retain(target); }
    fn release(&self, target: RefTarget) { self.graph.inner.write().unwrap().release(target); }
}

impl<'source> StreamEntity<ReadAccess<'source>> {
    // The caller already reserved a view in the graph.
    pub(crate) fn untyped(graph: Graph<'source>, target: RefTarget) -> Self {
        Self { target, access: ReadAccess { graph, component: None } }
    }

    /// Release this entity when its last live view or pending delivery drops.
    pub fn take(self) -> Self {
        self.access.graph.inner.write().unwrap().take(self.target);
        self
    }

    #[doc(hidden)]
    pub fn new<C: BaseComponent>(graph: Graph<'source>, target: RefTarget) -> Result<Self, Error> {
        let descriptor = C::descriptor();
        // Validate and pin under one lock so a concurrent drop cannot evict the target.
        let component = {
            let mut state = graph.inner.write().unwrap();
            let component = state.bindings.component_id(descriptor)?;
            let entity = state.entity(target)?;
            component::check_required(&entity.components, &[component])?;
            if !entity.components.contains_key(&component) {
                return Err(Error::MissingComponent(component));
            }
            state.retain(target);
            component
        };
        Ok(Self { target, access: ReadAccess { graph, component: Some(component) } })
    }

    /// Track this entity as a dependency of the current observer.
    #[cfg(feature = "signals")]
    pub fn track(&self) { ankurah_signals::CurrentObserver::track(self); }

    fn read<T>(&self, read: impl FnOnce(&EntityView) -> T) -> T {
        #[cfg(feature = "signals")]
        self.track();
        self.read_untracked(read)
    }

    fn read_untracked<T>(&self, read: impl FnOnce(&EntityView) -> T) -> T {
        // Release the lock before invoking user code. A concurrent write
        // copies this entity only if a read is still using its values.
        let entity = self.access.graph.inner.read().unwrap().entity_handle(self.target).expect("a view retains its entity").clone();
        read(&entity)
    }

    pub(crate) fn belongs_to(&self, graph: &Arc<RwLock<crate::graph::GraphInner>>) -> bool { Arc::ptr_eq(&self.access.graph.inner, graph) }

    // Read the ID, fields and their bindings together, even if the reader is advancing.
    #[doc(hidden)]
    pub fn to_insert<C: BaseComponent>(&self) -> Result<Insert<(C,)>, Error> {
        self.read(|entity| {
            let components = entity.get::<(C,)>()?;
            let descriptor = C::descriptor();
            let mut bindings = Bindings::default();
            bindings.bind_component(descriptor, entity.bindings.component_id(descriptor)?)?;
            for property in descriptor.properties {
                bindings.bind_property(property, entity.bindings.property_id(property)?)?;
            }
            Ok(Insert { id: entity.entity_id(), components, bindings: Some(bindings) })
        })
    }

    pub fn graph(&self) -> &Graph<'source> { &self.access.graph }

    /// Check whether this entity has component `C` yet.
    pub fn has<C: BaseComponent>(&self) -> Result<bool, Error> { self.read(EntityView::has::<C>) }

    /// View another component on this same entity.
    pub fn cast<C: StreamComponent<'source>>(&self) -> Result<C::View, Error> {
        #[cfg(feature = "signals")]
        self.track();
        C::view_in(self.graph(), self.r())
    }

    /// Read the current values of one component or a tuple of components.
    pub fn get<C: ComponentSet<Tuple: ComponentTuple>>(&self) -> Result<C, Error> { self.read(EntityView::get::<C>) }

    /// Return `None` if the component is absent. Other read errors still propagate.
    pub fn get_opt<C: BaseComponent>(&self) -> Result<Option<C>, Error> { self.read(EntityView::get_opt::<C>) }

    /// Read one declared property.
    pub fn value<T: Property>(&self, property: &StructProperty) -> Result<T, Error> {
        self.read(|entity| {
            // A required component may have arrived since this view was obtained.
            component::check_required(&entity.components, self.access.component.as_slice())?;
            component::read_property(entity, property)
        })
    }

    /// Read a reference property. Await it to view its target in this stream.
    pub fn reference<C: StreamComponent<'source>>(&self, property: &StructProperty) -> Result<ViewRef<C, Graph<'source>>, Error> {
        Ok(ViewRef::new(self.value(property)?, self.access.graph.clone()))
    }

    pub fn optional_reference<C: StreamComponent<'source>>(
        &self,
        property: &StructProperty,
    ) -> Result<Option<ViewRef<C, Graph<'source>>>, Error> {
        Ok(self.value::<Option<Ref<C>>>(property)?.map(|reference| ViewRef::new(reference, self.access.graph.clone())))
    }
}

#[cfg(feature = "signals")]
impl StreamEntity<ReadAccess<'_>> {
    fn broadcast(&self) -> ankurah_signals::broadcast::Broadcast { self.access.graph.inner.read().unwrap().broadcast(self.target) }
}

#[cfg(feature = "signals")]
impl ankurah_signals::Signal for StreamEntity<ReadAccess<'_>> {
    fn listen(&self, listener: ankurah_signals::signal::Listener) -> ankurah_signals::signal::ListenerGuard {
        self.broadcast().reference().listen(listener).into()
    }

    fn broadcast_id(&self) -> ankurah_signals::BroadcastId { self.broadcast().id() }
}
