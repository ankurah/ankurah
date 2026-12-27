use super::{state::EntityState, Entity, EntityAndContext, EntityMutable};
use crate::{
    component::{Model, MutableBorrow, View, Views},
    context::Context,
    error::RetrievalError,
    property::{PropertyAccessError, PropertyError},
    schema::{
        catalog::{SysModelRow, SysModelRowView, SysPropertyRow, SysPropertyRowView},
        system_model_label, ComponentStructDescriptor,
    },
    transaction::Transaction,
    value::Value,
};
use ankurah_core_types::{Ref, ViewRef};
use ankurah_proto::{ComponentId, EntityId, PropertyId};
use ankurah_signals::{
    signal::{Listener, ListenerGuard},
    CurrentObserver, Signal, Subscribe, SubscriptionGuard,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// All the fields of an entity, read through the context that fetched it.
/// Use [`Self::cast`] to read a component, or [`View::entity`] to access the raw handle.
#[derive(Clone, Debug, PartialEq)]
pub struct EntityView(EntityAndContext);

/// An owned copy of an entity's memberships and recorded values, keyed by stable IDs.
/// A property shared by several components appears once.
#[derive(Debug, Clone, PartialEq)]
pub struct EntitySnapshot {
    pub memberships: BTreeSet<ComponentId>,
    pub properties: BTreeMap<PropertyId, Option<Value>>,
}

impl Model for EntitySnapshot {
    type Mutable = EntityMutable;
    fn component() -> Option<&'static ComponentStructDescriptor> { None }
}

/// A property value captured at the time of the read, with its live definition if available.
#[derive(Debug, Clone, PartialEq)]
pub struct EntityProperty {
    pub id: PropertyId,
    /// Absent for built-ins and for definitions the local catalog has not received.
    pub definition: Option<SysPropertyRowView>,
    pub value: Option<Value>,
}

impl EntityProperty {
    /// Read the current name. A registered property needs a loaded definition.
    pub fn name(&self) -> Result<String, PropertyAccessError> {
        match self.id {
            PropertyId::EntityId(_) => self.definition.as_ref().ok_or(PropertyError::Missing)?.name(),
            _ => Ok(self.id.to_string()),
        }
    }

    // TODO(partial replication): A visible entity's component or property definition may
    // be absent on this node and its selected peer. Revisit which context and peers to
    // ask for both kinds of definition, and how to report incomplete declarations.
    /// Load a missing definition by ID. Built-in properties have no catalog row.
    pub async fn load_definition(&mut self, context: &Context) -> Result<Option<&SysPropertyRowView>, RetrievalError> {
        if let (None, PropertyId::EntityId(id)) = (&self.definition, self.id) {
            self.definition = Some(context.get::<SysPropertyRow>(id).await?);
        }
        Ok(self.definition.as_ref())
    }
}

/// One of an entity's components and the properties it declares.
#[derive(Debug, Clone, PartialEq)]
pub struct ComponentProperties {
    pub id: ComponentId,
    /// Absent for system components and for definitions the local catalog has not received.
    pub definition: Option<SysModelRowView>,
    pub properties: Vec<EntityProperty>,
}

impl ComponentProperties {
    /// Read the component's display name. System components use their label.
    pub fn name(&self) -> Result<String, PropertyAccessError> {
        match self.id {
            ComponentId::System(_) => self.label(),
            ComponentId::EntityId(_) => self.definition.as_ref().ok_or(PropertyError::Missing)?.name(),
        }
    }

    /// Read the component's source-level label.
    pub fn label(&self) -> Result<String, PropertyAccessError> {
        match self.id {
            ComponentId::System(system) => Ok(system_model_label(system).into()),
            ComponentId::EntityId(_) => self.definition.as_ref().ok_or(PropertyError::Missing)?.label(),
        }
    }

    /// Load a missing component definition by ID. System components have no catalog row.
    /// This leaves the list of locally known property declarations unchanged.
    pub async fn load_definition(&mut self, context: &Context) -> Result<Option<&SysModelRowView>, RetrievalError> {
        if let (None, ComponentId::EntityId(id)) = (&self.definition, self.id) {
            self.definition = Some(context.get::<SysModelRow>(id).await?);
        }
        Ok(self.definition.as_ref())
    }
}

impl View for EntityView {
    type Model = EntitySnapshot;
    type Mutable = EntityMutable;

    fn entity(&self) -> &Entity { &self.0 }

    fn from_entity(entity: EntityAndContext) -> Result<Self, RetrievalError> {
        if !entity.is_alive() {
            return Err(PropertyAccessError::TransactionClosed.into());
        }
        Ok(Self(entity))
    }

    fn to_model(&self) -> Result<EntitySnapshot, PropertyAccessError> {
        self.track();
        let (memberships, properties) = self.with_state(EntityState::snapshot)?;
        Ok(EntitySnapshot { memberships, properties })
    }
}

impl std::ops::Deref for EntityView {
    type Target = Entity;
    fn deref(&self) -> &Self::Target { self.entity() }
}

impl EntityView {
    fn context(&self) -> &Context { &self.0.context }

    pub fn id(&self) -> EntityId { self.entity().id() }

    /// Follow this entity's history through the view's context.
    pub fn history(&self) -> super::EntityHistoryView { self.0.history() }

    pub fn track(&self) { CurrentObserver::track(self); }

    pub fn memberships(&self) -> BTreeSet<ComponentId> {
        self.track();
        self.entity().memberships()
    }

    pub fn has_membership(&self, component: &ComponentId) -> bool {
        self.track();
        self.entity().has_membership(component)
    }

    /// Read all recorded fields without a catalog lookup.
    pub fn values(&self) -> Result<Vec<(PropertyId, Option<Value>)>, PropertyAccessError> {
        self.track();
        self.entity().values()
    }

    pub fn property_value(&self, property: &PropertyId) -> Result<Option<Value>, PropertyAccessError> {
        self.track();
        self.entity().property_value(property)
    }

    /// All recorded properties in unspecified order, even when their definitions are missing.
    /// Only local catalog rows are used. See [`EntityProperty::load_definition`].
    pub fn properties(&self) -> Result<Vec<EntityProperty>, RetrievalError> {
        let values = self.values()?;
        let node = self.context().0.node()?;
        Ok(values
            .into_iter()
            .map(|(id, value)| {
                let definition = node.catalog().local_property_view(id, self.context());
                EntityProperty { id, definition, value }
            })
            .collect())
    }

    /// Every component, with the property declarations known to the local catalog.
    /// Groups may be incomplete or empty. Use [`Self::properties`] for all recorded values.
    /// Shared properties appear under each declaring component. Both orders are unspecified.
    pub fn properties_by_component(&self) -> Result<Vec<ComponentProperties>, RetrievalError> {
        self.track();
        let (memberships, values) = self.with_state(EntityState::snapshot::<HashMap<_, _>>)?;
        let node = self.context().0.node()?;
        let catalog = node.catalog();
        Ok(memberships
            .into_iter()
            .map(|id| {
                let definition = catalog.local_component_view(id, self.context());
                let properties = catalog
                    .local_property_ids(id)
                    .into_iter()
                    .map(|id| {
                        let definition = catalog.local_property_view(id, self.context());
                        EntityProperty { id, definition, value: values.get(&id).cloned().flatten() }
                    })
                    .collect();
                ComponentProperties { id, definition, properties }
            })
            .collect())
    }

    /// Get a [`ViewRef`] for a reference property.
    /// Returns `None` if the property is unset and an error if it holds a non-reference value.
    ///
    /// ```
    /// # use ankurah_core::{entity::EntityView, property::PropertyId};
    /// # async fn example(album: &EntityView, artist_property: PropertyId) -> anyhow::Result<()> {
    /// if let Some(artist_ref) = album.reference(&artist_property)? {
    ///     let artist_id = artist_ref.id()?; // get the id of the referenced entity (synchronous)
    ///     let artist = artist_ref.await?;   // Load the artist's EntityView
    ///     assert_eq!(artist.id(), artist_id);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn reference(&self, property: &PropertyId) -> Result<Option<ViewRef<Entity, Context>>, PropertyAccessError> {
        let Some(value) = self.property_value(property)? else { return Ok(None) };
        let target = value.ref_target().ok_or_else(|| PropertyError::InvalidVariant { given: value, ty: "Ref".into() })?;
        Ok(Some(ViewRef::new(Ref::from_target(target), self.context().clone())))
    }

    pub fn cast<V: Views>(&self) -> Result<V, RetrievalError> { V::views_of(self.0.clone()) }

    pub fn edit<'trx>(&self, trx: &'trx Transaction) -> Result<MutableBorrow<'trx, EntityMutable>, RetrievalError> {
        trx.edit::<EntitySnapshot>(self)
    }
}

impl Signal for EntityView {
    fn listen(&self, listener: Listener) -> ListenerGuard { self.broadcast().reference().listen(listener).into() }
    fn broadcast_id(&self) -> ankurah_signals::broadcast::BroadcastId { self.broadcast().id() }
}

impl Subscribe<Self> for EntityView {
    fn subscribe<F>(&self, listener: F) -> SubscriptionGuard
    where F: ankurah_signals::subscribe::IntoSubscribeListener<Self> {
        crate::component::view_subscribe(self, listener)
    }
}
