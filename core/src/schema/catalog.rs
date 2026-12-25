#[cfg(test)]
mod by_id_tests;
mod model;
pub(crate) mod register;
pub mod resolver;
pub use model::*;
use resolver::ModelResolutionError;

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use ankql::ast::{Parsed, Predicate, Resolved, Selection};
use ankurah_proto::{self as proto, ComponentId, EntityId, PropertyId};
use ankurah_signals::{
    signal::{Calculated, Get, Map, Mut, With},
    Subscribe, SubscriptionGuard, Wait,
};
use futures::FutureExt;

use crate::{
    component::{Component, View},
    context::Context,
    error::{CatalogStartError, MutationError, NodeDropped, RetrievalError},
    livequery::{EntityLiveQuery, LiveQuery},
    node::{CachePolicy, QueryArgs, WeakNode},
    policy::PolicyAgent,
    resultset::{member_view, EntityResultSet},
    schema::NodeEpoch,
    session::SessionSet,
    storage::StorageEngine,
    value::ValueType,
    BaseComponent,
};

const CACHED_TRUE: QueryArgs<Parsed> =
    QueryArgs { selection: Selection { predicate: Predicate::True, order_by: None, limit: None }, cache_policy: CachePolicy::Local };

#[derive(Clone, Copy)]
enum NameSlot {
    Unique(EntityId),
    Ambiguous(EntityId, EntityId),
}

/// Local projection failures, excluding transient peer errors that leave cached rows usable.
fn local_read_failure(error: &RetrievalError) -> bool {
    match error {
        RetrievalError::StorageError(_)
        | RetrievalError::DeserializationError(_)
        | RetrievalError::DecodeError(_)
        | RetrievalError::InvalidState(_)
        | RetrievalError::FailedUpdate(_)
        | RetrievalError::StateError(_)
        | RetrievalError::PropertyAccessError(_)
        | RetrievalError::EventNotFound(_) => true,
        RetrievalError::Anyhow(error) => error.downcast_ref::<RetrievalError>().is_some_and(local_read_failure),
        _ => false,
    }
}

/// The catalog queries already index resident entities by ID. Keep their result sets
/// available without forcing a rebuild of the decoded name index.
struct CatalogEntities {
    models: EntityResultSet,
    properties: EntityResultSet,
}

struct CatalogIndex {
    models_by_label: HashMap<String, (EntityId, SysModelRow)>,
    models_by_id: HashMap<EntityId, SysModelRow>,
    properties: HashMap<EntityId, Arc<SysPropertyRow>>,
    memberships: HashMap<EntityId, HashMap<EntityId, (EntityId, SysModelPropertyRow)>>,
    names: HashMap<EntityId, HashMap<String, NameSlot>>,
}

pub struct CatalogManager {
    entities: OnceLock<CatalogEntities>,
    index: OnceLock<Calculated<CatalogIndex>>,
    ready: Mut<bool>,
    /// Hold declaration lookup through commit so concurrent registrations reuse identities
    /// rather than both seeing a missing declaration and allocating different IDs.
    pub(crate) allocator: tokio::sync::Mutex<()>,
}

impl Default for CatalogManager {
    fn default() -> Self {
        Self { entities: OnceLock::new(), index: OnceLock::new(), ready: Mut::new(false), allocator: tokio::sync::Mutex::new(()) }
    }
}

fn rows<R: View<Model: Component> + Clone + 'static>(query: &LiveQuery<R>) -> Vec<(EntityId, R::Model)> {
    // Resultset changes precede readiness; the query notification may follow it.
    ankurah_signals::CurrentObserver::track(&query.resultset());
    if let Some(error) = query.error().get().filter(|error| !query.resultset().is_loaded() || local_read_failure(error)) {
        tracing::warn!("cannot read {} catalog rows: {error}", R::Model::descriptor().label);
        return Vec::new();
    }
    query
        .get()
        .into_iter()
        .filter_map(|row| match row.to_model() {
            Ok(model) => Some((row.id(), model)),
            Err(error) => {
                tracing::warn!("skipping unreadable {} row {}: {error}", R::Model::descriptor().label, row.id());
                None
            }
        })
        .collect()
}

impl CatalogManager {
    /// Initial catalog loading, independent of policy startup.
    pub(crate) fn is_ready(&self) -> bool { self.ready.value() }

    /// Wait without retaining catalog queries or their storage handles.
    pub(crate) fn wait_ready(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let ready = self.ready.read();
        async move { ready.wait_value(true).await }
    }

    /// Observe catalog changes without copying catalog rows into the notification.
    pub fn subscribe_changes(&self, listener: impl Fn() + Send + Sync + 'static) -> Option<SubscriptionGuard> {
        let changes = Map::new(self.index.get()?.clone(), |_: &CatalogIndex| ());
        Some(changes.subscribe(move |()| listener()))
    }

    /// Give catalog delivery one second before storage falls back to an ID-derived name.
    async fn wait_for_label(&self, find: impl Fn(&CatalogIndex) -> Option<String> + Send + Sync + 'static) -> Option<String> {
        let index = self.index.get()?;
        if let Some(label) = index.peek_with(&find) {
            return Some(label);
        }
        let label = index.wait_for(find).fuse();
        let timeout = futures_timer::Delay::new(std::time::Duration::from_secs(1)).fuse();
        futures::pin_mut!(label, timeout);
        futures::select_biased! {
            label = label => Some(label),
            _ = timeout => None,
        }
    }

    /// Resolve the complete declaration, registering locally or through a durable peer when needed.
    /// Registration authority is checked only when local resolution cannot satisfy the declaration.
    pub(crate) async fn resolve_or_register<SE, PA, R>(
        &self,
        node: &crate::node::Node<SE, PA>,
        registrant: &mut R,
        auth: register::RegistrationAuth<PA::ContextData>,
    ) -> Result<(), crate::schema::registration::RegistrationError>
    where
        SE: crate::storage::StorageEngine + Send + Sync + 'static,
        PA: crate::policy::PolicyAgent + Send + Sync + 'static,
        R: register::Registrant,
    {
        register::resolve_or_register(self, node, registrant, auth).await
    }

    /// Populate the registrant using only the local catalog; never register it.
    /// Returns [`RetrievalError::UnboundDeclaration`] when the complete declaration
    /// cannot be bound and catalog synchronization or registration is needed.
    pub(crate) fn resolve_local<R: register::Registrant>(
        &self,
        registrant: &mut R,
    ) -> Result<(), crate::schema::registration::RegistrationError> {
        register::resolve_local(self, registrant)
    }

    pub fn resolve_selection(&self, model: &ComponentId, selection: Selection<Parsed>) -> Result<Selection<Resolved>, RetrievalError> {
        if let ComponentId::EntityId(id) = model {
            self.model_by_id(id)?.ok_or(RetrievalError::ModelNotFound(*model))?;
        }
        resolver::resolve_selection(model, self, selection).map_err(Into::into)
    }

    /// Initialize the index and wait for all three catalog queries' durable answers.
    pub(crate) async fn start<SE, PA>(&self, node: WeakNode<SE, PA>) -> Result<(), CatalogStartError>
    where
        SE: StorageEngine + Send + Sync + 'static,
        PA: PolicyAgent + Send + Sync + 'static,
    {
        let node = node.upgrade().ok_or(NodeDropped)?;
        let ctx = Context::new_weak(&node, SessionSet::new());
        let models = ctx.query::<SysModelRow>(CACHED_TRUE)?;
        let properties = ctx.query::<SysPropertyRow>(CACHED_TRUE)?;
        let memberships = ctx.query::<SysModelPropertyRow>(CACHED_TRUE)?;
        let entities = CatalogEntities { models: EntityLiveQuery::resultset(&models), properties: EntityLiveQuery::resultset(&properties) };
        self.entities.set(entities).map_err(|_| RetrievalError::Other("catalog already initialized".into()))?;
        let ready = futures::future::try_join_all([
            models.wait_durable_answered().boxed(),
            properties.wait_durable_answered().boxed(),
            memberships.wait_durable_answered().boxed(),
        ]);
        let index = {
            let models = models.clone();
            let memberships = memberships.clone();
            let properties = properties.clone();
            Calculated::new(move || {
                let mut models_by_label = HashMap::new();
                let mut models_by_id = HashMap::new();
                for (id, model) in rows(&models) {
                    models_by_label.entry(model.label.clone()).or_insert((id, model.clone()));
                    models_by_id.entry(id).or_insert(model);
                }

                let properties: HashMap<_, _> = rows(&properties).into_iter().map(|(id, row)| (id, Arc::new(row))).collect();
                let mut by_component = HashMap::new();
                for (id, row) in rows(&memberships) {
                    by_component.entry(row.model).or_insert_with(HashMap::new).insert(row.property, (id, row));
                }
                let mut names: HashMap<EntityId, HashMap<String, NameSlot>> = HashMap::new();
                for (_, row) in by_component.values().flat_map(HashMap::values) {
                    let Some(property) = properties.get(&row.property) else { continue };
                    match names.entry(row.model).or_default().entry(property.name.clone()) {
                        std::collections::hash_map::Entry::Vacant(slot) => {
                            slot.insert(NameSlot::Unique(row.property));
                        }
                        std::collections::hash_map::Entry::Occupied(mut slot) => {
                            if let NameSlot::Unique(first) = *slot.get() {
                                if first != row.property {
                                    slot.insert(NameSlot::Ambiguous(first, row.property));
                                }
                            }
                        }
                    }
                }
                CatalogIndex { models_by_label, models_by_id, properties, memberships: by_component, names }
            })
        };

        self.index.set(index).map_err(|_| RetrievalError::Other("catalog already initialized".into()))?;
        drop(node);
        ready.await?;
        self.ready.set(true);
        Ok(())
    }

    /// Bind a resident property row to the caller's context without fetching it.
    pub(crate) fn local_property_view(&self, id: PropertyId, context: &Context) -> Option<SysPropertyRowView> {
        let PropertyId::EntityId(id) = id else { return None };
        Some(member_view(self.entities.get()?.properties.by_id(&id)?, context))
    }

    /// Bind a resident component row to the caller's context without fetching it.
    pub(crate) fn local_component_view(&self, id: ComponentId, context: &Context) -> Option<SysModelRowView> {
        let ComponentId::EntityId(id) = id else { return None };
        Some(member_view(self.entities.get()?.models.by_id(&id)?, context))
    }

    /// Declarations may arrive before either of the rows they link.
    pub(crate) fn local_property_ids(&self, component: ComponentId) -> Vec<PropertyId> {
        match component {
            ComponentId::System(system) => {
                let schema = match system {
                    proto::SystemComponent::Model => SysModelRow::descriptor(),
                    proto::SystemComponent::Property => SysPropertyRow::descriptor(),
                    proto::SystemComponent::ModelProperty => SysModelPropertyRow::descriptor(),
                };
                schema.properties.iter().map(|field| field.resolved.get(NodeEpoch::BOOTSTRAP).expect("pinned system property")).collect()
            }
            ComponentId::EntityId(id) => self.index.get().map_or_else(Vec::new, |index| {
                index.with(|index| {
                    index.memberships.get(&id).into_iter().flat_map(HashMap::keys).copied().map(PropertyId::EntityId).collect()
                })
            }),
        }
    }

    pub fn property_id(&self, model: &proto::ComponentId, name: &str) -> Result<Option<PropertyId>, RetrievalError> {
        self.try_resolve(model, name)
    }

    pub(crate) fn try_resolve(&self, model: &proto::ComponentId, name: &str) -> Result<Option<PropertyId>, RetrievalError> {
        let model = match model {
            proto::ComponentId::EntityId(model) => model,
            proto::ComponentId::System(system) => {
                return Ok(super::resolver::resolve_system_property(*system, name).map(PropertyId::System));
            }
        };
        let Some(index) = self.index.get() else { return Ok(None) };
        index.peek_with(|index| match index.names.get(model).and_then(|names| names.get(name)) {
            None => Ok(None),
            Some(NameSlot::Unique(id)) => Ok(Some(PropertyId::EntityId(*id))),
            Some(NameSlot::Ambiguous(first, second)) => Err(RetrievalError::Other(format!(
                "property '{name}' in model {model} is ambiguous across durable identities {first} and {second}"
            ))),
        })
    }

    pub fn registered_value_type(&self, model: &proto::ComponentId, property: &PropertyId) -> Result<ValueType, ModelResolutionError> {
        let lookup_failed =
            |message: &str| ModelResolutionError::ValueTypeLookup { model: *model, property: *property, message: message.into() };
        match property {
            PropertyId::Id => Ok(ValueType::Ref),
            PropertyId::System(system) => Ok(resolver::system_property_value_type(*system)),
            PropertyId::EntityId(id) => self
                .with_property_by_id(id, |row| resolver::recorded_value_type(row, model, property))?
                .ok_or_else(|| lookup_failed("no catalog definition"))?,
        }
    }

    fn with_property_by_id<R>(&self, id: &EntityId, f: impl FnOnce(&SysPropertyRow) -> R) -> Result<Option<R>, RetrievalError> {
        let Some(index) = self.index.get() else { return Ok(None) };
        Ok(index.peek_with(|index| index.properties.get(id).map(|row| f(row))))
    }

    /// Resolve the definition and all declarations from one local catalog snapshot.
    /// Release the index before running a backend's factory.
    pub(crate) fn editable_property<'a>(
        &self,
        property: PropertyId,
        components: impl IntoIterator<Item = &'a ComponentId>,
    ) -> Result<(Arc<SysPropertyRow>, bool), MutationError> {
        let PropertyId::EntityId(id) = property else { return Err(MutationError::UndeclaredProperty(property)) };
        let index = self.index.get().ok_or(MutationError::NodeNotReady)?;
        index.peek_with(|index| {
            let mut declared = false;
            let mut optional = self.is_ready();
            for component in components {
                let ComponentId::EntityId(model) = component else { continue };
                let Some(fields) = index.memberships.get(model) else {
                    // A component whose declarations haven't arrived may require this property.
                    optional = false;
                    continue;
                };
                if let Some((_, declaration)) = fields.get(&id) {
                    declared = true;
                    optional &= declaration.optional;
                }
            }
            if !declared {
                return Err(MutationError::UndeclaredProperty(property));
            }
            let definition = index.properties.get(&id).ok_or(MutationError::MissingPropertyDefinition(property))?;
            Ok((definition.clone(), optional))
        })
    }

    pub fn property_by_id(&self, id: &EntityId) -> Result<Option<SysPropertyRow>, RetrievalError> {
        self.with_property_by_id(id, Clone::clone)
    }

    pub fn property_by_name(&self, model: &EntityId, name: &str) -> Result<Option<(EntityId, SysPropertyRow)>, RetrievalError> {
        let Some(PropertyId::EntityId(id)) = self.try_resolve(&proto::ComponentId::EntityId(*model), name)? else { return Ok(None) };
        Ok(self.property_by_id(&id)?.map(|row| (id, row)))
    }

    pub fn model_by_label(&self, label: &str) -> Result<Option<(EntityId, SysModelRow)>, RetrievalError> {
        let Some(index) = self.index.get() else { return Ok(None) };
        Ok(index.peek_with(|index| index.models_by_label.get(label).cloned()))
    }

    /// Registered model identities and labels, including models that share a label.
    pub fn model_labels(&self) -> Vec<(ComponentId, String)> {
        self.index.get().map_or_else(Vec::new, |index| {
            index.peek_with(|index| index.models_by_id.iter().map(|(id, row)| (ComponentId::EntityId(*id), row.label.clone())).collect())
        })
    }

    pub fn model_by_id(&self, id: &EntityId) -> Result<Option<SysModelRow>, RetrievalError> {
        let Some(index) = self.index.get() else { return Ok(None) };
        Ok(index.peek_with(|index| index.models_by_id.get(id).cloned()))
    }

    pub fn membership(&self, model: &EntityId, property: &EntityId) -> Result<Option<(EntityId, SysModelPropertyRow)>, RetrievalError> {
        let Some(index) = self.index.get() else { return Ok(None) };
        Ok(index.peek_with(|index| index.memberships.get(model)?.get(property).cloned()))
    }

    pub fn membership_by_id(&self, id: &EntityId) -> Result<Option<SysModelPropertyRow>, RetrievalError> {
        let Some(index) = self.index.get() else { return Ok(None) };
        Ok(index.peek_with(|index| {
            index.memberships.values().flat_map(HashMap::values).find(|(entity, _)| entity == id).map(|(_, row)| row.clone())
        }))
    }

    pub fn model_id_for(&self, label: &str) -> Result<Option<proto::ComponentId>, RetrievalError> {
        if let Some(system) = crate::schema::system_model_id(label) {
            return Ok(Some(system));
        }
        let Some(index) = self.index.get() else { return Ok(None) };
        Ok(index.peek_with(|index| index.models_by_label.get(label).map(|(id, _)| proto::ComponentId::EntityId(*id))))
    }

    #[cfg(any(test, feature = "test-helpers"))]
    /// Count decoded catalog rows.
    pub fn counts(&self) -> (usize, usize, usize) {
        self.index.get().map_or((0, 0, 0), |index| {
            index.peek_with(|index| (index.models_by_id.len(), index.properties.len(), index.memberships.values().map(HashMap::len).sum()))
        })
    }
}

#[async_trait::async_trait]
impl crate::storage::CatalogResolver for CatalogManager {
    fn property_value_type(&self, property: &PropertyId) -> Option<ValueType> {
        match property {
            PropertyId::Id => Some(ValueType::Ref),
            PropertyId::System(system) => Some(resolver::system_property_value_type(*system)),
            PropertyId::EntityId(id) => {
                self.index.get()?.peek_with(|index| ValueType::from_property_str(&index.properties.get(id)?.value_type))
            }
        }
    }

    async fn get_model_label(&self, model: &ComponentId) -> Option<String> {
        match *model {
            ComponentId::System(system) => Some(super::system_model_label(system).into()),
            ComponentId::EntityId(id) => self.wait_for_label(move |index| index.models_by_id.get(&id).map(|row| row.name.clone())).await,
        }
    }

    async fn get_property_label(&self, property: &PropertyId) -> Option<String> {
        match *property {
            PropertyId::Id => Some("id".into()),
            PropertyId::System(system) => Some(system.as_str().into()),
            PropertyId::EntityId(id) => self.wait_for_label(move |index| index.properties.get(&id).map(|row| row.name.clone())).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        node::Node,
        policy::{PermissiveAgent, DEFAULT_CONTEXT},
        storage::StorageEngine,
        test_utils::TestStorage,
        BaseComponent,
    };
    use std::{sync::Arc, time::Duration};

    #[derive(ankurah_derive::Component, Debug)]
    #[component(core_path = "crate", no_stream, no_ffi)]
    pub struct PublicationModel {
        pub title: String,
    }

    #[derive(ankurah_derive::Component, Debug)]
    #[component(core_path = "crate", no_stream, no_ffi)]
    pub struct MissingPublicationModel {
        pub title: String,
    }

    #[derive(ankurah_derive::Component, Debug)]
    #[component(core_path = "crate", no_stream, no_ffi, mint = "catalog/tests/album.evpack")]
    struct Album {}

    #[derive(ankurah_derive::Component, Debug)]
    #[component(core_path = "crate", no_stream, no_ffi, label = "example.album")]
    struct LocalAlbum {}

    #[tokio::test]
    async fn registration_reuses_the_id_of_an_import_in_progress() -> anyhow::Result<()> {
        let storage = Arc::new(TestStorage::default());
        let node = Node::new_durable(storage.clone(), PermissiveAgent::new());
        node.wait_ready().await?;
        let context = node.privileged_context();
        let (entered, committing) = tokio::sync::oneshot::channel();
        let (release, resume) = tokio::sync::oneshot::channel();
        *storage.hold_commit.lock().unwrap() = Some((entered, resume));
        let mut import = std::pin::pin!(context.resolve_model_id::<Album>());
        tokio::select! {
            result = &mut import => panic!("import finished before reaching the commit barrier: {result:?}"),
            entered = committing => entered?,
        }
        let mut register = std::pin::pin!(context.resolve_model_id::<LocalAlbum>());
        assert!(futures::poll!(&mut register).is_pending());
        release.send(()).unwrap();
        let (imported, registered) = tokio::try_join!(import, register)?;
        assert_eq!(registered, imported);
        assert_eq!(node.catalog.counts(), (1, 0, 0));
        Ok(())
    }

    #[tokio::test]
    async fn a_local_read_during_ephemeral_import_does_not_hide_the_new_model() -> anyhow::Result<()> {
        let storage = Arc::new(TestStorage::default());
        let node = Node::new(storage.clone(), PermissiveAgent::new());
        let context = node.privileged_context();
        let watching = Context::new(node.clone(), DEFAULT_CONTEXT).query_wait::<SysModelRow>(CACHED_TRUE).await?;
        let (entered, stored) = tokio::sync::oneshot::channel();
        let (release, resume) = tokio::sync::oneshot::channel();
        *storage.hold_after_commit.lock().unwrap() = Some((entered, resume));
        let mut import = std::pin::pin!(context.resolve_model_id::<Album>());
        tokio::select! {
            result = &mut import => panic!("import finished before publication: {result:?}"),
            entered = stored => entered?,
        }
        let selection = Predicate::MemberOf(ComponentId::System(proto::SystemComponent::Model)).into();
        let held = node.fetch_entities_from_local(&selection).await?;
        assert_eq!(held.len(), 1);
        assert!(watching.get().is_empty());
        release.send(()).unwrap();
        let model = import.await?;
        assert_eq!(model, ComponentId::EntityId(held[0].id()));
        assert_eq!(watching.get().len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn mint_installs_while_the_local_catalog_is_loading() -> anyhow::Result<()> {
        let storage = Arc::new(TestStorage::default());
        let (entered, loading) = tokio::sync::oneshot::channel();
        let (release, resume) = tokio::sync::oneshot::channel();
        storage.hold_fetch.lock().unwrap().insert(ComponentId::System(proto::SystemComponent::Model), (entered, resume));
        let node = Node::new_durable(storage, PermissiveAgent::new());
        loading.await?;
        let model = tokio::time::timeout(Duration::from_secs(2), node.privileged_context().resolve_model_id::<Album>()).await??;
        release.send(()).unwrap();
        node.wait_ready().await?;
        assert_eq!(node.catalog.model_id_for(Album::descriptor().label)?, Some(model));
        Ok(())
    }

    #[tokio::test]
    async fn unreadable_catalog_rows_are_skipped() -> anyhow::Result<()> {
        use crate::{component::Mutable, property::backend::LWWBackend};
        use proto::{SystemComponent, SystemProperty};

        for (table, field) in [
            (SystemComponent::Model, SystemProperty::Name),
            (SystemComponent::Model, SystemProperty::Label),
            (SystemComponent::Property, SystemProperty::Backend),
            (SystemComponent::Property, SystemProperty::Name),
            (SystemComponent::ModelProperty, SystemProperty::Optional),
            (SystemComponent::ModelProperty, SystemProperty::Model),
        ] {
            let storage = Arc::new(TestStorage::default());
            let mut node = Node::new_durable(storage.clone(), PermissiveAgent::new());
            node.wait_ready().await?;
            let context = node.context_async(DEFAULT_CONTEXT).await?;
            context.resolve_model_id::<PublicationModel>().await?;
            let healthy = context.resolve_model_id::<MissingPublicationModel>().await?;
            let (model, _) = node.catalog.model_by_label(PublicationModel::descriptor().label)?.unwrap();
            let (property, _) = node.catalog.property_by_name(&model, "title")?.unwrap();
            let (membership, _) = node.catalog.membership(&model, &property)?.unwrap();
            let transaction = node.privileged_context().begin();
            let entity = match table {
                SystemComponent::Model => transaction.get::<SysModelRow>(&model).await?.entity().clone(),
                SystemComponent::Property => transaction.get::<SysPropertyRow>(&property).await?.entity().clone(),
                SystemComponent::ModelProperty => transaction.get::<SysModelPropertyRow>(&membership).await?.entity().clone(),
            };
            entity.get_backend::<LWWBackend>()?.set(PropertyId::System(field), None);
            transaction.commit().await?;
            drop(entity);
            drop(context);

            for restored in [false, true] {
                if restored {
                    node = Node::new_durable(storage.clone(), PermissiveAgent::new());
                }
                tokio::time::timeout(Duration::from_secs(2), node.wait_ready()).await??;
                let missing = match table {
                    SystemComponent::Model => node.catalog.model_by_id(&model)?.is_none(),
                    SystemComponent::Property => node.catalog.property_by_id(&property)?.is_none(),
                    SystemComponent::ModelProperty => node.catalog.membership(&model, &property)?.is_none(),
                };
                assert!(missing, "{table:?}.{field:?}, restored={restored}");
                assert_eq!(node.catalog.model_id_for(MissingPublicationModel::descriptor().label)?, Some(healthy));
                assert_eq!(node.state().value(), crate::NodeState::Running);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn catalog_load_failure_fails_startup_and_pending_queries() -> anyhow::Result<()> {
        for (backend, buffer, expected) in [
            ("lww", vec![0xff], "LWW state buffer"),
            ("lww", vec![], "empty LWW state buffer"),
            ("unknown", vec![], "unknown backend"),
            ("yrs", vec![0xff], "Update failed"),
        ] {
            let storage = Arc::new(TestStorage::default());
            let model = {
                let seed = Node::new_durable(storage.clone(), PermissiveAgent::new());
                seed.wait_ready().await?;
                seed.context_async(DEFAULT_CONTEXT).await?.resolve_model_id::<PublicationModel>().await?;
                seed.catalog.model_by_label(PublicationModel::descriptor().label)?.unwrap().0
            };
            let mut state = storage.get_state(model).await?;
            state.payload.state.state_buffers.0.insert(backend.into(), buffer);
            storage.set_state(state);
            let (entered, entered_rx) = tokio::sync::oneshot::channel();
            let (release, release_rx) = tokio::sync::oneshot::channel();
            storage.hold_fetch.lock().unwrap().insert(ComponentId::System(proto::SystemComponent::Model), (entered, release_rx));
            let node = Node::new_durable(storage.clone(), PermissiveAgent::new());
            // A context built directly skips the readiness check, so this query waits on the catalog.
            let query = Context::new(node.clone(), DEFAULT_CONTEXT).query::<PublicationModel>(CACHED_TRUE)?;
            entered_rx.await?;
            release.send(()).unwrap();

            let error = tokio::time::timeout(Duration::from_secs(2), node.wait_ready()).await?.unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
            let error = tokio::time::timeout(Duration::from_secs(2), query.wait_initialized()).await?.unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
            assert!(node.context(DEFAULT_CONTEXT).is_err());
            assert!(matches!(node.state().value(), crate::NodeState::Halted(crate::error::NodeHaltReason::CatalogLoad(_))));
        }
        Ok(())
    }

    #[tokio::test]
    async fn persisted_catalog_alone_does_not_complete_ephemeral_startup() -> anyhow::Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let storage = Arc::new(TestStorage::default());
            let original = {
                let seed = Node::new_durable(storage.clone(), PermissiveAgent::new());
                seed.wait_ready().await?;
                seed.context_async(DEFAULT_CONTEXT).await?.resolve_model_id::<PublicationModel>().await?
            };
            let node = Node::new(storage, PermissiveAgent::new());
            while node.catalog.counts() != (1, 1, 1) {
                tokio::task::yield_now().await;
            }
            assert_eq!(node.catalog.model_id_for(PublicationModel::descriptor().label)?, Some(original));
            let mut ready = Box::pin(node.wait_ready());
            assert!(futures::poll!(&mut ready).is_pending());
            assert_eq!(node.state().value(), crate::NodeState::Startup);
            assert!(node.get_durable_peers().is_empty());

            let query = Context::new(node.clone(), DEFAULT_CONTEXT).query::<PublicationModel>(CACHED_TRUE)?;
            let mut initialized = Box::pin(query.wait_initialized());
            assert!(futures::poll!(&mut initialized).is_pending());
            assert!(query.selection().value().is_none());
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn ready_catalog_reuses_model_after_final_projection_notification() -> anyhow::Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let storage = Arc::new(TestStorage::default());
            let original = {
                let seed = Node::new_durable(storage.clone(), PermissiveAgent::new());
                seed.wait_ready().await?;
                seed.context_async(DEFAULT_CONTEXT).await?.resolve_model_id::<PublicationModel>().await?
            };
            let (fetch_entered, fetch_observed) = tokio::sync::oneshot::channel();
            let (release_fetch, resume_fetch) = tokio::sync::oneshot::channel();
            storage.hold_fetch.lock().unwrap().insert(ComponentId::System(proto::SystemComponent::Model), (fetch_entered, resume_fetch));
            let node = Node::new_durable(storage.clone(), PermissiveAgent::new());
            let (publication_observed, release_publication) =
                node.reactor.pause_next_publication(ComponentId::System(proto::SystemComponent::Model));
            fetch_observed.await?;

            while node.catalog.counts() != (0, 1, 1) {
                tokio::task::yield_now().await;
            }
            let label = PublicationModel::descriptor().label;
            assert_eq!(node.catalog.model_id_for(label)?, None, "prime the index before the last projection fills");
            release_fetch.send(()).unwrap();
            publication_observed.await?;
            assert_eq!(node.catalog.model_id_for(label)?, Some(original));

            let mut ready = Box::pin(node.wait_ready());
            assert!(futures::poll!(&mut ready).is_pending());
            let context = Context::new(node.clone(), DEFAULT_CONTEXT);
            let mut registration = Box::pin(context.resolve_model_id::<PublicationModel>());
            assert!(futures::poll!(&mut registration).is_pending());
            let selection = Selection {
                predicate: Predicate::MemberOf(ComponentId::System(proto::SystemComponent::Model)),
                order_by: None,
                limit: None,
            };
            assert_eq!(storage.fetch_states(&selection).await?.len(), 1);
            release_publication.send(()).unwrap();

            ready.await?;
            assert_eq!(registration.await?, original, "startup must not permit allocation from a stale index");
            assert_eq!(node.catalog.model_id_for(label)?, Some(original));
            assert_eq!(storage.fetch_states(&selection).await?.len(), 1);
            Ok(())
        })
        .await?
    }
}
