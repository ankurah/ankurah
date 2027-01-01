use crate::component::{requested_components, Component, Projection, Views};
use crate::entity::{EntityAndContext, EntityView};
use crate::internal::prelude::*;
use ankql::ast::Parsed;
use ankurah_core_types::{Ref, RefResolver, RefTarget};
use std::sync::Arc;
#[cfg(feature = "wasm")]
use wasm_bindgen::prelude::*;

mod erased;
mod inner;
mod schema_resolver;

pub(crate) use erased::DynContextInner;
pub(crate) use inner::{ContextAuth, ContextInner};
pub(crate) use schema_resolver::SchemaResolver;

/// A local scope for reads and writes backed by a live credential source.
#[cfg_attr(feature = "wasm", wasm_bindgen)]
#[cfg_attr(feature = "uniffi", derive(uniffi::Object))]
#[derive(Clone)]
pub struct Context(pub(crate) Arc<dyn DynContextInner + Send + Sync + 'static>);

impl std::fmt::Debug for Context {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.debug_tuple("Context").field(&self.node_id()).finish() }
}

// This whole impl is conditionalized by the wasm feature flag
#[cfg(feature = "wasm")]
#[wasm_bindgen]
impl Context {
    #[wasm_bindgen(js_name = "node_id")]
    pub fn js_node_id(&self) -> proto::EntityId { self.0.node_id() }
}

// Generic methods cannot cross the wasm_bindgen boundary; they live in this
// plain impl and remain host-and-wasm callable from Rust.
impl Context {
    /// Install this component locally and preflight its policy. The descriptor already has its ID.
    pub async fn resolve_model_id<M: crate::component::Component>(&self) -> Result<proto::ComponentId, crate::schema::mint::MintError> {
        self.0.schema_resolver().ensure_installed(&[M::descriptor()]).await?;
        Ok(M::descriptor().id())
    }
}

// This impl may or may not have the wasm_bindgen attribute but the functions will always be defined
#[cfg_attr(feature = "wasm", wasm_bindgen)]
#[cfg_attr(feature = "uniffi", uniffi::export)]
impl Context {
    /// Begin a transaction.
    pub fn begin(&self) -> Transaction { Transaction::new(self.0.clone()) }
}

impl Context {
    /// Type-erased query and transaction initiation context
    pub fn new<SE: StorageEngine + Send + Sync + 'static, PA: PolicyAgent + Send + Sync + 'static>(
        node: Node<SE, PA>,
        sessions: impl Into<crate::session::SessionSet<PA::ContextData>>,
    ) -> Self {
        let sessions = sessions.into();
        // Attach the source to the node's registry: a live edge keeping
        // it the continuous superset of every session backing a context
        // (a no-op when the source IS the registry).
        node.sessions.attach(&sessions);
        Self(Arc::new(ContextInner { node: NodeHandle::Strong(node), auth: ContextAuth::Sessions(sessions) }))
    }

    /// A context that does NOT keep the node alive, for node-owned machinery
    /// whose strong context would cycle.
    pub fn new_weak<SE: StorageEngine + Send + Sync + 'static, PA: PolicyAgent + Send + Sync + 'static>(
        node: &Node<SE, PA>,
        sessions: impl Into<crate::session::SessionSet<PA::ContextData>>,
    ) -> Self {
        let sessions = sessions.into();
        node.sessions.attach(&sessions);
        Self(Arc::new(ContextInner { node: NodeHandle::Weak(node.weak()), auth: ContextAuth::Sessions(sessions) }))
    }

    pub fn node_id(&self) -> proto::EntityId { self.0.node_id() }

    /// Request a component, the whole `Entity`, or a tuple and receive the corresponding views.
    /// An existing entity without component `C` yields `None` for `Option<C>`. A missing entity is an error.
    pub async fn get<P: Projection>(&self, id: proto::EntityId) -> Result<P::Views, RetrievalError> { self.get_views(id, false).await }

    /// Get an entity, allowing a local result when no durable peer is connected.
    pub async fn get_cached<P: Projection>(&self, id: proto::EntityId) -> Result<P::Views, RetrievalError> {
        self.get_views(id, true).await
    }

    async fn get_views<R: Views>(&self, id: proto::EntityId, cached: bool) -> Result<R, RetrievalError> {
        self.0.schema_resolver().ensure_installed(&R::components()).await?;
        R::views_of(EntityAndContext::new(self.0.get_entity(id, cached).await?, self.clone()))
    }

    /// Fetch views for each match. An optional component contributes a view only when present
    /// and adds no membership predicate.
    /// Plain selections request a durable answer. Use [`FetchArgs`] to allow or require a local read.
    pub async fn fetch<P: Projection>(
        &self,
        args: impl TryInto<FetchArgs<Parsed>, Error = impl Into<RetrievalError>>,
    ) -> Result<Vec<P::Views>, RetrievalError> {
        self.fetch_views(args).await
    }

    // fetch! infers the views from its result type. Rust cannot infer a projection from its associated views.
    #[doc(hidden)]
    pub async fn fetch_views<R: Views>(
        &self,
        args: impl TryInto<FetchArgs<Parsed>, Error = impl Into<RetrievalError>>,
    ) -> Result<Vec<R>, RetrievalError> {
        let FetchArgs { selection, read_policy } = args.try_into().map_err(|e| e.into())?;
        let resolver = self.0.schema_resolver();
        let components = requested_components::<R>();
        let selection = resolver.resolve_selection(&components, &selection).await?;
        // Policy preflight may fetch missing data from a peer. Local reads still enforce access checks.
        if read_policy != ReadPolicy::LocalOnly {
            resolver.preflight_selection(&components, &selection).await?;
        }
        let entities = self.0.fetch_entities(FetchArgs { selection, read_policy }).await?;

        entities.into_iter().map(|entity| R::views_of(EntityAndContext::new(entity, self.clone()))).collect()
    }

    pub async fn fetch_one<P: Projection>(
        &self,
        args: impl TryInto<FetchArgs<Parsed>, Error = impl Into<RetrievalError>>,
    ) -> Result<Option<P::Views>, RetrievalError> {
        let views = self.fetch::<P>(args).await?;
        Ok(views.into_iter().next())
    }

    /// Subscribe to a typed selection. Optional views follow membership changes.
    /// A named ORDER BY key must come from a component every match has.
    /// The query checks names in the requested views immediately. Names that depend on
    /// MEMBEROF or the catalog are resolved after local mint installation, even for an
    /// `Entity` query with no projected components. Property IDs need no catalog entry.
    /// Initialization failures appear in the error signal and are returned by `wait_initialized`.
    pub fn query<P: Projection>(
        &self,
        args: impl TryInto<QueryArgs<Parsed>, Error = impl Into<RetrievalError>>,
    ) -> Result<LiveQuery<P::Views>, RetrievalError> {
        let args: QueryArgs<Parsed> = args.try_into().map_err(|e| e.into())?;
        Ok(self.0.clone().query(requested_components::<P::Views>(), args)?.map())
    }

    /// Subscribe to changes in entities matching a selection and wait for initialization
    pub async fn query_wait<P: Projection>(
        &self,
        args: impl TryInto<QueryArgs<Parsed>, Error = impl Into<RetrievalError>>,
    ) -> Result<LiveQuery<P::Views>, RetrievalError> {
        let livequery = self.query::<P>(args)?;
        livequery.wait_initialized().await?;
        Ok(livequery)
    }
}

impl<T: Component> RefResolver<T> for Context
where T::View: 'static
{
    type Output = Result<T::View, RetrievalError>;
    type Future = futures::future::BoxFuture<'static, Self::Output>;
    fn resolve_ref(&self, reference: Ref<T>) -> Self::Future { self.follow(reference.target()) }
}

impl RefResolver<Entity> for Context {
    type Output = Result<EntityView, RetrievalError>;
    type Future = futures::future::BoxFuture<'static, Self::Output>;
    fn resolve_ref(&self, reference: Ref<Entity>) -> Self::Future { self.follow(reference.target()) }
}

impl Context {
    fn follow<V: Views + 'static>(&self, target: RefTarget) -> futures::future::BoxFuture<'static, Result<V, RetrievalError>> {
        let context = self.clone();
        Box::pin(async move {
            let id = target.id().map_err(|_| RetrievalError::UnresolvedReference(target))?;
            context.get_views(id, false).await
        })
    }
}
