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
    /// Resolve `M`'s identity, registering missing declarations locally or through a durable peer.
    pub async fn resolve_model_id<M: crate::component::Component>(
        &self,
    ) -> Result<proto::ComponentId, crate::schema::registration::RegistrationError> {
        self.0.schema_resolver().ensure_registered(M::descriptor()).await.map(|(model, _epoch)| model)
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
        self.0.schema_resolver().ensure_components_registered(&R::components()).await?;
        R::views_of(EntityAndContext::new(self.0.get_entity(id, cached).await?, self.clone()))
    }

    /// Fetch views for each match. An optional component contributes a view only when present
    /// and adds no membership predicate.
    pub async fn fetch<P: Projection>(
        &self,
        args: impl TryInto<MatchArgs<Parsed>, Error = impl Into<RetrievalError>>,
    ) -> Result<Vec<P::Views>, RetrievalError> {
        self.fetch_views(args).await
    }

    // fetch! infers the views from its result type. Rust cannot infer a projection from its associated views.
    #[doc(hidden)]
    pub async fn fetch_views<R: Views>(
        &self,
        args: impl TryInto<MatchArgs<Parsed>, Error = impl Into<RetrievalError>>,
    ) -> Result<Vec<R>, RetrievalError> {
        let args: MatchArgs<Parsed> = args.try_into().map_err(|e| e.into())?;
        let args = MatchArgs {
            selection: self.0.schema_resolver().register_and_resolve(&requested_components::<R>(), args.selection).await?,
            cache_policy: args.cache_policy,
        };

        let entities = self.0.fetch_entities(args).await?;

        entities.into_iter().map(|entity| R::views_of(EntityAndContext::new(entity, self.clone()))).collect()
    }

    pub async fn fetch_one<P: Projection>(
        &self,
        args: impl TryInto<MatchArgs<Parsed>, Error = impl Into<RetrievalError>>,
    ) -> Result<Option<P::Views>, RetrievalError> {
        let views = self.fetch::<P>(args).await?;
        Ok(views.into_iter().next())
    }

    /// Subscribe to a typed selection. Optional views follow membership changes.
    /// A named ORDER BY key must come from a component every match has. An invalid sort key or
    /// undeclared name is refused at once, unless the selection requires a component given by id or one
    /// the query does not return. Names that need the components' bound identities or the catalog (a bare name two
    /// components declare, a predicate's qualifier that names no component of the query, a name supplied only by
    /// MEMBEROF) are checked when the components are bound. A query with no component of its own
    /// binds nothing, so its names are checked as it resolves. Property IDs need no catalog entry.
    /// When registration is needed, initialization failures appear in the query's
    /// error signal and are returned by `wait_initialized`.
    pub fn query<P: Projection>(
        &self,
        args: impl TryInto<MatchArgs<Parsed>, Error = impl Into<RetrievalError>>,
    ) -> Result<LiveQuery<P::Views>, RetrievalError> {
        let args: MatchArgs<Parsed> = args.try_into().map_err(|e| e.into())?;
        Ok(self.0.clone().query(requested_components::<P::Views>(), args)?.map())
    }

    /// Subscribe to changes in entities matching a selection and wait for initialization
    pub async fn query_wait<P: Projection>(
        &self,
        args: impl TryInto<MatchArgs<Parsed>, Error = impl Into<RetrievalError>>,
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
