use crate::internal::prelude::*;
use crate::livequery::QueryResolution;
use crate::schema::catalog::register::RegistrationAuth;
use crate::schema::compiled::DescriptorRegistrant;
use crate::schema::registration::RegistrationError;
use crate::schema::ComponentDescriptorExt;
use ankql::ast::{Parsed, Resolved, Selection};
use ankurah_derive::cancel_on_halt;
use ankurah_signals::Wait;
use async_trait::async_trait;

use super::{ContextAuth, ContextInner};

/// Context-scoped descriptor binding and selection resolution.
#[async_trait]
pub(crate) trait SchemaResolver: Send + Sync {
    /// Bind the descriptor's model and property IDs, registering missing declarations if needed.
    /// Preflight its policy, then return the model ID and the epoch the binding belongs to.
    async fn ensure_registered(
        &self,
        schema: &'static ComponentStructDescriptor,
    ) -> Result<(proto::ComponentId, NodeEpoch), RegistrationError>;

    /// Bind every component of a query as `ensure_registered` binds one, registering missing declarations.
    async fn ensure_components_registered(&self, components: &[&'static ComponentStructDescriptor]) -> Result<(), RegistrationError> {
        for schema in components {
            self.ensure_registered(schema).await?;
        }
        Ok(())
    }

    /// Check entity ownership and bind the given descriptor locally, without registration or network access.
    /// Used by synchronous `Transaction::edit`.
    fn bind_descriptor_local(&self, schema: &'static ComponentStructDescriptor, entity: &Entity) -> Result<ComponentId, RetrievalError>;

    /// Resolve names and literal types against a query's components for `Context::fetch` after schema registration.
    /// Read-policy filtering is applied separately by `fetch_entities`.
    fn resolve_selection_with_descriptors(
        &self,
        components: &[&'static ComponentStructDescriptor],
        selection: Selection<Parsed>,
    ) -> Result<Selection<Resolved>, RetrievalError>;

    /// Resolve and policy-filter a live query now, or return a future if it needs the catalog or registration.
    /// The live query owns and cancels any pending work.
    fn resolve_query_selection(
        &self,
        components: Vec<&'static ComponentStructDescriptor>,
        selection: Selection<Parsed>,
    ) -> Result<QueryResolution, RetrievalError>;
}

#[cancel_on_halt(node)]
async fn ensure_registered<SE, PA>(
    node: &Node<SE, PA>,
    auth: &ContextAuth<SessionSet<PA::ContextData>>,
    schema: &'static ComponentStructDescriptor,
) -> Result<(proto::ComponentId, NodeEpoch), RegistrationError>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    let epoch = node.epoch();
    if let Some(system) = schema.system {
        return Ok((proto::ComponentId::System(system), epoch));
    }
    if let Some(minted) = schema.minted {
        node.catalog.install(node, schema, epoch, minted).await?;
    } else if schema.needs_resolution(epoch) {
        let mut registrant = DescriptorRegistrant::new(schema, epoch);
        let registration_auth = match auth {
            ContextAuth::Sessions(sessions) => match sessions.write_credential() {
                Ok(credential) => RegistrationAuth::Credential(credential),
                Err(error) => RegistrationAuth::Unavailable(error),
            },
            ContextAuth::Privileged => RegistrationAuth::Privileged,
        };
        node.catalog.resolve_or_register(node, &mut registrant, registration_auth).await?;
    }
    let model = schema.component_id(epoch)?;
    if !matches!(auth, ContextAuth::Privileged) {
        node.policy_agent.preflight(node, model).await?;
    }
    Ok((model, epoch))
}

#[async_trait]
impl<SE, PA> SchemaResolver for ContextInner<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    /// Bind the descriptor's model and property IDs, registering missing declarations if needed.
    /// Preflight its policy, then return the model ID and the epoch the binding belongs to.
    async fn ensure_registered(
        &self,
        schema: &'static ComponentStructDescriptor,
    ) -> Result<(proto::ComponentId, NodeEpoch), RegistrationError> {
        let node = self.node.upgrade()?;
        ensure_registered(node.as_ref(), &self.auth, schema).await
    }

    /// Check entity ownership and bind the given descriptor locally, without registration or network access.
    /// Used by synchronous `Transaction::edit`.
    fn bind_descriptor_local(&self, schema: &'static ComponentStructDescriptor, entity: &Entity) -> Result<ComponentId, RetrievalError> {
        let node = self.node.upgrade()?;
        let epoch = node.entities.node_epoch();
        entity.check_epoch(epoch)?;
        let model = schema.bind_local(&node.catalog, epoch)?;
        if !entity.has_membership(&model) {
            return Err(RetrievalError::MissingComponent { entity_id: entity.id(), model_id: model });
        }
        Ok(model)
    }

    /// Resolve names and literal types against a query's components for `Context::fetch` after schema registration.
    /// Read-policy filtering is applied separately by `fetch_entities`.
    fn resolve_selection_with_descriptors(
        &self,
        components: &[&'static ComponentStructDescriptor],
        selection: Selection<Parsed>,
    ) -> Result<Selection<Resolved>, RetrievalError> {
        let node = self.node.upgrade()?;
        crate::schema::resolver::resolve_component_selection(components, &node.catalog, node.entities.node_epoch(), selection)
    }

    fn resolve_query_selection(
        &self,
        components: Vec<&'static ComponentStructDescriptor>,
        selection: Selection<Parsed>,
    ) -> Result<QueryResolution, RetrievalError> {
        let ContextAuth::Sessions(sessions) = &self.auth else {
            return Err(RetrievalError::Other("the privileged context does not query".into()));
        };
        let node = self.node.upgrade()?;
        node.lifecycle.check_not_halted()?;
        crate::schema::resolver::validate_selection_names(&components, &selection)?;

        let epoch = node.epoch();
        let catalog_wait =
            (!node.catalog.is_ready() && components.iter().any(|schema| schema.needs_resolution(epoch))).then(|| node.catalog.wait_ready());

        if catalog_wait.is_none() {
            match resolve_and_scope(self, &components, selection.clone()) {
                Ok(selection) => return Ok(QueryResolution::Resolved(selection)),
                // A mint can have all its IDs and still need local installation.
                Err(RetrievalError::UnboundDeclaration { .. }) => {}
                Err(error) => return Err(error),
            }
        }

        // The catalog may need a peer indefinitely. Keep the node weak while waiting.
        let context = ContextInner { node: NodeHandle::Weak(node.weak()), auth: ContextAuth::Sessions(sessions.clone()) };
        let lifecycle = node.lifecycle.clone();
        let run = node.run.clone();

        Ok(QueryResolution::Pending(Box::pin(async move {
            if let Some(catalog_ready) = catalog_wait {
                tokio::select! {
                    biased;
                    _ = run.wait_value(false) => {
                        lifecycle.check_not_halted()?;
                        return Err(crate::error::NodeDropped.into());
                    }
                    () = catalog_ready => {}
                }
            }
            context.ensure_components_registered(&components).await?;
            resolve_and_scope(&context, &components, selection)
        })))
    }
}

/// Resolve names and literal types from local schema state and enforce this context's read policy.
fn resolve_and_scope<SE, PA>(
    context: &ContextInner<SE, PA>,
    components: &[&'static ComponentStructDescriptor],
    selection: Selection<Parsed>,
) -> Result<Selection<Resolved>, RetrievalError>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    let node = context.node.upgrade()?;
    let mut selection = context.resolve_selection_with_descriptors(components, selection)?;
    let policy = crate::policy::ContextPolicy::new(&node.policy_agent, context.auth.clone());
    selection.predicate = policy.filter_predicate(selection.predicate)?;
    Ok(selection)
}
