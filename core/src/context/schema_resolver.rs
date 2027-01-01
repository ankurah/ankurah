use crate::component::RequestedComponent;
use crate::internal::prelude::*;
use crate::livequery::QueryResolution;
use crate::schema::{mint::MintError, resolver, ComponentDescriptorExt};
use ankql::ast::{Parsed, Resolved, Selection};
use ankurah_derive::cancel_on_halt;
use async_trait::async_trait;

use super::{ContextAuth, ContextInner};

#[async_trait]
pub(crate) trait SchemaResolver: Send + Sync {
    /// Install the components and prepare policy for direct reads and writes.
    async fn ensure_installed(&self, schemas: &[&'static ComponentStructDescriptor]) -> Result<(), MintError>;

    fn check_same_node(&self, schema: Option<&'static ComponentStructDescriptor>, entity: &Entity) -> Result<(), RetrievalError>;

    /// Install bundled mints and resolve the selection entirely on this node.
    async fn resolve_selection(
        &self,
        components: &[RequestedComponent],
        selection: &Selection<Parsed>,
    ) -> Result<Selection<Resolved>, RetrievalError>;

    /// Load any missing policy data before synchronous access checks.
    async fn preflight_selection(&self, components: &[RequestedComponent], selection: &Selection<Resolved>) -> Result<(), RetrievalError>;

    fn resolve_query_selection(
        &self,
        components: Vec<RequestedComponent>,
        selection: Selection<Parsed>,
    ) -> Result<QueryResolution, RetrievalError>;
}

impl<SE, PA> ContextInner<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    #[cancel_on_halt(node)]
    async fn ensure_installed_with_node(
        &self,
        node: NodeRef<'_, SE, PA>,
        schemas: &[&'static ComponentStructDescriptor],
    ) -> Result<(), MintError> {
        for schema in schemas {
            node.catalog.install(&node, schema).await?;
            if !matches!(self.auth, ContextAuth::Privileged) && !crate::schema::is_catalog_model(&schema.id()) {
                node.policy_agent.preflight(&node, schema.id()).await?;
            }
        }
        Ok(())
    }

    #[cancel_on_halt(node)]
    async fn resolve_selection_with_node(
        node: NodeRef<'_, SE, PA>,
        components: &[RequestedComponent],
        selection: &Selection<Parsed>,
    ) -> Result<Selection<Resolved>, RetrievalError> {
        let schemas = components.iter().map(|c| c.schema).chain(selection.predicate.component_descriptors()?);
        for schema in schemas {
            node.catalog.install(&node, schema).await?;
        }
        resolver::resolve_component_selection(components, &node.catalog, selection)
    }

    #[cancel_on_halt(node)]
    async fn preflight_selection_with_node(
        node: NodeRef<'_, SE, PA>,
        components: &[RequestedComponent],
        selection: &Selection<Resolved>,
    ) -> Result<(), RetrievalError> {
        // An untyped entity scan may have no component to trigger policy preflight.
        if components.is_empty() && !crate::schema::is_catalog_read(&selection.predicate) {
            node.policy_agent.wait_local_policy().await;
        }
        for id in policy_components(components, selection) {
            node.policy_agent.preflight(&node, id).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl<SE, PA> SchemaResolver for ContextInner<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    async fn ensure_installed(&self, schemas: &[&'static ComponentStructDescriptor]) -> Result<(), MintError> {
        self.ensure_installed_with_node(self.node.upgrade()?, schemas).await
    }

    fn check_same_node(&self, schema: Option<&'static ComponentStructDescriptor>, entity: &Entity) -> Result<(), RetrievalError> {
        entity.check_epoch(self.node.epoch())?;
        if let Some(schema) = schema {
            schema.check_membership(entity)?;
        }
        Ok(())
    }

    async fn resolve_selection(
        &self,
        components: &[RequestedComponent],
        selection: &Selection<Parsed>,
    ) -> Result<Selection<Resolved>, RetrievalError> {
        Self::resolve_selection_with_node(self.node.upgrade()?, components, selection).await
    }

    async fn preflight_selection(&self, components: &[RequestedComponent], selection: &Selection<Resolved>) -> Result<(), RetrievalError> {
        if matches!(self.auth, ContextAuth::Privileged) {
            return Ok(());
        }
        Self::preflight_selection_with_node(self.node.upgrade()?, components, selection).await
    }

    fn resolve_query_selection(
        &self,
        components: Vec<RequestedComponent>,
        selection: Selection<Parsed>,
    ) -> Result<QueryResolution, RetrievalError> {
        let ContextAuth::Sessions(sessions) = &self.auth else {
            return Err(RetrievalError::Other("the privileged context does not query".into()));
        };
        let node = self.node.upgrade()?;
        node.lifecycle.check_not_halted()?;
        let mut schemas = components.iter().map(|c| c.schema).chain(selection.predicate.component_descriptors()?);
        resolver::validate_selection_names(&components, &selection)?;
        if (!components.is_empty() || node.check_ready().is_ok()) && schemas.all(|schema| node.catalog.mint_installed(schema)) {
            let resolved = resolver::resolve_component_selection(&components, &node.catalog, &selection)?;
            if policy_components(&components, &resolved).all(|id| node.policy_agent.policy_loaded(id)) {
                return Ok(QueryResolution::Resolved(filter_by_read_policy(self, resolved)?));
            }
        }

        let context = ContextInner { node: NodeHandle::Weak(node.weak()), auth: ContextAuth::Sessions(sessions.clone()) };
        Ok(QueryResolution::Pending(Box::pin(async move {
            let selection = context.resolve_selection(&components, &selection).await?;
            context.preflight_selection(&components, &selection).await?;
            filter_by_read_policy(&context, selection)
        })))
    }
}

fn policy_components(components: &[RequestedComponent], selection: &Selection<Resolved>) -> impl Iterator<Item = proto::ComponentId> {
    let mut selected = selection.predicate.referenced_models();
    // Optional views need policy even when they add no membership predicate.
    selected.extend(components.iter().map(|c| c.schema.id()));
    selected.into_iter().filter(|id| !crate::schema::is_catalog_model(id))
}

/// Enforce this context's read policy on a resolved selection.
fn filter_by_read_policy<SE, PA>(
    context: &ContextInner<SE, PA>,
    mut selection: Selection<Resolved>,
) -> Result<Selection<Resolved>, RetrievalError>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    let node = context.node.upgrade()?;
    let policy = crate::policy::ContextPolicy::new(&node.policy_agent, context.auth.clone());
    selection.predicate = policy.filter_predicate(selection.predicate)?;
    Ok(selection)
}
