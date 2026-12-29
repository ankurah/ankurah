use crate::component::RequestedComponent;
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
use std::collections::BTreeSet;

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

    /// Check that the entity and context come from the same node instance.
    /// If a schema is supplied, also check component membership against the local catalog.
    fn check_same_node(&self, schema: Option<&'static ComponentStructDescriptor>, entity: &Entity) -> Result<(), RetrievalError>;

    /// Register a query's components, resolve its selection, and preflight policy for each additional
    /// component the selection names. Read-policy filtering is applied separately.
    async fn register_and_resolve(
        &self,
        components: &[RequestedComponent],
        selection: Selection<Parsed>,
    ) -> Result<Selection<Resolved>, RetrievalError>;

    /// Resolve and policy-filter a live query now, or return a future if it needs the catalog, registration,
    /// or policy for a component only its selection names. The live query owns and cancels any pending work.
    fn resolve_query_selection(
        &self,
        components: Vec<RequestedComponent>,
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

#[cancel_on_halt(node)]
async fn preflight_selected_components<SE, PA>(
    node: &Node<SE, PA>,
    auth: &ContextAuth<SessionSet<PA::ContextData>>,
    components: &[RequestedComponent],
    selection: &Selection<Resolved>,
) -> Result<(), RetrievalError>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    for component in components_to_preflight(node.epoch(), auth, components, selection)? {
        node.policy_agent.preflight(node, component).await?;
    }
    Ok(())
}

/// The components a resolved selection names whose policy `ensure_registered` has not preflighted: neither one of
/// `components` nor a system component, and none for the privileged context.
fn components_to_preflight<C>(
    epoch: NodeEpoch,
    auth: &ContextAuth<C>,
    components: &[RequestedComponent],
    selection: &Selection<Resolved>,
) -> Result<BTreeSet<ComponentId>, RetrievalError> {
    if matches!(auth, ContextAuth::Privileged) {
        return Ok(BTreeSet::new());
    }
    let mut selected = selection.predicate.referenced_models();
    selected.retain(|component| !matches!(component, ComponentId::System(_)));
    for component in components {
        selected.remove(&component.schema.component_id(epoch)?);
    }
    Ok(selected)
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

    fn check_same_node(&self, schema: Option<&'static ComponentStructDescriptor>, entity: &Entity) -> Result<(), RetrievalError> {
        let epoch = self.node.epoch();
        entity.check_epoch(epoch)?;
        let Some(schema) = schema else { return Ok(()) };
        let node = self.node.upgrade()?;
        let model = schema.bind_local(&node.catalog, epoch)?;
        if !entity.has_membership(&model) {
            return Err(RetrievalError::MissingComponent { entity_id: entity.id(), model_id: model });
        }
        Ok(())
    }

    async fn register_and_resolve(
        &self,
        components: &[RequestedComponent],
        selection: Selection<Parsed>,
    ) -> Result<Selection<Resolved>, RetrievalError> {
        let predicate_components = selection.predicate.component_descriptors()?;
        for component in components {
            self.ensure_registered(component.schema).await?;
        }

        // A component used only in MEMBEROF may not have an ID on this node yet.
        for schema in predicate_components {
            if !components.iter().any(|c| c.schema == schema) {
                self.ensure_registered(schema).await?;
            }
        }

        let selection = self.resolve_selection_with_descriptors(components, &selection)?;

        // Registration bound `components`, so the preflight can tell the selection's other components from them.
        let node = self.node.upgrade()?;
        preflight_selected_components(node.as_ref(), &self.auth, components, &selection).await?;
        Ok(selection)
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
        let predicate_components = selection.predicate.component_descriptors()?;
        crate::schema::resolver::validate_selection_names(&components, &selection)?;

        let epoch = node.epoch();
        let mut schemas = components.iter().map(|c| c.schema).chain(predicate_components);
        let catalog_wait =
            (!node.catalog.is_ready() && schemas.any(|schema| schema.needs_resolution(epoch))).then(|| node.catalog.wait_ready());

        if catalog_wait.is_none() {
            match self.resolve_selection_with_descriptors(&components, &selection) {
                Ok(resolved) if components_to_preflight(epoch, &self.auth, &components, &resolved)?.is_empty() => {
                    return Ok(QueryResolution::Resolved(filter_by_read_policy(self, resolved)?));
                }
                // Preflighting policy for a component only the selection names is asynchronous.
                Ok(_) => {}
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
            let selection = context.register_and_resolve(&components, selection).await?;
            filter_by_read_policy(&context, selection)
        })))
    }
}

impl<SE, PA> ContextInner<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    /// Resolve names and known literal types. Read-policy filtering is applied separately.
    fn resolve_selection_with_descriptors(
        &self,
        components: &[RequestedComponent],
        selection: &Selection<Parsed>,
    ) -> Result<Selection<Resolved>, RetrievalError> {
        let node = self.node.upgrade()?;
        let epoch = node.entities.node_epoch();
        crate::schema::resolver::resolve_component_selection(components, &node.catalog, epoch, selection)
    }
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
