use crate::internal::prelude::*;
use crate::livequery::QueryResolution;
use crate::schema::catalog::register::{check_imported_properties, RegistrationAuth};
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

    /// Check node ownership and any required component membership without registration or network access.
    fn check_edit_model(&self, schema: Option<&'static ComponentStructDescriptor>, entity: &Entity) -> Result<(), RetrievalError>;

    /// Register a query's components, resolve its selection, and preflight policy for each additional
    /// component the selection names. Read-policy filtering is applied separately.
    async fn register_and_resolve(
        &self,
        components: &[&'static ComponentStructDescriptor],
        selection: Selection<Parsed>,
    ) -> Result<Selection<Resolved>, RetrievalError>;

    /// Resolve names and known literal types using the component declarations and local catalog only.
    /// This registers nothing and preflights no policy. Read-policy filtering is applied separately.
    fn resolve_selection_with_descriptors(
        &self,
        components: &[&'static ComponentStructDescriptor],
        selection: &Selection<Parsed>,
    ) -> Result<Selection<Resolved>, RetrievalError>;

    /// Resolve and policy-filter a live query now, or return a future if it needs the catalog, registration,
    /// or policy for a component only its selection names. The live query owns and cancels any pending work.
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
    if let Some(minted) = schema.pending_import(epoch) {
        let events: Vec<proto::Event> =
            bincode::deserialize(minted).map_err(|source| RegistrationError::Mint { collection: schema.label.into(), source })?;
        let events: Vec<_> = events.into_iter().map(proto::Attested::from).collect();
        node.import_events(&events).await?;
        check_imported_properties(node, schema).await?;
        schema.imported.set(epoch, ());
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
    components: &[&'static ComponentStructDescriptor],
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
    components: &[&'static ComponentStructDescriptor],
    selection: &Selection<Resolved>,
) -> Result<BTreeSet<ComponentId>, RetrievalError> {
    if matches!(auth, ContextAuth::Privileged) {
        return Ok(BTreeSet::new());
    }
    let mut selected = selection.predicate.referenced_models();
    selected.retain(|component| !matches!(component, ComponentId::System(_)));
    for schema in components {
        selected.remove(&schema.component_id(epoch)?);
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

    fn check_edit_model(&self, schema: Option<&'static ComponentStructDescriptor>, entity: &Entity) -> Result<(), RetrievalError> {
        let node = self.node.upgrade()?;
        let epoch = node.entities.node_epoch();
        entity.check_epoch(epoch)?;
        let Some(schema) = schema else { return Ok(()) };
        let model = schema.bind_local(&node.catalog, epoch)?;
        if !entity.has_membership(&model) {
            return Err(RetrievalError::MissingComponent { entity_id: entity.id(), model_id: model });
        }
        Ok(())
    }

    async fn register_and_resolve(
        &self,
        components: &[&'static ComponentStructDescriptor],
        selection: Selection<Parsed>,
    ) -> Result<Selection<Resolved>, RetrievalError> {
        self.ensure_components_registered(components).await?;

        let selection = self.resolve_selection_with_descriptors(components, &selection)?;

        // Registration bound `components`, so the preflight can tell the selection's other components from them.
        let node = self.node.upgrade()?;
        preflight_selected_components(node.as_ref(), &self.auth, components, &selection).await?;
        Ok(selection)
    }

    fn resolve_selection_with_descriptors(
        &self,
        components: &[&'static ComponentStructDescriptor],
        selection: &Selection<Parsed>,
    ) -> Result<Selection<Resolved>, RetrievalError> {
        let node = self.node.upgrade()?;
        let epoch = node.entities.node_epoch();
        crate::schema::resolver::resolve_component_selection(components, &node.catalog, epoch, selection)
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

        let needs_import = components.iter().any(|schema| schema.pending_import(epoch).is_some());
        if catalog_wait.is_none() && !needs_import {
            match self.resolve_selection_with_descriptors(&components, &selection) {
                Ok(resolved) => {
                    // An import can resolve a descriptor before its policy bindings are ready.
                    let models = resolved.predicate.referenced_models();
                    if !models.iter().any(|model| node.policy_agent.needs_preflight(*model))
                        && components_to_preflight(epoch, &self.auth, &components, &resolved)?.is_empty()
                    {
                        return Ok(QueryResolution::Resolved(filter_by_read_policy(self, resolved)?));
                    }
                }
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
