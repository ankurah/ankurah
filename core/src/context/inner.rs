use crate::internal::prelude::*;
use crate::policy::ContextPolicy;
use crate::reactor::LocalEntitySource;
use crate::retrieval::CachedEventGetter;
use crate::storage::{StorageTransaction, StoredEvent};
use crate::{error::NodeDropped, node::NodeErased};
use ankql::ast::{Parsed, Resolved};
use ankurah_derive::cancel_on_halt;
use ankurah_proto::{Attested, Event, EventId};
use async_trait::async_trait;
use std::{collections::BTreeSet, sync::Arc};
use tracing::debug;

use super::{DynContextInner, SchemaResolver};

#[derive(Clone)]
pub(crate) enum ContextAuth<C> {
    Sessions(C),
    /// Local authority for catalog writes; never user-constructible.
    Privileged,
}

pub(crate) struct ContextInner<SE, PA: PolicyAgent>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    pub node: NodeHandle<SE, PA>,
    pub auth: ContextAuth<SessionSet<PA::ContextData>>,
}

impl<SE, PA> ContextInner<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    #[cancel_on_halt(node)]
    async fn get_entity_with_node(&self, node: NodeRef<'_, SE, PA>, id: proto::EntityId, cached: bool) -> Result<Entity, RetrievalError> {
        debug!("Node({}).get_entity {:?}", node.id, id);
        let policy = ContextPolicy::new(&node.policy_agent, self.auth.clone());
        let cdata = policy.credentials();

        if !node.durable {
            // Fetch from peers and commit first response
            match node.get_from_peer(vec![id], &cdata).await {
                Ok(_) => (),
                Err(RetrievalError::NoDurablePeers) if cached => (),
                Err(e) => {
                    return Err(e);
                }
            }
        }

        if let Some(local) = node.entities.get(&id) {
            debug!("Node({}).get_entity found local entity - returning", node.id);
            let state = local.to_state()?;
            let entity_id = local.id();
            policy.check_read(&entity_id, &state)?;
            return Ok(local);
        }
        debug!("{}.get_entity fetching from storage", node.as_ref());

        let entity_state: proto::Attested<proto::EntityState> = node
            .storage
            .get_states(vec![id], &policy.retrieval_predicate())
            .await?
            .into_iter()
            .next()
            .ok_or(RetrievalError::EntityNotFound(id))?
            .try_into()?;
        policy.check_read_state(&id, &entity_state.payload.state)?;
        let state_getter = crate::retrieval::LocalStateGetter::new(node.storage.clone());
        let event_getter = CachedEventGetter::new(node.as_ref(), &cdata);
        let (_changed, entity) = node.entities.with_state(&state_getter, &event_getter, id, entity_state.payload.state).await?;
        Ok(entity)
    }

    // A permissive local policy says nothing about an ephemeral node's peer.
    // Agents with event-specific restrictions must check every ancestor.
    fn can_skip_ancestors(&self, node: &Node<SE, PA>) -> bool {
        node.durable && (matches!(self.auth, ContextAuth::Privileged) || node.policy_agent.unrestricted_history())
    }

    #[cancel_on_halt(node)]
    async fn get_snapshot_with_node(&self, node: NodeRef<'_, SE, PA>, id: &EventId) -> Result<Option<proto::EntityState>, RetrievalError> {
        if !self.can_skip_ancestors(&node) {
            return Ok(None);
        }
        let Some(snapshot) = node.storage.get_snapshot(id).await? else { return Ok(None) };
        // A layer can outlive the permission that let us fetch its event.
        let entity_id = snapshot.entity_id;
        let states = crate::node::handler::entity_states(node.as_ref(), [entity_id]).await?;
        let current = states.get(&entity_id).ok_or(RetrievalError::EntityNotFound(entity_id))?;
        ContextPolicy::new(&node.policy_agent, self.auth.clone()).check_read(&entity_id, current)?;
        Ok(Some(snapshot))
    }

    #[cancel_on_halt(node)]
    async fn get_events_with_node(&self, node: NodeRef<'_, SE, PA>, ids: BTreeSet<EventId>) -> Result<Vec<StoredEvent>, RetrievalError> {
        let requested = ids.iter().cloned().collect();
        let mut events = if self.can_skip_ancestors(&node) {
            node.storage.get_events(requested).await?
        } else {
            // Retain the per-event read checks for every ancestor, including on replay.
            node.storage.get_attested_events(requested).await?.into_iter().map(StoredEvent::from).collect()
        };
        let mut missing = ids;
        let mut fetched = Vec::new();
        let policy = ContextPolicy::new(&node.policy_agent, self.auth.clone());
        let validate = |event: &Attested<Event>, missing: &mut BTreeSet<EventId>| -> Result<(), RetrievalError> {
            event.payload.validate_structure()?;
            if !missing.remove(&event.payload.id()) {
                return Err(RetrievalError::InvalidState("unexpected or duplicate event".into()));
            }
            Ok(())
        };
        for record in &events {
            validate(&record.event, &mut missing)?;
        }
        if let Some(first) = missing.first() {
            // TODO: Revisit which peer to fetch missing events from once we have configured peer relationships (local first).
            let peer = node.get_durable_peer_random().ok_or_else(|| RetrievalError::EventNotFound(first.clone()))?;
            let request = proto::NodeRequestBody::GetEvents { event_ids: missing.iter().cloned().collect() };
            fetched = match node.request(peer, &policy.credentials(), request).await? {
                proto::NodeResponseBody::GetEvents(events) => events,
                proto::NodeResponseBody::Error(error) => return Err(RetrievalError::Other(error)),
                _ => return Err(RetrievalError::Other("unexpected response to GetEvents".into())),
            };
            for event in &fetched {
                validate(event, &mut missing)?;
                crate::node::event_admissibility::check_genesis_membership(&event.payload).map_err(MutationError::from)?;
                node.policy_agent.validate_received_event(node.as_ref(), &peer, event)?;
            }
            if let Some(id) = missing.pop_first() {
                return Err(RetrievalError::EventNotFound(id));
            }
        }

        let all = events.iter().map(|record| &record.event).chain(&fetched);
        let states = crate::node::handler::entity_states(node.as_ref(), all.clone().map(|event| event.payload.entity_id)).await?;
        for event in all {
            let id = event.payload.entity_id;
            policy.check_read_event(event, states.get(&id).ok_or(RetrievalError::EntityNotFound(id))?)?;
        }
        if !fetched.is_empty() {
            let _guard = node.lifecycle.guard()?;
            let mut transaction = node.storage.transaction();
            transaction.add_events(&fetched).await?;
            transaction.commit().await?.committed()?;
            events.extend(fetched.into_iter().map(StoredEvent::from));
        }
        Ok(events)
    }

    #[cancel_on_halt(node)]
    async fn fetch_entities_with_node(
        &self,
        node: NodeRef<'_, SE, PA>,
        mut args: MatchArgs<Resolved>,
    ) -> Result<Vec<Entity>, RetrievalError> {
        let policy = ContextPolicy::new(&node.policy_agent, self.auth.clone());
        let cdata = policy.credentials();
        args.selection.predicate = policy.filter_predicate(args.selection.predicate)?;

        // TODO honor CachePolicy::Local for fetch; Tracked currently behaves like Durable.
        let entities = if !node.durable {
            node.fetch_from_peer(args.selection, &cdata).await
        } else {
            let states = node.storage.fetch_states(&args.selection).await?;

            let mut entities = Vec::new();
            let state_getter = crate::retrieval::LocalStateGetter::new(node.storage.clone());
            let event_getter = CachedEventGetter::new(node.as_ref(), &cdata);
            for state in states {
                let (_, entity) =
                    node.entities.with_state(&state_getter, &event_getter, state.payload.entity_id, state.payload.state).await?;
                entities.push(entity);
            }
            Ok(entities)
        }?;
        Ok(entities.into_iter().filter(|entity| policy.can_read(entity)).collect())
    }
}

#[async_trait]
impl<SE: StorageEngine + Send + Sync + 'static, PA: PolicyAgent + Send + Sync + 'static> DynContextInner for ContextInner<SE, PA> {
    /// Access the node, retaining it for the caller; fail if a weak handle has expired.
    fn node(&self) -> Result<Arc<dyn NodeErased>, NodeDropped> { Ok(self.node.upgrade()?.0.clone()) }

    /// Subscribe or update a resolved livequery using this context's sessions.
    /// Return `false` if the node has no relay.
    fn subscribe_remote_query(
        &self,
        query: &EntityLiveQuery,
        selection: ankql::ast::Selection<Resolved>,
        version: u32,
    ) -> Result<bool, RetrievalError> {
        let node = self.node.upgrade()?;
        if node.subscription_relay.is_none() {
            return Ok(false);
        }
        let sessions = match &self.auth {
            ContextAuth::Sessions(sessions) => sessions.clone(),
            ContextAuth::Privileged => return Err(RetrievalError::Other("the privileged context does not query".into())),
        };
        node.subscribe_remote_query(query.query_id(), selection, sessions, version, query.weak());
        Ok(true)
    }

    /// Access this context's descriptor binding and selection resolution.
    fn schema_resolver(&self) -> &dyn SchemaResolver { self }

    /// Return the node's identity, even if its weak handle can no longer upgrade.
    fn node_id(&self) -> proto::EntityId { self.node.node_id() }

    /// Check whether this context may write the entity.
    fn check_write(&self, entity: &Entity) -> Result<(), AccessDenied> {
        let node = self.node.upgrade()?;
        ContextPolicy::new(&node.policy_agent, self.auth.clone()).check_write(entity)
    }

    /// Retrieve an entity and enforce this context's read policy.
    async fn get_entity(&self, id: proto::EntityId, cached: bool) -> Result<Entity, RetrievalError> {
        let node = self.node.upgrade()?;
        self.get_entity_with_node(node, id, cached).await
    }

    async fn get_events(&self, ids: BTreeSet<EventId>) -> Result<Vec<StoredEvent>, RetrievalError> {
        self.get_events_with_node(self.node.upgrade()?, ids).await
    }

    async fn get_snapshot(&self, id: &EventId) -> Result<Option<proto::EntityState>, RetrievalError> {
        self.get_snapshot_with_node(self.node.upgrade()?, id).await
    }

    /// Fetch a resolved selection with this context's read restrictions.
    /// Shared by `Context::fetch` and livequery gap filling.
    async fn fetch_entities(&self, args: MatchArgs<Resolved>) -> Result<Vec<Entity>, RetrievalError> {
        let node = self.node.upgrade()?;
        self.fetch_entities_with_node(node, args).await
    }

    /// Validate and commit the transaction, then publish its entity changes.
    /// Privileged contexts bypass policy, not epoch or event-validity checks.
    async fn commit_local_trx(&self, trx: &Transaction) -> Result<Vec<Event>, MutationError> {
        let node = self.node.upgrade()?;
        trx.commit_with(node.as_ref(), &self.auth).await
    }

    /// Construct a livequery, resolving its selection now or scheduling asynchronous resolution.
    fn query(
        self: Arc<Self>,
        components: Vec<&'static ComponentStructDescriptor>,
        args: MatchArgs<Parsed>,
    ) -> Result<EntityLiveQuery, RetrievalError> {
        let resolution = self.resolve_query_selection(components, args.selection)?;
        EntityLiveQuery::new(self, args.cache_policy, resolution)
    }
}

#[async_trait]
impl<SE, PA> LocalEntitySource for ContextInner<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    fn can_read(&self, entity: &Entity) -> bool {
        let Ok(node) = self.node.upgrade() else { return false };
        ContextPolicy::new(&node.policy_agent, self.auth.clone()).can_read(entity)
    }

    async fn fetch_entities_from_local(&self, selection: &ankql::ast::Selection<Resolved>) -> Result<Vec<Entity>, RetrievalError> {
        let node = self.node.upgrade()?;
        let policy = ContextPolicy::new(&node.policy_agent, self.auth.clone());
        let entities = node.fetch_entities_from_local(selection).await?;
        Ok(entities.into_iter().filter(|entity| policy.can_read(entity)).collect())
    }
}
