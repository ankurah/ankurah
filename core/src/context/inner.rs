use crate::component::RequestedComponent;
use crate::internal::prelude::*;
use crate::policy::ContextPolicy;
use crate::reactor::LocalEntitySource;
use crate::retrieval::CachedEventGetter;
use crate::storage::StorageTransaction;
use crate::{error::NodeDropped, node::NodeErased};
use ankql::ast::{Parsed, Resolved};
use ankurah_derive::cancel_on_halt;
use ankurah_proto::{Attested, Event, EventId};
use async_trait::async_trait;
use futures::TryStreamExt;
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
            match node.get_from_peer(id, &cdata).await {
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

    #[cancel_on_halt(node)]
    async fn get_events_with_node(
        &self,
        node: NodeRef<'_, SE, PA>,
        ids: BTreeSet<EventId>,
    ) -> Result<Vec<Attested<Event>>, RetrievalError> {
        let mut events = node.storage.get_events(ids.iter().cloned().collect()).await?;
        let mut missing = ids;
        let cached = events.len();
        let policy = ContextPolicy::new(&node.policy_agent, self.auth.clone());
        let validate = |event: &Attested<Event>, missing: &mut BTreeSet<EventId>| -> Result<(), RetrievalError> {
            event.payload.validate_structure()?;
            if !missing.remove(&event.payload.id()) {
                return Err(RetrievalError::InvalidState("unexpected or duplicate event".into()));
            }
            Ok(())
        };
        for event in &events {
            validate(event, &mut missing)?;
        }
        if let Some(first) = missing.first() {
            // TODO: Revisit which peer to fetch missing events from once we have configured peer relationships (local first).
            let peer = node.get_durable_peer_random().ok_or_else(|| RetrievalError::EventNotFound(first.clone()))?;
            let request = node.request(peer, &policy.credentials(), proto::GetEvents).await?;
            let mut replies = request.with_inputs(futures::stream::iter(missing.iter().cloned()));
            while let Some(result) = replies.try_next().await? {
                let Some(event) = result.found() else { continue };
                event.payload.validate_structure()?;
                crate::node::event_admissibility::check_genesis_membership(&event.payload).map_err(MutationError::from)?;
                node.policy_agent.validate_received_event(node.as_ref(), &peer, &event)?;
                events.push(event);
            }
            drop(replies);
            // The wire checks each lookup ID. Message-only peers may answer
            // out of order. Check coverage before caching any of the events.
            for event in &events[cached..] {
                if !missing.remove(&event.payload.id()) {
                    return Err(RetrievalError::InvalidState("unexpected or duplicate event".into()));
                }
            }
            if let Some(id) = missing.pop_first() {
                return Err(RetrievalError::EventNotFound(id));
            }
        }

        let states = crate::node::handler::entity_states(node.as_ref(), events.iter().map(|event| event.payload.entity_id)).await?;
        for event in &events {
            let id = event.payload.entity_id;
            policy.check_read_event(event, states.get(&id).ok_or(RetrievalError::EntityNotFound(id))?)?;
        }
        if events.len() > cached {
            let _guard = node.lifecycle.guard()?;
            let mut transaction = node.storage.transaction();
            transaction.add_events(&events[cached..]).await?;
            transaction.commit().await?.committed()?;
        }
        Ok(events)
    }

    #[cancel_on_halt(node)]
    async fn fetch_entities_with_node(
        &self,
        node: NodeRef<'_, SE, PA>,
        mut args: FetchArgs<Resolved>,
    ) -> Result<Vec<Entity>, RetrievalError> {
        let policy = ContextPolicy::new(&node.policy_agent, self.auth.clone());
        let cdata = policy.credentials();
        if args.read_policy == ReadPolicy::LocalOnly {
            node.policy_agent.wait_local_policy().await;
        }
        args.selection.predicate = policy.filter_predicate(args.selection.predicate)?;

        let readable = |mut entities: Vec<Entity>| {
            entities.retain(|entity| policy.can_read(entity));
            entities
        };
        let entities = match args.read_policy {
            ReadPolicy::LocalOnly => node.fetch_entities_from_local(&args.selection).await?,
            ReadPolicy::LocalFirst => {
                let local = readable(node.fetch_entities_from_local(&args.selection).await?);
                if node.durable || !local.is_empty() {
                    return Ok(local);
                }
                node.fetch_from_peer(&args.selection, &cdata).await?;
                node.fetch_entities_from_local(&args.selection).await?
            }
            ReadPolicy::Durable => Self::fetch_durable(&node, args.selection, cdata).await?,
        };
        Ok(readable(entities))
    }

    async fn fetch_durable(
        node: &Node<SE, PA>,
        selection: ankql::ast::Selection<Resolved>,
        cdata: Vec<PA::ContextData>,
    ) -> Result<Vec<Entity>, RetrievalError> {
        if !node.durable {
            node.fetch_from_peer(&selection, &cdata).await?;
            return node.fetch_entities_from_local(&selection).await;
        }

        let events = CachedEventGetter::new(node, &cdata);
        node.selected_entities(&selection, &events).await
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
    fn node_epoch(&self) -> NodeEpoch { self.node.epoch() }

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

    async fn get_events(&self, ids: BTreeSet<EventId>) -> Result<Vec<Attested<Event>>, RetrievalError> {
        self.get_events_with_node(self.node.upgrade()?, ids).await
    }

    /// Fetch a resolved selection with this context's read restrictions.
    /// Shared by `Context::fetch` and livequery gap filling.
    async fn fetch_entities(&self, args: FetchArgs<Resolved>) -> Result<Vec<Entity>, RetrievalError> {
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
    fn query(self: Arc<Self>, components: Vec<RequestedComponent>, args: QueryArgs<Parsed>) -> Result<EntityLiveQuery, RetrievalError> {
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
    fn live_access(&self, row: &proto::EntityState, events: &[Attested<Event>]) -> crate::reactor::LiveAccess {
        use crate::reactor::LiveAccess;
        let Ok(node) = self.node.upgrade() else { return LiveAccess::Denied };
        let policy = ContextPolicy::new(&node.policy_agent, self.auth.clone());
        if policy.check_read(&row.entity_id, &row.state).is_err() {
            return LiveAccess::Denied;
        }
        if events.iter().all(|event| event.payload.entity_id == row.entity_id && policy.check_read_event(event, &row.state).is_ok()) {
            LiveAccess::StateAndEvents
        } else {
            // A partial history could break the causal chain. Send only the
            // authorized snapshot, as for an unavailable Fetch bridge.
            LiveAccess::State
        }
    }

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
