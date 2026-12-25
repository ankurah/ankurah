use crate::{internal::prelude::*, schema::registration::RegistrationError};
use ankql::ast::Resolved;
use ankurah_derive::cancel_on_halt;
use ankurah_proto::Attested;
use ankurah_signals::{Calculated, Get, Mut, Wait};
use anyhow::anyhow;
use futures::{future::try_join_all, stream::FuturesUnordered, TryFutureExt, TryStreamExt};

use rand::prelude::*;
use rand::rngs::SmallRng;
use std::{
    any::Any,
    fmt,
    ops::Deref,
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::oneshot;

use crate::connector::{PeerConnectionError, PeerSender};
use crate::context::{Context, ContextAuth, ContextInner};
use crate::entity::WeakEntitySet;
use crate::error::{NodeHaltReason, NodeReadinessError, RequestError};
use crate::peer_subscription::{SubscriptionHandler, SubscriptionRelay};
use crate::policy::ContextPolicy;
use crate::reactor::Reactor;
use crate::retrieval::{CachedEventGetter, LocalEventGetter, LocalStateGetter};
use crate::schema::catalog::register::RegistrationAuth;
use crate::util::safemap::SafeMap;
use crate::util::safeset::SafeSet;
use crate::util::Iterable;
use crate::{action_info, notice_info};
use itertools::Itertools;
use lifecycle::NodeLifecycle;
#[cfg(feature = "instrument")]
use tracing::instrument;

use tracing::{debug, warn};

pub mod applier;
mod builder;
mod erased;
pub(crate) mod event_admissibility;
mod extension;
mod fetch_args;
pub(crate) mod handler;
pub mod handles;
mod lifecycle;
mod match_args;
mod peer_state;
mod schema_registration;
mod state;
#[cfg(test)]
mod tests;

pub use builder::{ExtensionAlreadyConfigured, NodeBuilder};
pub(crate) use erased::NodeErased;
pub use extension::{CallContext, ExtensionError, NodeExtension, PeerRefusal, PresenceDataError};
pub use fetch_args::{FetchArgs, ReadPolicy};
pub use handles::{NodeHandle, NodeRef};
pub use match_args::{nocache, CachePolicy, QueryArgs};
pub use peer_state::PeerState;
use schema_registration::WireRegistrant;
pub use state::NodeState;

/// A participant in the Ankurah network, and primary place where queries are initiated

pub struct Node<SE, PA>(pub(crate) Arc<NodeInner<SE, PA>>)
where PA: PolicyAgent;
impl<SE, PA> Clone for Node<SE, PA>
where PA: PolicyAgent
{
    fn clone(&self) -> Self { Self(self.0.clone()) }
}

pub struct WeakNode<SE, PA>
where PA: PolicyAgent
{
    node: Weak<NodeInner<SE, PA>>,
    node_id: proto::EntityId,
}
impl<SE, PA> Clone for WeakNode<SE, PA>
where PA: PolicyAgent
{
    fn clone(&self) -> Self { Self { node: self.node.clone(), node_id: self.node_id } }
}

impl<SE, PA> WeakNode<SE, PA>
where PA: PolicyAgent
{
    pub fn upgrade(&self) -> Option<Node<SE, PA>> { self.node.upgrade().map(Node) }
    pub fn node_id(&self) -> proto::EntityId { self.node_id }
}

impl<SE, PA> Deref for Node<SE, PA>
where PA: PolicyAgent
{
    type Target = Arc<NodeInner<SE, PA>>;
    fn deref(&self) -> &Self::Target { &self.0 }
}

pub use crate::session::ContextData;

pub struct NodeInner<SE, PA>
where PA: PolicyAgent
{
    pub id: proto::EntityId,
    pub durable: bool,
    pub storage: Arc<SE>,
    extensions: Vec<Box<dyn NodeExtension<SE, PA>>>,

    pub(crate) entities: WeakEntitySet,
    /// Hold across storage commit and WeakEntitySet publication: register a new resident entity
    /// or update one already registered there. Otherwise a competing writer could retry
    /// from stale in-memory state after storage advances. Reactor notification follows later.
    pub(crate) commit_publication_lock: tokio::sync::Mutex<()>,
    peer_connections: SafeMap<proto::EntityId, Arc<PeerState<PA::ContextData>>>,
    durable_peers: SafeSet<proto::EntityId>,

    /// Per-node source of randomness for peer selection. Seeded from entropy in production;
    /// an explicit seed can be injected at construction so the simulation harness and tests
    /// can reproduce an identical selection sequence. Held behind a Mutex because draws mutate
    /// RNG state and Node is shared across tasks; the lock is only ever held for a single draw.
    rng: Mutex<SmallRng>,

    /// The continuous superset of every session backing a context on
    /// this node: each context attaches its credential source here at
    /// construction, so any state the node acts under is enumerable
    /// from one place.
    pub(crate) sessions: SessionSet<PA::ContextData>,

    /// The reactor for handling subscriptions
    pub(crate) reactor: Reactor,
    pub(crate) policy_agent: PA,
    pub(crate) lifecycle: NodeLifecycle,

    pub catalog: Arc<CatalogManager>,
    alive: Mut<bool>,
    /// Services may run during startup, but stop on halt or node drop.
    pub(crate) run: Calculated<bool>,

    /// Weak bookkeeping for this node's live queries.
    pub(crate) live_queries: crate::livequery::LiveQueryRegistry,

    pub(crate) subscription_relay: Option<SubscriptionRelay<PA::ContextData, crate::livequery::WeakEntityLiveQuery>>,
}

impl<SE, PA> NodeErased for NodeInner<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    fn check_not_halted(&self) -> Result<(), NodeHaltReason> { self.lifecycle.check_not_halted() }
    fn run(&self) -> Calculated<bool> { self.run.clone() }

    fn reactor(&self) -> &Reactor { &self.reactor }
    fn live_queries(&self) -> &crate::livequery::LiveQueryRegistry { &self.live_queries }
    fn catalog(&self) -> &CatalogManager { &self.catalog }

    fn unsubscribe_remote_query(&self, query_id: proto::QueryId) {
        if let Some(relay) = &self.subscription_relay {
            relay.unsubscribe_predicate(query_id);
        }
    }
}

impl<SE, PA> Node<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    /// Configure the node's role and application extensions before it starts.
    pub fn builder(engine: Arc<SE>, policy_agent: PA) -> NodeBuilder<SE, PA> {
        NodeBuilder { storage_engine: engine, policy_agent, durable: false, extensions: Vec::new() }
    }

    pub fn new(engine: Arc<SE>, policy_agent: PA) -> Self { Self::build(engine, policy_agent, false, SmallRng::from_entropy(), Vec::new()) }
    pub fn new_durable(engine: Arc<SE>, policy_agent: PA) -> Self {
        Self::build(engine, policy_agent, true, SmallRng::from_entropy(), Vec::new())
    }

    /// The epoch for this node's entities and catalog bindings.
    pub fn epoch(&self) -> NodeEpoch { self.entities.node_epoch() }

    /// Observe node startup and terminal halt.
    pub fn state(&self) -> ankurah_signals::Read<NodeState> { self.lifecycle.state() }

    /// Require completed catalog and policy initialization, or return why the node is unavailable.
    pub fn check_ready(&self) -> Result<(), NodeReadinessError> { self.state().value().check_ready() }

    /// Wait for catalog and policy initialization without retaining the node. A halt returns an error.
    /// Ephemeral nodes need a durable peer to answer the catalog queries, even on restart.
    pub fn wait_ready(&self) -> impl std::future::Future<Output = Result<(), NodeReadinessError>> + Send + 'static {
        let state = self.state();
        async move {
            state
                .wait_for(|state| match state.check_ready() {
                    Err(NodeReadinessError::NotReady) => None,
                    result => Some(result),
                })
                .await
        }
    }

    /// Permanently halt this Node and empty its storage, including digest trees.
    /// Construct a new Node afterward. Coordinate any other Nodes or direct users of the same storage first.
    /// Concurrent callers share the attempt. Dropping a caller does not cancel it. A failed wipe may be retried.
    ///
    /// Cancellation is cooperative. Drop or keep polling in-flight operations while awaiting reset.
    /// A suspended future held by the caller can keep the storage wipe waiting indefinitely.
    pub async fn reset(&self) -> Result<(), Arc<MutationError>> {
        self.lifecycle.halt(NodeHaltReason::Reset);
        let node = self.clone();
        self.lifecycle
            .run_reset(async move {
                // Closing connections wakes pending protocol work while admission is closed.
                node.disconnect_peers();
                node.lifecycle.drain().await;
                // A registration admitted before halt may have finished during the drain.
                node.disconnect_peers();
                node.reactor.close().await;
                let _publication = node.commit_publication_lock.lock().await;
                node.storage.delete_all().await.map(|_| ())
            })
            .await
    }

    fn disconnect_peers(&self) {
        for (peer, _) in self.peer_connections.to_vec() {
            self.deregister_peer(peer);
        }
    }

    /// Construct an ephemeral node whose peer-selection RNG is seeded explicitly.
    /// Intended for the simulation harness and deterministic tests; production paths use [`Node::new`].
    pub fn new_with_seed(engine: Arc<SE>, policy_agent: PA, rng_seed: u64) -> Self {
        Self::build(engine, policy_agent, false, SmallRng::seed_from_u64(rng_seed), Vec::new())
    }

    /// Construct a durable node whose peer-selection RNG is seeded explicitly.
    /// Intended for the simulation harness and deterministic tests; production paths use [`Node::new_durable`].
    pub fn new_durable_with_seed(engine: Arc<SE>, policy_agent: PA, rng_seed: u64) -> Self {
        Self::build(engine, policy_agent, true, SmallRng::seed_from_u64(rng_seed), Vec::new())
    }

    fn build(engine: Arc<SE>, policy_agent: PA, durable: bool, rng: SmallRng, extensions: Vec<Box<dyn NodeExtension<SE, PA>>>) -> Self {
        let entityset = WeakEntitySet::new(NodeEpoch::allocate());
        let id = proto::EntityId::random();
        let lifecycle = NodeLifecycle::new();
        let alive = Mut::new(true);
        let state = lifecycle.state();
        let run = {
            let alive = alive.read();
            let state = state.clone();
            Calculated::new(move || alive.get() && !matches!(state.get(), NodeState::Halted(_)))
        };
        let reactor = Reactor::new(run.clone());
        notice_info!("Node {id:#} created as {}", if durable { "durable" } else { "ephemeral" });

        let live_queries = crate::livequery::LiveQueryRegistry::new();

        // Only ephemeral nodes relay subscriptions upstream to a durable peer.
        let subscription_relay = if durable { None } else { Some(SubscriptionRelay::new(&run)) };

        let node = Node(Arc::new(NodeInner {
            id,
            storage: engine,
            extensions,
            entities: entityset,
            commit_publication_lock: tokio::sync::Mutex::new(()),
            peer_connections: SafeMap::new(),
            durable_peers: SafeSet::new(),
            rng: Mutex::new(rng),
            reactor,
            durable,
            policy_agent,
            lifecycle,
            catalog: Arc::new(CatalogManager::default()),
            alive,
            run,
            sessions: SessionSet::new(),
            live_queries,
            subscription_relay,
        }));

        let resolver: Arc<dyn crate::storage::CatalogResolver> = node.catalog.clone();
        node.storage.set_catalog_resolver(Arc::downgrade(&resolver));
        node.call_ext(|extension| extension.inject_node(node.weak()));

        if let Some(ref relay) = node.subscription_relay {
            let weak_node = node.weak();
            if relay.set_node(Arc::new(weak_node)).is_err() {
                warn!("Failed to set message sender for subscription relay");
            }
        }

        let catalog = node.catalog.clone();
        let weak_node = node.weak();
        let lifecycle = node.lifecycle.clone();
        let run = node.run.clone();
        let agent = node.policy_agent.clone();
        crate::task::spawn(async move {
            let initialized = async move {
                catalog.start(weak_node.clone()).await?;
                agent.start(weak_node).await.map_err(|error| NodeHaltReason::PolicyAgentStartFailed(error.to_string()))
            };
            tokio::select! {
                biased;
                _ = run.wait_value(false) => {},
                result = initialized => match result {
                    Ok(_) => lifecycle.mark_running(),
                    Err(reason) => { lifecycle.halt(reason); }
                },
            }
        });

        node
    }
    pub fn weak(&self) -> WeakNode<SE, PA> { WeakNode { node: Arc::downgrade(&self.0), node_id: self.0.id } }

    /// Borrow the single configured extension of type `E`. Returns `None` if absent or ambiguous.
    /// The closure can return a future that borrows the extension.
    pub fn with_ext<'a, E: NodeExtension<SE, PA>, R>(&'a self, invoke: impl FnOnce(&'a E) -> R) -> Option<R> {
        let matches = self.extensions.iter().filter_map(|e| (e.as_ref() as &dyn Any).downcast_ref::<E>());
        matches.exactly_one().ok().map(invoke)
    }

    fn call_ext(&self, invoke: impl Fn(&dyn NodeExtension<SE, PA>)) {
        for extension in &self.extensions {
            invoke(extension.as_ref());
        }
    }

    /// Run a hook concurrently, yielding only responses with a value, keyed by extension ID.
    /// Run the registered completions only if every extension succeeds.
    async fn call_ext_async<'a, A: Copy, T, E: 'a, F>(
        &'a self,
        invoke: impl Fn(&'a dyn NodeExtension<SE, PA>, CallContext<'a, E>, A) -> F,
        arg: A,
    ) -> Result<impl Iterator<Item = (proto::EntityId, T)>, ExtensionError<E>>
    where
        F: std::future::Future<Output = Result<Option<T>, E>>,
    {
        let (send, completions) = std::sync::mpsc::channel();
        let calls = self.extensions.iter().map(|e| {
            let ctx = CallContext { extension_id: e.id(), extension_name: e.name(), completions: send.clone() };
            invoke(e.as_ref(), ctx, arg)
                .map_err(|source| ExtensionError { extension_id: e.id(), extension_name: e.name(), source })
                .map_ok(|value| value.map(|v| (e.id(), v)))
        });
        let values = try_join_all(calls).await?;
        // Unordered, so that an action's error ends the call without waiting for the actions before it.
        completions.try_iter().collect::<FuturesUnordered<_>>().try_collect::<()>().await?;
        Ok(values.into_iter().flatten())
    }

    /// A peer may connect before catalog initialization finishes.
    pub async fn presence(&self) -> Result<proto::Presence, PeerConnectionError> {
        self.lifecycle.check_not_halted()?;
        let mut presence = proto::Presence::new(self.id, self.durable);
        presence.extensions.extend(self.call_ext_async(NodeExtension::provide_presence_data, ()).await?);
        self.lifecycle.check_not_halted()?;
        Ok(presence)
    }

    /// Register a peer connection after its Presence handshake.
    #[cfg_attr(feature = "instrument", instrument(level = "debug", skip_all, fields(node_id = %presence.node_id.to_base64_short(), durable = %presence.durable)))]
    pub async fn register_peer(&self, presence: proto::Presence, sender: Box<dyn PeerSender>) -> Result<(), PeerConnectionError> {
        action_info!(self, "register_peer", "{}", &presence);

        if !proto::protocol_compatible(presence.protocol_version) {
            let rejection = proto::PresenceRejection { expected: proto::PROTOCOL_VERSION, received: presence.protocol_version };
            warn!("Node({}) refusing peer {}: {}", self.id, presence.node_id, rejection);
            return Err(rejection.into());
        }

        // An extension may await reset, which itself waits for every lifecycle guard to drop.
        self.lifecycle.check_not_halted()?;
        let _ = self.call_ext_async(NodeExtension::before_peer_registration, (&presence, sender.as_ref())).await?;

        let _guard = self.lifecycle.guard()?;
        let subscription_handler = SubscriptionHandler::new(presence.node_id, self);
        self.peer_connections.insert(presence.node_id, Arc::new(PeerState::new(sender, presence.durable, subscription_handler)));
        if presence.durable {
            self.durable_peers.insert(presence.node_id);
            if let Some(ref relay) = self.subscription_relay {
                relay.notify_peer_connected(presence.node_id);
            }
        }
        // TODO send hello message to the peer, including present head state for all relevant collections
        Ok(())
    }

    #[cfg_attr(feature = "instrument", instrument(level = "debug", skip_all, fields(node_id = %node_id.to_base64_short())))]
    pub fn deregister_peer(&self, node_id: proto::EntityId) {
        notice_info!("Node({:#}) deregister_peer {:#}", self.id, node_id);

        self.durable_peers.remove(&node_id);
        // Get and cleanup subscriptions before removing the peer
        if let Some(peer_state) = self.peer_connections.remove(&node_id) {
            action_info!(self, "unsubscribing", "subscription {} for peer {}", peer_state.subscription_handler.subscription_id(), node_id);
            // ReactorSubscription is automatically unsubscribed on drop
        }

        // Notify subscription relay of peer disconnection (unconditional - relay handles filtering)
        if let Some(ref relay) = self.subscription_relay {
            relay.notify_peer_disconnected(node_id);
        }
    }
    /// Send a request to a connected peer and wait for its response.
    #[cancel_on_halt]
    #[cfg_attr(feature = "instrument", instrument(skip_all, fields(node_id = %node_id, request_body = %request_body)))]
    pub async fn request<'a, C>(
        &self,
        node_id: proto::EntityId,
        cdata: &C,
        request_body: proto::NodeRequestBody,
    ) -> Result<proto::NodeResponseBody, RequestError>
    where
        C: Iterable<PA::ContextData> + Sync,
    {
        let (response_tx, response_rx) = oneshot::channel::<Result<proto::NodeResponseBody, RequestError>>();
        let request_id = proto::RequestId::new();

        let request = proto::NodeRequest { id: request_id.clone(), to: node_id, from: self.id, body: request_body };

        // Temporary credentialless catalog reads. Remove this bypass when the #425 catalog
        // follow-on uses #426's node session union for catalog queries.
        let auth = if crate::schema::request_bypasses_policy(&request.body) {
            Vec::new()
        } else {
            self.policy_agent.sign_request(self, cdata, &request)?
        };

        {
            let connection = self.peer_connections.get(&node_id).ok_or(RequestError::PeerNotConnected)?;
            connection.pending_requests.insert(request_id, response_tx);
            connection.send_message(proto::NodeMessage::Request { auth, request })?;
        }

        response_rx.await.map_err(|_| RequestError::InternalChannelClosed)?
    }

    // TODO LATER: rework this to be retried in the background some number of times
    pub fn send_update(&self, node_id: proto::EntityId, notification: proto::NodeUpdateBody) {
        let Ok(_guard) = self.lifecycle.guard() else { return };
        // same as request, minus cdata and the sign_request step
        debug!("{self}.send_update({node_id:#}, {notification})");
        let (response_tx, _response_rx) = oneshot::channel::<Result<proto::NodeResponseBody, RequestError>>();
        let id = proto::UpdateId::new();

        // Get the peer connection
        let Some(connection) = self.peer_connections.get(&node_id) else {
            warn!("Failed to send update to peer {}: {}", node_id, RequestError::PeerNotConnected);
            return;
        };

        // Store the response channel
        connection.pending_updates.insert(id.clone(), response_tx);

        let notification = proto::NodeMessage::Update(proto::NodeUpdate { id, from: self.id, to: node_id, body: notification });

        match connection.send_message(notification) {
            Ok(_) => {}
            Err(e) => {
                warn!("Failed to send update to peer {}: {}", node_id, e);
            }
        };

        // response_rx.await.map_err(|_| RequestError::InternalChannelClosed)??;
    }

    // TODO add a node id argument to this function rather than getting it from the message
    // (does this actually make it more secure? or just move the place they could lie to us to the handshake?)
    // Not if its signed by a node key.
    #[cancel_on_halt]
    #[cfg_attr(feature = "instrument", instrument(level = "debug", skip_all, fields(message = %message)))]
    pub async fn handle_message(&self, message: proto::NodeMessage) -> anyhow::Result<()> {
        match message {
            proto::NodeMessage::Update(update) => {
                debug!("Node({}) received update {}", self.id, update);

                if let Some(sender) = { self.peer_connections.get(&update.from).map(|c| c.sender.cloned()) } {
                    let _from = update.from;
                    let _id = update.id.clone();
                    if update.to != self.id {
                        warn!("{} received message from {} but is not the intended recipient", self.id, update.from);
                        return Ok(());
                    }

                    // take down the return address
                    let id = update.id.clone();
                    let to = update.from;
                    let from = self.id;

                    // TODO - validate the from node id is the one we're connected to
                    let body = match self.handle_update(update).await {
                        Ok(_) => proto::NodeUpdateAckBody::Success,
                        Err(e) => proto::NodeUpdateAckBody::Error(e.to_string()),
                    };

                    sender.send_message(proto::NodeMessage::UpdateAck(proto::NodeUpdateAck { id, from, to, body }))?;
                }
            }
            proto::NodeMessage::UpdateAck(ack) => {
                debug!("Node({}) received ack notification {} {}", self.id, ack.id, ack.body);
                // let connection = self.peer_connections.get(&ack.from).ok_or(RequestError::PeerNotConnected)?;
                // if let Some(tx) = connection.pending_updates.remove(&ack.id) {
                //     tx.send(Ok(proto::NodeResponseBody::Success)).unwrap();
                // }
            }
            proto::NodeMessage::Request { auth, request } => {
                debug!("Node({}) received request {}", self.id, request);
                // TODO: Should we spawn a task here and make handle_message synchronous?
                // I think this depends on how we want to handle timeouts.
                // I think we want timeouts to be handled by the node, not the connector,
                // which would lend itself to spawning a task here and making this function synchronous.

                // double check to make sure we have a connection to the peer based on the node id
                if let Some(sender) = { self.peer_connections.get(&request.from).map(|c| c.sender.cloned()) } {
                    let from = request.from;
                    let request_id = request.id.clone();
                    if request.to != self.id {
                        warn!("{} received message from {} but is not the intended recipient", self.id, request.from);
                        return Ok(());
                    }

                    // Temporary credentialless catalog reads. Remove this bypass when the #425 catalog
                    // follow-on uses #426's node session union for catalog queries.
                    let cdata = if crate::schema::request_bypasses_policy(&request.body) {
                        Ok(Vec::new())
                    } else {
                        self.policy_agent.check_request(self, &auth, &request).await
                    };
                    let body = match cdata {
                        Ok(cdata) => match self.handle_request(&cdata, request).await {
                            Ok(result) => result,
                            Err(e) => proto::NodeResponseBody::Error(e.to_string()),
                        },
                        Err(e) => proto::NodeResponseBody::Error(e.to_string()),
                    };
                    let _result = sender.send_message(proto::NodeMessage::Response(proto::NodeResponse {
                        request_id,
                        from: self.id,
                        to: from,
                        body,
                    }));
                }
            }
            proto::NodeMessage::Response(response) => {
                debug!("Node {} received response {}", self.id, response);
                let connection = self.peer_connections.get(&response.from).ok_or(RequestError::PeerNotConnected)?;
                if let Some(tx) = connection.pending_requests.remove(&response.request_id) {
                    tx.send(Ok(response.body)).map_err(|e| anyhow!("Failed to send response: {:?}", e))?;
                }
            }
            proto::NodeMessage::UnsubscribeQuery { from, query_id } => {
                // Remove predicate from the peer's subscription
                if let Some(peer_state) = self.peer_connections.get(&from) {
                    peer_state.subscription_handler.remove_predicate(query_id).await?;
                }
            }
        }
        Ok(())
    }

    #[cfg_attr(feature = "instrument", instrument(level = "debug", skip_all, fields(request = %request)))]
    async fn handle_request<C>(&self, cdata: &C, request: proto::NodeRequest) -> anyhow::Result<proto::NodeResponseBody>
    where C: Iterable<PA::ContextData> {
        match request.body {
            proto::NodeRequestBody::CommitTransaction { id, events } => handler::commit_transaction(self, cdata, id, events).await,
            proto::NodeRequestBody::RegisterSchema { model } => {
                let cdata = cdata.iterable().exactly_one().map_err(|_| anyhow!("Only one cdata is permitted for RegisterSchema"))?;
                if !self.durable {
                    return Ok(proto::NodeResponseBody::Error(RegistrationError::NotDurable.to_string()));
                }
                let mut registrant = WireRegistrant::new(model);
                match self.catalog.resolve_or_register(self, &mut registrant, RegistrationAuth::Credential(cdata.clone())).await {
                    Ok(()) => Ok(proto::NodeResponseBody::SchemaRegistered {
                        model: registrant.into_response().expect("successful registration must bind its response"),
                    }),
                    Err(e) => Ok(proto::NodeResponseBody::Error(e.to_string())),
                }
            }
            proto::NodeRequestBody::Fetch { mut selection, known_matches } => {
                let policy = ContextPolicy::from_credentials(&self.policy_agent, cdata);
                selection.predicate = policy.filter_predicate(selection.predicate)?;

                let expanded_states = crate::util::expand_states::expand_states(
                    self.storage.fetch_states(&selection).await?,
                    known_matches.iter().map(|k| k.entity_id).collect::<Vec<_>>(),
                    self.storage.as_ref(),
                )
                .await?;

                let known_map: std::collections::HashMap<_, _> = known_matches.into_iter().map(|k| (k.entity_id, k.head)).collect();

                let mut deltas = Vec::new();
                for state in expanded_states {
                    if policy.check_read(&state.payload.entity_id, &state.payload.state).is_err() {
                        continue;
                    }

                    if let Some(delta) = self.generate_entity_delta(&known_map, state, cdata).await? {
                        deltas.push(delta);
                    }
                }
                Ok(proto::NodeResponseBody::Fetch(deltas))
            }
            proto::NodeRequestBody::Get { ids } => {
                let policy = ContextPolicy::from_credentials(&self.policy_agent, cdata);
                let mut results: Vec<_> =
                    self.storage.get_states(ids, &policy.retrieval_predicate()).await?.into_iter().map(Into::into).collect();
                policy.check_reads(&mut results);
                Ok(proto::NodeResponseBody::Get(results))
            }
            proto::NodeRequestBody::GetEvents { event_ids } => Ok(handler::get_events(self, cdata, event_ids).await?),
            proto::NodeRequestBody::SubscribeQuery { query_id, selection, version, known_matches } => {
                let peer_state = self.peer_connections.get(&request.from).ok_or_else(|| anyhow!("Peer {} not connected", request.from))?;
                // Catalog subscriptions carry no credential; others carry exactly one.
                let cdata = match cdata.iterable().at_most_one() {
                    Ok(cdata) => cdata,
                    Err(_) => {
                        return Err(anyhow!(
                            "SubscribeQuery currently requires at most one cdata (this server does not yet accept several per subscribe)"
                        ));
                    }
                };
                peer_state.subscription_handler.subscribe_query(self, query_id, selection, cdata, version, known_matches).await
            }
        }
    }

    async fn handle_update(&self, notification: proto::NodeUpdate) -> anyhow::Result<()> {
        let Some(_connection) = self.peer_connections.get(&notification.from) else {
            return Err(anyhow!("Rejected notification from unknown node {}", notification.from));
        };

        match notification.body {
            proto::NodeUpdateBody::SubscriptionUpdate { items } => {
                tracing::debug!("Node({}) received subscription update from peer {}", self.id, notification.from);
                self.lifecycle.check_not_halted()?;
                crate::node::applier::NodeApplier::apply_updates(self, &notification.from, items).await?;
                Ok(())
            }
        }
    }

    pub(crate) async fn relay_to_required_peers(
        &self,
        cdata: &PA::ContextData,
        id: proto::TransactionId,
        events: &[Attested<proto::Event>],
    ) -> Result<(), MutationError> {
        // TODO determine how many durable peers need to respond before we can proceed. The others should continue in the background.
        // as of this writing, we only have one durable peer, so we can just await the response from "all" of them
        for peer_id in self.get_durable_peers() {
            match self.request(peer_id, cdata, proto::NodeRequestBody::CommitTransaction { id: id.clone(), events: events.to_vec() }).await
            {
                Ok(proto::NodeResponseBody::CommitComplete { .. }) => (),
                Err(error) => return Err(RetrievalError::from(error).into()),
                Ok(proto::NodeResponseBody::Error(e)) => {
                    return Err(MutationError::General(Box::new(std::io::Error::other(format!("Peer {} rejected: {}", peer_id, e)))));
                }
                _ => {
                    return Err(MutationError::General(Box::new(std::io::Error::other(format!(
                        "Peer {} returned unexpected response",
                        peer_id
                    )))));
                }
            }
        }
        Ok(())
    }

    /// Generate EntityDelta for an entity state, using known_matches to decide between StateSnapshot and EventBridge
    /// Returns None if the entity is in known_matches with equal heads (client already has current state)
    pub(crate) async fn generate_entity_delta<C>(
        &self,
        known_map: &std::collections::HashMap<proto::EntityId, proto::Clock>,
        entity_state: proto::Attested<proto::EntityState>,
        cdata: &C,
    ) -> anyhow::Result<Option<proto::EntityDelta>>
    where
        SE: StorageEngine + Send + Sync + 'static,
        PA: PolicyAgent + Send + Sync + 'static,
        C: crate::util::Iterable<PA::ContextData>,
    {
        // Destructure to take ownership and avoid clones
        let proto::Attested { payload: proto::EntityState { entity_id, state }, attestations } = entity_state;
        let current_head = &state.head;

        // Entity is in known_matches - try to optimize the response
        if let Some(known_head) = known_map.get(&entity_id) {
            // Case 1: Heads equal → return None (omit entity, client already has current state) ✓
            if known_head == current_head {
                return Ok(None);
            }

            // Case 2: Heads differ → try to build EventBridge (cheaper than full state) ✓
            let policy = ContextPolicy::from_credentials(&self.policy_agent, cdata);
            match self.collect_event_bridge(known_head, current_head, &state, &policy).await {
                Ok(attested_events) if !attested_events.is_empty() => {
                    // Convert Attested<Event> to EventFragments (strips entity_id)
                    let event_fragments: Vec<proto::EventFragment> = attested_events.into_iter().map(|e| e.into()).collect();

                    return Ok(Some(proto::EntityDelta {
                        entity_id,
                        content: proto::DeltaContent::EventBridge { events: event_fragments },
                    }));
                }
                _ => {
                    // Fall through to StateSnapshot if bridge building failed or returned empty
                }
            }
        }

        // Case 3: Entity not in known_matches OR bridge building failed → send full StateSnapshot ✓
        let state_fragment = proto::StateFragment { state, attestations };
        Ok(Some(proto::EntityDelta { entity_id, content: proto::DeltaContent::StateSnapshot { state: state_fragment } }))
    }

    /// Collect events between known_head and current_head using event_dag comparison.
    /// Returns events needed to advance from known_head to current_head.
    pub(crate) async fn collect_event_bridge<C>(
        &self,
        known_head: &proto::Clock,
        current_head: &proto::Clock,
        state: &proto::State,
        policy: &ContextPolicy<'_, PA, C>,
    ) -> anyhow::Result<Vec<proto::Attested<proto::Event>>>
    where
        SE: StorageEngine + Send + Sync + 'static,
        PA: PolicyAgent + Send + Sync + 'static,
        C: ankurah_signals::Signal + ankurah_signals::Peek<Vec<PA::ContextData>>,
    {
        use crate::event_dag::{compare, AbstractCausalRelation};
        use crate::retrieval::LocalEventGetter;
        use std::collections::HashSet;

        let event_getter = LocalEventGetter::new(self.storage.clone(), self.durable);

        // First check the causal relationship
        let comparison_result = compare(&event_getter, current_head, known_head, 100000).await?;

        match comparison_result.relation {
            AbstractCausalRelation::Equal => {
                // Heads are equal - no events needed
                Ok(vec![])
            }
            AbstractCausalRelation::StrictDescends { chain: _ } => {
                // Current descends from known - collect events by walking backward
                // TODO: Optimize with forward chain from relation (GitHub #200)
                let known_set: HashSet<_> = known_head.ids().collect();
                let mut events = Vec::new();
                let mut frontier: Vec<proto::EventId> = current_head.ids().cloned().collect();
                let mut visited: HashSet<proto::EventId> = HashSet::new();

                while !frontier.is_empty() {
                    let batch = std::mem::take(&mut frontier);
                    let fetched = self.storage.get_events(batch).await?;

                    for event in fetched {
                        let id = event.payload.id();
                        if visited.insert(id.clone()) && !known_set.contains(&id) {
                            // Add parents to frontier (walking backward)
                            for parent in event.payload.parent.ids() {
                                if !visited.contains(parent) && !known_set.contains(parent) {
                                    frontier.push(parent.clone());
                                }
                            }
                            events.push(event);
                        }
                    }
                }

                // Receivers must not learn events the read policy hides.
                // One unreadable event makes the whole bridge unusable (a
                // chain with a hole loses operations downstream), so give up
                // entirely and let the caller fall back to a state snapshot,
                // which passes its own read check.
                for event in &events {
                    // FIXME: should we really pass state here? Ideally we'd pass the Entity
                    // but we don't necessarily have it here. It's possible the PolicyAgent
                    // could fetch the Entity itself for a given clock (though this might require)
                    // checkpointing. I think we're not even using this anyway
                    // in favor of PolicyAgent-generated predicates anyway. If that's the case
                    // maybe we omit state here and handwave about future specific-clock (snapshot) retrievals
                    // as a way to discharge this theoretical requirement in the future?
                    match policy.check_read_event(event, state) {
                        Ok(()) => {}
                        Err(AccessDenied::ByPolicy(_)) => return Ok(vec![]),
                        Err(e) => return Err(anyhow!("check_read_event failed while building event bridge: {}", e)),
                    }
                }

                // Backward BFS discovery order is not a causal order (uneven
                // branch lengths interleave); sort parents-first so the wire
                // carries a sane order. Receivers sort again and must not
                // trust this.
                let events = crate::event_dag::ordering::topo_sort_events(events)?;
                Ok(events)
            }
            _ => {
                // Other relationships (NotDescends, Incomparable, etc.) - can't build simple bridge
                Ok(vec![])
            }
        }
    }

    /// Return the resident entity if a live handle keeps it in memory.
    pub fn get_resident_entity(&self, id: proto::EntityId) -> Option<crate::entity::Entity> { self.entities.get(&id) }

    /// Import events locally, committing all of them or none.
    /// The node uses its own authority without policy checks; the caller must authorize the events.
    /// Supply parents before their children. Importing an event again leaves its entity unchanged.
    #[cancel_on_halt]
    pub async fn import_events(&self, events: &[proto::Attested<proto::Event>]) -> Result<(), MutationError> {
        // Prevent registration from creating duplicate definitions while the import updates the catalog.
        let _allocator = self.catalog.allocator.lock().await;
        let policy = ContextPolicy::new(&self.policy_agent, ContextAuth::<Mut<Vec<PA::ContextData>>>::Privileged);
        crate::util::retry::retry_on!(MutationError::WriteConflict, {
            let mut trx = crate::transaction::remote::RemoteTransaction::new(self, &policy);
            for event in events {
                trx.add_event(event).await?;
            }
            trx.commit().await
        })
    }

    /// Build a context over its credential source: bare ContextData, an
    /// existing session handle, or a whole [`SessionSet`] —
    /// attached to the node's registry at construction.
    ///
    /// [`SessionSet`]: crate::session::SessionSet
    pub fn context(&self, sessions: impl Into<SessionSet<PA::ContextData>>) -> Result<Context, anyhow::Error> {
        self.check_ready()?;
        Ok(Context::new(Node::clone(self), sessions))
    }

    pub async fn context_async(&self, sessions: impl Into<SessionSet<PA::ContextData>>) -> Result<Context, NodeReadinessError> {
        self.wait_ready().await?;
        Ok(Context::new(Node::clone(self), sessions))
    }

    /// Local authority for trusted node operations. Writes bypass policy and are never relayed.
    /// Peers receive no privileged credentials.
    pub fn privileged_context(&self) -> Context {
        Context(Arc::new(ContextInner { node: NodeHandle::Strong(Node::clone(self)), auth: ContextAuth::Privileged }))
    }

    /// Retrieve peer states and persist them in this node.
    pub(crate) async fn get_from_peer(&self, ids: Vec<proto::EntityId>, cdata: &Vec<PA::ContextData>) -> Result<(), RetrievalError> {
        self.lifecycle.check_not_halted()?;
        let peer_id = self.get_durable_peer_random().ok_or(RetrievalError::NoDurablePeers)?;

        match self.request(peer_id, cdata, proto::NodeRequestBody::Get { ids: ids.clone() }).await? {
            proto::NodeResponseBody::Get(results) => {
                if results.len() != ids.len() || results.iter().zip(&ids).any(|(result, id)| result.entity_id() != *id) {
                    return Err(RetrievalError::Other("Peer Get did not answer the requested identities".into()));
                }
                let deltas = results.into_iter().map(proto::EntityDelta::try_from).collect::<Result<Vec<_>, _>>()?;
                let event_getter = CachedEventGetter::new(self, cdata);
                applier::NodeApplier::apply_deltas(self, &peer_id, deltas, &event_getter, self.storage.as_ref()).await?;
                Ok(())
            }
            proto::NodeResponseBody::Error(e) => {
                debug!("Error from peer fetch: {}", e);
                Err(RetrievalError::Other(format!("{:?}", e)))
            }
            _ => {
                debug!("Unexpected response type from peer get");
                Err(RetrievalError::Other("Unexpected response type".to_string()))
            }
        }
    }

    /// Fetch matching entities from a durable peer using local heads as known matches.
    /// Apply its deltas locally before returning.
    pub(crate) async fn fetch_from_peer(
        &self,
        selection: ankql::ast::Selection<Resolved>,
        cdata: &Vec<PA::ContextData>,
    ) -> Result<Vec<Entity>, RetrievalError> {
        self.lifecycle.check_not_halted()?;
        let peer_id = self.get_durable_peer_random().ok_or(RetrievalError::NoDurablePeers)?;

        let known_matched_entities = self.fetch_entities_from_local(&selection).await?;

        let known_matches = known_matched_entities
            .iter()
            .map(|entity| proto::KnownEntity { entity_id: entity.id(), head: entity.head().clone() })
            .collect();

        let selection_clone = selection.clone();
        match self.request(peer_id, cdata, proto::NodeRequestBody::Fetch { selection, known_matches }).await? {
            proto::NodeResponseBody::Fetch(deltas) => {
                let event_getter = CachedEventGetter::new(self, cdata);
                let state_getter = LocalStateGetter::new(self.storage.clone());

                applier::NodeApplier::apply_deltas(self, &peer_id, deltas, &event_getter, &state_getter).await?;
                // ARCHITECTURAL QUESTION: Optimize in-place mutation vs re-fetching for remote-peer-assisted operations https://github.com/ankurah/ankurah/issues/145

                self.fetch_entities_from_local(&selection_clone).await
            }
            proto::NodeResponseBody::Error(e) => {
                debug!("Error from peer fetch: {}", e);
                Err(RetrievalError::Other(format!("{:?}", e)))
            }
            _ => {
                debug!("Unexpected response type from peer fetch");
                Err(RetrievalError::Other("Unexpected response type".to_string()))
            }
        }
    }

    /// Get a random durable peer node ID.
    ///
    /// Draws from the node's seeded RNG (not `thread_rng`) so the simulation harness can reproduce
    /// selections. The candidate slice is sorted first: `choose` indexes by position, so a stable
    /// candidate order is required for a given seed to yield a given peer.
    pub fn get_durable_peer_random(&self) -> Option<proto::EntityId> {
        let peers = self.get_durable_peers();
        let mut rng = self.rng.lock().expect("node rng mutex poisoned");
        peers.choose(&mut *rng).copied()
    }

    /// Get all durable peer node IDs, sorted by id for a stable fan-out order.
    /// The underlying set is unordered; callers that emit per peer (relay, random selection)
    /// depend on this stable order for the C1 determinism audit.
    pub fn get_durable_peers(&self) -> Vec<proto::EntityId> {
        let mut peers = self.durable_peers.to_vec();
        peers.sort();
        peers
    }

    /// TEST ONLY: Create a phantom entity with a specific ID.
    ///
    /// This creates an entity that was never properly created via Transaction::create(),
    /// has no creation event, and has an empty state. Used for adversarial testing to
    /// verify that commit paths properly reject such phantom entities.
    ///
    /// WARNING: This bypasses all normal entity creation validation. Only use in tests.
    ///
    /// Requires the `test-helpers` feature to be enabled.
    #[cfg(feature = "test-helpers")]
    pub fn conjure_evil_phantom(&self, id: proto::EntityId, initial_model_membership: ComponentId) -> crate::entity::Entity {
        self.entities.conjure_evil_phantom(id, initial_model_membership)
    }

    /// TEST ONLY: Register a durable peer id directly, bypassing the connection handshake.
    ///
    /// Lets tests populate the durable-peer set to exercise fan-out ordering and seeded random
    /// selection without standing up real peer connections.
    ///
    /// Requires the `test-helpers` feature to be enabled.
    #[cfg(feature = "test-helpers")]
    pub fn insert_durable_peer_for_test(&self, peer_id: proto::EntityId) { self.durable_peers.insert(peer_id); }

    /// TEST ONLY: Observe the session registry — the current credential
    /// of every session backing a context on this node, in the
    /// registry's union order. Values, not handles: observation cannot
    /// become mutation.
    ///
    /// Lets tests assert membership (a context's source joining at
    /// construction, its members leaving when the last holder drops)
    /// while the registry itself stays core's, unreachable from outside.
    ///
    /// Requires the `test-helpers` feature to be enabled.
    #[cfg(feature = "test-helpers")]
    pub fn session_registry(&self) -> Vec<PA::ContextData> { self.sessions.current() }
}

impl<SE, PA> NodeInner<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    pub async fn request_remote_unsubscribe(&self, query_id: proto::QueryId, peers: Vec<proto::EntityId>) -> anyhow::Result<()> {
        for (peer_id, item) in self.peer_connections.get_list(peers) {
            if let Some(connection) = item {
                connection.send_message(proto::NodeMessage::UnsubscribeQuery { from: self.id, query_id })?;
            } else {
                warn!("Peer {} not connected", peer_id);
            }
        }

        Ok(())
    }
}

impl<SE, PA> Drop for NodeInner<SE, PA>
where PA: PolicyAgent
{
    fn drop(&mut self) {
        self.alive.set(false);
        notice_info!("Node({}) dropped", self.id);
    }
}

impl<SE, PA> Node<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    pub(crate) fn subscribe_remote_query(
        &self,
        query_id: proto::QueryId,
        selection: ankql::ast::Selection<Resolved>,
        sessions: SessionSet<PA::ContextData>,
        version: u32,
        livequery: crate::livequery::WeakEntityLiveQuery,
    ) {
        if let Some(ref relay) = self.subscription_relay {
            relay.subscribe_query(query_id, selection, sessions, version, livequery);
        }
    }

    /// Load matching states from local storage into resident entities; does not apply read policy.
    #[cancel_on_halt]
    pub async fn fetch_entities_from_local(&self, selection: &ankql::ast::Selection<Resolved>) -> Result<Vec<Entity>, RetrievalError> {
        let initial_states = self.storage.fetch_states(selection).await?;
        let state_getter = LocalStateGetter::new(self.storage.clone());
        let event_getter = LocalEventGetter::new(self.storage.clone(), self.durable);
        let mut entities = Vec::with_capacity(initial_states.len());
        for state in initial_states {
            let (_, entity) = self.entities.with_state(&state_getter, &event_getter, state.payload.entity_id, state.payload.state).await?;
            entities.push(entity);
        }
        Ok(entities)
    }
}
impl<SE, PA> fmt::Display for Node<SE, PA>
where PA: PolicyAgent
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // bold blue, dimmed brackets
        write!(f, "\x1b[1;34mnode\x1b[2m[\x1b[1;34m{}\x1b[2m]\x1b[0m", self.id.to_base64_short())
    }
}
