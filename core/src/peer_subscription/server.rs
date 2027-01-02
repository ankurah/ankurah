use ankql::ast::Resolved;
use ankurah_proto::{self as proto, Attested};
use tracing::warn;

use crate::{
    error::SubscriptionError,
    node::{Node, ReadPolicy},
    policy::{ContextPolicy, PolicyAgent},
    reactor::{fetch_gap::QueryGapFetcher, ReactorSubscription, ReactorUpdate},
    session::{ContextData, SessionSet},
    storage::StorageEngine,
};
use ankurah_signals::{Subscribe, SubscriptionGuard};
use std::{collections::HashMap, sync::Arc};

/// Owns one peer's reactor subscription and per-query credential sources.
pub struct SubscriptionHandler<CD: ContextData> {
    _peer_id: proto::EntityId,
    subscription: ReactorSubscription,
    _guard: SubscriptionGuard,
    /// Tracks each standing query's version and the credential source shared with its gap fetcher.
    /// Held through async installation and failure cleanup so removal cannot race an
    /// installation that would leave a reactor query without its credential source.
    queries: tokio::sync::Mutex<HashMap<proto::QueryId, StandingQuery<CD>>>,
}

struct StandingQuery<CD: ContextData> {
    /// Initial credential snapshot; peer session updates are not synchronized yet (#484).
    sessions: SessionSet<CD>,
    version: u32,
    // A retry may reuse both the query ID and version.
    opening: Arc<()>,
}

impl<CD: ContextData> SubscriptionHandler<CD> {
    pub(crate) fn new<SE, PA>(peer_id: proto::EntityId, node: &Node<SE, PA>, connection: Option<crate::connector::ConnectionId>) -> Self
    where
        SE: StorageEngine + Send + Sync + 'static,
        PA: PolicyAgent<ContextData = CD> + Send + Sync + 'static,
    {
        let subscription = node.reactor.subscribe();
        let weak_node = node.weak();
        let subscription_id = subscription.id();

        let guard = subscription.subscribe(move |update: ReactorUpdate| {
            tracing::info!("SubscriptionHandler[{}] received reactor update with {} items", peer_id, update.items.len());

            if let Some(node) = weak_node.upgrade() {
                tracing::debug!("SubscriptionHandler[{}] sending update to peer {}", peer_id, peer_id);
                node.publish_subscription(
                    peer_id,
                    connection,
                    update.items.into_iter().filter_map(|item| convert_item(&node, peer_id, subscription_id, item)),
                );
            }
        });

        Self { _peer_id: peer_id, subscription, _guard: guard, queries: tokio::sync::Mutex::new(HashMap::new()) }
    }

    /// Get the subscription ID for this peer.
    pub fn subscription_id(&self) -> crate::reactor::ReactorSubscriptionId { self.subscription.id() }

    /// Get a reference to the subscription for adding/removing predicates.
    pub fn subscription(&self) -> &ReactorSubscription { &self.subscription }

    /// Remove a query and its credential source even if reactor cleanup fails.
    pub async fn remove_predicate(&self, query_id: proto::QueryId) -> Result<(), SubscriptionError> {
        // A selection update must not reinstall the query between reactor and credential removal.
        // Reactor removal is synchronous and does not call back into this handler.
        let mut queries = self.queries.lock().await;
        let removed = self.subscription.remove_predicate(query_id);
        queries.remove(&query_id);
        removed
    }

    /// Handle a subscription request for this peer.
    pub async fn subscribe_query<SE, PA>(
        &self,
        node: &Node<SE, PA>,
        query_id: proto::QueryId,
        selection: ankql::ast::Selection<Resolved>,
        cdata: Option<&PA::ContextData>,
        version: u32,
        known_matches: Vec<proto::KnownEntity>,
    ) -> anyhow::Result<proto::NodeResponseBody>
    where
        SE: StorageEngine + Send + Sync + 'static,
        PA: PolicyAgent<ContextData = CD> + Send + Sync + 'static,
    {
        use futures::TryStreamExt;
        let (states, opening) = self.prepare_query(node, query_id, selection, cdata, version).await?;
        let credentials: Vec<_> = cdata.cloned().into_iter().collect();
        let deltas = match node.selection_deltas(&credentials, node.subscription_states(states), known_matches).try_collect().await {
            Ok(deltas) => deltas,
            Err(error) => {
                self.discard_failed_opening(query_id, &opening).await;
                return Err(error);
            }
        };
        Ok(proto::NodeResponseBody::QuerySubscribed { query_id, deltas })
    }

    // Capture the baseline under the subscription lock. Never keep that
    // lock while building bridges or waiting for transport credit.
    pub(crate) async fn prepare_query<SE, PA>(
        &self,
        node: &Node<SE, PA>,
        query_id: proto::QueryId,
        mut selection: ankql::ast::Selection<Resolved>,
        cdata: Option<&PA::ContextData>,
        version: u32,
    ) -> anyhow::Result<(Vec<crate::entity::Entity>, Arc<()>)>
    where
        SE: StorageEngine + Send + Sync + 'static,
        PA: PolicyAgent<ContextData = CD> + Send + Sync + 'static,
    {
        let mut queries = self.queries.lock().await;
        if version == 0 {
            return Err(anyhow::anyhow!("Invalid version 0 for subscription"));
        }
        let credentials: Vec<CD> = cdata.cloned().into_iter().collect();
        let policy = ContextPolicy::from_credentials(&node.policy_agent, &credentials);
        // Re-subscribes revalidate; #426 owns denied-update claw-back.
        selection.predicate = policy.filter_predicate(selection.predicate)?;

        let existing = queries.get(&query_id);
        if let Some(standing) = existing {
            anyhow::ensure!(
                version >= standing.version,
                "stale subscription version {version} for query {query_id}; current version is {}",
                standing.version
            );
        }
        let sessions = existing
            .filter(|s| s.sessions.current() == credentials)
            .map(|s| s.sessions.clone())
            .unwrap_or_else(|| cdata.cloned().map(SessionSet::from).unwrap_or_else(SessionSet::new));
        // Install under the same lock as replacement/removal. On a failed
        // installation, discard any partial reactor registration, including
        // an old credential source that is no longer authorized.
        match self.subscribe_query_inner(node, query_id, selection, &sessions, version).await {
            Ok(entities) => {
                let opening = Arc::new(());
                queries.insert(query_id, StandingQuery { sessions, version, opening: opening.clone() });
                Ok((entities, opening))
            }
            Err(error) => {
                queries.remove(&query_id);
                let _ = self.subscription.remove_predicate(query_id);
                Err(error)
            }
        }
    }

    pub(crate) async fn discard_failed_opening(&self, query_id: proto::QueryId, opening: &Arc<()>) {
        let mut queries = self.queries.lock().await;
        if queries.get(&query_id).is_some_and(|q| Arc::ptr_eq(&q.opening, opening)) {
            queries.remove(&query_id);
            let _ = self.subscription.remove_predicate(query_id);
        }
    }

    /// Install the query and capture its initial matches.
    async fn subscribe_query_inner<SE, PA>(
        &self,
        node: &Node<SE, PA>,
        query_id: proto::QueryId,
        selection: ankql::ast::Selection<Resolved>,
        sessions: &SessionSet<CD>,
        version: u32,
    ) -> anyhow::Result<Vec<crate::entity::Entity>>
    where
        SE: StorageEngine + Send + Sync + 'static,
        PA: PolicyAgent<ContextData = CD> + Send + Sync + 'static,
    {
        let context = crate::context::Context::new_weak(node, sessions.clone());
        let gap_fetcher = std::sync::Arc::new(QueryGapFetcher::new(context.clone(), ReadPolicy::LocalOnly));

        self.subscription.upsert_query(query_id, selection, gap_fetcher, context.0, version).await
    }
}

/// Convert a single ReactorUpdateItem to a SubscriptionUpdateItem.
fn convert_item<SE, PA>(
    node: &Node<SE, PA>,
    peer_id: proto::EntityId,
    subscription: crate::reactor::ReactorSubscriptionId,
    item: crate::reactor::ReactorUpdateItem,
) -> Option<proto::SubscriptionUpdateItem>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    // Convert entity to EntityState and attest it
    let entity_state = match item.entity.to_entity_state() {
        Ok(entity_state) => entity_state,
        Err(e) => {
            warn!("Failed to convert entity {} to EntityState for peer {}: {}", item.entity.id(), peer_id, e);
            return None;
        }
    };

    // A resident can change between reactor evaluation and a delayed gap
    // fill. Check the exact bytes being attested under a current query.
    use crate::reactor::LiveAccess;
    let access = node.reactor.live_access(subscription, &item, &entity_state);
    if access == LiveAccess::Denied {
        return None;
    }
    let attestation = node.policy_agent.attest_state(node, &entity_state);
    let attested_state = Attested::opt(entity_state, attestation);

    // Events should already be attested
    let attested_events = if access == LiveAccess::StateAndEvents { item.events } else { Vec::new() };

    // Determine content based on whether we have events
    let content = proto::UpdateContent::StateAndEvent(attested_state.into(), attested_events.into_iter().map(|e| e.into()).collect());

    // Convert predicate relevance from reactor types to proto types
    let predicate_relevance = item
        .predicate_relevance
        .into_iter()
        .map(|(pred_id, membership)| {
            let proto_membership = match membership {
                crate::reactor::MembershipChange::Initial => proto::MembershipChange::Initial,
                crate::reactor::MembershipChange::Add => proto::MembershipChange::Add,
                crate::reactor::MembershipChange::Remove => proto::MembershipChange::Remove,
            };
            (pred_id, proto_membership)
        })
        .collect();

    // Create subscription update item
    Some(proto::SubscriptionUpdateItem { entity_id: item.entity.id(), content, predicate_relevance })
}
