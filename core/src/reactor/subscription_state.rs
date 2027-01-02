use crate::internal::prelude::*;
use crate::reactor::{
    AbstractEntity, CandidateChanges, ChangeNotification, LocalEntitySource, MembershipChange, ReactorSubscriptionId, ReactorUpdate,
    ReactorUpdateItem,
};
use crate::selection::filter::{evaluate_predicate, Filterable};
use ankql::ast::{Predicate, Resolved};
use futures::future;
use indexmap::IndexMap;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use tracing::debug;

/// Collects query updates into a `Vec`, or discards them through `()`.
pub(super) trait UpdateItemAccumulator<E> {
    fn push_initial(&mut self, entity: &E, query_id: proto::QueryId);
    fn push_remove(&mut self, entity: &E, query_id: proto::QueryId);
}

impl<E: Clone, Ev> UpdateItemAccumulator<E> for Vec<ReactorUpdateItem<E, Ev>> {
    fn push_initial(&mut self, entity: &E, query_id: proto::QueryId) {
        Vec::push(
            self,
            ReactorUpdateItem { entity: entity.clone(), events: vec![], predicate_relevance: vec![(query_id, MembershipChange::Initial)] },
        );
    }

    fn push_remove(&mut self, entity: &E, query_id: proto::QueryId) {
        Vec::push(
            self,
            ReactorUpdateItem { entity: entity.clone(), events: vec![], predicate_relevance: vec![(query_id, MembershipChange::Remove)] },
        );
    }
}

impl<E> UpdateItemAccumulator<E> for () {
    fn push_initial(&mut self, _entity: &E, _query_id: proto::QueryId) {}
    fn push_remove(&mut self, _entity: &E, _query_id: proto::QueryId) {}
}

struct GapFill<E: AbstractEntity> {
    query_id: proto::QueryId,
    version: u32,
    fetcher: Arc<dyn crate::reactor::fetch_gap::GapFetcher<E>>,
    selection: ankql::ast::Selection<Resolved>,
    last_entity: Option<E>,
    size: usize,
}

/// State for a single predicate within a subscription
pub(super) struct QueryState<E: AbstractEntity + Filterable + Send + 'static> {
    // TODO make this a clonable PredicateSubscription and store it instead of the channel?
    /// None before initialization.
    pub(crate) selection: Option<ankql::ast::Selection<Resolved>>,
    pub(crate) gap_fetcher: std::sync::Arc<dyn crate::reactor::fetch_gap::GapFetcher<E>>, // For filling gaps when LIMIT is applied
    pub(crate) source: Arc<dyn LocalEntitySource<E>>,
    // I think we need to move these out of PredicateState and into WatcherState
    pub(crate) paused: bool, // When true, skip notifications (used during initialization and updates)
    pub(crate) resultset: EntityResultSet<E>,
    pub(crate) version: u32,
}

impl<E: AbstractEntity + Filterable + Send + 'static> QueryState<E> {
    fn gap_size(&self) -> usize { self.resultset.get_limit().map_or(0, |limit| limit.saturating_sub(self.resultset.len())) }

    /// Claim the gap under the subscription lock so a concurrent update won't start a second refill.
    fn take_gap(&self, query_id: proto::QueryId) -> Option<GapFill<E>> {
        if !self.resultset.is_gap_dirty() {
            return None;
        }
        self.resultset.clear_gap_dirty();
        let size = self.gap_size();
        if size == 0 {
            return None;
        }
        Some(GapFill {
            query_id,
            version: self.version,
            fetcher: self.gap_fetcher.clone(),
            selection: self.selection.clone()?,
            last_entity: self.resultset.last_entity(),
            size,
        })
    }
}

// We would call this ReactorSubscription, but that name is reserved for the public API
// so instead we will call it Subscription and just scope it to the reactor package
pub(super) struct Subscription<E: AbstractEntity + Filterable + Send + 'static, Ev>(Arc<Inner<E, Ev>>);

impl<E: AbstractEntity + Filterable + Send + 'static, Ev> Clone for Subscription<E, Ev> {
    fn clone(&self) -> Self { Self(self.0.clone()) }
}

impl<E: AbstractEntity + Filterable + Send + 'static, Ev> std::ops::Deref for Subscription<E, Ev> {
    type Target = Inner<E, Ev>;
    fn deref(&self) -> &Self::Target { &self.0 }
}

impl<E: AbstractEntity + Filterable + Send + 'static, Ev> Subscription<E, Ev> {
    /// Get the subscription ID
    pub fn id(&self) -> ReactorSubscriptionId { self.0.id }
}

pub(super) struct Inner<E: AbstractEntity + Filterable + Send + 'static, Ev> {
    pub(super) id: ReactorSubscriptionId,
    state: std::sync::Mutex<State<E, Ev>>,
    watcher_set: Arc<std::sync::Mutex<crate::reactor::watcherset::WatcherSet>>,
}
struct State<E: AbstractEntity + Filterable + Send + 'static, Ev> {
    closed: bool,
    pub(crate) queries: HashMap<proto::QueryId, QueryState<E>>,
    /// One inbox per in-flight fetch, keyed by a temporary query ID so a replacement
    /// can load while the current query stays live. The latest change for each entity
    /// supersedes its fetched row before the new results are installed.
    inboxes: HashMap<proto::QueryId, IndexMap<proto::EntityId, E>>,
    /// Explicit entity subscriptions, independent of the matches in `queries`.
    pub(crate) entity_subscriptions: HashSet<proto::EntityId>,
    // not sure if we actually need this
    pub(crate) entities: HashMap<proto::EntityId, E>,
    pub(crate) broadcast: ankurah_signals::broadcast::Broadcast<ReactorUpdate<E, Ev>>,
}

/// Each read watches under its own ID so an existing query can keep running
/// until its replacement is ready. Dropping a cancelled read removes its watcher.
pub(super) struct QueryInbox<'a, E: AbstractEntity + Filterable + Send + 'static, Ev> {
    subscription: &'a Subscription<E, Ev>,
    id: proto::QueryId,
    predicate: &'a Predicate<Resolved>,
}

impl<E: AbstractEntity + Filterable + Send + 'static, Ev> QueryInbox<'_, E, Ev> {
    /// Hold the notification lock from here until the live query is installed.
    pub(super) fn merge_into(self, entities: &mut Vec<E>) {
        let changes = self.subscription.state.lock().unwrap().inboxes.remove(&self.id);
        if let Some(changes) = changes.filter(|changes| !changes.is_empty()) {
            entities.retain(|entity| !changes.contains_key(&entity.id()));
            entities.extend(changes.into_values());
        }
    }
}

impl<E: AbstractEntity + Filterable + Send + 'static, Ev> Drop for QueryInbox<'_, E, Ev> {
    fn drop(&mut self) {
        self.subscription.state.lock().unwrap().inboxes.remove(&self.id);
        let mut watchers = self.subscription.watcher_set.lock().unwrap();
        watchers.watch_predicate(self.predicate, (self.subscription.id(), self.id), super::watcherset::WatcherOp::Remove);
    }
}

impl<E: AbstractEntity + Filterable + Send + 'static, Ev: Clone + Send + 'static> Subscription<E, Ev> {
    pub fn new(
        broadcast: ankurah_signals::broadcast::Broadcast<ReactorUpdate<E, Ev>>,
        watcher_set: Arc<std::sync::Mutex<crate::reactor::watcherset::WatcherSet>>,
    ) -> Self {
        Self(Arc::new(Inner {
            id: ReactorSubscriptionId::new(),
            state: std::sync::Mutex::new(State {
                closed: false,
                queries: HashMap::new(),
                inboxes: HashMap::new(),
                entity_subscriptions: HashSet::new(),
                entities: HashMap::new(),
                broadcast,
            }),
            watcher_set,
        }))
    }

    pub(super) fn watch_during_fetch<'a>(&'a self, predicate: &'a Predicate<Resolved>) -> QueryInbox<'a, E, Ev> {
        let id = proto::QueryId::new();
        self.state.lock().unwrap().inboxes.insert(id, IndexMap::new());
        self.update_predicate_watchers(id, None, predicate);
        QueryInbox { subscription: self, id, predicate }
    }

    /// Snapshot the relevant credential sources under the lock. Perform
    /// policy checks outside it. A removal is no longer in its result set.
    pub(super) fn live_sources(
        &self,
        entity: proto::EntityId,
        relevance: &[(proto::QueryId, MembershipChange)],
    ) -> Vec<Arc<dyn LocalEntitySource<E>>> {
        let state = self.state.lock().unwrap();
        state
            .queries
            .iter()
            .filter(|(id, query)| {
                !query.paused && (query.resultset.contains_key(&entity) || relevance.iter().any(|(query, _)| query == *id))
            })
            .map(|(_, query)| query.source.clone())
            .collect()
    }

    /// Add entity subscription
    pub fn add_entity_subscription(&self, entity_id: proto::EntityId) {
        let mut state = self.state.lock().unwrap();
        if !state.closed {
            state.entity_subscriptions.insert(entity_id);
        }
    }

    /// Remove entity subscription
    pub fn remove_entity_subscription(&self, entity_id: proto::EntityId) {
        let mut state = self.state.lock().unwrap();
        state.entity_subscriptions.remove(&entity_id);
    }

    /// Clear current results when the reactor closes.
    pub fn close(&self) {
        let (queries, entities, broadcast) = {
            let mut state = self.state.lock().unwrap();
            state.closed = true;
            state.inboxes.clear();
            state.entity_subscriptions.clear();
            (std::mem::take(&mut state.queries), std::mem::take(&mut state.entities), state.broadcast.clone())
        };

        // Resultset listeners can drop subscription handles and reenter cleanup.
        // Detach the state before notifying them or dropping query-owned values.
        let mut update_items = Vec::new();
        for (query_id, query_state) in queries {
            for entity_id in query_state.resultset.keys() {
                if let Some(entity) = entities.get(&entity_id).filter(|entity| query_state.source.can_read(entity)) {
                    update_items.push(ReactorUpdateItem {
                        entity: entity.clone(),
                        events: vec![],
                        predicate_relevance: vec![(query_id, MembershipChange::Remove)],
                    });
                }
            }
            query_state.resultset.set_loaded(false);
            query_state.resultset.clear();
        }

        if !update_items.is_empty() {
            broadcast.send(ReactorUpdate { items: update_items });
        }
    }

    /// Get the number of queries for debugging
    pub fn queries_len(&self) -> usize {
        let state = self.state.lock().unwrap();
        state.queries.len()
    }

    /// Mark the resultset as loaded if the query is still registered at `version`.
    /// Otherwise return `false` so the caller skips publishing stale results.
    pub(super) fn mark_loaded_if_current(&self, query_id: proto::QueryId, version: u32) -> bool {
        let state = self.state.lock().unwrap();
        let Some(query) = state.queries.get(&query_id).filter(|query| query.version == version) else {
            return false;
        };

        // Mark loaded before close can detach the query, then notify outside the state lock.
        let resultset = query.resultset.clone();
        let mut write = resultset.write();
        write.set_loaded(true);
        drop(state);
        true
    }

    /// Preserve the result set on replacement, but bind reads and gap fills
    /// to the new registration's credentials. Returns whether it was inserted.
    pub fn ensure_query_registered(
        &self,
        query_id: proto::QueryId,
        new_resultset: impl FnOnce() -> EntityResultSet<E>,
        gap_fetcher: std::sync::Arc<dyn crate::reactor::fetch_gap::GapFetcher<E>>,
        source: Arc<dyn LocalEntitySource<E>>,
    ) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.closed {
            return false;
        }
        if let Some(query) = state.queries.get_mut(&query_id) {
            query.gap_fetcher = gap_fetcher;
            query.source = source;
            return false;
        }
        let resultset = new_resultset();
        state.queries.insert(query_id, QueryState { selection: None, gap_fetcher, source, paused: false, resultset, version: 0 });
        true
    }

    /// Update predicate watchers for a query (index/wildcard watchers)
    /// If old_predicate is None, only adds watchers (for initial setup)
    /// If old_predicate is Some, removes old watchers and adds new ones
    pub fn update_predicate_watchers(
        &self,
        query_id: proto::QueryId,
        old_predicate: Option<&ankql::ast::Predicate<Resolved>>,
        new_predicate: &ankql::ast::Predicate<Resolved>,
    ) {
        let mut watcher_set = self.watcher_set.lock().unwrap();
        let watcher_id = (self.id, query_id);

        if let Some(old_pred) = old_predicate {
            watcher_set.watch_predicate(old_pred, watcher_id, crate::reactor::watcherset::WatcherOp::Remove);
        }
        watcher_set.watch_predicate(new_predicate, watcher_id, crate::reactor::watcherset::WatcherOp::Add);
    }

    /// Update a query, returning entities newly added to its result set.
    pub fn update_query<A: UpdateItemAccumulator<E>>(
        &self,
        query_id: proto::QueryId,
        selection: ankql::ast::Selection<Resolved>,
        included_entities: Vec<E>,
        version: u32,
        reactor_updates: &mut A,
    ) -> anyhow::Result<Vec<E>> {
        let mut state_guard = self.state.lock().unwrap();
        let state = &mut *state_guard;

        let query_state = state.queries.get_mut(&query_id).ok_or_else(|| anyhow::anyhow!("Query not found for update"))?;
        let is_first_update = query_state.selection.is_none();
        let old_selection = query_state.selection.replace(selection.clone());

        // Update resultset configuration
        query_state.resultset.order_by(
            selection
                .order_by
                .map(|ob| crate::reactor::build_key_spec_from_selection(ob.as_slice(), &query_state.resultset))
                .transpose()?,
        );

        if is_first_update || old_selection.as_ref().map(|s| s.limit) != Some(selection.limit) {
            query_state.resultset.limit(selection.limit.map(|l| l as usize));
        }

        let mut rw_resultset = query_state.resultset.write();
        let mut newly_added: Vec<E> = Vec::new();

        rw_resultset.mark_all_dirty();

        for entity in included_entities {
            if evaluate_predicate(&entity, &selection.predicate).unwrap_or(false) && query_state.source.can_read(&entity) {
                let entity_id = AbstractEntity::id(&entity);

                if !rw_resultset.contains(&entity_id) {
                    rw_resultset.add(entity.clone());
                    newly_added.push(entity);
                }
            }
        }

        // A concurrent addition can displace a fetched row from a limited result.
        if selection.limit.is_some() {
            newly_added.retain(|entity| rw_resultset.contains(&entity.id()));
        }
        for entity in &newly_added {
            state.entities.insert(entity.id(), entity.clone());
            reactor_updates.push_initial(entity, query_id);
        }

        rw_resultset.retain_dirty(|entity| {
            let can_read = query_state.source.can_read(entity);
            if can_read && evaluate_predicate(entity, &selection.predicate).unwrap_or(false) {
                return true;
            };
            let entity_id = entity.id();
            tracing::debug!("Entity {:?} no longer matches predicate", entity_id);

            if can_read {
                reactor_updates.push_remove(entity, query_id);
            }
            false
        });

        query_state.paused = false;
        query_state.version = version;

        drop(rw_resultset);

        drop(state_guard);

        let should_update_watchers = is_first_update || old_selection.as_ref().is_some_and(|old| old.predicate != selection.predicate);

        if should_update_watchers {
            let old_pred = old_selection.as_ref().map(|s| &s.predicate);
            self.update_predicate_watchers(query_id, old_pred, &selection.predicate);
        }

        Ok(newly_added)
    }

    /// Send ReactorUpdate with the given items
    pub fn send_update(&self, items: Vec<ReactorUpdateItem<E, Ev>>) {
        let broadcast = self.state.lock().unwrap().broadcast.clone();
        broadcast.send(ReactorUpdate { items });
    }

    /// Remove a query and return its state for cleanup
    pub fn remove_query(&self, query_id: proto::QueryId) -> Option<QueryState<E>> {
        let mut state = self.state.lock().unwrap();
        state.queries.remove(&query_id)
    }

    /// Get all queries for cleanup (used by unsubscribe)
    pub fn take_all_queries(&self) -> HashMap<proto::QueryId, QueryState<E>> {
        let mut state = self.state.lock().unwrap();
        std::mem::take(&mut state.queries)
    }

    /// Evaluate candidate changes for this subscription and spawn gap filling/notification task
    pub fn evaluate_changes<C: ChangeNotification<Entity = E, Event = Ev>>(self, candidates: CandidateChanges<C>) {
        let mut items: IndexMap<proto::EntityId, ReactorUpdateItem<E, Ev>> = IndexMap::new();

        // Take the state lock once for all evaluations
        let mut state_guard = self.state.lock().unwrap();
        let state = &mut *state_guard;

        // Process query-specific candidates using direct lookup
        for query_candidate in candidates.query_iter() {
            let query_id = *query_candidate.query_id;

            if let Some(inbox) = state.inboxes.get_mut(&query_id) {
                for change in query_candidate.iter() {
                    let entity = change.entity();
                    inbox.insert(entity.id(), entity.clone());
                }
                continue;
            }

            // Direct lookup - skip if query doesn't exist or is paused
            let query_state = match state.queries.get_mut(&query_id) {
                Some(qs) if !qs.paused => qs,
                _ => continue,
            };

            let selection = query_state.selection.as_ref().expect("evaluate_changes called before update_query");
            debug!("\tevaluate_changes query: {} {:?}", query_id, selection);

            // Process all candidate changes for this query
            for change in query_candidate.iter() {
                let entity = change.entity();
                let entity_id = AbstractEntity::id(entity);

                debug!("Subscription {} evaluating entity {} for query {}", self.id(), entity_id, query_id);

                let can_read = query_state.source.can_read(entity);
                let matches = can_read && evaluate_predicate(entity, &selection.predicate).unwrap_or(false);
                let did_match = query_state.resultset.contains_key(&entity_id);

                // Process membership change in one match
                let membership_change = match (did_match, matches) {
                    (false, true) => {
                        // Entity now matches - add to matching set
                        let entity_clone = entity.clone();
                        query_state.resultset.write().add(entity_clone.clone());
                        state.entities.insert(entity_id, entity_clone);
                        Some(MembershipChange::Add)
                    }
                    (true, false) => {
                        // Entity no longer matches - remove from matching set
                        query_state.resultset.write().remove(entity_id);
                        Some(MembershipChange::Remove)
                    }
                    _ => None,
                };

                // Emit if matches, matched before, or explicitly subscribed
                let entity_subscribed = state.entity_subscriptions.contains(&entity_id);
                // Removal currently carries state too; never send a newly denied state (#426 owns claw-back).
                if can_read && (matches || did_match || entity_subscribed) {
                    let item = items.entry(entity_id).or_insert_with(|| ReactorUpdateItem {
                        entity: entity.clone(),
                        events: change.events().to_vec(),
                        predicate_relevance: Vec::new(),
                    });

                    if let Some(mc) = membership_change {
                        item.predicate_relevance.push((query_id, mc));
                    }
                }
            }
        }

        // Process entity-level subscriptions not covered by query processing
        for change in candidates.entity_iter() {
            let entity = change.entity();
            let entity_id = AbstractEntity::id(entity);

            if state.entity_subscriptions.contains(&entity_id) && !items.contains_key(&entity_id) {
                items.entry(entity_id).or_insert(ReactorUpdateItem {
                    entity: entity.clone(),
                    events: change.events().to_vec(),
                    predicate_relevance: Vec::new(),
                });
            }
        }

        // Collect gap fill data while we have the state lock
        let gaps_to_fill: Vec<_> = state.queries.iter().filter_map(|(&id, query)| query.take_gap(id)).collect();
        let broadcast = state.broadcast.clone();

        // Drop the state lock before spawning
        drop(state_guard);

        // Spawn background task for gap filling and notification
        let update_items: Vec<ReactorUpdateItem<E, Ev>> = items.into_values().collect();
        if !gaps_to_fill.is_empty() {
            crate::task::spawn(self.clone().fill_gaps_and_notify(update_items, gaps_to_fill, broadcast));
        } else if !update_items.is_empty() {
            broadcast.send(ReactorUpdate { items: update_items });
        }
    }

    /// Fill any gap left by installing this query version.
    pub(super) async fn fill_query_gap(&self, query_id: proto::QueryId, version: u32) -> Vec<E> {
        let gap = {
            let state = self.state.lock().unwrap();
            state.queries.get(&query_id).filter(|query| query.version == version).and_then(|query| query.take_gap(query_id))
        };
        match gap {
            Some(gap) => self.fill_gap(gap).await,
            None => Vec::new(),
        }
    }

    async fn fill_gap(&self, gap: GapFill<E>) -> Vec<E> {
        let mut candidates = Vec::new();
        let mut retried = false;
        loop {
            match gap.fetcher.fetch_gap(&gap.selection, gap.last_entity.as_ref(), gap.size).await {
                Ok(rows) => candidates.extend(rows),
                Err(e) => tracing::warn!("Gap filling failed for query {}: {}", gap.query_id, e),
            }

            // Serialize validation and insertion with change delivery, never the fetch itself.
            let state = self.state.lock().unwrap();
            let Some(query) = state.queries.get(&gap.query_id) else { return Vec::new() };
            // A removed query ID can be reused with a fresh fetcher and the same version.
            if query.version != gap.version || !Arc::ptr_eq(&query.gap_fetcher, &gap.fetcher) {
                return Vec::new();
            }

            let fetched = candidates.len();
            candidates
                .retain(|entity| query.source.can_read(entity) && evaluate_predicate(entity, &gap.selection.predicate).unwrap_or(false));
            // Retry from the original cursor once. A source that keeps returning stale rows must not spin.
            if !retried && candidates.len() < fetched && candidates.len() < query.gap_size() {
                retried = true;
                continue;
            }

            let resultset = query.resultset.clone();
            let mut write = resultset.write();
            candidates.retain(|entity| write.add(entity.clone()));
            candidates.retain(|entity| write.contains(&entity.id()));
            drop(state);
            return candidates;
        }
    }

    async fn fill_gaps_and_notify(
        self,
        mut items: Vec<ReactorUpdateItem<E, Ev>>,
        gaps: Vec<GapFill<E>>,
        broadcast: ankurah_signals::broadcast::Broadcast<ReactorUpdate<E, Ev>>,
    ) {
        let fills = gaps.into_iter().map(|gap| async {
            let id = gap.query_id;
            (id, self.fill_gap(gap).await)
        });
        for (query_id, entities) in future::join_all(fills).await {
            for entity in entities {
                items.push(ReactorUpdateItem { entity, events: vec![], predicate_relevance: vec![(query_id, MembershipChange::Add)] });
            }
        }

        if !items.is_empty() {
            broadcast.send(ReactorUpdate { items });
        }
    }
}
