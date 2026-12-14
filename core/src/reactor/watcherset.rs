use crate::reactor::candidate_changes::CandidateChanges;
use crate::reactor::comparison_index::ComparisonIndex;
use crate::reactor::{AbstractEntity, ReactorSubscriptionId};
use crate::util::property_path::PropertyPathExt;
use ankql::ast::{PropertyPath, Resolved};
use ankurah_proto as proto;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

pub struct WatcherSet {
    /// Each property path has a ComparisonIndex so we can quickly find all subscriptions that care if a given value CHANGES (creation and deletion also count as change)
    index_watchers: HashMap<PropertyPath, ComparisonIndex<(ReactorSubscriptionId, proto::QueryId)>>,
    /// Membership predicates are indexed independently of property comparisons.
    membership_watchers: HashMap<proto::ComponentId, HashSet<(ReactorSubscriptionId, proto::QueryId)>>,
    wildcard_watchers: HashSet<(ReactorSubscriptionId, proto::QueryId)>,
    /// Index of subscriptions that presently match each entity, either by predicate or by entity subscription.
    /// This is used to quickly find all subscriptions that need to be notified when an entity changes.
    /// We have to maintain this to add and remove subscriptions when their matching state changes.
    entity_watchers: HashMap<ankurah_proto::EntityId, HashSet<EntityWatcherId>>,
}

impl WatcherSet {
    pub fn new() -> Self {
        Self {
            index_watchers: HashMap::new(),
            membership_watchers: HashMap::new(),
            wildcard_watchers: HashSet::new(),
            entity_watchers: HashMap::new(),
        }
    }
    /// Accumulate interested watchers for an entity change into CandidateChanges
    pub fn accumulate_interested_watchers<E: AbstractEntity, C>(
        &self,
        entity: &E,
        offset: usize,
        changes_arc: &Arc<Vec<C>>,
        candidates_by_sub: &mut BTreeMap<ReactorSubscriptionId, CandidateChanges<C>>,
    ) {
        let entity_id = AbstractEntity::id(entity);
        let memberships = AbstractEntity::memberships(entity);

        // Find subscriptions interested based on index watchers
        for (property_path, index_ref) in &self.index_watchers {
            if let Some(value) = property_path.extract_value(entity) {
                for (subscription_id, query_id) in index_ref.find_matching(value) {
                    candidates_by_sub
                        .entry(subscription_id)
                        .or_insert_with(|| CandidateChanges::new(changes_arc.clone()))
                        .add_query(query_id, offset);
                }
            }
        }

        for (subscription_id, query_id) in &self.wildcard_watchers {
            candidates_by_sub
                .entry(*subscription_id)
                .or_insert_with(|| CandidateChanges::new(changes_arc.clone()))
                .add_query(*query_id, offset);
        }

        // One entity change can affect queries through several memberships.
        for model in &memberships {
            if let Some(watchers) = self.membership_watchers.get(model) {
                for (subscription_id, query_id) in watchers.iter() {
                    candidates_by_sub
                        .entry(*subscription_id)
                        .or_insert_with(|| CandidateChanges::new(changes_arc.clone()))
                        .add_query(*query_id, offset);
                }
            }
        }

        // Check entity watchers
        if let Some(subscription_ids) = self.entity_watchers.get(&entity_id) {
            for sub_id in subscription_ids.iter() {
                match sub_id {
                    EntityWatcherId::Predicate(subscription_id, query_id) => {
                        candidates_by_sub
                            .entry(*subscription_id)
                            .or_insert_with(|| CandidateChanges::new(changes_arc.clone()))
                            .add_query(*query_id, offset);
                    }
                    EntityWatcherId::Subscription(subscription_id) => {
                        candidates_by_sub
                            .entry(*subscription_id)
                            .or_insert_with(|| CandidateChanges::new(changes_arc.clone()))
                            .add_entity(offset);
                    }
                }
            }
        }
    }

    /// Apply a watcher change
    pub fn apply_watcher_change(&mut self, change: WatcherChange) {
        match change {
            WatcherChange::Add { entity_id, subscription_id, query_id } => {
                self.entity_watchers.entry(entity_id).or_default().insert(EntityWatcherId::Predicate(subscription_id, query_id));
            }
            WatcherChange::Remove { entity_id, subscription_id, query_id } => {
                if let Some(watchers) = self.entity_watchers.get_mut(&entity_id) {
                    watchers.remove(&EntityWatcherId::Predicate(subscription_id, query_id));
                    if watchers.is_empty() {
                        self.entity_watchers.remove(&entity_id);
                    }
                }
            }
        }
    }

    /// Add entity subscription watcher for a subscription
    pub fn add_entity_subscription(&mut self, subscription_id: ReactorSubscriptionId, entity_id: proto::EntityId) {
        self.entity_watchers.entry(entity_id).or_default().insert(EntityWatcherId::Subscription(subscription_id));
    }

    /// Remove entity subscription watcher for a subscription
    pub fn remove_entity_subscription(&mut self, subscription_id: ReactorSubscriptionId, entity_id: proto::EntityId) {
        if let Some(watchers) = self.entity_watchers.get_mut(&entity_id) {
            watchers.remove(&EntityWatcherId::Subscription(subscription_id));
            if watchers.is_empty() {
                self.entity_watchers.remove(&entity_id);
            }
        }
    }

    /// Remove all of a dropped subscription's entity watches, including rows no longer in any result set.
    pub(crate) fn remove_subscription_entity_watchers(&mut self, subscription_id: ReactorSubscriptionId) {
        self.entity_watchers.retain(|_, watchers| {
            watchers.retain(|watcher| watcher.subscription_id() != subscription_id);
            !watchers.is_empty()
        });
    }

    /// Clear all query and entity watchers when the reactor closes.
    pub fn clear(&mut self) {
        self.index_watchers.clear();
        self.wildcard_watchers.clear();
        self.membership_watchers.clear();
        self.entity_watchers.clear();
    }

    /// Get references to internal data for debugging
    pub fn debug_data(
        &self,
    ) -> (
        &HashMap<PropertyPath, ComparisonIndex<(ReactorSubscriptionId, proto::QueryId)>>,
        &HashSet<(ReactorSubscriptionId, proto::QueryId)>,
        &HashMap<ankurah_proto::EntityId, HashSet<EntityWatcherId>>,
    ) {
        (&self.index_watchers, &self.wildcard_watchers, &self.entity_watchers)
    }

    /// Add predicate entity watcher for multiple entities
    pub fn add_predicate_entity_watchers(
        &mut self,
        subscription_id: ReactorSubscriptionId,
        query_id: proto::QueryId,
        entity_ids: impl IntoIterator<Item = proto::EntityId>,
    ) {
        for entity_id in entity_ids {
            self.entity_watchers.entry(entity_id).or_default().insert(EntityWatcherId::Predicate(subscription_id, query_id));
        }
    }

    /// Remove predicate entity watchers for entities that no longer match
    /// Returns list of entity_ids that should be removed from the entity cache
    pub fn cleanup_removed_predicate_watchers(
        &mut self,
        subscription_id: ReactorSubscriptionId,
        query_id: proto::QueryId,
        removed_entities: &[proto::EntityId],
    ) {
        for entity_id in removed_entities {
            if let Some(entity_watcher) = self.entity_watchers.get_mut(entity_id) {
                entity_watcher.remove(&EntityWatcherId::Predicate(subscription_id, query_id));
            }
        }
    }
    pub fn recurse_predicate_watchers(
        &mut self,
        predicate: &ankql::ast::Predicate<Resolved>,
        watcher_id: (ReactorSubscriptionId, proto::QueryId), // Should this be a tuple of (subscription_id, query_id) or just subscription_id?
        op: WatcherOp,
    ) {
        use ankql::ast::{Comparison, Predicate};
        match predicate {
            Predicate::Comparison { left, operator, right } => {
                // The index holds the operator as it reads from the property: `'m' < status` as `status > 'm'`
                if let Some((path, operator, literal)) = (Comparison { left, operator: *operator, right }).path_op_lit() {
                    let index = self.index_watchers.entry(path.clone()).or_default();

                    match op {
                        WatcherOp::Add => {
                            index.add((*literal).clone(), operator, watcher_id);
                        }
                        WatcherOp::Remove => {
                            index.remove((*literal).clone(), operator, watcher_id);
                        }
                    }
                } else {
                    // warn!("Unsupported predicate: {:?}", predicate);
                }
            }
            Predicate::And(left, right) => match required_membership(predicate) {
                // Every match belongs to `model`, so its membership watcher alone offers each of them.
                Some(model) => self.recurse_predicate_watchers(&Predicate::MemberOf(model), watcher_id, op),
                None => {
                    self.recurse_predicate_watchers(left, watcher_id, op);
                    self.recurse_predicate_watchers(right, watcher_id, op);
                }
            },
            Predicate::Or(left, right) => {
                self.recurse_predicate_watchers(left, watcher_id, op);
                self.recurse_predicate_watchers(right, watcher_id, op);
            }
            // Bandaid until the reactor's watchers are redesigned.
            // A NOT holds where its inner predicate does not, so the inner predicate's watchers need not wake the entities
            // it admits: it wakes its query on every change, and evaluation decides
            Predicate::Not(_) => self.recurse_predicate_watchers(&Predicate::True, watcher_id, op),
            Predicate::IsNull(_) => {
                unimplemented!("Not sure how to implement this")
            }
            Predicate::MemberOf(model) => {
                let set = self.membership_watchers.entry(*model).or_default();
                match op {
                    WatcherOp::Add => {
                        set.insert(watcher_id);
                    }
                    WatcherOp::Remove => {
                        set.remove(&watcher_id);
                    }
                }
            }
            Predicate::True => {
                let set = &mut self.wildcard_watchers;

                match op {
                    WatcherOp::Add => {
                        set.insert(watcher_id);
                    }
                    WatcherOp::Remove => {
                        set.remove(&watcher_id);
                    }
                }
            }
            Predicate::False => {
                // Matches nothing, ever: no index or wildcard watcher can make
                // an entity enter or leave the resultset, so Add installs
                // nothing and Remove has nothing to tear down. Predicate
                // algebra can legitimately produce False (fold rules,
                // assume_null, PolicyAgent::filter_predicate narrowing a
                // fully-denied principal), so this arm must be well-defined.
            }
            // Placeholder should be transformed before reaching this point
            Predicate::Placeholder => {
                // This should not happen in normal operation as Placeholder should be transformed
                // before being used in subscriptions
                unimplemented!("Placeholder should be transformed before reactor processing")
            }
        }
    }
}

/// A model that every match must belong to, found among the predicate's top-level conjuncts.
fn required_membership(predicate: &ankql::ast::Predicate<Resolved>) -> Option<proto::ComponentId> {
    match predicate {
        ankql::ast::Predicate::MemberOf(model) => Some(*model),
        ankql::ast::Predicate::And(left, right) => required_membership(left).or_else(|| required_membership(right)),
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum EntityWatcherId {
    Predicate(ReactorSubscriptionId, proto::QueryId),
    Subscription(ReactorSubscriptionId),
}

impl EntityWatcherId {
    pub fn subscription_id(&self) -> ReactorSubscriptionId {
        match self {
            EntityWatcherId::Predicate(sub_id, _) => *sub_id,
            EntityWatcherId::Subscription(sub_id) => *sub_id,
        }
    }
}

#[derive(Debug, Copy, Clone)]
pub enum WatcherOp {
    Add,
    Remove,
}

/// Represents a change to entity watchers that needs to be applied to the WatcherSet
#[derive(Debug, Clone)]
pub enum WatcherChange {
    /// Add an entity watcher (notify_change decides EntityWatcherId variant)
    Add { entity_id: proto::EntityId, subscription_id: ReactorSubscriptionId, query_id: proto::QueryId },
    /// Remove an entity watcher
    Remove { entity_id: proto::EntityId, subscription_id: ReactorSubscriptionId, query_id: proto::QueryId },
}

impl WatcherChange {
    /// Create a watcher change for adding an entity watcher
    pub fn add(entity_id: proto::EntityId, subscription_id: ReactorSubscriptionId, query_id: proto::QueryId) -> Self {
        Self::Add { entity_id, subscription_id, query_id }
    }

    /// Create a watcher change for removing an entity watcher
    pub fn remove(entity_id: proto::EntityId, subscription_id: ReactorSubscriptionId, query_id: proto::QueryId) -> Self {
        Self::Remove { entity_id, subscription_id, query_id }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{entity::LocalTrxEntity, property::backend::lww::LWWBackend, schema::SystemEpoch, selection::filter::evaluate_predicate};
    use ankql::ast::{ComparisonOperator, Expr, Predicate};
    use ankurah_core_types::Value;

    #[test]
    fn a_required_membership_is_the_only_watcher() {
        let model = proto::ComponentId::EntityId(proto::EntityId::from_bytes([3; 32]));
        let other = proto::ComponentId::EntityId(proto::EntityId::from_bytes([4; 32]));
        let watcher = (ReactorSubscriptionId::new(), proto::QueryId::new());
        for rest in [Predicate::True, Predicate::Not(Box::new(Predicate::MemberOf(other)))] {
            let predicate = Predicate::And(Box::new(Predicate::MemberOf(model)), Box::new(rest));
            let mut watchers = WatcherSet::new();
            watchers.recurse_predicate_watchers(&predicate, watcher, WatcherOp::Add);
            assert!(watchers.wildcard_watchers.is_empty() && watchers.index_watchers.is_empty());
            assert!(watchers.membership_watchers[&model].contains(&watcher));
            watchers.recurse_predicate_watchers(&predicate, watcher, WatcherOp::Remove);
            assert!(watchers.membership_watchers[&model].is_empty());
        }
    }

    #[test]
    fn json_subpaths_use_the_same_index_key_as_resolved_literals() -> anyhow::Result<()> {
        let property = proto::EntityId::from_bytes([2; 32]);
        let path = PropertyPath::registered(property, "data", vec!["nested".into(), "key".into()]);
        let model = proto::ComponentId::EntityId(proto::EntityId::from_bytes([3; 32]));
        let pending = LocalTrxEntity::new(
            None,
            proto::AuthorId::Unknown,
            SystemEpoch::allocate(),
            Arc::new(std::sync::atomic::AtomicBool::new(true)),
        );
        pending.add_membership(model)?;
        let backend = pending.get_backend::<LWWBackend>()?;
        let entity = pending.read();
        let subscription = ReactorSubscriptionId::new();
        let query = proto::QueryId::new();
        let changes = Arc::new(vec![entity.clone()]);

        for leaf in [serde_json::json!("active"), serde_json::json!(true), serde_json::json!(u64::MAX)] {
            let json = serde_json::json!({ "nested": { "key": leaf } });
            let predicate = Predicate::Comparison {
                left: Box::new(Expr::Path(path.clone())),
                operator: ComparisonOperator::Equal,
                right: Box::new(Expr::Literal(Value::Json(leaf.clone()))),
            };
            let mut watchers = WatcherSet::new();
            watchers.recurse_predicate_watchers(&predicate, (subscription, query), WatcherOp::Add);
            for value in [Value::Json(json.clone()), Value::Binary(serde_json::to_vec(&json)?)] {
                backend.set(proto::PropertyId::EntityId(property), Some(value));
                assert!(evaluate_predicate(&entity, &predicate)?);
                let mut candidates = BTreeMap::new();
                watchers.accumulate_interested_watchers(&entity, 0, &changes, &mut candidates);
                assert_eq!(candidates[&subscription].query_iter().map(|candidate| *candidate.query_id).collect::<Vec<_>>(), vec![query]);
            }
        }
        Ok(())
    }

    /// `'open' < status` is watched as `status > 'open'`: a status above 'open' wakes the query, one below does not. A
    /// NOT wakes its query on every change, so its negation in either writing hears a status below 'open', which it
    /// admits.
    #[test]
    fn comparisons_are_watched_as_they_read_from_the_property_and_negations_on_every_change() -> anyhow::Result<()> {
        let property = proto::EntityId::from_bytes([2; 32]);
        let status = || Box::new(Expr::Path(PropertyPath::registered(property, "status", vec![])));
        let open = || Box::new(Expr::Literal(Value::String("open".into())));
        let literal_first = Predicate::Comparison { left: open(), operator: ComparisonOperator::LessThan, right: status() };
        let path_first = Predicate::Comparison { left: status(), operator: ComparisonOperator::GreaterThan, right: open() };
        let pending = LocalTrxEntity::new(
            None,
            proto::AuthorId::Unknown,
            SystemEpoch::allocate(),
            Arc::new(std::sync::atomic::AtomicBool::new(true)),
        );
        let backend = pending.get_backend::<LWWBackend>()?;
        let entity = pending.read();
        let changes = Arc::new(vec![entity.clone()]);
        for (predicate, wakes) in [
            (literal_first.clone(), [("paused", true), ("done", false)]),
            (Predicate::Not(Box::new(literal_first)), [("paused", true), ("done", true)]),
            (Predicate::Not(Box::new(path_first)), [("paused", true), ("done", true)]),
        ] {
            let (subscription, query) = (ReactorSubscriptionId::new(), proto::QueryId::new());
            let mut watchers = WatcherSet::new();
            watchers.recurse_predicate_watchers(&predicate, (subscription, query), WatcherOp::Add);
            for (status, woken) in wakes {
                backend.set(proto::PropertyId::EntityId(property), Some(Value::String(status.into())));
                let mut candidates = BTreeMap::new();
                watchers.accumulate_interested_watchers(&entity, 0, &changes, &mut candidates);
                assert_eq!(candidates.contains_key(&subscription), woken, "{predicate:?} at status {status}");
            }
        }
        Ok(())
    }
}
