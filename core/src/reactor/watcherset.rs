use crate::reactor::candidate_changes::CandidateChanges;
use crate::reactor::comparison_index::ComparisonIndex;
use crate::reactor::{AbstractEntity, ReactorSubscriptionId};
use crate::util::property_path::PropertyPathExt;
use ankql::ast::{PropertyPath, Resolved};
use ankurah_proto as proto;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

pub(super) type QueryWatcher = (ReactorSubscriptionId, proto::QueryId);

pub struct WatcherSet {
    generation: u64,
    registered: HashMap<QueryWatcher, u64>,
    /// Each property path has a ComparisonIndex so we can quickly find all subscriptions that care if a given value CHANGES (creation and deletion also count as change)
    index_watchers: HashMap<PropertyPath, ComparisonIndex<QueryWatcher>>,
    /// Membership predicates are indexed independently of property comparisons.
    membership_watchers: HashMap<proto::ComponentId, HashSet<QueryWatcher>>,
    wildcard_watchers: HashSet<QueryWatcher>,
    /// Only explicit subscriptions by ID. Queries route through their predicates.
    entity_watchers: HashMap<proto::EntityId, HashSet<ReactorSubscriptionId>>,
}

impl WatcherSet {
    pub fn new() -> Self {
        Self {
            generation: 0,
            registered: HashMap::new(),
            index_watchers: HashMap::new(),
            membership_watchers: HashMap::new(),
            wildcard_watchers: HashSet::new(),
            entity_watchers: HashMap::new(),
        }
    }

    pub(super) fn generation(&self) -> u64 { self.generation }

    /// A query installed during a write could have read the previous state.
    /// Offer it the committed change even if the new value no longer matches.
    pub(super) fn registered_since(&self, generation: u64) -> Vec<QueryWatcher> {
        if generation == self.generation {
            return Vec::new();
        }
        self.registered.iter().filter_map(|(&id, &at)| (at > generation).then_some(id)).collect()
    }

    pub(super) fn visit_indexed_watchers<E: AbstractEntity>(&self, entity: &E, mut visit: impl FnMut(QueryWatcher)) {
        for (path, index) in &self.index_watchers {
            if let Some(value) = path.extract_value(entity) {
                index.find_matching(value).for_each(&mut visit);
            }
        }
        for model in entity.memberships() {
            if let Some(watchers) = self.membership_watchers.get(&model) {
                watchers.iter().copied().for_each(&mut visit);
            }
        }
    }

    pub(super) fn accumulate_interested_watchers<C>(
        &self,
        entity_id: proto::EntityId,
        staged: impl IntoIterator<Item = QueryWatcher>,
        offset: usize,
        changes_arc: &Arc<Vec<C>>,
        candidates_by_sub: &mut BTreeMap<ReactorSubscriptionId, CandidateChanges<C>>,
    ) {
        // CandidateChanges deduplicates offsets when both sides match the same query.
        let mut add_query = |(subscription_id, query_id)| {
            candidates_by_sub
                .entry(subscription_id)
                .or_insert_with(|| CandidateChanges::new(changes_arc.clone()))
                .add_query(query_id, offset);
        };
        staged.into_iter().for_each(&mut add_query);
        self.wildcard_watchers.iter().copied().for_each(&mut add_query);

        if let Some(subscriptions) = self.entity_watchers.get(&entity_id) {
            for &id in subscriptions {
                candidates_by_sub.entry(id).or_insert_with(|| CandidateChanges::new(changes_arc.clone())).add_entity(offset);
            }
        }
    }

    /// Add entity subscription watcher for a subscription
    pub fn add_entity_subscription(&mut self, subscription_id: ReactorSubscriptionId, entity_id: proto::EntityId) {
        self.entity_watchers.entry(entity_id).or_default().insert(subscription_id);
    }

    /// Remove entity subscription watcher for a subscription
    pub fn remove_entity_subscription(&mut self, subscription_id: ReactorSubscriptionId, entity_id: proto::EntityId) {
        if let Some(watchers) = self.entity_watchers.get_mut(&entity_id) {
            watchers.remove(&subscription_id);
            if watchers.is_empty() {
                self.entity_watchers.remove(&entity_id);
            }
        }
    }

    /// Remove all of a dropped subscription's explicit entity watches.
    pub(crate) fn remove_subscription_entity_watchers(&mut self, subscription_id: ReactorSubscriptionId) {
        self.entity_watchers.retain(|_, watchers| {
            watchers.remove(&subscription_id);
            !watchers.is_empty()
        });
    }

    /// Clear all query and entity watchers when the reactor closes.
    pub fn clear(&mut self) {
        self.registered.clear();
        self.index_watchers.clear();
        self.wildcard_watchers.clear();
        self.membership_watchers.clear();
        self.entity_watchers.clear();
    }

    /// Get references to internal data for debugging
    pub fn debug_data(
        &self,
    ) -> (
        &HashMap<PropertyPath, ComparisonIndex<QueryWatcher>>,
        &HashSet<QueryWatcher>,
        &HashMap<proto::EntityId, HashSet<ReactorSubscriptionId>>,
    ) {
        (&self.index_watchers, &self.wildcard_watchers, &self.entity_watchers)
    }

    pub(super) fn watch_predicate(&mut self, predicate: &ankql::ast::Predicate<Resolved>, watcher_id: QueryWatcher, op: WatcherOp) {
        match op {
            WatcherOp::Add => {
                self.generation += 1;
                self.registered.insert(watcher_id, self.generation);
            }
            WatcherOp::Remove => {
                self.registered.remove(&watcher_id);
            }
        }
        self.recurse_predicate_watchers(predicate, watcher_id, op);
    }

    fn recurse_predicate_watchers(&mut self, predicate: &ankql::ast::Predicate<Resolved>, watcher_id: QueryWatcher, op: WatcherOp) {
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
                    // Even an unindexed comparison needs to see departures.
                    self.recurse_predicate_watchers(&Predicate::True, watcher_id, op);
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

#[derive(Debug, Copy, Clone)]
pub enum WatcherOp {
    Add,
    Remove,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{entity::LocalTrxEntity, property::backend::lww::LWWBackend, schema::NodeEpoch, selection::filter::evaluate_predicate};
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
        let pending =
            LocalTrxEntity::new(proto::AuthorId::Unknown, NodeEpoch::allocate(), Arc::new(std::sync::atomic::AtomicBool::new(true)));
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
                let mut matched = Vec::new();
                watchers.visit_indexed_watchers(&entity, |query| matched.push(query));
                watchers.accumulate_interested_watchers(entity.id(), matched, 0, &changes, &mut candidates);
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
        let pending =
            LocalTrxEntity::new(proto::AuthorId::Unknown, NodeEpoch::allocate(), Arc::new(std::sync::atomic::AtomicBool::new(true)));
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
                let mut matched = Vec::new();
                watchers.visit_indexed_watchers(&entity, |query| matched.push(query));
                watchers.accumulate_interested_watchers(entity.id(), matched, 0, &changes, &mut candidates);
                assert_eq!(candidates.contains_key(&subscription), woken, "{predicate:?} at status {status}");
            }
        }
        Ok(())
    }
}
