use super::{watcherset::QueryWatcher, AbstractEntity, ChangeNotification, Reactor};
use crate::{changes::EntityChange, selection::filter::Filterable};
use ankurah_proto::EntityId;
use smallvec::SmallVec;
use std::collections::{HashMap, HashSet};

/// Collect affected queries on both sides of each write. Only commit delivers changes.
pub(crate) struct ReactorTransaction<'a, C: ChangeNotification = EntityChange>
where
    C::Entity: Filterable + Send + 'static,
    C::Event: Send + 'static,
{
    reactor: &'a Reactor<C::Entity, C::Event>,
    generation: u64,
    affected: HashMap<EntityId, HashSet<QueryWatcher>>,
    changes: SmallVec<[C; 1]>,
}

impl<E: AbstractEntity + Filterable + Send + 'static, Ev: Clone + Send + 'static> Reactor<E, Ev> {
    pub(crate) fn transaction<C: ChangeNotification<Entity = E, Event = Ev>>(&self) -> ReactorTransaction<'_, C> {
        let generation = self.0.watcher_set.lock().unwrap().generation();
        ReactorTransaction { reactor: self, generation, affected: HashMap::new(), changes: SmallVec::new() }
    }
}

impl<C: ChangeNotification> ReactorTransaction<'_, C>
where
    C::Entity: Filterable + Send + 'static,
    C::Event: Send + 'static,
{
    pub(crate) fn before_change(&mut self, entity: &impl AbstractEntity) { self.record_matches(entity); }

    pub(crate) fn after_change(&mut self, change: C) {
        self.record_matches(change.entity());
        self.changes.push(change);
    }

    fn record_matches(&mut self, entity: &impl AbstractEntity) {
        let watchers = self.reactor.0.watcher_set.lock().unwrap();
        let entity_id = entity.id();
        watchers.visit_indexed_watchers(entity, |query| {
            self.affected.entry(entity_id).or_default().insert(query);
        });
    }

    /// Deltas can commit independently and publish together as each batch becomes ready.
    pub(crate) fn merge(&mut self, other: Self) {
        self.generation = self.generation.min(other.generation);
        for (id, watchers) in other.affected {
            self.affected.entry(id).or_default().extend(watchers);
        }
        self.changes.extend(other.changes);
    }

    #[cfg(test)]
    pub(crate) fn into_single_change(mut self) -> Option<C> {
        assert!(self.changes.len() <= 1);
        self.changes.pop()
    }

    pub(crate) async fn commit(self) {
        if !self.changes.is_empty() {
            self.reactor.dispatch(self.changes.into_vec(), self.generation, self.affected).await;
        }
    }
}
