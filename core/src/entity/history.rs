use crate::{context::Context, entity::Entity, error::RetrievalError, event_dag::ordering::topo_sort_events};
use ankurah_proto::{Attested, EntityId, Event, EventId};
use std::collections::{BTreeMap, BTreeSet};

/// Concurrent events at the same depth from genesis, in no particular order.
#[derive(Debug)]
pub struct HistoryLayer {
    pub events: Vec<Event>,
}

// TODO: Project state at a layer's causal cut, including older tips on parallel branches.

/// History of a fixed entity head, from deepest generation back to genesis.
pub struct EntityHistory {
    context: Context,
    entity: Entity,
    pending: BTreeMap<u32, BTreeSet<EventId>>,
    saturated: Vec<HistoryLayer>,
}

impl EntityHistory {
    /// Look up an entity through the context and start from its current head.
    pub async fn from_id(id: EntityId, context: &Context) -> Result<Self, RetrievalError> {
        Ok(context.0.get_entity(id, true).await?.history(context))
    }

    pub(super) fn new(entity: &Entity, context: &Context) -> Self {
        let mut pending = BTreeMap::new();
        for (generation, id) in &entity.head() {
            pending.entry(*generation).or_insert_with(BTreeSet::new).insert(id.clone());
        }
        Self { context: context.clone(), entity: entity.clone(), pending, saturated: Vec::new() }
    }

    /// Return the next older layer. Unavailable events leave this layer available for retry.
    pub async fn next(&mut self) -> Result<Option<HistoryLayer>, RetrievalError> {
        if let Some(ids) = self.pending.get(&u32::MAX) {
            self.saturated = self.saturated_layers(ids).await?;
            self.pending.remove(&u32::MAX);
        }
        let layer = if let Some(layer) = self.saturated.pop() {
            layer
        } else {
            let Some((&generation, ids)) = self.pending.last_key_value() else { return Ok(None) };
            let events = self.read(generation, ids).await?;
            self.pending.pop_last();
            HistoryLayer { events: events.into_iter().map(|e| e.payload).collect() }
        };
        for event in &layer.events {
            for (generation, id) in &event.parent {
                if *generation < u32::MAX {
                    self.pending.entry(*generation).or_default().insert(id.clone());
                }
            }
        }
        Ok(Some(layer))
    }

    /// Find the original creation event in the remaining history.
    pub async fn genesis(mut self) -> Result<Event, RetrievalError> {
        while let Some(layer) = self.next().await? {
            if let Some(genesis) = layer.events.into_iter().find(Event::is_entity_create) {
                return Ok(genesis);
            }
        }
        Err(RetrievalError::InvalidState("entity history has no genesis".into()))
    }

    async fn read(&self, generation: u32, ids: &BTreeSet<EventId>) -> Result<Vec<Attested<Event>>, RetrievalError> {
        self.context.0.history_events(&self.entity, generation, ids).await
    }

    // At the generation limit, parents and children can have the same rank.
    // Reconstruct depth from parent links in just this part of the graph.
    async fn saturated_layers(&self, ids: &BTreeSet<EventId>) -> Result<Vec<HistoryLayer>, RetrievalError> {
        let mut pending = ids.clone();
        let mut seen = ids.clone();
        let mut events = Vec::new();
        while !pending.is_empty() {
            let batch = self.read(u32::MAX, &pending).await?;
            pending.clear();
            for event in &batch {
                for (generation, id) in &event.payload.parent {
                    if *generation == u32::MAX && seen.insert(id.clone()) {
                        pending.insert(id.clone());
                    }
                }
            }
            events.extend(batch);
        }
        let mut depths = BTreeMap::new();
        let mut layers = Vec::new();
        for event in topo_sort_events(events)?.into_iter().map(|e| e.payload) {
            let depth = event.parent.ids().filter_map(|id| depths.get(id)).max().map_or(0, |d| d + 1);
            depths.insert(event.id(), depth);
            if depth == layers.len() {
                layers.push(HistoryLayer { events: Vec::new() });
            }
            layers[depth].events.push(event);
        }
        Ok(layers)
    }
}

#[cfg(test)]
mod tests;
