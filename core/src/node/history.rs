//! Snapshot and skip-link cadence is local to a node. The generations in the
//! persisted state head supply the counter, including after a restart.

use crate::{
    error::MutationError,
    storage::{HistoryAnchor, SkipLink, StorageTransaction},
};
use ankurah_proto::{Attested, Clock, EntityState, Event};
use std::{num::NonZeroU32, sync::Arc};

/// Frequencies in generations. Changing them only affects future writes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryConfig {
    /// Save the full state at multiples of this generation. Off by default.
    /// Retention is manual via [`crate::storage::StorageEngine::set_snapshot`].
    /// Each transaction reserves up to 8 MiB of serialized event and state data for
    /// automatic snapshots. Oversized candidates are skipped. Replay still works.
    pub snapshot_interval: Option<NonZeroU32>,
    /// At each multiple, link to the preceding eligible head at the same interval.
    /// An empty list disables skip links. The parent clock already covers a single step.
    pub skip_intervals: Vec<NonZeroU32>,
}

impl Default for HistoryConfig {
    fn default() -> Self {
        Self { snapshot_interval: None, skip_intervals: [10, 100, 1_000, 10_000].map(|n| NonZeroU32::new(n).unwrap()).into() }
    }
}

/// Collect only due writes. A transaction must finish setting all entity
/// states before its first map operation, including on SQLite.
pub(crate) struct HistoryWrites {
    config: Option<Arc<HistoryConfig>>,
    links: Vec<HistoryAnchor>,
    snapshots: Vec<(Event, EntityState)>,
    remaining_bytes: u64,
}

impl HistoryWrites {
    pub(super) fn new(config: Option<Arc<HistoryConfig>>) -> Self {
        Self { config, links: Vec::new(), snapshots: Vec::new(), remaining_bytes: 8 * 1024 * 1024 }
    }

    pub(crate) fn record(&mut self, previous: &Clock, state: EntityState, events: &[Attested<Event>]) {
        let Some(config) = &self.config else { return };
        // A multi-tip state includes siblings that no one tip owns. At the
        // generation ceiling the rank stops advancing and cannot measure distance.
        let [(generation, id)] = state.state.head.entries() else { return };
        let generation = *generation;
        if generation == u32::MAX || previous == &state.state.head {
            return;
        }
        let due = |n: NonZeroU32| generation % n.get() == 0;
        let snapshot = config.snapshot_interval.is_some_and(due);
        let intervals: Vec<_> = config.skip_intervals.iter().copied().filter(|&n| n.get() > 1 && due(n)).collect();
        if !snapshot && intervals.is_empty() {
            return;
        }
        // Only associate a state with the event that produced it in this write.
        let Some(event) =
            events.iter().map(|e| &e.payload).find(|e| e.generation() == generation && e.entity_id == state.entity_id && e.id() == *id)
        else {
            return;
        };
        if !intervals.is_empty() {
            self.links.push(HistoryAnchor { tip: SkipLink { generation, event_id: id.clone() }, entity_id: state.entity_id, intervals });
        }
        if snapshot {
            let Ok(size) = bincode::serialized_size(&(event, &state)) else { return };
            if size <= self.remaining_bytes {
                self.remaining_bytes -= size;
                self.snapshots.push((event.clone(), state));
            }
        }
    }

    pub(crate) async fn write(self, transaction: &mut impl StorageTransaction) -> Result<(), MutationError> {
        for (event, state) in self.snapshots {
            transaction.set_snapshot(&event, Some(&state)).await?;
        }
        if !self.links.is_empty() {
            transaction.record_skip_links(&self.links).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ankurah_proto::{AuthorId, State};

    #[test]
    fn snapshot_budget_spans_the_transaction_but_does_not_suppress_links() {
        assert!(HistoryConfig::default().snapshot_interval.is_none());
        let mut writes = HistoryWrites::new(Some(Arc::new(HistoryConfig {
            snapshot_interval: NonZeroU32::new(1),
            skip_intervals: vec![NonZeroU32::new(2).unwrap()],
        })));
        let genesis = Event::genesis(AuthorId::Unknown, Default::default());
        let mut parent = Clock::singleton(&genesis);
        for generation in 2..=4 {
            let event = Event::update(genesis.entity_id, parent.clone(), AuthorId::Unknown, Default::default());
            let head = Clock::singleton(&event);
            let state = EntityState { entity_id: genesis.entity_id, state: State { head: head.clone(), ..Default::default() } };
            if generation == 2 {
                writes.remaining_bytes = bincode::serialized_size(&(&event, &state)).unwrap();
            }
            writes.record(&parent, state, &[event.into()]);
            parent = head;
        }
        assert_eq!(writes.remaining_bytes, 0);
        assert_eq!(writes.snapshots.len(), 1);
        assert_eq!(writes.links.len(), 2);
    }
}
