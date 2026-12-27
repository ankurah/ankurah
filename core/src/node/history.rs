//! Snapshot and skip-link cadence is local to a node. The generations in the
//! persisted state head supply the counter, including after a restart.

use crate::{
    error::MutationError,
    storage::{SkipLink, StorageTransaction},
};
use ankurah_proto::{Attested, Clock, EntityId, EntityState, Event};
use std::{num::NonZeroU32, sync::Arc};

/// Frequencies in generations. Changing them only affects future writes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryConfig {
    /// Save the full state at multiples of this generation. `None` disables new snapshots.
    pub snapshot_interval: Option<NonZeroU32>,
    /// At each multiple, link to the preceding eligible head at the same interval.
    /// An empty list disables skip links. The parent clock already covers a single step.
    pub skip_intervals: Vec<NonZeroU32>,
}

impl Default for HistoryConfig {
    fn default() -> Self {
        Self {
            snapshot_interval: NonZeroU32::new(100),
            skip_intervals: [10, 100, 1_000, 10_000].map(|n| NonZeroU32::new(n).unwrap()).into(),
        }
    }
}

/// Collect only due writes. A transaction must finish setting all entity
/// states before its first map operation, including on SQLite.
pub(crate) struct HistoryWrites {
    config: Option<Arc<HistoryConfig>>,
    pending: Vec<Milestone>,
}

struct Milestone {
    tip: SkipLink,
    entity_id: EntityId,
    intervals: Vec<NonZeroU32>,
    snapshot: Option<(Event, EntityState)>,
}

impl HistoryWrites {
    pub(super) fn new(config: Option<Arc<HistoryConfig>>) -> Self { Self { config, pending: Vec::new() } }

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
        self.pending.push(Milestone {
            tip: SkipLink { generation, event_id: id.clone() },
            entity_id: state.entity_id,
            intervals,
            snapshot: snapshot.then(|| (event.clone(), state)),
        });
    }

    pub(crate) async fn write(self, transaction: &mut impl StorageTransaction) -> Result<(), MutationError> {
        for milestone in self.pending {
            if let Some((event, state)) = milestone.snapshot {
                transaction.set_snapshot(&event, Some(&state)).await?;
            }
            if !milestone.intervals.is_empty() {
                transaction.record_skip_links(milestone.entity_id, &milestone.tip, &milestone.intervals).await?;
            }
        }
        Ok(())
    }
}
