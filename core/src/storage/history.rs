//! Local history records. Only the attested event is replicated. The two
//! small fields can be read together without loading any snapshot bodies.

use super::{MapId, MapRead, MapRows, MapSnapshot, MapWrite, StorageEngine, StorageTransaction};
use crate::error::{MutationError, RetrievalError};
use ankurah_proto::{Attested, Clock, EntityId, EntityState, Event, EventId};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, future::Future, num::NonZeroU32};

/// A jump to an earlier committed ancestor. The generation lets a reader
/// select a link without loading each possible destination.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkipLink {
    pub event_id: EventId,
    pub generation: u32,
}

/// Local metadata is deliberately outside the event's identity and attestations.
#[derive(Clone, Debug, PartialEq)]
pub struct StoredEvent {
    pub event: Attested<Event>,
    pub metadata: EventMetadata,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EventMetadata {
    pub has_snapshot: bool,
    pub skip_links: Vec<SkipLink>,
}

impl From<Attested<Event>> for StoredEvent {
    fn from(event: Attested<Event>) -> Self { Self { event, metadata: EventMetadata::default() } }
}

// Separate keys let backfill and eviction change just the marker and body,
// without reading or racing a rewrite of the event's skip links.
fn markers() -> MapId { MapId::new("ankurah/history/markers") }
fn snapshots() -> MapId { MapId::new("ankurah/history/snapshots") }
fn links() -> MapId { MapId::new("ankurah/history/links") }
fn anchors() -> MapId { MapId::new("ankurah/history/anchors") }

// A conflicted map snapshot is invalid. Open a fresh one on each attempt.
async fn read_snapshot<T, F: Future<Output = Result<T, RetrievalError>>>(mut read: impl FnMut() -> F) -> Result<T, RetrievalError> {
    let mut retries = 3;
    loop {
        match read().await {
            Err(RetrievalError::MutationError(error)) if matches!(*error, MutationError::WriteConflict) && retries > 0 => retries -= 1,
            result => return result,
        }
    }
}

pub(super) async fn records<S: StorageEngine + ?Sized>(storage: &S, ids: Vec<EventId>) -> Result<Vec<StoredEvent>, RetrievalError> {
    let events = storage.get_attested_events(ids).await?;
    if events.is_empty() {
        return Ok(Vec::new());
    }
    let rows = read_snapshot(|| async {
        let keys: Vec<_> = events.iter().map(|event| event.payload.id().as_bytes().to_vec()).collect();
        let reads = vec![MapRead::Get { map: markers(), keys: keys.clone() }, MapRead::Get { map: links(), keys }];
        storage.map_snapshot(&[]).await?.map_read(reads).await
    })
    .await?;
    let [MapRows::Got(flags), MapRows::Got(jumps)] = rows.as_slice() else {
        return Err(RetrievalError::InvalidState("unexpected history metadata response".into()));
    };
    if flags.len() != events.len() || jumps.len() != events.len() {
        return Err(RetrievalError::InvalidState("incomplete history metadata".into()));
    }
    events
        .into_iter()
        .zip(flags)
        .zip(jumps)
        .map(|((event, flag), links)| {
            let skip_links = match links {
                Some(bytes) => bincode::deserialize(bytes)?,
                None => Vec::new(),
            };
            Ok(StoredEvent { event, metadata: EventMetadata { has_snapshot: flag.is_some(), skip_links } })
        })
        .collect()
}

pub(super) async fn snapshot<S: StorageEngine + ?Sized>(storage: &S, id: &EventId) -> Result<Option<EntityState>, RetrievalError> {
    let rows = read_snapshot(|| async {
        let read = MapRead::Get { map: snapshots(), keys: vec![id.as_bytes().to_vec()] };
        storage.map_snapshot(&[]).await?.map_read(vec![read]).await
    })
    .await?;
    let [MapRows::Got(values)] = rows.as_slice() else {
        return Err(RetrievalError::InvalidState("unexpected snapshot response".into()));
    };
    match values.as_slice() {
        [Some(bytes)] => Ok(Some(bincode::deserialize(bytes)?)),
        [None] => Ok(None),
        _ => Err(RetrievalError::InvalidState("unexpected snapshot count".into())),
    }
}

pub(super) fn snapshot_writes(event: &Event, state: Option<&EntityState>) -> Result<Vec<MapWrite>, MutationError> {
    let key = event.id().as_bytes().to_vec();
    if let Some(state) = state {
        if state.entity_id != event.entity_id || state.state.head != Clock::singleton(event) {
            return Err(MutationError::InvalidUpdate("snapshot must cover exactly the named event and its ancestors"));
        }
        Ok(vec![
            MapWrite::Put { map: snapshots(), key: key.clone(), value: bincode::serialize(state)? },
            MapWrite::Put { map: markers(), key, value: Vec::new() },
        ])
    } else {
        Ok(vec![MapWrite::Delete { map: snapshots(), key: key.clone() }, MapWrite::Delete { map: markers(), key }])
    }
}

/// A canonical singleton head and the intervals due at this generation.
/// The previous canonical singleton is its ancestor, even across a merge.
/// Such a link does not imply that the intervening path is linear.
pub struct HistoryAnchor {
    pub entity_id: EntityId,
    pub tip: SkipLink,
    pub intervals: Vec<NonZeroU32>,
}

impl HistoryAnchor {
    fn keys(&self) -> impl Iterator<Item = Vec<u8>> + '_ {
        self.intervals.iter().map(|stride| {
            let mut key = self.entity_id.to_bytes().to_vec();
            key.extend(stride.get().to_be_bytes());
            key
        })
    }
}

// Read each interval once under the publication lock. Use the in-memory
// updates as we go, then persist only the final anchor for each interval.
pub(super) async fn record_skip_links<T: StorageTransaction + ?Sized>(
    transaction: &mut T,
    batch: &[HistoryAnchor],
) -> Result<(), MutationError> {
    let mut tips: BTreeMap<_, Option<SkipLink>> = batch.iter().flat_map(HistoryAnchor::keys).map(|key| (key, None)).collect();
    if tips.is_empty() {
        return Ok(());
    }
    let read = MapRead::Get { map: anchors(), keys: tips.keys().cloned().collect() };
    let rows = transaction.map_read(vec![read]).await?;
    let [MapRows::Got(values)] = rows.as_slice() else {
        return Err(MutationError::InvalidUpdate("unexpected history anchor response"));
    };
    if values.len() != tips.len() {
        return Err(MutationError::InvalidUpdate("incomplete history anchors"));
    }
    for (slot, bytes) in tips.values_mut().zip(values) {
        *slot = bytes.as_deref().map(bincode::deserialize).transpose()?;
    }

    let mut writes = Vec::new();
    for anchor in batch {
        let mut jumps = Vec::new();
        for key in anchor.keys() {
            let previous = tips.insert(key, Some(anchor.tip.clone())).flatten();
            if let Some(ancestor) = previous {
                if ancestor.generation < anchor.tip.generation && !jumps.contains(&ancestor) {
                    jumps.push(ancestor);
                }
            }
        }
        if !jumps.is_empty() {
            writes.push(MapWrite::Put { map: links(), key: anchor.tip.event_id.as_bytes().to_vec(), value: bincode::serialize(&jumps)? });
        }
    }
    for (key, tip) in tips {
        let tip = tip.expect("each requested interval has an incoming head");
        writes.push(MapWrite::Put { map: anchors(), key, value: bincode::serialize(&tip)? });
    }
    transaction.map_write(writes).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::TestStorage;
    use ankurah_proto::AuthorId;

    #[tokio::test]
    async fn both_history_reads_retry_with_a_fresh_map_snapshot() -> anyhow::Result<()> {
        let storage = TestStorage::default();
        let event = Event::genesis(AuthorId::Unknown, Default::default());
        let state = EntityState {
            entity_id: event.entity_id,
            state: ankurah_proto::State { head: Clock::singleton(&event), ..Default::default() },
        };
        let mut tx = storage.transaction();
        tx.add_events(&[event.clone().into()]).await?;
        tx.set_snapshot(&event, Some(&state)).await?;
        tx.commit().await?.committed()?;

        storage.fail_next_snapshot_read();
        assert!(storage.get_events(vec![event.id()]).await?[0].metadata.has_snapshot);
        storage.fail_next_snapshot_read();
        assert_eq!(storage.get_snapshot(&event.id()).await?, Some(state));
        Ok(())
    }

    #[tokio::test]
    async fn retries_are_bounded_and_only_for_conflicts() {
        let mut calls = 0;
        let result = read_snapshot(|| {
            calls += 1;
            async { Err::<(), _>(MutationError::WriteConflict.into()) }
        })
        .await;
        assert!(matches!(result, Err(RetrievalError::MutationError(e)) if matches!(*e, MutationError::WriteConflict)));
        assert_eq!(calls, 4);
        calls = 0;
        let result = read_snapshot(|| {
            calls += 1;
            async { Err::<(), _>(RetrievalError::InvalidState("terminal error".into())) }
        })
        .await;
        assert!(matches!(result, Err(RetrievalError::InvalidState(_))));
        assert_eq!(calls, 1);
    }
}
