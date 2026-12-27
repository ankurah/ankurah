//! Local history records. Only the attested event is replicated. The two
//! small fields can be read together without loading any snapshot bodies.

use super::{MapId, MapRead, MapRows, MapSnapshot, MapWrite, StorageEngine, StorageTransaction};
use crate::error::{MutationError, RetrievalError};
use ankurah_proto::{Attested, Clock, EntityId, EntityState, Event, EventId};
use serde::{Deserialize, Serialize};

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

pub(super) async fn records<S: StorageEngine + ?Sized>(storage: &S, ids: Vec<EventId>) -> Result<Vec<StoredEvent>, RetrievalError> {
    let events = storage.get_attested_events(ids).await?;
    if events.is_empty() {
        return Ok(Vec::new());
    }
    let keys: Vec<_> = events.iter().map(|event| event.payload.id().as_bytes().to_vec()).collect();
    let reads = vec![MapRead::Get { map: markers(), keys: keys.clone() }, MapRead::Get { map: links(), keys }];
    let rows = storage.map_snapshot(&[]).await?.map_read(reads).await?;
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
    let read = MapRead::Get { map: snapshots(), keys: vec![id.as_bytes().to_vec()] };
    let rows = storage.map_snapshot(&[]).await?.map_read(vec![read]).await?;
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

// The anchor key is the fixed-width entity ID followed by the interval in
// generations. Each previously committed singleton is an ancestor of the
// new one. A competing commit must pass the canonical state's head check.
pub(super) async fn record_skip_links<T: StorageTransaction + ?Sized>(
    transaction: &mut T,
    entity_id: EntityId,
    tip: &SkipLink,
    intervals: &[std::num::NonZeroU32],
) -> Result<(), MutationError> {
    let keys: Vec<_> = intervals
        .iter()
        .map(|stride| {
            let mut key = entity_id.to_bytes().to_vec();
            key.extend(stride.get().to_be_bytes());
            key
        })
        .collect();
    let read = MapRead::Get { map: anchors(), keys: keys.clone() };
    let rows = transaction.map_read(vec![read]).await?;
    let [MapRows::Got(values)] = rows.as_slice() else {
        return Err(MutationError::InvalidUpdate("unexpected history anchor response"));
    };
    if values.len() != keys.len() {
        return Err(MutationError::InvalidUpdate("incomplete history anchors"));
    }
    let mut jumps = Vec::new();
    for bytes in values.iter().flatten() {
        let ancestor: SkipLink = bincode::deserialize(bytes)?;
        if ancestor.generation < tip.generation && !jumps.contains(&ancestor) {
            jumps.push(ancestor);
        }
    }
    let encoded = bincode::serialize(tip)?;
    let mut writes: Vec<_> = keys.into_iter().map(|key| MapWrite::Put { map: anchors(), key, value: encoded.clone() }).collect();
    if !jumps.is_empty() {
        writes.push(MapWrite::Put { map: links(), key: tip.event_id.as_bytes().to_vec(), value: bincode::serialize(&jumps)? });
    }
    transaction.map_write(writes).await
}
