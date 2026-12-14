use crate::error::IndexError;
use ankurah_core::value::{Value, ValueType};
use ankurah_core::{error::RetrievalError, EntityId};
use ankurah_storage_common::{traits::EntityIdStream, Endpoint, KeyBounds, KeyDatum, ScanDirection};
use futures::Stream;
use std::ops::Bound;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Scanner over a model-materialization tree yielding `EntityId` directly.
pub struct SledMaterializationKeyScanner {
    iter: SledMaterializationIter,
}

enum SledMaterializationIter {
    Forward(sled::Iter),
    Reverse(std::iter::Rev<sled::Iter>),
}

// Materialization keys are raw entity IDs. Only property indexes use tagged references.
type IdBound = Bound<[u8; EntityId::BYTE_LEN]>;

fn id_bound(endpoint: &Endpoint, beyond_ids: IdBound) -> Result<IdBound, IndexError> {
    let Endpoint::Value { datum: KeyDatum::Val(value), inclusive } = endpoint else { return Ok(Bound::Unbounded) };
    match value.try_cast_to(ValueType::Ref) {
        Some(Value::Ref(id)) => Ok(if *inclusive { Bound::Included(id.to_bytes()) } else { Bound::Excluded(id.to_bytes()) }),
        Some(Value::LocalRef { .. } | Value::StreamRef { .. }) => Ok(beyond_ids),
        _ => Err(IndexError::TypeMismatch(ValueType::Ref, value.value_type())),
    }
}

impl SledMaterializationIter {
    fn new(tree: &sled::Tree, bounds: &KeyBounds, direction: ScanDirection) -> Result<Self, IndexError> {
        let iter = if let Some(key) = bounds.keyparts.first() {
            // Local and stream references sort after every entity ID.
            let low = id_bound(&key.low, Bound::Excluded([u8::MAX; EntityId::BYTE_LEN]))?;
            let high = id_bound(&key.high, Bound::Unbounded)?;
            tree.range((low, high))
        } else {
            tree.iter()
        };
        Ok(match direction {
            ScanDirection::Forward => Self::Forward(iter),
            ScanDirection::Reverse => Self::Reverse(iter.rev()),
        })
    }
}

impl Iterator for SledMaterializationIter {
    type Item = Result<(sled::IVec, sled::IVec), sled::Error>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            SledMaterializationIter::Forward(iter) => iter.next(),
            SledMaterializationIter::Reverse(iter) => iter.next(),
        }
    }
}

impl SledMaterializationKeyScanner {
    /// Create an entity-id scanner over the requested materialization range.
    pub fn new(tree: &sled::Tree, bounds: &KeyBounds, direction: ScanDirection) -> Result<Self, IndexError> {
        Ok(Self { iter: SledMaterializationIter::new(tree, bounds, direction)? })
    }
}

impl Unpin for SledMaterializationKeyScanner {}

impl Stream for SledMaterializationKeyScanner {
    type Item = Result<EntityId, RetrievalError>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Synchronous implementation - always returns Ready
        let (key_bytes, _value_bytes) = match self.iter.next() {
            Some(Ok(kv)) => kv,
            Some(Err(e)) => return Poll::Ready(Some(Err(RetrievalError::storage(e.to_string())))),
            None => return Poll::Ready(None),
        };

        // Materialization-tree keys are the raw EntityId bytes.
        match key_bytes.as_ref().try_into() {
            Ok(bytes) => Poll::Ready(Some(Ok(EntityId::from_bytes(bytes)))),
            Err(_) => Poll::Ready(None),
        }
    }
}

/// Scanner over a model-materialization tree yielding projected values.
pub struct SledMaterializationScanner {
    iter: SledMaterializationIter,
}

impl SledMaterializationScanner {
    /// Create a projected-value scanner over the requested materialization
    /// range.
    pub fn new(tree: &sled::Tree, bounds: &KeyBounds, direction: ScanDirection) -> Result<Self, IndexError> {
        Ok(Self { iter: SledMaterializationIter::new(tree, bounds, direction)? })
    }
}

impl Unpin for SledMaterializationScanner {}

impl Stream for SledMaterializationScanner {
    type Item = crate::materialization::ProjectedEntity;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Synchronous implementation - always returns Ready
        let (key_bytes, value_bytes) = match self.iter.next() {
            Some(Ok(kv)) => kv,
            Some(Err(_e)) => return Poll::Ready(None), // Skip errors for now - TODO: proper error handling
            None => return Poll::Ready(None),
        };

        // Extract EntityId from key
        let entity_id = match key_bytes.as_ref().try_into() {
            Ok(bytes) => EntityId::from_bytes(bytes),
            Err(_) => return Poll::Ready(None),
        };

        // Decode materialized values from value
        let property_values: Vec<(u32, ankurah_core::value::Value)> = match bincode::deserialize(&value_bytes) {
            Ok(values) => values,
            Err(_e) => return Poll::Ready(None), // Skip errors for now - TODO: proper error handling
        };

        let map = property_values.into_iter().collect();

        Poll::Ready(Some(crate::materialization::ProjectedEntity { id: entity_id, map }))
    }
}

/// Sled-specific materialized value lookup iterator (for index scans that need materialization)
pub struct SledMaterializationLookup<S> {
    /// Materialization tree containing projected property slots.
    pub tree: sled::Tree,
    /// Upstream entity-id stream to hydrate from the materialization.
    pub stream: S,
}

impl<S: EntityIdStream> SledMaterializationLookup<S> {
    /// Attach projected-value lookup to an entity-id stream.
    pub fn new(tree: &sled::Tree, stream: S) -> Self { Self { tree: tree.clone(), stream } }
}

impl<S: Unpin> Unpin for SledMaterializationLookup<S> {}

impl<S: EntityIdStream> Stream for SledMaterializationLookup<S> {
    type Item = crate::materialization::ProjectedEntity;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Get next EntityId from upstream stream
        let entity_id = match Pin::new(&mut self.stream).poll_next(cx) {
            Poll::Ready(Some(Ok(id))) => id,
            Poll::Ready(Some(Err(_e))) => return Poll::Ready(None), // Skip errors for now
            Poll::Ready(None) => return Poll::Ready(None),
            Poll::Pending => return Poll::Pending,
        };

        // Look up projected values from the model materialization.
        let key = entity_id.to_bytes();
        let value_bytes = match self.tree.get(key) {
            Ok(Some(bytes)) => bytes,
            Ok(None) => return Poll::Ready(None), // Entity not found
            Err(_e) => return Poll::Ready(None),  // Skip errors for now - TODO: proper error handling
        };

        // Decode materialized values
        let property_values: Vec<(u32, ankurah_core::value::Value)> = match bincode::deserialize(&value_bytes) {
            Ok(values) => values,
            Err(_e) => return Poll::Ready(None), // Skip errors for now - TODO: proper error handling
        };

        let map = property_values.into_iter().collect();

        Poll::Ready(Some(crate::materialization::ProjectedEntity { id: entity_id, map }))
    }
}
