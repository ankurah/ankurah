//! A [`Ref<T>`](Ref) points to an entity. `T` is the component you expect
//! on that entity. Use [`Ref::target`] to inspect it or [`Ref::get`] to
//! follow it with a resolver.

use crate::{DecodeError, EntityId, StreamId, Value};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{
    fmt,
    hash::{Hash, Hasher},
    marker::PhantomData,
};

/// Distinguishes local slots in streams without a [`StreamId`].
///
/// Each writer and reader gets a fresh scope. The reader keeps it for every
/// event and the resulting graph. Reading the same bytes twice gives two scopes.
// A smaller scope wouldn't shrink RefTarget. The 16-byte scope and 4-byte
// slot already fit in the space needed for a 32-byte EntityId.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct LocalRefScope(pub(crate) [u8; 16]);

impl LocalRefScope {
    /// Allocate a fresh local scope.
    pub fn new() -> Self { Self(rand::random()) }
}

impl Default for LocalRefScope {
    fn default() -> Self { Self::new() }
}

/// The entity a reference points to, identified by an entity ID or a stream slot.
///
/// Text uses a bare entity ID, `local:<scope>:<slot>`, or `stream:<stream-id>:<slot>`.
/// IDs and scopes use unpadded URL-safe base64. Slots are decimal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum RefTarget {
    /// A target named by its full entity identity, whether included in a graph or external to it.
    Entity(EntityId),
    /// An anonymous entity in a stream without a [`StreamId`].
    /// Its slot is meaningful only within one writer or reader.
    Local {
        /// The graph in which the slot is meaningful.
        scope: LocalRefScope,
        /// A temporary slot allocated by that graph's writer or reader.
        index: u32,
    },
    /// An anonymous entity in a stream with a [`StreamId`].
    /// The stream ID and slot identify the same target across reads.
    IdentifiedStream {
        /// The ID carried by the stream's first record.
        id: StreamId,
        /// The entity's slot within that stream.
        index: u32,
    },
}

impl fmt::Display for RefTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Entity(id) => id.fmt(f),
            Self::Local { scope, index } => write!(f, "local:{}:{index}", URL_SAFE_NO_PAD.encode(scope.0)),
            Self::IdentifiedStream { id, index } => write!(f, "stream:{}:{index}", URL_SAFE_NO_PAD.encode(id.to_bytes())),
        }
    }
}

impl std::str::FromStr for RefTarget {
    type Err = DecodeError;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let Some((kind, rest)) = text.split_once(':') else {
            return EntityId::from_base64(text).map(Self::Entity);
        };
        let (encoded, slot) = rest.split_once(':').ok_or(DecodeError::InvalidFormat)?;
        let index = slot.parse::<u32>().map_err(|_| DecodeError::InvalidFormat)?;
        if slot.starts_with('+') || (slot.len() > 1 && slot.starts_with('0')) {
            return Err(DecodeError::InvalidFormat);
        }
        fn decode<const N: usize>(text: &str) -> Result<[u8; N], DecodeError> {
            let mut bytes = [0; N];
            let len = URL_SAFE_NO_PAD.decode_slice(text, &mut bytes).map_err(|_| DecodeError::InvalidFormat)?;
            if len != N {
                return Err(DecodeError::InvalidFormat);
            }
            Ok(bytes)
        }
        match kind {
            "local" => Ok(Self::Local { scope: LocalRefScope(decode(encoded)?), index }),
            "stream" => Ok(Self::IdentifiedStream { id: StreamId::from_bytes(decode(encoded)?), index }),
            _ => Err(DecodeError::InvalidFormat),
        }
    }
}

// Reuse the three reference tags in Value for binary formats.
impl Serialize for RefTarget {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            serializer.collect_str(self)
        } else {
            Value::from(*self).serialize(serializer)
        }
    }
}

impl<'de> Deserialize<'de> for RefTarget {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if deserializer.is_human_readable() {
            String::deserialize(deserializer)?.parse().map_err(serde::de::Error::custom)
        } else {
            Value::deserialize(deserializer)?.try_into().map_err(|_| serde::de::Error::custom("expected a reference"))
        }
    }
}

impl RefTarget {
    /// Return the entity ID, or an error for a stream slot.
    pub fn id(self) -> Result<EntityId, LocalReferenceError> { self.id_ref().copied() }
    /// Borrow the entity ID, or return an error for a stream slot.
    pub fn id_ref(&self) -> Result<&EntityId, LocalReferenceError> {
        match self {
            Self::Entity(id) => Ok(id),
            Self::Local { .. } | Self::IdentifiedStream { .. } => Err(LocalReferenceError),
        }
    }
}

/// The target is a stream slot. Even when the stream has an ID, the entity has none.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("an anonymous entity has no entity ID")]
pub struct LocalReferenceError;

/// A reference to an entity expected to have component `T`.
///
/// Serialization preserves the target. A local slot still needs its original graph to resolve.
#[derive(Serialize, Deserialize)]
#[serde(transparent, bound = "")]
pub struct Ref<T> {
    target: RefTarget,
    marker: PhantomData<fn() -> T>,
}

impl<T> Ref<T> {
    /// Refer to an identified entity.
    pub const fn new(id: EntityId) -> Self { Self::from_target(RefTarget::Entity(id)) }
    /// Construct a reference to a target supplied by a graph writer or reader.
    pub const fn from_target(target: RefTarget) -> Self { Self { target, marker: PhantomData } }
    /// Return the entity ID or stream slot this reference points to.
    pub const fn target(&self) -> RefTarget { self.target }
    /// Convenience method for targets with an `EntityId`. Returns an error for anonymous targets.
    /// Use [`Self::target`] to handle all targets.
    pub fn id(&self) -> Result<EntityId, LocalReferenceError> { self.target.id() }
    /// Convenience method for borrowing a target's `EntityId`. Returns an error for anonymous targets.
    /// Use [`Self::target`] to handle all targets.
    pub fn id_ref(&self) -> Result<&EntityId, LocalReferenceError> { self.target.id_ref() }
    /// Parse a persistent reference from the existing base64 entity identity format.
    pub fn from_base64(text: &str) -> Result<Self, DecodeError> { EntityId::from_base64(text).map(Self::new) }
    /// Convenience method for resolving this reference. The resolver
    /// determines what you get when you await it.
    pub fn get<R: RefResolver<T>>(&self, resolver: &R) -> R::Future { resolver.resolve_ref(*self) }
}

/// Resolves a [`Ref`] using the context supplied to [`Ref::get`].
pub trait RefResolver<T> {
    /// The result of looking up a reference, including any lookup error.
    type Output;
    /// The future returned by [`Self::resolve_ref`].
    type Future: std::future::Future<Output = Self::Output>;
    /// Look up the target of `reference`.
    fn resolve_ref(&self, reference: Ref<T>) -> Self::Future;
}

impl<T> Copy for Ref<T> {}
impl<T> Clone for Ref<T> {
    fn clone(&self) -> Self { *self }
}
impl<T> PartialEq for Ref<T> {
    fn eq(&self, other: &Self) -> bool { self.target == other.target }
}
impl<T> Eq for Ref<T> {}
impl<T> Hash for Ref<T> {
    fn hash<H: Hasher>(&self, state: &mut H) { self.target.hash(state); }
}
impl<T> fmt::Debug for Ref<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.target.fmt(f) }
}
impl<T> fmt::Display for Ref<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.target.fmt(f) }
}
impl<T> From<EntityId> for Ref<T> {
    fn from(id: EntityId) -> Self { Self::new(id) }
}
impl<T> From<&EntityId> for Ref<T> {
    fn from(id: &EntityId) -> Self { Self::new(*id) }
}
impl<T> TryFrom<Ref<T>> for EntityId {
    type Error = LocalReferenceError;
    fn try_from(reference: Ref<T>) -> Result<Self, Self::Error> { reference.id() }
}
impl<T> TryFrom<&Ref<T>> for EntityId {
    type Error = LocalReferenceError;
    fn try_from(reference: &Ref<T>) -> Result<Self, Self::Error> { reference.id() }
}
impl<T> std::str::FromStr for Ref<T> {
    type Err = DecodeError;
    fn from_str(text: &str) -> Result<Self, Self::Err> { text.parse().map(Self::from_target) }
}
impl<T> TryFrom<&str> for Ref<T> {
    type Error = DecodeError;
    fn try_from(text: &str) -> Result<Self, Self::Error> { text.parse().map(Self::from_target) }
}
impl<T> TryFrom<String> for Ref<T> {
    type Error = DecodeError;
    fn try_from(text: String) -> Result<Self, Self::Error> { text.parse().map(Self::from_target) }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Target;

    #[test]
    fn targets_round_trip_as_distinct_strings_and_tagged_binary() {
        let id = EntityId::from_bytes([255; 32]);
        let cases = [
            (RefTarget::Entity(id), id.to_base64()),
            (RefTarget::Local { scope: LocalRefScope([0; 16]), index: 0 }, format!("local:{}:0", "A".repeat(22))),
            (
                RefTarget::IdentifiedStream { id: StreamId::from_bytes([0; 28]), index: u32::MAX },
                format!("stream:{}:4294967295", "A".repeat(38)),
            ),
        ];
        for (target, text) in cases {
            assert_eq!(target.to_string(), text);
            assert_eq!(text.parse::<RefTarget>().unwrap(), target);
            let json = serde_json::to_string(&target).unwrap();
            assert_eq!(json, serde_json::to_string(&text).unwrap());
            assert_eq!(serde_json::from_str::<RefTarget>(&json).unwrap(), target);
            let bytes = bincode::serialize(&target).unwrap();
            assert_eq!(bincode::deserialize::<RefTarget>(&bytes).unwrap(), target);
            let reference = Ref::<Target>::from_target(target);
            assert_eq!(serde_json::to_string(&reference).unwrap(), json);
            assert_eq!(bincode::deserialize::<Ref<Target>>(&bytes).unwrap(), reference);
            assert_eq!(text.parse::<Ref<Target>>().unwrap(), reference);
        }
    }

    #[test]
    fn malformed_or_ambiguous_targets_are_rejected() {
        let scope = URL_SAFE_NO_PAD.encode([0; 16]);
        for text in [
            format!("stream:{scope}:1"),
            format!("other:{scope}:1"),
            format!("local:{scope}"),
            format!("local:{scope}:1:2"),
            format!("local:{scope}:4294967296"),
            format!("local:{scope}:+1"),
            format!("local:{scope}:01"),
            format!("local:{}:0", EntityId::random()),
            "local:!!!:3".into(),
        ] {
            assert!(text.parse::<RefTarget>().is_err(), "{text}");
        }
    }
}
