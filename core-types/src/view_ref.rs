//! Follow a reference the same way in Core and in a stream.
//!
//! ```ignore
//! let artist = album_view.artist()?.await?;          // ArtistView
//! let artist = album_stream_view.artist()?.await?; // ArtistStreamView
//! ```
//!
//! Both views use the same `Album` struct. Its `artist` field holds a plain [`Ref<Artist>`](Ref).
//!
//! # How lookup works
//!
//! The artist getter returns a [`ViewRef`]. It pairs the reference with the context
//! needed to follow it.
//!
//! ```text
//! album_view.artist()? → ViewRef<Artist, Context>
//!                        ├── Ref<Artist>    which artist
//!                        └── Context        where to find it
//! ```
//!
//! Awaiting the reference calls [`Ref::get`] with the view's [`RefResolver`].
//! Core uses `Context` as its resolver. Stream views use their reader to follow references.
//!
//! If the resolver also implements [`SyncRefResolver`], [`ViewRef::get`] returns
//! the same [result type](RefResolver::Output) using only data already available.
//!
//! ```ignore
//! let artist = album_stream_view.artist()?.get()?;
//! ```

use crate::{EntityId, LocalReferenceError, Ref, RefResolver, RefTarget};
use std::{fmt, future::IntoFuture, ops::Deref};

/// A resolver that can also look up a target without waiting for more data.
pub trait SyncRefResolver<C>: RefResolver<C> {
    /// Look up the target with the data currently available to this resolver.
    fn resolve_ref_sync(&self, reference: Ref<C>) -> Self::Output;
}

/// A reference returned by a component view. Inspect its target without a lookup
/// or await it to get the target view.
pub struct ViewRef<C, R> {
    reference: Ref<C>,
    // Keep the resolver private. A Core context can look up more than this target.
    resolver: R,
}

impl<C, R: RefResolver<C>> ViewRef<C, R> {
    /// Pair a reference with the resolver to use when you await it.
    pub fn new(reference: Ref<C>, resolver: R) -> Self { Self { reference, resolver } }
    /// The plain reference value.
    pub fn reference(&self) -> Ref<C> { self.reference }
    /// The reference's target, without lookup.
    pub fn target(&self) -> RefTarget { self.reference.target() }
    /// Convenience method for targets with an `EntityId`. Returns an error for anonymous targets.
    /// Use [`Self::target`] to handle all targets.
    pub fn id(&self) -> Result<EntityId, LocalReferenceError> { self.reference.id() }
}

impl<C, R: SyncRefResolver<C>> ViewRef<C, R> {
    /// Look up the target using only resident data. Await the reference instead
    /// to wait for the target to arrive.
    pub fn get(&self) -> R::Output { self.resolver.resolve_ref_sync(self.reference) }
}

impl<C, R> Deref for ViewRef<C, R> {
    type Target = Ref<C>;
    fn deref(&self) -> &Self::Target { &self.reference }
}

impl<C, R: RefResolver<C>> IntoFuture for ViewRef<C, R> {
    type Output = R::Output;
    type IntoFuture = R::Future;
    fn into_future(self) -> R::Future { self.reference.get(&self.resolver) }
}

impl<C, R> fmt::Debug for ViewRef<C, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.debug_tuple("ViewRef").field(&self.reference).finish() }
}
